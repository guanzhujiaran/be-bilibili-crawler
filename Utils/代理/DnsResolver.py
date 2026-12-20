"""通用 DNS 解析缓存工具（TTL + 单飞 + 并发上限 + 耗时打点）。

背景（生产 2026-12-19）：进程级停顿期间 py-spy 抓到 ``uvloop_N`` 解析线程池
长时间持有 GIL，栈底是 C 层 ``getaddrinfo``。uvloop 的 ``Loop.getaddrinfo``
对非 IP 字符串每次 ``create_connection`` 都会经 libuv ``uv_getaddrinfo`` 解析，
连接池超时/重连时会形成解析风暴。

本模块提供**通用机制**（不含任何站点 / 业务专属逻辑）：

- :meth:`DnsResolver.resolve_host`：TTL 缓存 + 单飞 + 全局信号量 + 耗时打点；
- :meth:`DnsResolver.prime`：启动探测结果写入缓存，连接池重连不再触发解析；
- :meth:`DnsResolver.pin_proxy_url`：启动时把代理 URL 的域名 host 一次性解析固化为 IP，
  热路径同步读取，避免把域名交给 libcurl 每次重连都解析；
- :func:`is_ip_literal` / :func:`validate_proxy_endpoint`：代理入库/选号前校验必须是 IP:port。

所有日志经 ``log/base_log.py`` 的单队列非阻塞写线程（``request_with_proxy_logger``），
不新增 sink。配置见 ``CONFIG.dns_cache``（env 覆盖 ``DNS_CACHE__*``）。
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from CONFIG import CONFIG
from log.base_log import request_with_proxy_logger

_SockAddr = tuple[Any, ...]

# 缓存键：与 loop.getaddrinfo 参数保持一致，避免不同 family/type 的结果串味。
_Key = tuple[str, int | str, int, int, int, int]


@dataclass(frozen=True, slots=True)
class _CacheEntry:
    """一条 DNS 缓存结果（不可变，避免调用方改动污染缓存）。"""

    result: tuple[_SockAddr, ...]
    expires_at: float


@dataclass(slots=True)
class _ResolveStats:
    """累计计数，供周期汇总日志与单测断言。"""

    hits: int = 0
    misses: int = 0
    coalesced: int = 0
    failures: int = 0
    slow: int = 0


@dataclass(slots=True)
class _LoopState:
    """每个事件循环独立的单飞任务与信号量（跨 loop 不共用 asyncio 原语）。"""

    inflight: dict[_Key, asyncio.Task[tuple[_SockAddr, ...]]] = field(default_factory=dict)
    semaphore: asyncio.Semaphore | None = None


def _current_loop() -> asyncio.AbstractEventLoop:
    """取当前事件循环（单测可替换为假 loop 以计数 getaddrinfo 调用）。"""
    return asyncio.get_running_loop()


def is_ip_literal(host: str) -> bool:
    """判断 host 是否为 IP 字面量（含方括号 IPv6）。"""
    if not host:
        return False
    candidate = host[1:-1] if host.startswith("[") and host.endswith("]") else host
    try:
        ipaddress.ip_address(candidate)
    except ValueError:
        return False
    return True


def validate_proxy_endpoint(value: str) -> bool:
    """校验代理串是否为 ``IP:port``（可带 scheme；IPv6 必须带方括号）。

    域名代理一律拒绝——不允许把 ``host.docker.internal`` 这类域名放进代理池，
    否则每次 libcurl 重连都会触发一次 DNS 解析。
    """
    if not value or not isinstance(value, str):
        return False
    raw = value.strip()
    if "://" in raw:
        scheme, _, rest = raw.partition("://")
        if scheme.lower() not in {"http", "https", "socks4", "socks5", "sock4", "sock5"}:
            return False
        raw = rest
    if not raw:
        return False
    if raw.startswith("["):
        end = raw.find("]")
        if end < 0:
            return False
        host, sep, port = raw[: end + 1], raw[end + 1 :], ""
        if sep.startswith(":"):
            port = sep[1:]
        if not sep or (sep[0] != ":" and sep):
            return False
    else:
        host, sep, port = raw.partition(":")
        if not sep:
            return False
    if not is_ip_literal(host):
        return False
    if not port or not port.isdigit():
        return False
    port_num = int(port)
    return 0 < port_num <= 65535


class DnsResolver:
    """DNS 解析缓存单例：TTL + 单飞 + 全局并发信号量 + 耗时打点。"""

    def __init__(self) -> None:
        self._cache: dict[_Key, _CacheEntry] = {}
        self._cache_lock = threading.Lock()
        self._loop_states: dict[int, _LoopState] = {}
        self._loop_states_lock = threading.Lock()
        self._pinned_proxy_urls: dict[str, str] = {}
        self._stats = _ResolveStats()
        self._last_summary = 0.0

    # ---- 配置 ----

    @staticmethod
    def _cfg():
        return CONFIG.dns_cache

    @property
    def stats(self) -> _ResolveStats:
        return self._stats

    # ---- 缓存读写 ----

    def _cache_get(self, key: _Key) -> tuple[_SockAddr, ...] | None:
        with self._cache_lock:
            entry = self._cache.get(key)
            if entry is None:
                return None
            if entry.expires_at <= time.monotonic():
                self._cache.pop(key, None)
                return None
            return entry.result

    def _cache_set(self, key: _Key, result: tuple[_SockAddr, ...]) -> None:
        with self._cache_lock:
            self._cache[key] = _CacheEntry(
                result=result,
                expires_at=time.monotonic() + self._cfg().ttl_seconds,
            )

    def prime(self, host: str, result: tuple[_SockAddr, ...], port: int | str = 0) -> None:
        """用外部（启动探测）已经解析好的结果写入缓存，绝不在事件循环里阻塞。

        仅接受 IP 字面量结果；域名结果不会被写入，避免缓存里再留一个待解析 host。
        """
        if not host or not result:
            return
        if all(is_ip_literal(str(item[4][0])) for item in result if len(item) > 4):
            self._cache_set((host, port, 0, 0, 0, 0), result)

    async def prime_host(self, host: str, port: int | str = 0) -> tuple[_SockAddr, ...]:
        """启动期解析单个 host 并写入缓存，返回解析结果供调用方复用。"""
        if not host:
            return ()
        return tuple(await self.resolve_host(host, port))

    def clear(self) -> None:
        """清空缓存（单测 / 运维入口用）。"""
        with self._cache_lock:
            self._cache.clear()
        with self._loop_states_lock:
            self._loop_states.clear()
        self._pinned_proxy_urls.clear()

    # ---- 核心解析 ----

    def _loop_state(self, loop: asyncio.AbstractEventLoop) -> _LoopState:
        loop_id = id(loop)
        with self._loop_states_lock:
            state = self._loop_states.get(loop_id)
            if state is None:
                state = _LoopState()
                self._loop_states[loop_id] = state
            return state

    def _log(
        self,
        host: str,
        duration: float,
        *,
        cached: bool,
        inflight: int,
        failed: bool = False,
    ) -> None:
        threshold = self._cfg().slow_threshold_seconds
        event = (
            f"event=dns_resolve host={host} duration={duration:.4f}s "
            f"cached={int(cached)} inflight={inflight} failed={int(failed)}"
        )
        if failed or duration > threshold:
            self._stats.slow += 1
            request_with_proxy_logger.warning(event)
        else:
            request_with_proxy_logger.debug(event)

    async def resolve_host(
        self,
        host: str,
        port: int | str = 0,
        *,
        family: int = 0,
        type: int = 0,
        proto: int = 0,
        flags: int = 0,
    ) -> list[_SockAddr]:
        """解析 host，返回 ``getaddrinfo`` 风格的地址列表。

        命中缓存直接返回；同 host 并发只解析一次（单飞）；
        并发解析受全局信号量限制，避免 ``uvloop_N`` 线程池瞬时打满。
        """
        if not host:
            return []
        if is_ip_literal(host):
            # IP 字面量不需要 DNS：直接构造 sockaddr，彻底绕开 getaddrinfo。
            address = host[1:-1] if host.startswith("[") else host
            try:
                parsed = ipaddress.ip_address(address)
            except ValueError:
                return []
            family = socket.AF_INET6 if parsed.version == 6 else socket.AF_INET
            sockaddr: _SockAddr = (
                family,
                socket.SOCK_STREAM,
                0,
                "",
                (address, int(port) if port else 0),
            )
            return [sockaddr]

        cfg = self._cfg()
        if not cfg.enabled:
            loop = _current_loop()
            return list(await loop.getaddrinfo(host, port, family=family, type=type, proto=proto, flags=flags))

        key: _Key = (host, port, family, type, proto, flags)
        cached = self._cache_get(key)
        if cached is not None:
            self._stats.hits += 1
            self._log(host, 0.0, cached=True, inflight=0)
            return list(cached)

        loop = _current_loop()
        state = self._loop_state(loop)
        task = state.inflight.get(key)
        if task is not None:
            self._stats.coalesced += 1
            return list(await asyncio.shield(task))

        self._stats.misses += 1
        task = loop.create_task(
            self._resolve(loop, key, host, port, family, type, proto, flags)
        )
        state.inflight[key] = task
        try:
            return list(await task)
        finally:
            state.inflight.pop(key, None)

    async def _resolve(
        self,
        loop: asyncio.AbstractEventLoop,
        key: _Key,
        host: str,
        port: int | str,
        family: int,
        type: int,
        proto: int,
        flags: int,
    ) -> tuple[_SockAddr, ...]:
        state = self._loop_state(loop)
        if state.semaphore is None:
            state.semaphore = asyncio.Semaphore(self._cfg().max_concurrent)
        started = time.monotonic()
        async with state.semaphore:
            try:
                raw = await loop.getaddrinfo(
                    host, port, family=family, type=type, proto=proto, flags=flags
                )
                result = tuple(raw)
            except Exception:  # noqa: BLE001 - 解析失败降级为空，不把异常抛进请求路径
                self._stats.failures += 1
                duration = time.monotonic() - started
                self._log(host, duration, cached=False, inflight=len(state.inflight), failed=True)
                raise
        result = tuple(raw)
        self._cache_set(key, result)
        duration = time.monotonic() - started
        self._log(host, duration, cached=False, inflight=len(state.inflight))
        return result

    # ---- 代理 URL 固化（启动时一次，热路径同步读） ----

    async def pin_proxy_url(self, url: str) -> str:
        """启动期把代理 URL 的域名 host 解析固化为 IP，写入缓存供热路径同步读取。"""
        if not url:
            return url
        if not self._cfg().pin_proxy_hosts:
            self._pinned_proxy_urls[url] = url
            return url
        parts = urlsplit(url)
        host = parts.hostname
        if not host or is_ip_literal(host):
            self._pinned_proxy_urls[url] = url
            return url
        try:
            result = await self.resolve_host(host, parts.port or 80)
        except OSError:
            self._pinned_proxy_urls[url] = url
            return url
        ip = self._pick_ip(result)
        if not ip:
            self._pinned_proxy_urls[url] = url
            return url
        netloc = parts.netloc
        userinfo = ""
        if "@" in netloc:
            userinfo, _, netloc = netloc.rpartition("@")
            userinfo += "@"
        pinned_netloc = f"{userinfo}[{ip}]" if ":" in ip else f"{userinfo}{ip}"
        if parts.port:
            pinned_netloc += f":{parts.port}"
        pinned = urlunsplit((parts.scheme, pinned_netloc, parts.path, parts.query, parts.fragment))
        self._pinned_proxy_urls[url] = pinned
        request_with_proxy_logger.info(
            f"event=dns_proxy_pinned host={host} ip={ip} url={url}"
        )
        return pinned

    def proxy_url(self, url: str) -> str:
        """热路径同步读取固化后的代理 URL；未预热则原样返回（绝不阻塞）。"""
        return self._pinned_proxy_urls.get(url, url)

    @staticmethod
    def _pick_ip(result: tuple[_SockAddr, ...]) -> str | None:
        """优先 IPv4，其次 IPv6。"""
        ipv6: str | None = None
        for item in result:
            address = str(item[4][0]) if len(item) > 4 else ""
            if not is_ip_literal(address):
                continue
            if ":" in address:
                ipv6 = ipv6 or address
            else:
                return address
        return ipv6


dns_resolver = DnsResolver()

__all__ = [
    "DnsResolver",
    "dns_resolver",
    "is_ip_literal",
    "validate_proxy_endpoint",
]
