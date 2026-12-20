# -*- coding: utf-8 -*-
"""DNS 缓存单测（不连真实 DNS / Redis）。

覆盖：
1. 命中 TTL 缓存时不再调用 getaddrinfo；
2. 同 host 并发解析只调用一次 getaddrinfo（单飞）；
3. 域名代理被校验拒绝，IP:port（含 IPv6 方括号）被接受；
4. 启动期 pin_proxy_url 把域名代理固化为 IP，热路径同步读到 IP。
"""

import asyncio
import socket

import pytest

from Utils.代理 import DnsResolver as dns_module
from Utils.代理.DnsResolver import (
    DnsResolver,
    dns_resolver,
    is_ip_literal,
    validate_proxy_endpoint,
)


class _FakeLoop:
    """只提供 getaddrinfo / create_task 的假 loop，用于计数与延迟注入。"""

    def __init__(self, delay: float = 0.0) -> None:
        self.calls = 0
        self.delay = delay

    async def getaddrinfo(self, host, port, *, family=0, type=0, proto=0, flags=0):
        self.calls += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        return [
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                0,
                "",
                ("10.0.0.9", int(port) if port else 0),
            )
        ]

    def create_task(self, coro):
        return asyncio.create_task(coro)


@pytest.fixture
def resolver(monkeypatch):
    """每个测试用独立 resolver + 假 loop，避免污染进程单例与其他测试。"""
    store = DnsResolver()
    fake = _FakeLoop()
    monkeypatch.setattr(dns_module, "_current_loop", lambda: fake)
    return store, fake


@pytest.mark.asyncio
async def test_resolve_host_cache_hit_skips_getaddrinfo(resolver):
    store, fake = resolver
    first = await store.resolve_host("redis", 6379)
    assert fake.calls == 1
    assert first[0][4][0] == "10.0.0.9"

    second = await store.resolve_host("redis", 6379)
    assert fake.calls == 1, "命中缓存不应再调用 getaddrinfo"
    assert second == first


@pytest.mark.asyncio
async def test_resolve_host_singleflight(resolver):
    store, fake = resolver
    fake.delay = 0.05  # 放大解析窗口，让并发调用能 coalesce
    results = await asyncio.gather(*(store.resolve_host("mysql", 3306) for _ in range(8)))
    assert fake.calls == 1, "同 host 并发只应解析一次"
    assert all(items[0][4][0] == "10.0.0.9" for items in results)
    assert store.stats.coalesced == 7
    assert store.stats.misses == 1


def test_validate_proxy_endpoint_rejects_domain():
    assert validate_proxy_endpoint("http://host.docker.internal:3128") is False
    assert validate_proxy_endpoint("http://redis:6379") is False
    assert validate_proxy_endpoint("http://not-an-ip.example.com:8080") is False


def test_validate_proxy_endpoint_accepts_ip_literals():
    assert validate_proxy_endpoint("http://1.2.3.4:8080") is True
    assert validate_proxy_endpoint("1.2.3.4:8080") is True
    assert validate_proxy_endpoint("[::1]:3128") is True
    assert validate_proxy_endpoint("http://[2001:db8::1]:1080") is True
    assert is_ip_literal("1.2.3.4") is True
    assert is_ip_literal("[::1]") is True
    assert is_ip_literal("redis") is False


@pytest.mark.asyncio
async def test_pin_proxy_url_resolves_domain_once(resolver):
    store, fake = resolver
    pinned = await store.pin_proxy_url("http://mysql:3128")
    assert fake.calls == 1
    assert pinned == "http://10.0.0.9:3128"
    assert store.proxy_url("http://mysql:3128") == "http://10.0.0.9:3128"
    # 热路径同步读取不再触发任何解析
    assert store.proxy_url("http://mysql:3128") == "http://10.0.0.9:3128"
    assert fake.calls == 1
