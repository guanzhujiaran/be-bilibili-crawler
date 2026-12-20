"""curl_cffi 的「网络 I/O 事件循环」：独立线程承载全部 libcurl socket 回调。

背景：``curl_cffi.AsyncSession`` 把 libcurl multi 的 socket 回调
（``socket_function`` / ``timer_function`` → ``curl_multi_socket_action``，
见 ``curl_cffi/aio.py``）直接挂在**调用方所在**的事件循环上。业务请求都跑在
uvicorn 的主循环里，于是每一次 socket 事件、DNS / TLS 握手后的数据搬运都在主循环
线程里同步执行；代理质量一差（大量连接失败 / 超时），单次 ``socket_action`` 就能把
主循环占住数秒到二十秒，HTTP / MQ 全部顺延（线上 ``event=event_loop_stall``）。

本模块提供一条独立的网络 I/O 循环：一个守护线程 + 它自己的 asyncio loop，
``AsyncSession`` 的创建 / 请求 / 关闭全部在这条循环里执行；主循环只 ``await``
一个跨线程 future，不再承担任何 curl 回调。

边界与保证：

- **取消 / 超时**：主循环侧 future 被取消（``asyncio.timeout`` / 任务 cancel）时，
  取消会透传到网络循环里的任务；curl 句柄在 ``AsyncSession`` 的 ``finally`` 里
  归还连接池，不会泄漏。
- **shutdown**：``shutdown()`` 先取消所有在途任务、等待它们收尾，再停循环、关线程；
  必须在 ``WebSessionPool.aclose()`` **之后**调用（会话的 curl 句柄只能在它自己的
  循环里释放）。
- **回滚**：``WEB_SESSION__NETWORK_LOOP_ENABLED=false`` 时 :meth:`NetworkLoop.execute`
  直接在调用方循环里执行，行为与改造前完全一致。
- **观测**：网络循环自身的调度延迟超过阈值记 ``event=network_loop_stall``
  （与主循环的 ``event_loop_stall`` 分开命名，验收时可直接对比两者的次数与时长）。
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from collections.abc import AsyncIterator, Callable, Coroutine
from dataclasses import dataclass
from typing import Any, TypeVar

from CONFIG import CONFIG
from log.base_log import myfastapi_logger, request_with_proxy_logger

T = TypeVar("T")

#: 网络 I/O 线程名（日志 / 抓栈里能直接认出它）
NETWORK_THREAD_NAME = "curl-network-loop"
#: 网络循环自身调度延迟超过该秒数即视为网络循环繁忙
DEFAULT_LAG_THRESHOLD_SECONDS = 1.0
#: 网络循环延迟的采样间隔（秒）
DEFAULT_LAG_INTERVAL_SECONDS = 0.5
#: 同一轮网络循环卡顿的日志最小间隔（秒）：持续繁忙时只保留首条与周期性续报
_LAG_LOG_INTERVAL_SECONDS = 30.0
#: 线程 / 事件循环的启动等待上限（秒）：起不来就抛错，不让请求无限挂住
_START_TIMEOUT_SECONDS = 10.0
#: shutdown 时等待在途任务自行收尾的上限（秒）
_DRAIN_TIMEOUT_SECONDS = 5.0


class NetworkLoop:
    """独立线程 + 独立 asyncio 事件循环，专门承载 curl_cffi 的网络 I/O。"""

    def __init__(
        self,
        *,
        enabled: bool | None = None,
        lag_threshold: float = DEFAULT_LAG_THRESHOLD_SECONDS,
        lag_interval: float = DEFAULT_LAG_INTERVAL_SECONDS,
    ) -> None:
        self._enabled = enabled
        self._lag_threshold = max(0.05, lag_threshold)
        self._lag_interval = max(0.05, lag_interval)
        self._start_lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self._closing = False
        # 统计（跨线程读写，统一用锁保护；只用于日志 / 排障）
        self._stats_lock = threading.Lock()
        self._submitted = 0
        self._completed = 0
        self._failed = 0
        self._pending = 0
        self._lag_count = 0
        self._lag_log_ts = 0.0

    # ------------------------------------------------------------------ 配置 / 状态
    @property
    def enabled(self) -> bool:
        """是否启用线程隔离（``WEB_SESSION__NETWORK_LOOP_ENABLED``，默认开）。"""
        return bool(
            CONFIG.web_session.network_loop_enabled
            if self._enabled is None
            else self._enabled
        )

    @property
    def started(self) -> bool:
        thread = self._thread
        return thread is not None and thread.is_alive()

    def is_network_thread(self) -> bool:
        """当前代码是否已经运行在网络 I/O 线程里（避免自我等待造成死锁）。"""
        thread = self._thread
        return thread is not None and threading.get_ident() == thread.ident

    @property
    def stats(self) -> dict[str, int]:
        with self._stats_lock:
            return {
                "submitted": self._submitted,
                "completed": self._completed,
                "failed": self._failed,
                "pending": self._pending,
                "network_loop_stalls": self._lag_count,
            }

    # ------------------------------------------------------------------ 生命周期
    def start(self) -> None:
        """启动网络 I/O 线程（可重复调用；已就绪时直接返回）。"""
        # 热路径（每个请求都会走到这里）：循环已就绪时不碰锁
        if self._ready_for_use():
            return
        with self._start_lock:
            if self._ready_for_use():
                return
            if self._closing:
                raise RuntimeError("网络 I/O 事件循环已关闭，不能再提交请求")
            self._ready.clear()
            thread = threading.Thread(
                target=self._run,
                name=NETWORK_THREAD_NAME,
                daemon=True,
            )
            self._thread = thread
            thread.start()
            if not self._ready.wait(_START_TIMEOUT_SECONDS):
                raise RuntimeError("网络 I/O 事件循环启动超时（线程未就绪）")

    def _ready_for_use(self) -> bool:
        """网络循环是否已可提交任务。

        必须同时看 ``_loop``：线程刚 ``start()`` 时 ``is_alive()`` 已为 True，
        但 ``_run`` 还没执行到「建好循环」，此时不能把循环当作可用。
        """
        thread = self._thread
        return self._loop is not None and thread is not None and thread.is_alive()

    def _run(self) -> None:
        """线程主体：建循环 → 起延迟监护 → run_forever → 收尾关闭。"""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        loop.create_task(self._watch_lag(loop))
        # 循环对象已就绪：call_soon_threadsafe 在 run_forever 之前也能安全排队
        self._ready.set()
        try:
            loop.run_forever()
        except Exception as e:  # noqa: BLE001 线程不能把异常静默带走
            request_with_proxy_logger.warning(
                f"网络 I/O 事件循环异常退出：{type(e).__name__}: {e}"
            )
        finally:
            self._finalize(loop)

    def _finalize(self, loop: asyncio.AbstractEventLoop) -> None:
        """线程退出前的收尾：取消残留任务、关闭 asyncgen 与 loop。"""
        try:
            pending = [task for task in asyncio.all_tasks(loop) if not task.done()]
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.run_until_complete(loop.shutdown_default_executor())
        except Exception as e:  # noqa: BLE001 收尾失败也要把 loop 关掉
            request_with_proxy_logger.warning(
                f"网络 I/O 事件循环收尾异常（已忽略）：{type(e).__name__}: {e}"
            )
        finally:
            with contextlib.suppress(Exception):
                asyncio.set_event_loop(None)
            with contextlib.suppress(Exception):
                loop.close()
            self._loop = None
            self._thread = None
            self._ready.clear()

    async def shutdown(self, *, drain_timeout: float = _DRAIN_TIMEOUT_SECONDS) -> None:
        """停止网络 I/O 循环：取消在途任务 → 等收尾 → 停循环 → join 线程。

        调用方必须是**主事件循环**（uvicorn lifespan）。**必须先**
        ``web_session_pool.aclose()``：会话的 curl 句柄只能在它自己的循环里关闭。
        """
        with self._start_lock:
            thread = self._thread
            loop = self._loop
            if thread is None or loop is None or not thread.is_alive():
                self._thread = None
                self._loop = None
                return
            self._closing = True
        try:
            concurrent_future = asyncio.run_coroutine_threadsafe(
                self._stop_on_loop(drain_timeout), loop
            )
        except RuntimeError as e:
            request_with_proxy_logger.warning(
                f"网络 I/O 事件循环停止请求提交失败：{type(e).__name__}: {e}"
            )
        else:
            try:
                await asyncio.wrap_future(concurrent_future)
            except Exception as e:  # noqa: BLE001 关闭失败也要继续 join 线程
                request_with_proxy_logger.warning(
                    f"网络 I/O 事件循环停止异常（已忽略）：{type(e).__name__}: {e}"
                )
        # join 放到线程池：shutdown 阶段也不能阻塞主循环
        await asyncio.to_thread(thread.join, drain_timeout + 2.0)
        if thread.is_alive():
            request_with_proxy_logger.warning(
                "网络 I/O 事件循环线程在超时内未退出（daemon 线程，不阻止进程退出）"
            )
        else:
            stats = self.stats
            request_with_proxy_logger.info(
                f"网络 I/O 事件循环已停止：requests={stats['submitted']} "
                f"failed={stats['failed']} stalls={stats['network_loop_stalls']}"
            )
        with self._start_lock:
            self._thread = None
            self._loop = None
            self._closing = False
            self._ready.clear()

    async def _stop_on_loop(self, drain_timeout: float) -> None:
        """在网络循环内执行：取消其余任务并停掉循环。"""
        loop = asyncio.get_running_loop()
        current = asyncio.current_task()
        pending = [
            task
            for task in asyncio.all_tasks(loop)
            if task is not current and not task.done()
        ]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.wait(pending, timeout=drain_timeout)
        leftover = [task for task in pending if not task.done()]
        if leftover:
            request_with_proxy_logger.warning(
                f"网络 I/O 循环仍有 {len(leftover)} 个任务未在 {drain_timeout:.1f}s "
                "内退出，强制停止循环"
            )
        loop.stop()

    # ------------------------------------------------------------------ 提交
    def submit(self, coro: Coroutine[Any, Any, T]) -> asyncio.Future[T]:
        """把协程提交到网络循环，返回**调用方循环**里可 await 的 Future。

        取消返回的 Future 会透传到网络循环里的任务（``curl_cffi`` 会在任务取消时
        把句柄还回会话池），调用方不需要额外补偿。
        """
        caller_loop = asyncio.get_running_loop()
        self.start()
        loop = self._loop
        if loop is None:
            raise RuntimeError("网络 I/O 事件循环不可用（线程未就绪）")
        with self._stats_lock:
            self._submitted += 1
            self._pending += 1
        concurrent_future = asyncio.run_coroutine_threadsafe(coro, loop)
        future = asyncio.wrap_future(concurrent_future, loop=caller_loop)
        future.add_done_callback(self._on_done)
        return future

    def _on_done(self, future: asyncio.Future) -> None:
        failed = False
        if not future.cancelled():
            with contextlib.suppress(BaseException):
                failed = future.exception() is not None
        with self._stats_lock:
            self._pending = max(0, self._pending - 1)
            self._completed += 1
            if failed:
                self._failed += 1

    async def execute(self, coro: Coroutine[Any, Any, T]) -> T:
        """主循环侧的统一入口：启用隔离就跨线程执行，否则原地执行（回滚路径）。"""
        if not self.enabled or self.is_network_thread():
            return await coro
        return await self.submit(coro)

    # ------------------------------------------------------------------ 观测
    async def _watch_lag(self, loop: asyncio.AbstractEventLoop) -> None:
        """测量网络循环自身的调度延迟：它繁忙时主循环依然自由，但吞吐会下降。"""
        while True:
            started = loop.time()
            await asyncio.sleep(self._lag_interval)
            delayed = loop.time() - started - self._lag_interval
            if delayed < self._lag_threshold:
                continue
            with self._stats_lock:
                self._lag_count += 1
                should_log = (
                    time.monotonic() - self._lag_log_ts >= _LAG_LOG_INTERVAL_SECONDS
                )
                if should_log:
                    self._lag_log_ts = time.monotonic()
                stats = {
                    "pending": self._pending,
                    "submitted": self._submitted,
                    "count": self._lag_count,
                }
            if should_log:
                stall_msg = (
                    f"event=network_loop_stall blocked={delayed:.2f}s "
                    f"threshold={self._lag_threshold:.2f}s count={stats['count']} "
                    f"pending={stats['pending']} submitted={stats['submitted']} "
                    "（curl_cffi 网络 I/O 循环自身繁忙：主事件循环不受影响，"
                    "持续出现说明网络线程或宿主 CPU 已饱和）"
                )
                # 验收脚本按 error_fastapi_log.log 统计；代理日志侧保留同一条便于排障。
                myfastapi_logger.warning(stall_msg)
                request_with_proxy_logger.warning(stall_msg)


#: 进程级单例：``MYASYNCHTTPX`` / 会话池 / lifespan shutdown 共用
network_loop = NetworkLoop()


async def run_on_network_loop(coro: Coroutine[Any, Any, T]) -> T:
    """在独立网络 I/O 循环里执行协程（未启用线程隔离时原地执行）。"""
    return await network_loop.execute(coro)


# ---------------------------------------------------------------------- 流式桥接
@dataclass(frozen=True, slots=True)
class _StreamError:
    """流式桥接的异常载荷：网络循环里抛出的异常原样交回调用方循环。"""

    exc: BaseException


_END = object()


async def bridge_async_iterable(
    factory: Callable[[], AsyncIterator[T]],
    *,
    batch_size: int = 200,
    max_batches: int = 8,
) -> AsyncIterator[T]:
    """在调用方循环里消费「运行在网络 I/O 循环里的异步迭代器」。

    为什么要桥接：代理源 ``iter_lines`` 是边下边解析的流式读取（大文件 50 万行），
    它的 ``AsyncSession`` 也不能留在主循环上；但跨循环无法直接 ``async for``。

    实现：网络循环里的生产端按 ``batch_size`` 攒批，用
    ``run_coroutine_threadsafe(queue.put)`` 交给调用方循环的**有界队列**
    （``max_batches`` 批）——队列满时生产端只是 await，不会阻塞网络线程；
    调用方按自己的节奏消费，背压自然生效。

    取消：调用方提前结束（``break`` / 任务取消 / 超时）会取消桥接 future，
    生产端随之收到 ``CancelledError``，``AsyncSession`` 在 ``finally`` 里关闭。
    """
    if not network_loop.enabled or network_loop.is_network_thread():
        async for item in factory():
            yield item
        return

    caller_loop = asyncio.get_running_loop()
    queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=max(1, max_batches))

    async def _put(item: Any) -> bool:
        """把一批数据交给调用方循环；调用方循环已关闭时返回 False。"""
        try:
            put_future = asyncio.run_coroutine_threadsafe(queue.put(item), caller_loop)
        except RuntimeError:  # 调用方循环已关闭（进程退出）
            return False
        try:
            await asyncio.wrap_future(put_future)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 交接失败（循环关闭）按中止处理
            return False
        return True

    async def _produce() -> None:
        source = factory()
        batch: list[T] = []
        try:
            async for item in source:
                batch.append(item)
                if len(batch) >= batch_size:
                    if not await _put(batch):
                        return
                    batch = []
            if batch:
                await _put(batch)
        finally:
            # 提前中止 / 取消时把生成器关掉：会话在其 finally 里释放
            with contextlib.suppress(Exception):
                await source.aclose()

    bridge: asyncio.Future = network_loop.submit(_produce())

    def _on_bridge_done(future: asyncio.Future) -> None:
        try:
            if future.cancelled():
                queue.put_nowait(_END)
                return
            error = future.exception()
            queue.put_nowait(_END if error is None else _StreamError(error))
        except asyncio.QueueFull:  # 调用方已经停止消费，丢弃结束标记即可
            pass

    bridge.add_done_callback(_on_bridge_done)
    try:
        while True:
            item = await queue.get()
            if item is _END:
                return
            if isinstance(item, _StreamError):
                raise item.exc
            for value in item:
                yield value
    finally:
        if not bridge.done():
            bridge.cancel()
        with contextlib.suppress(BaseException):
            await bridge


__all__ = [
    "NETWORK_THREAD_NAME",
    "NetworkLoop",
    "bridge_async_iterable",
    "network_loop",
    "run_on_network_loop",
]
