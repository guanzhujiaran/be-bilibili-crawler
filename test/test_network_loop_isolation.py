# -*- coding: utf-8 -*-
"""curl_cffi 网络 I/O 线程隔离单测（不发起真实网络请求）。

覆盖线上 ``event_loop_stall`` 治理方案的关键约束：

1. 请求体在独立事件循环线程里执行，主循环只 await future；
2. 主循环取消 future 时，取消透传到网络循环里的任务（``finally`` 清理能执行）；
3. ``shutdown()`` 会取消在途任务、停掉线程，不留下 pending 任务；
4. 关闭开关（``WEB_SESSION__NETWORK_LOOP_ENABLED=false``）时原地执行，可紧急回滚；
5. 流式桥接（代理源 ``iter_lines``）在独立线程读取、按批交回主循环；
6. 会话池的会话在网络循环里创建，``aclose()`` 也会回到该循环关闭。
"""

import asyncio
import threading

import pytest

import Utils.代理.network_loop as network_loop_mod
from Utils.代理.network_loop import NetworkLoop, bridge_async_iterable
from Utils.代理.SessionPool import WebSessionPool
from Utils.代理.session_profile import profile_for_session_key


async def test_execute_runs_in_dedicated_thread():
    loop = NetworkLoop(enabled=True)
    seen: list[tuple[int, asyncio.AbstractEventLoop]] = []

    async def probe() -> int:
        seen.append((threading.get_ident(), asyncio.get_running_loop()))
        return 42

    try:
        assert await loop.execute(probe()) == 42
        assert await loop.execute(probe()) == 42
    finally:
        await loop.shutdown(drain_timeout=1.0)

    assert len(seen) == 2
    assert seen[0][0] != threading.get_ident()  # 不在主循环线程
    assert seen[0][0] == seen[1][0]  # 两次都在同一条网络线程
    assert seen[0][1] is seen[1][1]  # 复用同一条事件循环
    assert loop.started is False


async def test_cancel_propagates_and_finally_runs():
    loop = NetworkLoop(enabled=True)
    started = threading.Event()
    cleaned = threading.Event()

    async def long_call() -> None:
        started.set()
        try:
            await asyncio.sleep(30)
        finally:
            cleaned.set()

    try:
        future = loop.submit(long_call())
        assert await asyncio.to_thread(started.wait, 5)
        future.cancel()
        with pytest.raises(asyncio.CancelledError):
            await future
        # 取消必须真正传导到网络循环里：finally 执行 = curl 句柄会被还回会话
        assert await asyncio.to_thread(cleaned.wait, 5)
    finally:
        await loop.shutdown(drain_timeout=1.0)


async def test_shutdown_cancels_pending_and_stops_thread():
    loop = NetworkLoop(enabled=True)
    started = threading.Event()
    cleaned = threading.Event()

    async def long_call() -> None:
        started.set()
        try:
            await asyncio.sleep(30)
        finally:
            cleaned.set()

    future = loop.submit(long_call())
    assert await asyncio.to_thread(started.wait, 5)
    await loop.shutdown(drain_timeout=2.0)

    assert loop.started is False
    assert cleaned.is_set()
    assert future.done()
    assert future.cancelled()


async def test_disabled_runs_inline_for_rollback():
    loop = NetworkLoop(enabled=False)
    seen: list[int] = []

    async def probe() -> None:
        seen.append(threading.get_ident())

    await loop.execute(probe())
    assert seen == [threading.get_ident()]
    assert loop.started is False  # 关闭开关时连线程都不该起


async def test_bridge_async_iterable_streams_from_network_thread(monkeypatch):
    loop = NetworkLoop(enabled=True)
    monkeypatch.setattr(network_loop_mod, "network_loop", loop)
    source_threads: list[int] = []
    closed = threading.Event()

    async def source():
        source_threads.append(threading.get_ident())
        try:
            for i in range(25):
                yield i
        finally:
            closed.set()

    received = [
        item
        async for item in bridge_async_iterable(
            lambda: source(), batch_size=10, max_batches=2
        )
    ]
    await loop.shutdown(drain_timeout=1.0)

    assert received == list(range(25))  # 顺序与内容不丢
    assert source_threads and source_threads[0] != threading.get_ident()
    assert closed.is_set()


async def test_bridge_async_iterable_propagates_source_error(monkeypatch):
    loop = NetworkLoop(enabled=True)
    monkeypatch.setattr(network_loop_mod, "network_loop", loop)

    async def source():
        yield 1
        raise RuntimeError("source failed")

    received: list[int] = []
    with pytest.raises(RuntimeError, match="source failed"):
        async for item in bridge_async_iterable(lambda: source(), batch_size=1):
            received.append(item)
    await loop.shutdown(drain_timeout=1.0)
    assert received == [1]  # 出错前的行已经交出，与改造前一致


class _FakeSession:
    def __init__(self) -> None:
        self.closed_in: int | None = None

    async def close(self) -> None:
        self.closed_in = threading.get_ident()


async def test_pool_aclose_closes_sessions_in_network_thread(monkeypatch):
    loop = NetworkLoop(enabled=True)
    monkeypatch.setattr(network_loop_mod, "network_loop", loop)
    sessions: list[_FakeSession] = []

    def factory(_profile, _max_clients):
        session = _FakeSession()
        sessions.append(session)
        return session

    pool = WebSessionPool(
        max_sessions=2, ttl_seconds=60.0, enabled=True, session_factory=factory
    )
    profile = profile_for_session_key("uuid-network-loop")

    async def lease_once() -> None:
        async with pool.lease(profile):
            pass

    # 模拟业务路径：会话在网络循环里创建 / 归还
    await loop.execute(lease_once())
    await pool.aclose()
    await loop.shutdown(drain_timeout=1.0)

    assert len(sessions) == 1
    assert sessions[0].closed_in is not None
    assert sessions[0].closed_in != threading.get_ident()
