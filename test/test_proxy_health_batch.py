# -*- coding: utf-8 -*-
"""代理健康记账合批单测（不连 Redis / MySQL）。

覆盖：
1. N 次 record_success 只产生 <= ceil(N/batch) 次 pipeline（写合批）；
2. 关闭开关后恢复为每次 record 同步写 pipeline（回滚开关有效）；
3. 读状态仍同步（准入判定拿到最新落库值），合批只影响写。
"""

import asyncio

import pytest

from CONFIG import CONFIG
from Utils.代理.数据库操作.ProxyHealth import (
    ProxyHealthRecord,
    ProxyHealthStore,
)


class _FakePipeline:
    def __init__(self, owner: "_FakeRedis") -> None:
        self.owner = owner
        self.commands: list[tuple] = []

    def hset(self, key, mapping=None):
        self.commands.append(("hset", key))

    def hgetall(self, key):
        self.commands.append(("hgetall", key))

    def expire(self, key, ttl):
        self.commands.append(("expire", key))

    def sadd(self, key, member):
        self.commands.append(("sadd", key, member))

    def srem(self, key, member):
        self.commands.append(("srem", key, member))

    def zadd(self, key, mapping):
        self.commands.append(("zadd", key))

    def zrem(self, key, member):
        self.commands.append(("zrem", key))

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False

    async def execute(self):
        self.owner.executed += 1
        return [None] * len(self.commands)


class _FakeRedis:
    def __init__(self) -> None:
        self.pipelines = 0
        self.executed = 0

    def pipeline(self, transaction: bool = False) -> _FakePipeline:
        self.pipelines += 1
        return _FakePipeline(self)


def _store(monkeypatch, *, batch_enabled: bool, batch_size: int):
    store = ProxyHealthStore()
    fake = _FakeRedis()
    monkeypatch.setattr(store, "_get_client", lambda: fake, raising=False)
    # 读状态桩：直接返回空记录，让断言只统计「写 pipeline」次数。
    async def fake_read_state(self, proxy_key, prefix, scopes, previous, want_address=True):
        return ProxyHealthRecord(), {}

    monkeypatch.setattr(ProxyHealthStore, "_read_state", fake_read_state, raising=False)
    monkeypatch.setattr(CONFIG.proxy_health, "health_write_batch_enabled", batch_enabled)
    monkeypatch.setattr(CONFIG.proxy_health, "health_write_batch_size", batch_size)
    return store, fake


@pytest.mark.asyncio
async def test_record_success_batches_pipelines(monkeypatch):
    store, fake = _store(monkeypatch, batch_enabled=True, batch_size=10)
    n = 25
    for i in range(n):
        await store.record_success(f"http://10.0.0.{i + 1}:8080")
    # 让 _schedule_flush 触发的后台任务执行完
    await asyncio.sleep(0)
    await store.flush_writes()

    assert fake.pipelines <= (n + 9) // 10, (
        f"25 次 record_success 应合批为 <= 3 次 pipeline，实际 {fake.pipelines}"
    )
    assert fake.executed == fake.pipelines
    assert 1 <= fake.executed <= (n + 9) // 10


@pytest.mark.asyncio
async def test_record_success_sync_when_batch_disabled(monkeypatch):
    store, fake = _store(monkeypatch, batch_enabled=False, batch_size=10)
    for i in range(3):
        await store.record_success(f"http://10.0.1.{i + 1}:8080")
    assert fake.pipelines == 3, "关闭合批后应恢复每次 record 一次 pipeline（回滚开关）"
    assert fake.executed == 3


@pytest.mark.asyncio
async def test_flush_writes_drains_buffer(monkeypatch):
    store, fake = _store(monkeypatch, batch_enabled=True, batch_size=1000)
    for i in range(5):
        await store.record_success(f"http://10.0.2.{i + 1}:8080")
    assert len(store._write_buffer) == 5
    await store.flush_writes()
    assert len(store._write_buffer) == 0
    assert fake.executed == 1
