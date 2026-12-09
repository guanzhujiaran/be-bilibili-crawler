# -*- coding: utf-8 -*-
"""设备池孤儿成员自愈单测（不连真实 Redis）。

线上故障现象（2026-11）：``bili:devices:lru`` 里只剩一个 member，但
``bili:device:{buvid}`` 不存在 —— ``acquire()`` 里的 ``while True`` 每轮都抽到这台
「空设备」，3 秒发出 3159 次 ZRANDMEMBER 后被 ``asyncio.wait_for`` 掐成 TimeoutError，
同时也让 ``save(None)`` 报 ``AttributeError 'NoneType' object has no attribute 'buvid'``。

本文件用内存假客户端覆盖 ``DevicePool`` 用到的 ZSet / String 命令，验证：

- LRU 成员存在但设备 key 缺失时，``acquire()`` 会剔除孤儿并**新建**设备（不超时）；
- 新建的设备能进池并被后续 ``acquire()`` 复用（同一 buvid、池 size 不膨胀）；
- 全部成员都是孤儿时 ``acquire()`` 的重试次数有界（不空转）；
- ``save(None)`` 短路返回，不抛 AttributeError。
"""

import asyncio
import json
import sys
from pathlib import Path

import pytest

_project_root = Path(__file__).resolve().parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from Utils.redisTool import RedisManager as redis_manager_module
from Utils.GrpcUtils.metadata import device_pool as device_pool_module
from Utils.GrpcUtils.metadata.device_env import DeviceEnv, new_device_env
from Utils.GrpcUtils.metadata.device_pool import (
    ACQUIRE_MAX_ATTEMPTS,
    DEVICE_KEY_PREFIX,
    DEVICE_LRU_KEY,
    DevicePool,
)

ORPHAN_BUVID = "XYORPHAN00000000000000000000000000"


class FakeRedis:
    """只实现 ``DevicePool`` 用到的那几条命令（string + zset）。"""

    def __init__(self) -> None:
        self.strings: dict[str, str] = {}
        self.zsets: dict[str, dict[str, float]] = {}
        self.sets: dict[str, set[str]] = {}
        self.zrandmember_calls = 0
        self.expires: dict[str, int] = {}

    async def get(self, key: str):
        return self.strings.get(key)

    async def set(self, key: str, value: str, ex: int | None = None):
        self.strings[key] = value
        return True

    async def delete(self, key: str):
        self.strings.pop(key, None)
        self.sets.pop(key, None)
        return 1

    async def sadd(self, key: str, *members: str) -> int:
        bucket = self.sets.setdefault(key, set())
        before = len(bucket)
        bucket.update(members)
        return len(bucket) - before

    async def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    async def expire(self, key: str, ttl: int) -> bool:
        self.expires[key] = ttl
        return True

    async def zadd(self, key: str, mapping: dict):
        self.zsets.setdefault(key, {}).update(mapping)
        return len(mapping)

    async def zcard(self, key: str) -> int:
        return len(self.zsets.get(key, {}))

    async def zrem(self, key: str, *members: str):
        zset = self.zsets.setdefault(key, {})
        removed = 0
        for member in members:
            if zset.pop(member, None) is not None:
                removed += 1
        return removed

    async def zrandmember(self, key: str, count: int = 1):
        self.zrandmember_calls += 1
        members = list(self.zsets.get(key, {}))
        if not members:
            return []
        return members[:count]

    async def zrange(self, key: str, start: int, end: int, **_kwargs):
        members = sorted(self.zsets.get(key, {}).items(), key=lambda item: item[1])
        names = [name for name, _ in members]
        return names[start : end + 1] if end >= 0 else names[start:]


class _FakeClientCtx:
    def __init__(self, backend: FakeRedis) -> None:
        self._backend = backend

    async def __aenter__(self) -> FakeRedis:
        return self._backend

    async def __aexit__(self, *exc_info) -> None:
        return None


@pytest.fixture
def backend(monkeypatch) -> FakeRedis:
    """把 ``DevicePool`` 的 Redis 客户端换成内存实现。"""
    fake = FakeRedis()

    def _factory(pool=None, sync: bool = False):
        return _FakeClientCtx(fake)

    # 基类方法用的是 ``Utils.redisTool.RedisManager`` 里的工厂；
    # ``note_prefix_risk`` 用的是 device_pool 自己 import 的那份，两个都换掉。
    monkeypatch.setattr(redis_manager_module, "redis_client_factory", _factory)
    monkeypatch.setattr(device_pool_module, "redis_client_factory", _factory)
    return fake


def _make_pool(backend: FakeRedis, max_devices: int = 500) -> DevicePool:
    pool = DevicePool(max_devices=max_devices)
    # 连接池对象本身不连 Redis（懒连接），真正发命令时已被 fixture 换成内存实现
    return pool


async def test_acquire_heals_orphan_member_and_creates_device(backend: FakeRedis) -> None:
    """LRU 有 member、设备 key 不存在 → 剔除孤儿并新建（历史现象：无限 ZRANDMEMBER）。"""
    backend.zsets[DEVICE_LRU_KEY] = {ORPHAN_BUVID: 1.0}
    pool = _make_pool(backend)

    device = await asyncio.wait_for(pool.acquire(), timeout=2)

    assert isinstance(device, DeviceEnv)
    assert device.buvid != ORPHAN_BUVID
    # 孤儿被剔除，新设备入池（key + zset 都在）
    assert ORPHAN_BUVID not in backend.zsets[DEVICE_LRU_KEY]
    assert await pool.size() == 1
    saved = json.loads(backend.strings[f"{DEVICE_KEY_PREFIX}{device.buvid}"])
    assert saved["buvid"] == device.buvid
    # 有界重试：只抽了一次就落到「新建」分支
    assert backend.zrandmember_calls <= ACQUIRE_MAX_ATTEMPTS


async def test_acquire_reuses_new_device_on_next_call(backend: FakeRedis) -> None:
    """孤儿自愈后新建的设备必须能被后续 acquire() 复用。"""
    backend.zsets[DEVICE_LRU_KEY] = {ORPHAN_BUVID: 1.0}
    pool = _make_pool(backend)

    first = await asyncio.wait_for(pool.acquire(), timeout=2)
    second = await asyncio.wait_for(pool.acquire(), timeout=2)

    assert second.buvid == first.buvid
    assert await pool.size() == 1


async def test_acquire_is_bounded_when_all_members_are_orphans(
    backend: FakeRedis,
) -> None:
    """池子全是孤儿时也不能空转：尝试次数上限为 ``ACQUIRE_MAX_ATTEMPTS``。"""
    backend.zsets[DEVICE_LRU_KEY] = {
        f"XYORPHAN{index:04d}": float(index) for index in range(50)
    }
    pool = _make_pool(backend)

    device = await asyncio.wait_for(pool.acquire(), timeout=2)

    # 抽到上限就收手，落到新建分支；新设备照常入池
    assert backend.zrandmember_calls <= ACQUIRE_MAX_ATTEMPTS
    assert device.buvid in backend.zsets[DEVICE_LRU_KEY]


async def test_get_missing_key_drops_lru_member(backend: FakeRedis) -> None:
    backend.zsets[DEVICE_LRU_KEY] = {ORPHAN_BUVID: 1.0}
    pool = _make_pool(backend)

    assert await pool.get(ORPHAN_BUVID) is None
    assert ORPHAN_BUVID not in backend.zsets[DEVICE_LRU_KEY]


async def test_save_none_is_noop(backend: FakeRedis) -> None:
    """池取设备失败降级新建时调用方仍会回写一次，``save(None)`` 必须短路。"""
    pool = _make_pool(backend)

    await pool.save(None)

    assert backend.strings == {}
    assert await pool.size() == 0


async def test_save_rejects_non_device_object(backend: FakeRedis) -> None:
    pool = _make_pool(backend)

    await pool.save(object())  # type: ignore[arg-type]

    assert await pool.size() == 0


async def test_save_roundtrip_keeps_buvid(backend: FakeRedis) -> None:
    pool = _make_pool(backend)
    device = new_device_env(version_name="9.13.0", build=9130500, brand="OnePlus")

    await pool.save(device)
    restored = await pool.get(device.buvid)

    assert restored is not None
    assert restored.buvid == device.buvid
    assert restored.fp_local == device.fp_local


async def test_captcha_unresolvable_needs_two_different_prefixes(
    backend: FakeRedis,
) -> None:
    """captcha 硬拒绝按「不同出口前缀」判定设备是否被咬死，且与 -352 口径隔离。"""
    pool = _make_pool(backend)
    device = new_device_env()
    buvid = device.buvid
    await pool.save(device)

    # 同一前缀重复命中只算一次：设备保留
    assert (
        await pool.note_prefix_risk(
            buvid, "v4:1.1.1.0/24", max_prefixes=2, kind="captcha_unresolvable"
        )
        is False
    )
    assert (
        await pool.note_prefix_risk(
            buvid, "v4:1.1.1.0/24", max_prefixes=2, kind="captcha_unresolvable"
        )
        is False
    )
    assert await pool.size() == 1
    # 不同前缀第 2 个命中 → 判定设备被咬死并剔除
    assert (
        await pool.note_prefix_risk(
            buvid, "v4:2.2.2.0/24", max_prefixes=2, kind="captcha_unresolvable"
        )
        is True
    )
    assert await pool.size() == 0

    # 与 -352 使用独立的 prefix 集合：不会把不同信号混在一起
    other = new_device_env()
    await pool.save(other)
    assert (
        await pool.note_prefix_risk(
            other.buvid, "v4:9.9.9.0/24", max_prefixes=2, kind="352"
        )
        is False
    )
    assert (
        await pool.note_prefix_risk(
            other.buvid, "v4:8.8.8.0/24", max_prefixes=2, kind="captcha_unresolvable"
        )
        is False
    )
    assert await pool.size() == 1
