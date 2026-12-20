# -*- coding: utf-8 -*-
"""自建出口的健康记账口径单测（不连 Redis / MySQL）。

覆盖：
1. 自建出口成功 → 只写前缀级，**绝不**进入 hot / warm / suspect 地址级分档集合
   （2026-12-07 GET_OTHERS_LOT_DYN 池级失败的根因：自建出口被当作池成员记账，
   取样抽到它在 MySQL 点查不到，整次取代理被判成「没有可用代理」）；
2. 自建出口命中风控 → 前缀级冷却照记，地址级分档集合仍不写；
3. 池代理成功 → 地址级 + 前缀级都写（回归，确认没有误伤正常代理）；
4. ``ProxyEvent`` 层：自建出口传 ``prefix_only``，且不写 MySQL 分数；
5. ``handle_proxy_dead``（返回体不可用）自建出口传 ``address_level=False`` 时只写前缀级，
   池代理仍按地址级 ``force_dead`` 摘除；并校验 ``ProxyEvent`` 内所有
   ``handle_proxy_*`` 都声明了 ``address_level``（14d2048 漏加导致 TypeError 的回归）。
"""

import inspect

import pytest

from CONFIG import CONFIG
from Utils.代理.数据库操作 import ProxyEvent
from Utils.代理.数据库操作.ProxyHealth import (
    ProxyFailureKind,
    ProxyHealthStore,
    proxy_health_store,
)
from Utils.代理.数据库操作.SqlAlcheyObj.ProxyModel import ProxyTab

_LOCAL = "http://host.docker.internal:3128"
_POOL = "http://1.2.3.4:8080"

#: 地址级分档集合 / 明细 / 前缀级明细的 Redis key 前缀（与 ProxyHealth 内部一致）
_STATE_SET_PREFIX = "proxy_health:v1:state:"
_DETAIL_PREFIX = "proxy_health:v1:detail:"
_PREFIX_DETAIL_PREFIX = "proxy_health:v1:prefix_detail:"
_PREFIX_COOLING_PREFIX = "proxy_health:v1:prefix_cooling"


class _FakePipeline:
    """只记录命令的最小 pipeline 桩（读命令返回空，写命令记账）。"""

    def __init__(self) -> None:
        self.commands: list[tuple] = []

    def hgetall(self, key: str) -> None:
        self.commands.append(("hgetall", key))

    def hset(self, key: str, mapping=None) -> None:
        self.commands.append(("hset", key))

    def expire(self, key: str, ttl: int) -> None:
        self.commands.append(("expire", key))

    def sadd(self, key: str, member: str) -> None:
        self.commands.append(("sadd", key, member))

    def srem(self, key: str, member: str) -> None:
        self.commands.append(("srem", key, member))

    def zadd(self, key: str, mapping) -> None:
        self.commands.append(("zadd", key))

    def zrem(self, key: str, member: str) -> None:
        self.commands.append(("zrem", key))

    def delete(self, key: str) -> None:
        self.commands.append(("delete", key))

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False

    async def execute(self):
        return [None] * len(self.commands)


class _FakeRedis:
    """只实现 pipeline（及前缀冷却互斥用的 SET）的 Redis 桩。"""

    def __init__(self) -> None:
        self.commands: list[tuple] = []

    def pipeline(self, transaction: bool = False) -> _FakePipeline:
        pipe = _FakePipeline()
        # 执行后命令统一收集到 client 上，便于断言
        original_execute = pipe.execute

        async def _execute():
            self.commands.extend(pipe.commands)
            return await original_execute()

        pipe.execute = _execute
        return pipe

    async def set(self, key, value, nx=False, ex=None):
        self.commands.append(("set", key))
        return True


@pytest.fixture(autouse=True)
def _legacy_write_through(monkeypatch):
    """本文件断言 Redis 命令的即时可见性，关闭合批以保持原有写穿语义。"""
    monkeypatch.setattr(CONFIG.proxy_health, "health_write_batch_enabled", False)


def _store_with_fake_redis(monkeypatch) -> tuple[ProxyHealthStore, _FakeRedis]:
    store = ProxyHealthStore()
    fake = _FakeRedis()
    monkeypatch.setattr(store, "_get_client", lambda: fake, raising=False)
    return store, fake


def _proxy_tab(key: str, proxy_id: int) -> ProxyTab:
    return ProxyTab(
        proxy_id=proxy_id,
        proxy={"http": key, "https": key},
        status=0,
        update_ts=0,
        score=0,
        add_ts=0,
        success_times=0,
        zhihu_status=0,
        computed_proxy_str=key,
    )


def _address_state_writes(fake: _FakeRedis) -> list[tuple]:
    return [
        command
        for command in fake.commands
        if command[0] == "sadd" and command[1].startswith(_STATE_SET_PREFIX)
    ]


# ---------------------------------------------------------------------------
# ProxyHealth：地址级 vs 前缀级
# ---------------------------------------------------------------------------


async def test_self_built_exit_success_never_enters_address_state_sets(monkeypatch):
    """自建出口成功：前缀级照记，地址级明细 / 分档集合一条都不写。"""
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL)
    store, fake = _store_with_fake_redis(monkeypatch)

    await store.record_success(_LOCAL, scope="web:dynamic")

    assert _address_state_writes(fake) == [], "自建出口被写进了 hot / warm / suspect"
    assert not any(
        command[0] == "hset" and command[1].startswith(_DETAIL_PREFIX)
        for command in fake.commands
    ), "自建出口不该有地址级明细"
    assert any(
        command[0] == "hset" and command[1].startswith(_PREFIX_DETAIL_PREFIX)
        for command in fake.commands
    ), "前缀级健康（/64、/24）必须照常记账"


async def test_self_built_exit_risk_failure_only_cools_prefix(monkeypatch):
    """自建出口 412：只在 (scope, 前缀) 上长冷却，不写地址级分档集合。"""
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL)
    store, fake = _store_with_fake_redis(monkeypatch)

    await store.record_failure(
        _LOCAL, ProxyFailureKind.RISK_CONTROL, scope="web:dynamic"
    )

    assert _address_state_writes(fake) == []
    assert any(
        command[0] == "zadd" and command[1].startswith(_PREFIX_COOLING_PREFIX)
        for command in fake.commands
    ), "自建出口的风控冷却必须落在前缀维度上"


async def test_prefix_only_success_skips_address_read(monkeypatch):
    """``prefix_only=True`` 连地址级明细都不读（少一次 HGETALL 往返）。"""
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL)
    store, fake = _store_with_fake_redis(monkeypatch)

    await store.record_success(_LOCAL, scope="web:dynamic", prefix_only=True)

    assert not any(
        command[0] == "hgetall" and command[1].startswith(_DETAIL_PREFIX)
        for command in fake.commands
    )
    assert _address_state_writes(fake) == []


async def test_pool_proxy_success_still_writes_address_state(monkeypatch):
    """池代理成功仍写地址级 hot 集合（确认没有误伤正常记账）。"""
    store, fake = _store_with_fake_redis(monkeypatch)

    await store.record_success(_POOL, scope="web:dynamic")

    assert (
        "sadd",
        f"{_STATE_SET_PREFIX}hot",
        _POOL,
    ) in fake.commands


# ---------------------------------------------------------------------------
# ProxyEvent：调用口径
# ---------------------------------------------------------------------------


async def test_handle_proxy_succ_local_exit_records_prefix_only(monkeypatch):
    """``ProxyEvent`` 层：自建出口走 prefix_only，且不写 MySQL 分数。"""
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL)
    captured: list[tuple[str, str | None, bool]] = []

    async def _record_success(key, previous=None, *, scope=None, prefix_only=False):
        captured.append((key, scope, prefix_only))

    async def _no_db_write(*args, **kwargs):
        raise AssertionError("自建出口不该写 MySQL 分数（proxy_tab 没有这行）")

    monkeypatch.setattr(
        proxy_health_store, "record_success", _record_success, raising=False
    )
    monkeypatch.setattr(
        ProxyEvent.SQLHelper, "update_to_proxy_list", _no_db_write, raising=False
    )

    await ProxyEvent.handle_proxy_succ(
        _proxy_tab(_LOCAL, proxy_id=1), scope="web:dynamic"
    )

    assert captured == [(_LOCAL, "web:dynamic", True)]


async def test_handle_proxy_request_fail_local_exit_records_prefix_only(monkeypatch):
    """``ProxyEvent`` 层：自建出口网络失败只记前缀级，不写 MySQL 失败计数。"""
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL)
    captured: list[tuple[str, ProxyFailureKind, str | None, bool]] = []

    async def _record_failure(
        key, kind=ProxyFailureKind.NETWORK, previous=None, *, scope=None,
        force_dead=False, prefix_only=False,
    ):
        captured.append((key, kind, scope, prefix_only))

    async def _no_db_write(*args, **kwargs):
        raise AssertionError("自建出口不该写 MySQL 失败计数")

    monkeypatch.setattr(
        proxy_health_store, "record_failure", _record_failure, raising=False
    )
    monkeypatch.setattr(
        ProxyEvent.SQLHelper, "update_to_proxy_list", _no_db_write, raising=False
    )

    await ProxyEvent.handle_proxy_request_fail(
        _proxy_tab(_LOCAL, proxy_id=1), scope="web:dynamic"
    )

    assert captured == [(_LOCAL, ProxyFailureKind.NETWORK, "web:dynamic", True)]


async def test_handle_proxy_succ_pool_proxy_keeps_address_level(monkeypatch):
    """池代理仍按地址级记账（proxy_id 非 0 且不是自建出口）。"""
    captured: list[tuple[str, str | None, bool]] = []
    db_writes: list[tuple] = []

    async def _record_success(key, previous=None, *, scope=None, prefix_only=False):
        captured.append((key, scope, prefix_only))

    async def _update(proxy_tab, change_score_num=10, kind=None):
        db_writes.append((proxy_tab.computed_proxy_str, change_score_num))
        return True

    monkeypatch.setattr(
        proxy_health_store, "record_success", _record_success, raising=False
    )
    monkeypatch.setattr(
        ProxyEvent.SQLHelper, "update_to_proxy_list", _update, raising=False
    )

    await ProxyEvent.handle_proxy_succ(_proxy_tab(_POOL, proxy_id=2), scope="web:topic")

    assert captured == [(_POOL, "web:topic", False)]
    assert db_writes == [(_POOL, 10)]


# ---------------------------------------------------------------------------
# ProxyEvent.handle_proxy_dead：address_level 关键字参数（14d2048 回归）
# ---------------------------------------------------------------------------


async def test_handle_proxy_dead_local_exit_records_prefix_only(monkeypatch):
    """自建出口 dead：只记前缀级（``prefix_only=True``、``force_dead=False``），不写 MySQL。"""
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL)
    captured: list[tuple[str, ProxyFailureKind, str | None, bool, bool]] = []

    async def _record_failure(
        key, kind=ProxyFailureKind.NETWORK, previous=None, *, scope=None,
        force_dead=False, prefix_only=False,
    ):
        captured.append((key, kind, scope, force_dead, prefix_only))

    async def _no_db_write(*args, **kwargs):
        raise AssertionError("自建出口不该写 MySQL status / 分数（proxy_tab 没有这行）")

    monkeypatch.setattr(
        proxy_health_store, "record_failure", _record_failure, raising=False
    )
    monkeypatch.setattr(
        ProxyEvent.SQLHelper, "update_to_proxy_list", _no_db_write, raising=False
    )

    await ProxyEvent.handle_proxy_dead(
        _proxy_tab(_LOCAL, proxy_id=1),
        scope="web:dynamic",
        reason="empty_body",
        address_level=False,
    )

    assert captured == [(_LOCAL, ProxyFailureKind.RESPONSE, "web:dynamic", False, True)]


async def test_handle_proxy_dead_local_exit_never_enters_address_state_sets(monkeypatch):
    """走真实 ``ProxyHealthStore``：dead 分支绝不写地址级明细 / 分档集合。"""
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL)
    fake = _FakeRedis()
    monkeypatch.setattr(proxy_health_store, "_get_client", lambda: fake, raising=False)

    async def _no_db_write(*args, **kwargs):
        raise AssertionError("自建出口不该写 MySQL status / 分数")

    monkeypatch.setattr(
        ProxyEvent.SQLHelper, "update_to_proxy_list", _no_db_write, raising=False
    )

    await ProxyEvent.handle_proxy_dead(
        _proxy_tab(_LOCAL, proxy_id=1),
        scope="web:dynamic",
        reason="empty_body",
        address_level=False,
    )

    assert _address_state_writes(fake) == [], "自建出口被写进了 hot / warm / suspect"
    assert not any(
        command[0] == "hset" and command[1].startswith(_DETAIL_PREFIX)
        for command in fake.commands
    ), "自建出口不该有地址级明细"
    assert any(
        command[0] == "hset" and command[1].startswith(_PREFIX_DETAIL_PREFIX)
        for command in fake.commands
    ), "前缀级失败计数必须照常记账"


async def test_handle_proxy_dead_pool_proxy_keeps_address_level(monkeypatch):
    """池代理 dead：地址级 ``force_dead`` 摘除 + MySQL status=-1。"""
    captured: list[tuple[str, str | None, bool, bool]] = []
    db_writes: list[tuple[str, int, ProxyFailureKind]] = []

    async def _record_failure(
        key, kind=ProxyFailureKind.NETWORK, previous=None, *, scope=None,
        force_dead=False, prefix_only=False,
    ):
        captured.append((key, scope, force_dead, prefix_only))

    async def _update(proxy_tab, change_score_num=-10, kind=None):
        db_writes.append((proxy_tab.computed_proxy_str, change_score_num, kind))
        return True

    monkeypatch.setattr(
        proxy_health_store, "record_failure", _record_failure, raising=False
    )
    monkeypatch.setattr(
        ProxyEvent.SQLHelper, "update_to_proxy_list", _update, raising=False
    )

    proxy_tab = _proxy_tab(_POOL, proxy_id=2)
    await ProxyEvent.handle_proxy_dead(
        proxy_tab, scope="web:dynamic", reason="empty_body"
    )

    assert captured == [(_POOL, "web:dynamic", True, False)]
    assert db_writes == [(_POOL, -10, ProxyFailureKind.RESPONSE)]
    assert proxy_tab.status == ProxyEvent.NETWORK_FAIL_STATUS


def test_all_proxy_event_handlers_accept_address_level():
    """``ProxyEvent`` 内所有 ``handle_proxy_*`` 都必须声明关键字参数 ``address_level``。

    14d2048 把 ``address_level`` 传给了 ``handle_proxy_dead``，但函数只加了调用、
    没加签名，运行时 ``TypeError: unexpected keyword argument``。
    """
    handlers = {
        name: obj
        for name, obj in vars(ProxyEvent).items()
        if name.startswith("handle_proxy_") and inspect.iscoroutinefunction(obj)
    }
    assert handlers, "没有找到任何 handle_proxy_* 处理器，测试失效"

    for name, handler in handlers.items():
        parameter = inspect.signature(handler).parameters.get("address_level")
        assert parameter is not None, f"{name} 缺少 address_level 关键字参数"
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY, (
            f"{name} 的 address_level 必须是 keyword-only"
        )
        assert parameter.default is True, f"{name} 的 address_level 默认值必须是 True"
