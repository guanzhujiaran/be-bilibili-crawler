# -*- coding: utf-8 -*-
"""gRPC 通道 -352 处置的单测（内存桩，不连 Redis / MySQL）。

覆盖 2026-11-16 补 dyn_detail 时暴露的四条问题：

1. ``proxy_flag`` 被重复赋值：352 之后 30 分钟内专线被排除、请求全落到免费池；
2. gRPC 通道不区分代理协议：socks4 / 明文代理拿去发 HTTP/2 + TLS 必然失败；
3. 352 只换 IP 不换设备（``times_352 >= 3`` 才重建，阈值硬编码）；
4. 352 把代理在 MySQL 里永久置为不可用，几轮就能把池子打空。
"""

import time

import pytest

from CONFIG import CONFIG
from Service.GrpcModule.Grpc import grpc_api
from Service.GrpcModule.Grpc.grpc_api import BiliGrpc
from Service.GrpcModule.Models.CustomRequestErrorModel import Request352Error
from Service.GrpcModule.Models.GrpcApiBaseModel import MetaDataWrapper
from Utils.代理.数据库操作 import ProxyEvent
from Utils.代理.数据库操作.ProxyHealth import (
    CaptchaUnresolvableIsolation,
    ProxyFailureKind,
    proxy_prefix_of,
)
from Utils.代理.数据库操作.SqlAlcheyObj.ProxyModel import ProxyTab
from Utils.代理.mdoel.request_context import (
    ProxyAttemptState,
    bind_attempt_state,
    note_failed_proxy,
    reset_attempt_state,
)

#: 测试用的专线地址（不对应真实端口：单测不会真的发请求）
_LOCAL_EXIT = "http://127.0.0.1:3128"


def _make_grpc() -> BiliGrpc:
    """绕过 ``__init__``（它会拉版本号 / 读 UA 文件）的最小实例。"""
    grpc = BiliGrpc.__new__(BiliGrpc)
    grpc.debug_mode = False
    grpc.latest_352_ts = 0
    grpc.grpc_api_any_log = grpc_api.BiliGrpcApi_logger
    grpc.my_proxy_addr = _LOCAL_EXIT
    grpc.metadata_list = []
    grpc.queue_num = 0
    grpc._pool_grpc_fail_streak = 0
    grpc._pool_grpc_fail_ts = 0
    return grpc


def _pool_proxy(proxy: dict, proxy_id: int = 2) -> ProxyTab:
    return ProxyTab(
        **{
            "proxy_id": proxy_id,
            "proxy": proxy,
            "status": 0,
            "update_ts": 0,
            "score": 0,
            "add_ts": 0,
            "success_times": 0,
            "zhihu_status": 0,
            "computed_proxy_str": list(proxy.values())[0],
        }
    )


class _FakeHealthStore:
    """只实现本次改动用到的几个方法。"""

    def __init__(self, *, cooling: bool = False) -> None:
        self.cooling = cooling
        self.failures: list[tuple[str, object]] = []
        self.prefix_only_flags: list[bool] = []
        self.captcha_cools: list[tuple[str, str | None, list[int]]] = []

    async def is_prefix_cooling(self, prefix: str, scope: str | None = None) -> bool:
        return self.cooling

    async def prefix_cooldown_until(
        self, prefix: str, scope: str | None = None
    ) -> int:
        return int(time.time()) + 3600 if self.cooling else 0

    async def cool_prefix_for_captcha(
        self,
        proxy_key: str,
        *,
        scope: str | None = None,
        cooldown_ladder: list[int],
    ) -> CaptchaUnresolvableIsolation:
        self.captcha_cools.append((proxy_key, scope, list(cooldown_ladder)))
        seconds = cooldown_ladder[0]
        return CaptchaUnresolvableIsolation(
            prefix=proxy_prefix_of(proxy_key),
            scope=str(scope or "*"),
            hits=1,
            cooldown=seconds,
            until=int(time.time()) + seconds,
        )

    async def record_failure(
        self,
        key: str,
        kind: object,
        *,
        scope: str | None = None,
        force_dead: bool = False,
        prefix_only: bool = False,
    ) -> None:
        self.failures.append((key, kind))
        self.prefix_only_flags.append(prefix_only)


@pytest.fixture
def local_exit(monkeypatch):
    """把专线地址指到一个固定值（``CONFIG.custom_proxy`` 是它的 property）。"""
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL_EXIT)
    monkeypatch.setattr(
        grpc_api, "proxy_health_store", _FakeHealthStore(cooling=False)
    )
    return _LOCAL_EXIT


# ---------------------------------------------------------------------------
# 1. 352 之后 30 分钟内专线优先
# ---------------------------------------------------------------------------


async def test_after_352_local_exit_is_preferred(local_exit):
    grpc = _make_grpc()
    grpc.latest_352_ts = int(time.time()) - 60
    assert (
        await grpc._decide_use_proxy(
            force_proxy=False,
            validate_token="",
            ipv6_proxy_weights=1,
            real_proxy_weights=1000,
        )
        is False
    )


async def test_after_352_falls_back_to_pool_when_local_prefix_cooling(
    monkeypatch, local_exit
):
    monkeypatch.setattr(
        grpc_api, "proxy_health_store", _FakeHealthStore(cooling=True)
    )
    grpc = _make_grpc()
    grpc.latest_352_ts = int(time.time()) - 60
    assert (
        await grpc._decide_use_proxy(
            force_proxy=False,
            validate_token="",
            ipv6_proxy_weights=1,
            real_proxy_weights=1000,
        )
        is True
    )


async def test_after_352_falls_back_to_pool_when_local_failed_in_task(local_exit):
    grpc = _make_grpc()
    grpc.latest_352_ts = int(time.time()) - 60
    grpc._local_exit_failed_at = time.monotonic()
    assert (
        await grpc._decide_use_proxy(
            force_proxy=False,
            validate_token="",
            ipv6_proxy_weights=1,
            real_proxy_weights=1000,
        )
        is True
    )
    # 冷却到期后自动恢复使用专线（不需要等新轮次）
    grpc._local_exit_failed_at -= (
        CONFIG.grpc_device.local_exit_fail_cooldown_seconds + 1
    )
    assert (
        await grpc._decide_use_proxy(
            force_proxy=False,
            validate_token="",
            ipv6_proxy_weights=1,
            real_proxy_weights=1000,
        )
        is False
    )


async def test_pool_connect_failures_switch_to_local_exit(local_exit):
    """免费池对 HTTP/2 整片不可用时要快速回专线，而不是每条请求白等超时。"""
    grpc = _make_grpc()
    threshold = max(1, CONFIG.grpc_device.pool_fail_streak_to_local)

    async def _decide() -> bool:
        return await grpc._decide_use_proxy(
            force_proxy=False,
            validate_token="",
            ipv6_proxy_weights=1,
            real_proxy_weights=1000,
        )

    for _ in range(threshold):
        grpc._note_pool_grpc_fail()
    assert await _decide() is False
    # 池代理成功一次即回到原口径（这里只看计数被清零）
    grpc._note_pool_grpc_ok()
    assert grpc._pool_grpc_fail_streak == 0
    # 窗口过期同样回到原口径，不会永久钉在专线
    for _ in range(threshold):
        grpc._note_pool_grpc_fail()
    grpc._pool_grpc_fail_ts -= BiliGrpc._POOL_FAIL_DECAY_WINDOW + 1
    assert grpc._pool_grpc_pinned() is False
    assert grpc._pool_grpc_fail_streak == 0


async def test_force_flags_keep_priority(local_exit):
    grpc = _make_grpc()
    grpc.latest_352_ts = int(time.time()) - 60
    assert (
        await grpc._decide_use_proxy(
            force_proxy=True,
            validate_token="",
            ipv6_proxy_weights=1,
            real_proxy_weights=1000,
        )
        is True
    )
    grpc.debug_mode = True
    assert (
        await grpc._decide_use_proxy(
            force_proxy=False,
            validate_token="",
            ipv6_proxy_weights=1,
            real_proxy_weights=1000,
        )
        is False
    )


# ---------------------------------------------------------------------------
# 2. gRPC 只接受 http / https 代理
# ---------------------------------------------------------------------------


async def test_get_random_channel_skips_socks_proxy(monkeypatch, local_exit):
    socks = _pool_proxy(
        {"sock4": "socks4://103.221.228.50:5678", "socks4": "socks4://103.221.228.50:5678"}
    )
    http_proxy = _pool_proxy({"http": "http://1.2.3.4:8080", "https": "http://1.2.3.4:8080"})
    pool = [socks, http_proxy]
    calls: list[int] = []

    async def _fake_get_available_proxy(*args, **kwargs):
        calls.append(1)
        return pool.pop(0), False

    monkeypatch.setattr(grpc_api, "get_available_proxy", _fake_get_available_proxy)

    proxy_tab, channel = await _make_grpc()._get_random_channel()
    assert proxy_tab is http_proxy
    assert channel is None
    assert len(calls) == 2


async def test_get_random_channel_falls_back_to_local_exit(monkeypatch, local_exit):
    def _socks(i: int) -> ProxyTab:
        return _pool_proxy(
            {
                "sock5": f"socks5://10.0.0.{i}:1080",
                "socks5": f"socks5://10.0.0.{i}:1080",
            },
            proxy_id=10 + i,
        )

    rows = [_socks(1), _socks(2)]

    async def _fake_get_available_proxy(*args, **kwargs):
        return (rows.pop(0) if rows else None), False

    monkeypatch.setattr(grpc_api, "get_available_proxy", _fake_get_available_proxy)

    proxy_tab, _ = await _make_grpc()._get_random_channel()
    assert proxy_tab.proxy == CONFIG.custom_proxy
    assert proxy_tab.computed_proxy_str == _LOCAL_EXIT


# ---------------------------------------------------------------------------
# 2b. captcha 换出口：池代理要跳过「刚失败 / 前缀被隔离」的出口
# ---------------------------------------------------------------------------


async def test_pick_pool_proxy_skips_failed_key_and_cooling_prefix(
    monkeypatch, local_exit
):
    """取池代理必须真的换：本任务失败 key 与隔离前缀都要跳过。"""
    failed = _pool_proxy(
        {"http": "http://61.52.131.172:8443", "https": "http://61.52.131.172:8443"},
        proxy_id=3,
    )
    cooling_same_prefix = _pool_proxy(
        {"http": "http://61.52.131.200:8443", "https": "http://61.52.131.200:8443"},
        proxy_id=4,
    )
    healthy = _pool_proxy(
        {"http": "http://8.8.4.4:8080", "https": "http://8.8.4.4:8080"}, proxy_id=5
    )
    rows = [failed, cooling_same_prefix, healthy]

    async def _fake_get_available_proxy(*args, **kwargs):
        return (rows.pop(0) if rows else None), False

    cooling_prefix = proxy_prefix_of("http://61.52.131.200:8443")

    class _Store:
        async def is_prefix_cooling(self, prefix: str, scope: str | None = None) -> bool:
            return prefix == cooling_prefix

    monkeypatch.setattr(grpc_api, "get_available_proxy", _fake_get_available_proxy)
    monkeypatch.setattr(grpc_api, "proxy_health_store", _Store())

    token = bind_attempt_state(ProxyAttemptState())
    try:
        note_failed_proxy("http://61.52.131.172:8443")
        picked = await _make_grpc()._pick_pool_proxy_for_grpc("grpc.DynDetail")
    finally:
        reset_attempt_state(token)

    assert picked is healthy


async def test_pick_pool_proxy_switches_to_warm_when_hot_prefix_cooling(
    monkeypatch, local_exit
):
    """唯一 hot 代理的前缀在 grpc 风控域冷却时必须真的换候选（落到 warm）。

    状态优先序是 hot → warm → suspect，而分档取样把 hot 排在首位：不把已丢弃的
    候选并进 ``exclude``，池子每次都会把同一条 hot 取回来，5 次尝试全是它，
    warm 永远轮不到 → 误判「无可用出口」（2026-12-10 GET_DYN 批量 no_exit）。
    """
    hot_key = "http://175.215.148.39:65003"
    warm_key = "http://8.8.4.4:8080"
    hot = _pool_proxy({"http": hot_key, "https": hot_key}, proxy_id=11)
    warm = _pool_proxy({"http": warm_key, "https": warm_key}, proxy_id=12)
    cooling_prefix = proxy_prefix_of(hot_key)
    excludes: list[set[str]] = []

    class _Store:
        async def is_prefix_cooling(self, prefix: str, scope: str | None = None) -> bool:
            return prefix == cooling_prefix

    async def _fake_get_available_proxy(*args, exclude=None, **kwargs):
        # 模拟真实池子：hot 在分档集合里永远排第一，只有被 exclude 掉才轮到 warm
        excluded = set(exclude or ())
        excludes.append(excluded)
        return (warm if hot_key in excluded else hot), False

    monkeypatch.setattr(grpc_api, "get_available_proxy", _fake_get_available_proxy)
    monkeypatch.setattr(grpc_api, "proxy_health_store", _Store())

    picked = await _make_grpc()._pick_pool_proxy_for_grpc("grpc:dynamic")

    assert picked is warm
    assert len(excludes) == 2, "被隔离的 hot 不能原地重取，必须带着排除项再取一次"
    assert hot_key in excludes[1]


async def test_get_random_channel_refuses_excluded_local_exit(monkeypatch, local_exit):
    """池空 + 专线失败冷却中：不能回退同一个坏出口（返回 None 由调用方快速失败）；到期恢复。"""

    async def _no_pool(*args, **kwargs):
        return None, False

    monkeypatch.setattr(grpc_api, "get_available_proxy", _no_pool)
    grpc = _make_grpc()

    grpc._local_exit_failed_at = time.monotonic()
    proxy_tab, channel = await grpc._get_random_channel()
    assert proxy_tab is None
    assert channel is None

    grpc._local_exit_failed_at -= (
        CONFIG.grpc_device.local_exit_fail_cooldown_seconds + 1
    )
    proxy_tab, _ = await grpc._get_random_channel()
    assert proxy_tab is not None
    assert proxy_tab.proxy == CONFIG.custom_proxy


async def test_note_captcha_no_geetest_cools_prefix_in_scope(monkeypatch, local_exit):
    """no_geetest 只隔离出口前缀（阶梯冷却 + 指定 grpc 风控域），不碰设备 / 地址级。"""
    store = _FakeHealthStore()
    monkeypatch.setattr(grpc_api, "proxy_health_store", store)
    grpc = _make_grpc()
    exit_key = "http://61.52.131.172:8443"

    until = await grpc._note_captcha_no_geetest(exit_key, "grpc.DynDetail")

    assert until > int(time.time())
    assert store.captcha_cools == [
        (
            exit_key,
            "grpc.DynDetail",
            list(CONFIG.grpc_device.captcha_unresolvable_cooldown_ladder),
        )
    ]


# ---------------------------------------------------------------------------
# 3. times_352 阈值走配置（默认 1 就重建）
# ---------------------------------------------------------------------------


def test_times_352_threshold_is_configurable(monkeypatch):
    md = MetaDataWrapper(
        md=(),
        buvid="buvid-test",
        expire_ts=int(time.time()) + 3600,
        version_name="8.0.0",
        session_id="session",
        guestid=1,
    )
    md.times_352 = 1
    monkeypatch.setattr(CONFIG.grpc_device, "max_352_times", 1)
    assert md.is_need_delete is True
    monkeypatch.setattr(CONFIG.grpc_device, "max_352_times", 2)
    assert md.is_need_delete is False


async def test_recreate_metadata_drops_device(monkeypatch, local_exit):
    grpc = _make_grpc()
    md = MetaDataWrapper(
        md=(),
        buvid="buvid-test",
        expire_ts=int(time.time()) + 3600,
        version_name="8.0.0",
        session_id="session",
        guestid=1,
        device=object(),
    )
    grpc.metadata_list = [md]
    grpc.queue_num = 1
    new_md = MetaDataWrapper(
        md=(),
        buvid="buvid-new",
        expire_ts=int(time.time()) + 3600,
        version_name="8.0.0",
        session_id="session",
        guestid=1,
    )
    dropped: list[object] = []

    class _FakePool:
        async def drop(self, device):
            dropped.append(device)

    monkeypatch.setattr(grpc_api, "get_pool", lambda: _FakePool())

    async def _fake_productor(proxy):
        return new_md

    monkeypatch.setattr(grpc, "metadata_productor", _fake_productor)

    assert await grpc._recreate_metadata(md) is new_md
    assert md not in grpc.metadata_list
    assert grpc.queue_num == 0
    assert dropped == [md.device]


def test_request_352_error_marks_token_acquisition():
    assert Request352Error("captcha down").token_acquired is False
    assert Request352Error("still 352", -352, token_acquired=True).token_acquired is True


# ---------------------------------------------------------------------------
# 4. 352 不再把代理在 MySQL 里置为不可用
# ---------------------------------------------------------------------------


async def test_handle_proxy_352_keeps_db_status_by_default(monkeypatch):
    proxy = _pool_proxy({"http": "http://1.2.3.4:8080", "https": "http://1.2.3.4:8080"})
    health = _FakeHealthStore()
    monkeypatch.setattr(ProxyEvent, "proxy_health_store", health)
    updates: list[tuple[int, int]] = []

    async def _fake_update(proxy_tab, change_score_num=10, kind=None):
        updates.append((proxy_tab.proxy_id, change_score_num, kind))
        return True

    monkeypatch.setattr(ProxyEvent.SQLHelper, "update_to_proxy_list", _fake_update)

    await ProxyEvent.handle_proxy_352(proxy_tab=proxy, mark_db_invalid=False)
    assert proxy.status == 0
    assert updates == []
    assert proxy.proxy["http"] in health.failures[0][0]
    # 池代理仍走地址级 + 前缀级记账
    assert health.prefix_only_flags == [False]

    await ProxyEvent.handle_proxy_352(proxy_tab=proxy, mark_db_invalid=True)
    assert proxy.status == -352
    assert updates == [(proxy.proxy_id, 10, ProxyFailureKind.RISK_CONTROL)]
