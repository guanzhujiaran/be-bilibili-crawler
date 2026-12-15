# -*- coding: utf-8 -*-
"""前缀级（网段）健康判定的单测（纯计算 + 内存桩，不连 Redis / MySQL）。

覆盖：
1. 前缀归并口径：IPv4 /24、IPv6 /64（长度可配）、域名按主机、可解析性；
2. 412/352 冷却阶梯 2h → 6h → 24h，且不会无限增长；
3. 前缀级失败计划：风控立即冷却、网络层达到阈值才冷却；
4. 风控冷却期内成功**不解冻**（不能靠「恰好一条成功」绕过惩罚）；
5. 前缀闸门：冷却 / 在途配额 / 本任务排除，三者任一命中即拒；
6. 自建出口的通道 QPS 配额（固定 1 秒窗口，超配额快速失败）。
"""

import time

from CONFIG import CONFIG
from Utils.代理.数据库操作.ProxyHealth import (
    ProxyFailureKind,
    ProxyHealthRecord,
    ProxyHealthState,
    ProxyHealthStore,
    ProxyInFlightMap,
    ProxyPrefixMap,
    ProxyPrefixRecord,
    ProxySelectionState,
    proxy_prefix_of,
)
from Utils.代理.mdoel.ProxyPrefix import (
    parse_proxy_endpoint,
    prefix_of_endpoint,
    proxy_prefix,
)
from Utils.代理.数据库操作.comm import format_proxy

_store = ProxyHealthStore()


# ---------------------------------------------------------------------------
# 代理串格式化（IPv6 默认关闭，显式开关才接受）
# ---------------------------------------------------------------------------


def test_format_proxy_ipv4_unchanged():
    assert format_proxy("1.2.3.4:8080") == {
        "http": "http://1.2.3.4:8080",
        "https": "http://1.2.3.4:8080",
    }
    assert format_proxy("socks5://1.2.3.4:1080") == {
        "sock5": "socks5://1.2.3.4:1080",
        "socks5": "socks5://1.2.3.4:1080",
    }


def test_format_proxy_ipv6_gated_by_switch():
    # 默认 / 显式关闭：与改造前一致，IPv6 直接丢弃
    assert format_proxy("[2001:db8::1]:8080", allow_ipv6=False) is None
    # 打开后输出方括号形式，供 curl_cffi 直接使用
    assert format_proxy("http://[2001:db8::1]:8080", allow_ipv6=True) == {
        "http": "http://[2001:db8::1]:8080",
        "https": "http://[2001:db8::1]:8080",
    }
    # 形状匹配但地址非法：必须拒绝
    assert format_proxy("[2001:::1]:8080", allow_ipv6=True) is None


# ---------------------------------------------------------------------------
# 前缀归并
# ---------------------------------------------------------------------------


def test_ipv4_merges_by_24():
    assert proxy_prefix("http://45.74.31.7:8080") == "v4:45.74.31.0/24"
    assert proxy_prefix("http://45.74.31.99:8080") == "v4:45.74.31.0/24"
    # 不同 /24 必须分开
    assert proxy_prefix("http://45.74.32.7:8080") == "v4:45.74.32.0/24"


def test_ipv6_merges_by_64():
    a = proxy_prefix("socks5://[2001:db8:1:2::7]:1080")
    b = proxy_prefix("http://[2001:db8:1:2::ffff]:8080")
    assert a == "v6:2001:db8:1:2::/64"
    assert a == b
    # 相邻 /64 不能合并
    assert proxy_prefix("http://[2001:db8:1:3::7]:8080") != a


def test_prefix_length_is_configurable():
    assert proxy_prefix("http://45.74.31.7:8080", v4_length=16) == "v4:45.74.0.0/16"
    assert (
        proxy_prefix("http://[2001:db8:1:2::7]:1080", v6_length=48)
        == "v6:2001:db8:1::/48"
    )
    # 非法长度被夹回合法区间，不会抛异常
    assert proxy_prefix("http://45.74.31.7:8080", v4_length=99) == "v4:45.74.31.7/32"


def test_hostname_and_unparsable_are_stable_keys():
    assert proxy_prefix("http://proxy.example.com:80") == "host:proxy.example.com"
    assert proxy_prefix("http://proxy.example.com:8080") == "host:proxy.example.com"
    # 空串不参与前缀维度
    assert proxy_prefix("") == ""
    assert proxy_prefix_of("") == ""


def test_parse_endpoint_handles_auth_and_bad_port():
    endpoint = parse_proxy_endpoint("http://user:pass@1.2.3.4:8080")
    assert endpoint is not None and endpoint.host == "1.2.3.4"
    assert endpoint.port == 8080
    # 端口越界：无法解析，交给兜底口径（不抛异常）
    assert parse_proxy_endpoint("http://1.2.3.4:99999") is None
    assert prefix_of_endpoint(endpoint, 24, 64) == "v4:1.2.3.0/24"


# ---------------------------------------------------------------------------
# 冷却阶梯
# ---------------------------------------------------------------------------


def test_risk_cooldown_ladder_is_2h_6h_24h():
    cfg = CONFIG.proxy_health
    assert _store.prefix_risk_ladder() == (7200, 21600, 86400)
    assert _store.prefix_risk_cooldown(0) == cfg.prefix_risk_cooldown_first
    assert _store.prefix_risk_cooldown(1) == cfg.prefix_risk_cooldown_second
    assert _store.prefix_risk_cooldown(2) == cfg.prefix_risk_cooldown_max
    # 再往后只停在上限，不允许无限增长
    assert _store.prefix_risk_cooldown(99) == cfg.prefix_risk_cooldown_max


def test_risk_plan_escalates_ladder_per_episode():
    now = int(time.time())
    # 升级需要足够的失败绝对量（低样本场景另有用例覆盖）
    enough = CONFIG.proxy_health.prefix_risk_ladder_min_failures
    base = ProxyPrefixRecord(fail_total=enough, update_ts=now)
    plan1 = _store.plan_prefix_failure(base, ProxyFailureKind.RISK_CONTROL, now)
    assert plan1.risk_control is True
    assert plan1.claim_episode is True
    assert plan1.state is ProxyHealthState.QUARANTINE
    assert plan1.cooldown == CONFIG.proxy_health.prefix_risk_cooldown_first
    assert plan1.next_risk_level == 1

    plan2 = _store.plan_prefix_failure(
        ProxyPrefixRecord(risk_level=1, fail_total=enough, update_ts=now),
        ProxyFailureKind.RISK_CONTROL,
        now,
    )
    assert plan2.cooldown == CONFIG.proxy_health.prefix_risk_cooldown_second
    assert plan2.next_risk_level == 2

    plan3 = _store.plan_prefix_failure(
        ProxyPrefixRecord(risk_level=2, fail_total=enough, update_ts=now),
        ProxyFailureKind.RISK_CONTROL,
        now,
    )
    assert plan3.cooldown == CONFIG.proxy_health.prefix_risk_cooldown_max
    # 档位封顶，不会突破阶梯末级
    assert plan3.next_risk_level == 2


def test_risk_ladder_does_not_escalate_on_low_sample_scope():
    """web:live_lottery 仅 4 次失败：只施加第一级冷却，不跳到 24h。"""
    now = int(time.time())
    record = ProxyPrefixRecord(
        fail_total=4,
        update_ts=now,
        consecutive_fail=4,
    )
    plan = _store.plan_prefix_failure(record, ProxyFailureKind.RISK_CONTROL, now)
    assert plan.cooldown == CONFIG.proxy_health.prefix_risk_cooldown_first
    assert plan.next_risk_level == 0


def test_risk_ladder_decays_after_idle_interval():
    """距上次风控命中超过衰减间隔，下一次判定先回落一级。"""
    now = int(time.time())
    seconds = CONFIG.proxy_health.prefix_risk_decay_seconds
    record = ProxyPrefixRecord(
        risk_level=2,
        fail_total=50,
        update_ts=now - seconds - 1,
    )
    plan = _store.plan_prefix_failure(record, ProxyFailureKind.RISK_CONTROL, now)
    assert plan.cooldown == CONFIG.proxy_health.prefix_risk_cooldown_second
    assert plan.next_risk_level == 2  # 2 → 1（时间衰减）→ 2（重新升级）


def test_network_failure_needs_prefix_threshold():
    threshold = max(1, CONFIG.proxy_health.prefix_network_fail_threshold)
    # 阈值内：只累计，不冷却（单个坏代理掉线不该停掉整段）
    for fails in range(0, threshold - 1):
        plan = _store.plan_prefix_failure(
            ProxyPrefixRecord(consecutive_fail=fails), ProxyFailureKind.NETWORK
        )
        assert plan.cooldown == 0
    # 达到阈值：开始冷却（10~30 分钟区间）
    plan = _store.plan_prefix_failure(
        ProxyPrefixRecord(consecutive_fail=threshold - 1), ProxyFailureKind.NETWORK
    )
    assert plan.cooldown >= CONFIG.proxy_health.network_cooldown_min
    assert plan.cooldown <= CONFIG.proxy_health.network_cooldown_max
    assert plan.claim_episode is False


def test_prefix_success_does_not_unfreeze_risk_cooldown():
    """风控冷却期内的成功不解冻：那些请求是冷却生效前发出去的。"""
    now = int(time.time())
    record = ProxyPrefixRecord(
        state=ProxyHealthState.QUARANTINE,
        cooldown_until=now + 3600,
        last_kind=ProxyFailureKind.RISK_CONTROL,
        risk_level=1,
        consecutive_fail=4,
    )
    _store._prefix_success_transition(record, now)
    assert record.is_cooling(now) is True
    assert record.consecutive_fail == 0
    assert record.success_total == 1

    # 非风控冷却（网络层抖动）成功即恢复
    network = ProxyPrefixRecord(
        state=ProxyHealthState.WARM,
        cooldown_until=now + 600,
        last_kind=ProxyFailureKind.NETWORK,
        consecutive_fail=3,
    )
    _store._prefix_success_transition(network, now)
    assert network.is_cooling(now) is False
    assert network.state is ProxyHealthState.HOT


def test_prefix_success_decays_risk_level():
    now = int(time.time())
    record = ProxyPrefixRecord(
        state=ProxyHealthState.HOT, risk_level=2, cooldown_until=0
    )
    _store._prefix_success_transition(record, now)
    assert record.risk_level == 1
    _store._prefix_success_transition(record, now)
    assert record.risk_level == 0
    _store._prefix_success_transition(record, now)
    assert record.risk_level == 0  # 不会降到负数


def test_prefix_success_time_decay_when_long_idle():
    """长时间未被风控命中又恢复可用：成功时按时间再回落一级。"""
    now = int(time.time())
    seconds = CONFIG.proxy_health.prefix_risk_decay_seconds
    record = ProxyPrefixRecord(
        state=ProxyHealthState.HOT,
        risk_level=2,
        cooldown_until=0,
        update_ts=now - seconds - 1,
    )
    _store._prefix_success_transition(record, now)
    assert record.risk_level == 0  # 成功 1 级 + 时间 1 级


# ---------------------------------------------------------------------------
# 前缀闸门
# ---------------------------------------------------------------------------


def _gate(**kwargs) -> ProxySelectionState:
    return ProxySelectionState(**kwargs)


def test_gate_rejects_cooling_prefix():
    now = int(time.time())
    prefix = "v4:45.74.31.0/24"
    gate = _gate(
        prefixes=ProxyPrefixMap(
            records={
                prefix: ProxyPrefixRecord(
                    state=ProxyHealthState.QUARANTINE, cooldown_until=now + 600
                )
            }
        )
    )
    assert gate.prefix_allows(prefix, now) is False
    # 未到期后就放行
    assert gate.prefix_allows(prefix, now + 601) is True


def test_gate_rejects_excluded_prefix_and_full_inflight():
    limit = max(1, CONFIG.proxy_health.prefix_inflight_limit)
    prefix = "v4:45.74.31.0/24"
    assert (
        _gate(excluded_prefixes=frozenset({prefix})).prefix_allows(prefix) is False
    )
    assert (
        _gate(prefix_in_flight=ProxyInFlightMap(counts={prefix: limit})).prefix_allows(
            prefix
        )
        is False
    )
    assert (
        _gate(prefix_in_flight=ProxyInFlightMap(counts={prefix: limit - 1})).prefix_allows(
            prefix
        )
        is True
    )
    # 无前缀（解析失败）不参与判定，不能因此把请求全拒
    assert _gate().prefix_allows("") is True


# ---------------------------------------------------------------------------
# 自建出口的通道 QPS 配额
# ---------------------------------------------------------------------------


class _FakeQpsRedis:
    """只实现 INCR / EXPIRE 的最小 Redis 桩。"""

    def __init__(self) -> None:
        self.counters: dict[str, int] = {}
        self.expires: dict[str, int] = {}

    async def incr(self, key: str) -> int:
        self.counters[key] = self.counters.get(key, 0) + 1
        return self.counters[key]

    async def expire(self, key: str, ttl: int) -> bool:
        self.expires[key] = ttl
        return True


async def test_qps_quota_limits_local_exit(monkeypatch):
    fake = _FakeQpsRedis()
    monkeypatch.setattr(_store, "_get_client", lambda: fake, raising=False)
    # 固定时间窗口：避免用例跨秒导致配额被重置
    monkeypatch.setattr(time, "time", lambda: 1_000_000.0)

    assert await _store.acquire_qps("local-ipv6", per_second=2, max_wait=0) is True
    assert await _store.acquire_qps("local-ipv6", per_second=2, max_wait=0) is True
    # 第三次超出配额：max_wait=0 → 立即快速失败（而不是把请求挂住）
    assert await _store.acquire_qps("local-ipv6", per_second=2, max_wait=0) is False
    # 不同通道互不影响
    assert await _store.acquire_qps("other-channel", per_second=1, max_wait=0) is True


async def test_qps_zero_means_unlimited(monkeypatch):
    fake = _FakeQpsRedis()
    monkeypatch.setattr(_store, "_get_client", lambda: fake, raising=False)
    for _ in range(20):
        assert await _store.acquire_qps("local-ipv6", per_second=0, max_wait=0) is True
    assert fake.counters == {}


# ---------------------------------------------------------------------------
# captcha no_geetest 的短期出口隔离
# ---------------------------------------------------------------------------


async def test_cool_prefix_for_captcha_is_short_and_prefix_only(monkeypatch):
    """no_geetest：只压 (scope, 前缀) 的阶梯冷却，不写地址级、不推进风控阶梯。"""
    store = ProxyHealthStore()
    record = ProxyPrefixRecord(state=ProxyHealthState.HOT, risk_level=2)
    captured: dict = {}

    async def _read(proxy_key, prefix, scopes, previous, want_address=True):
        return ProxyHealthRecord(), {scopes[0]: record}

    async def _save(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(store, "_read_state", _read, raising=False)
    monkeypatch.setattr(store, "_save_state", _save, raising=False)
    monkeypatch.setattr(
        store, "_note_prefix_cooldown", lambda *args, **kwargs: None, raising=False
    )

    starts = int(time.time())
    ladder = [1800, 3600, 7200]
    isolation = await store.cool_prefix_for_captcha(
        "http://45.74.31.7:8080", scope="grpc.DynDetail", cooldown_ladder=ladder
    )

    assert isolation.hits == 1
    assert isolation.cooldown == 1800
    assert isolation.until >= starts + 1800
    assert isolation.scope == "grpc.DynDetail"
    assert record.state is ProxyHealthState.QUARANTINE
    assert record.last_kind is ProxyFailureKind.RISK_CONTROL
    # 阶梯不动：no_geetest 不是 412/352，不能因为隔离一次就把 2h 变成 6h
    assert record.risk_level == 2
    assert record.unresolvable_hits == 1
    assert captured["write_address"] is False
    assert list(captured["prefix_records"]) == ["grpc.DynDetail"]
    assert captured["prefix_records"]["grpc.DynDetail"].cooldown_until == isolation.until

    # 第二次命中同一前缀：阶梯升级到 60 分钟
    second = await store.cool_prefix_for_captcha(
        "http://45.74.31.7:8080", scope="grpc.DynDetail", cooldown_ladder=ladder
    )
    assert second.hits == 2
    assert second.cooldown == 3600

    # 超出末级按上限
    third = await store.cool_prefix_for_captcha(
        "http://45.74.31.7:8080", scope="grpc.DynDetail", cooldown_ladder=ladder
    )
    fourth = await store.cool_prefix_for_captcha(
        "http://45.74.31.7:8080", scope="grpc.DynDetail", cooldown_ladder=ladder
    )
    assert third.cooldown == 7200
    assert fourth.hits == 4
    assert fourth.cooldown == 7200


async def test_cool_prefix_for_captcha_ignores_empty_or_no_ladder():
    store = ProxyHealthStore()
    assert (
        await store.cool_prefix_for_captcha(
            "", scope="grpc.DynDetail", cooldown_ladder=[1800]
        )
    ).until == 0
    assert (
        await store.cool_prefix_for_captcha(
            "http://45.74.31.7:8080", scope="grpc.DynDetail", cooldown_ladder=[]
        )
    ).until == 0


# ---------------------------------------------------------------------------
# 墙钟预算：ContextVar 倒计时 + request_wrapper 发起前拦截
# ---------------------------------------------------------------------------


def test_request_budget_contextvar_counts_down():
    from Utils.代理.mdoel.request_context import (
        bind_request_budget,
        remaining_request_seconds,
        reset_request_budget,
    )

    token = bind_request_budget(None)
    try:
        assert remaining_request_seconds() is None
    finally:
        reset_request_budget(token)

    token = bind_request_budget(10.0)
    try:
        remaining = remaining_request_seconds()
        assert remaining is not None
        assert 9.0 < remaining <= 10.0
    finally:
        reset_request_budget(token)


async def test_request_wrapper_prechecks_wallclock_before_next_attempt():
    """单次请求自身耗时越过墙钟预算后，不得再发起下一次尝试。"""
    import asyncio
    from unittest.mock import patch

    import pytest

    from Service.GrpcModule.Models.CustomRequestErrorModel import (
        ProxyRetryBudgetExhausted,
        RequestProxyNetworkError,
    )
    from Service.GrpcModule.Grpc.Bapi.BapiUtils import request_wrapper
    from Utils.代理.mdoel.ProxyTier import ProxyTier
    from Utils.代理.mdoel.RequestConf import RequestConf, RequestRetryPolicy

    policy = RequestRetryPolicy(
        tier=ProxyTier.SLOW,
        backoff_base=0.01,
        backoff_max=0.01,
        backoff_jitter=0.0,
        max_total_seconds=100.0,
        max_total_attempts=5,
        max_elapsed_seconds=0.05,
    )
    conf = RequestConf(retry_policy=policy)
    calls = 0

    @request_wrapper
    async def _fn(request_conf=None):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.08)
        raise RequestProxyNetworkError("boom", -1)

    # 屏蔽「失败后」的预算判定，确保拦住第二次尝试的只能是「发起前」校验
    with (
        patch.object(policy, "is_exhausted", return_value=False),
        pytest.raises(ProxyRetryBudgetExhausted),
    ):
        await _fn(request_conf=conf)
    assert calls == 1
