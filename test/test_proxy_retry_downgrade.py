# -*- coding: utf-8 -*-
"""fast→slow 降档与「池空异常类型」回归（不连 MySQL / Redis）。

覆盖两个线上问题：

1. fast 预算（2 轮 × 3 次 / 累计 10s）耗尽后直接抛 ``ProxyRetryBudgetExhausted``，
   slow 车道的大预算完全没被用上；
2. ``pool_only`` 分支构造「池内无候选」异常时漏传 ``local_tried``，抛的是
   ``TypeError``，导致池级失败无法被 ``is_pool_level_error`` 识别。
"""

import time

import pytest

from CONFIG import CONFIG, ProxyRetryTierConfig
from Service.BaseCrawler.resilience import is_pool_level_error
from Service.GrpcModule.Grpc.Bapi.BapiUtils import request_wrapper
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    ProxyRetryBudgetExhausted,
    RequestProxyDeadError,
    RequestProxyNetworkError,
    RequestProxyUnavailableError,
)
from Utils.代理.数据库操作.ProxyHealth import ProxyHealthCounts, proxy_health_store
from Utils.代理.mdoel import request_context
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.RequestConf import RequestConf, RequestRetryPolicy
from Utils.代理.redisProxyRequest.RedisRequestProxy import RequestWithProxy


def _fast_conf() -> RequestConf:
    return RequestConf(
        tier=ProxyTier.FAST,
        retry_policy=RequestRetryPolicy(
            tier=ProxyTier.FAST,
            max_rounds=2,
            attempts_per_round=3,
            backoff_base=0.0,
            backoff_max=0.0,
            backoff_jitter=0.0,
            log_interval=0,
        ),
    )


async def test_fast_budget_exhausted_downgrades_to_slow(monkeypatch) -> None:
    """fast 6 次后切 slow；slow 也耗尽才抛 -5，且文案标明 fast→slow。"""
    seen_tiers: list[ProxyTier] = []

    async def _always_fail(request_conf: RequestConf):
        seen_tiers.append(request_conf.tier)
        raise RequestProxyNetworkError("blackhole", -1, proxy_key="http://127.0.0.1:1")

    wrapped = request_wrapper(_always_fail)

    async def _no_sleep(_delay: float) -> None:
        return None

    # 把 slow 预算缩小到 2 次：降档必须换成 CONFIG 的 slow 策略，
    # 否则测试会真的按 180s / 60s 退避跑很久。
    monkeypatch.setattr(
        CONFIG.proxy_retry,
        "slow",
        ProxyRetryTierConfig(
            max_rounds=2,
            attempts_per_round=1,
            backoff_base=0.0,
            backoff_max=0.0,
            backoff_jitter=0.0,
            max_total_seconds=60.0,
            log_interval=0,
        ),
    )
    conf = _fast_conf()
    token = request_context.bind_retry_yield(_no_sleep)
    try:
        with pytest.raises(ProxyRetryBudgetExhausted) as exc_info:
            await wrapped(conf)
    finally:
        request_context.reset_retry_yield(token)

    # fast 2 轮 × 3 次 = 6 次；降档后 slow 再走 2 次仍未成功才抛
    assert seen_tiers == [ProxyTier.FAST] * 6 + [ProxyTier.SLOW] * 2
    # 本次调用的 RequestConf 必须同步改成 slow（resolve_tier 里它优先级最高）
    assert conf.tier is ProxyTier.SLOW
    assert "fast→slow" in str(exc_info.value)
    assert exc_info.value.code == -5


async def test_pool_only_empty_pool_raises_unavailable(monkeypatch) -> None:
    """pool_only 且池内无候选：抛 RequestProxyUnavailableError，而不是 TypeError。"""
    rwp = RequestWithProxy()

    async def _empty_pool(_tier: ProxyTier, _allow_cold_probe: bool = False):
        return None

    async def _counts(*_args, **_kwargs) -> ProxyHealthCounts:
        # 池子整体有货、只是本次没有候选 → reason 归为 pool_empty（而非 both）
        return ProxyHealthCounts(prefix_hot=10)

    monkeypatch.setattr(rwp, "_pool_proxy", _empty_pool)
    # 让「自建出口」判定直接走未配置分支，不触碰 Redis
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", "")
    monkeypatch.setattr(proxy_health_store, "get_counts", _counts)

    with pytest.raises(RequestProxyUnavailableError) as exc_info:
        await rwp._select_proxy_impl(
            RequestConf(pool_only=True, tier=ProxyTier.FAST), ProxyTier.FAST
        )

    err = exc_info.value
    assert is_pool_level_error(err) is True
    assert err.reason == RequestProxyUnavailableError.REASON_POOL_EMPTY
    assert "pool_only" in str(err)
    assert err.retry_after_ts == 0


# ---------------------------------------------------------------------------
# 死代理（非 JSON / 空 body）与 fail-fast（2026-12-02）
# ---------------------------------------------------------------------------


async def test_dead_proxy_switches_without_consuming_retry_budget() -> None:
    """代理返回非 JSON：立即换代理，**不**消耗 slow 档次数 / 等待预算。"""
    calls: list[int] = []

    @request_wrapper
    async def _fetch() -> dict:
        calls.append(1)
        if len(calls) <= 3:
            raise RequestProxyDeadError(
                "代理返回非 JSON", proxy_key="http://10.0.0.1:80", body_brief="<html>"
            )
        return {"code": 0}

    assert await _fetch() == {"code": 0}
    # 3 次死代理各换一条 + 1 次成功；若计入 slow 预算会走满 180s / 8~9 次
    assert len(calls) == 4


async def test_dead_proxy_switches_capped_as_pool_level_failure(monkeypatch) -> None:
    """连续换满上限仍不可用：按池级失败收敛（触发熔断计数），不是无限换代理。"""
    monkeypatch.setattr(CONFIG.proxy_retry, "dead_switch_max_attempts", 2)
    calls: list[int] = []

    @request_wrapper
    async def _fetch() -> dict:
        calls.append(1)
        raise RequestProxyDeadError(
            "代理返回空 body", proxy_key="http://10.0.0.2:80", body_brief="<empty>"
        )

    with pytest.raises(ProxyRetryBudgetExhausted) as exc_info:
        await _fetch()

    assert len(calls) == 3  # 首次 + 2 次换代理
    assert "不可用响应体" in str(exc_info.value)


async def test_unavailable_with_retry_after_fails_fast() -> None:
    """已知恢复时间（专线冷却到期）时立即失败，不再用重试预算空等 180s。"""
    retry_after = int(time.time()) + 600
    calls: list[int] = []

    @request_wrapper
    async def _fetch() -> dict:
        calls.append(1)
        raise RequestProxyUnavailableError(
            "专线风控冷却中",
            tier=ProxyTier.SLOW.value,
            reason=RequestProxyUnavailableError.REASON_LOCAL_EXIT,
            retry_after_ts=retry_after,
        )

    with pytest.raises(ProxyRetryBudgetExhausted) as exc_info:
        await _fetch()

    assert len(calls) == 1, "fail-fast 不允许重试"
    assert exc_info.value.retry_after_ts == retry_after
    assert "fail-fast" in str(exc_info.value)


async def test_request_wrapper_reports_pool_failure_to_bound_sink() -> None:
    """请求层上报：即使爬虫吞掉异常，熔断器也能收到池级失败（2026-12-02 事故根因）。"""
    failures: list[str] = []

    class _Sink:
        async def record_failure(self, reason: str, *, pool_level: bool = False) -> None:
            assert pool_level is True
            failures.append(reason)

        async def record_success(self) -> None:
            return None

    async def _always_fail(request_conf: RequestConf):
        raise RequestProxyNetworkError("blackhole", -1, proxy_key="http://127.0.0.1:1")

    async def _no_sleep(_delay: float) -> None:
        return None

    wrapped = request_wrapper(_always_fail)
    sink_token = request_context.bind_pool_event_sink(_Sink())
    yield_token = request_context.bind_retry_yield(_no_sleep)
    try:
        with pytest.raises(ProxyRetryBudgetExhausted):
            await wrapped(_fast_conf())
    finally:
        request_context.reset_retry_yield(yield_token)
        request_context.reset_pool_event_sink(sink_token)

    assert any("重试预算耗尽" in reason for reason in failures), failures
