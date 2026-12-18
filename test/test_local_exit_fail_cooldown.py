# -*- coding: utf-8 -*-
"""专线网络层失败冷却（可配置重试）单测（内存桩，不连 Redis / MySQL / 网络）。

覆盖 2026-12-18 GET_DYN 专线故障：

1. 专线连接错误后进入 ``local_exit_fail_cooldown_seconds`` 冷却，
   ``_local_exit_blocked_reason`` 返回带「剩余 Ns」的原因，而不是整任务永久排除；
2. 失败时刻早于冷却窗口 → 自动恢复允许专线（无需新轮次 / 重启）；
3. 冷却时长 0 = 关闭冷却，立即重试；
4. 风控前缀冷却优先级高于网络失败冷却；
5. 池代理「本任务内已失败」排除语义不变；
6. HTTP 通道专线闸门使用同一套冷却语义（按通道记录失败时刻）。
"""

import time

import curl_cffi
import httpx
import pytest

from CONFIG import CONFIG, GrpcDeviceConfig
from Service.GrpcModule.Grpc import grpc_api
from Service.GrpcModule.Grpc.grpc_api import BiliGrpc
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    GrpcRequestBudgetExhausted,
    RequestProxyNetworkError,
)
from Service.GrpcModule.Models.GrpcApiBaseModel import MetaDataWrapper
from Utils.代理.数据库操作.SqlAlcheyObj.ProxyModel import ProxyTab
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.RequestConf import RequestConf
from Utils.代理.mdoel.request_context import (
    ProxyAttemptState,
    bind_attempt_state,
    note_failed_proxy,
    reset_attempt_state,
)
from Utils.代理.redisProxyRequest import RedisRequestProxy as proxy_mod
from Utils.代理.redisProxyRequest.RedisRequestProxy import RequestWithProxy
from Utils.通用.LogAggregator import LogDecision

_LOCAL_EXIT = "http://127.0.0.1:3128"


class _FakeMsg:
    dynamic_id = "343543865"

    def SerializeToString(self) -> bytes:
        return b"\x00"

    def __str__(self) -> str:
        return f"FakeMsg(dynamic_id={self.dynamic_id})"


def _fake_md() -> MetaDataWrapper:
    return MetaDataWrapper(
        md=(
            ("x-bili-ticket", "ticket-1"),
            ("grpc-encoding", "identity"),
            ("x-bili-gaia-vtoken", ""),
            ("user-agent", "Dalvik/2.1.0 (Linux; U; Android 13)"),
        ),
        buvid="buvid-test",
        expire_ts=int(time.time()) + 3600,
        version_name="8.0.0",
        session_id="session",
        guestid=1,
        device=None,
    )


def _make_grpc(*, debug_mode: bool = True) -> BiliGrpc:
    grpc = BiliGrpc.__new__(BiliGrpc)
    grpc.debug_mode = debug_mode
    grpc.latest_352_ts = 0
    grpc.grpc_api_any_log = grpc_api.BiliGrpcApi_logger
    grpc.my_proxy_addr = _LOCAL_EXIT
    grpc.metadata_list = []
    grpc.queue_num = 0
    grpc._pool_grpc_fail_streak = 0
    grpc._pool_grpc_fail_ts = 0
    grpc._local_exit_failed_at = 0.0
    grpc.timeout = 30
    grpc.channel = None
    grpc.proxy = None
    return grpc


@pytest.fixture
def local_exit(monkeypatch):
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL_EXIT)
    monkeypatch.setattr(CONFIG.grpc_device, "local_exit_fail_cooldown_seconds", 120)

    class _Store:
        async def is_prefix_cooling(self, prefix: str, scope: str | None = None) -> bool:
            return False

    monkeypatch.setattr(grpc_api, "proxy_health_store", _Store())
    return _LOCAL_EXIT


@pytest.fixture
def fast_sleep(monkeypatch):
    async def _no_sleep(_delay=0, *args, **kwargs):
        return None

    monkeypatch.setattr(grpc_api.asyncio, "sleep", _no_sleep)


def test_cooldown_config_default_and_zero_allowed():
    field = GrpcDeviceConfig.model_fields["local_exit_fail_cooldown_seconds"]
    assert field.default == 120
    assert GrpcDeviceConfig(local_exit_fail_cooldown_seconds=0).local_exit_fail_cooldown_seconds == 0


async def test_grpc_connect_error_starts_cooldown(
    monkeypatch, fast_sleep, local_exit
):
    grpc = _make_grpc()
    monkeypatch.setattr(CONFIG.grpc_device, "request_max_attempts", 1)
    monkeypatch.setattr(CONFIG.grpc_device, "request_budget_seconds", 120.0)

    async def _noop(*args, **kwargs):
        return None

    monkeypatch.setattr(grpc_api, "handle_proxy_request_fail", _noop)
    monkeypatch.setattr(grpc_api, "handle_proxy_unknown_err", _noop)

    async def _fake_request(**kwargs):
        raise httpx.ConnectError("boom")

    async def _fake_productor(proxy):
        return _fake_md()

    monkeypatch.setattr(grpc_api.my_async_httpx, "request", _fake_request)
    monkeypatch.setattr(grpc, "metadata_productor", _fake_productor)

    with pytest.raises(GrpcRequestBudgetExhausted):
        await grpc.handle_grpc_request(
            "https://grpc.biliapi.net/bilibili.app.dynamic.v2.Dynamic/DynDetail",
            _FakeMsg(),
            object(),
            func_name="DynDetail",
        )

    assert grpc._local_exit_failed_at > 0
    reason = await grpc._local_exit_blocked_reason("grpc.DynDetail")
    assert "冷却中" in reason
    assert "剩余" in reason


async def test_grpc_cooldown_expires_and_allows_local_exit(local_exit):
    grpc = _make_grpc()
    grpc._local_exit_failed_at = time.monotonic()
    assert await grpc._local_exit_blocked_reason("grpc.DynDetail") != ""

    grpc._local_exit_failed_at = time.monotonic() - (
        CONFIG.grpc_device.local_exit_fail_cooldown_seconds + 1
    )
    assert await grpc._local_exit_blocked_reason("grpc.DynDetail") == ""


async def test_grpc_zero_cooldown_retries_immediately(
    monkeypatch, local_exit
):
    monkeypatch.setattr(CONFIG.grpc_device, "local_exit_fail_cooldown_seconds", 0)
    grpc = _make_grpc()
    grpc._local_exit_failed_at = time.monotonic()
    assert await grpc._local_exit_blocked_reason("grpc.DynDetail") == ""


async def test_risk_prefix_cooling_has_priority(monkeypatch, local_exit):
    class _CoolingStore:
        async def is_prefix_cooling(self, prefix: str, scope: str | None = None) -> bool:
            return True

    monkeypatch.setattr(grpc_api, "proxy_health_store", _CoolingStore())
    grpc = _make_grpc()
    grpc._local_exit_failed_at = time.monotonic()
    reason = await grpc._local_exit_blocked_reason("grpc.DynDetail")
    assert "风控冷却" in reason
    assert "失败冷却中" not in reason


async def test_cooldown_log_aggregation_key_is_stable(monkeypatch, local_exit):
    keys: list[tuple[str, ...]] = []

    def _fake_aggregated(*parts: str) -> LogDecision:
        keys.append(parts)
        return LogDecision(allowed=True)

    monkeypatch.setattr(grpc_api, "_aggregated", _fake_aggregated)
    grpc = _make_grpc(debug_mode=False)
    grpc.latest_352_ts = int(time.time())

    for offset in (0.0, 1.0):
        grpc._local_exit_failed_at = time.monotonic() - 10 - offset
        assert (
            await grpc._decide_use_proxy(
                force_proxy=False,
                validate_token="",
                ipv6_proxy_weights=1,
                real_proxy_weights=1000,
                scope="grpc.DynDetail",
            )
            is True
        )
    local_keys = [parts for parts in keys if parts[:1] == ("grpc_local_exit",)]
    assert len(local_keys) == 2
    assert local_keys[0] == local_keys[1]


async def test_pool_proxy_task_exclusion_unchanged(monkeypatch, local_exit):
    failed = ProxyTab(
        **{
            "proxy_id": 3,
            "proxy": {
                "http": "http://61.52.131.172:8443",
                "https": "http://61.52.131.172:8443",
            },
            "status": 0,
            "update_ts": 0,
            "score": 0,
            "add_ts": 0,
            "success_times": 0,
            "zhihu_status": 0,
            "computed_proxy_str": "http://61.52.131.172:8443",
        }
    )
    healthy = ProxyTab(
        **{
            "proxy_id": 4,
            "proxy": {"http": "http://8.8.4.4:8080", "https": "http://8.8.4.4:8080"},
            "status": 0,
            "update_ts": 0,
            "score": 0,
            "add_ts": 0,
            "success_times": 0,
            "zhihu_status": 0,
            "computed_proxy_str": "http://8.8.4.4:8080",
        }
    )
    rows = [failed, healthy]

    async def _fake_get_available_proxy(*args, **kwargs):
        return (rows.pop(0) if rows else None), False

    monkeypatch.setattr(grpc_api, "get_available_proxy", _fake_get_available_proxy)
    token = bind_attempt_state(ProxyAttemptState())
    try:
        note_failed_proxy("http://61.52.131.172:8443")
        picked = await _make_grpc()._pick_pool_proxy_for_grpc("grpc.DynDetail")
    finally:
        reset_attempt_state(token)
    assert picked is healthy


class _FakeHealthStore:
    async def prefix_cooldown_until(
        self, prefix: str, scope: str | None = None
    ) -> int:
        return 0

    async def acquire_qps(
        self, channel: str, per_second: float, max_wait: float = 1.0
    ) -> bool:
        return True


async def test_http_local_exit_uses_same_cooldown(monkeypatch, local_exit):
    rwp = RequestWithProxy()
    monkeypatch.setattr(proxy_mod, "proxy_health_store", _FakeHealthStore())

    async def _noop(*args, **kwargs):
        return None

    monkeypatch.setattr(proxy_mod, "handle_proxy_request_fail", _noop)
    monkeypatch.setattr(
        proxy_mod,
        "my_async_httpx",
        type(
            "_FailingHttpx",
            (),
            {
                "request": staticmethod(
                    lambda **kwargs: _raise(
                        curl_cffi.requests.exceptions.ConnectionError("blackhole")
                    )
                )
            },
        )(),
    )
    local_proxy = rwp._local_ipv6_proxy()
    with pytest.raises(RequestProxyNetworkError):
        await rwp._dispatch_request(
            proxy=local_proxy,
            proxy_key=_LOCAL_EXIT,
            request_conf=RequestConf(is_use_custom_proxy=True),
            is_local=True,
            method="GET",
            url="https://www.bilibili.com",
        )

    gate = await rwp._acquire_local_exit(ProxyTier.FAST, RequestConf())
    assert gate.proxy is None
    assert "冷却中" in gate.reason
    assert "剩余" in gate.reason

    channel = rwp._local_exit_quota(RequestConf())[0]
    rwp._local_exit_failed_at[channel] -= (
        CONFIG.grpc_device.local_exit_fail_cooldown_seconds + 1
    )
    gate = await rwp._acquire_local_exit(ProxyTier.FAST, RequestConf())
    assert gate.proxy is not None


async def _raise(exc: BaseException):
    raise exc
