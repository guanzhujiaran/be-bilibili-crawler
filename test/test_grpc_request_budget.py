# -*- coding: utf-8 -*-
"""gRPC 请求「快速失败 + 配额不泄漏」的单测（内存桩，不连 Redis / MySQL / 网络）。

覆盖 2026-12-03 生产事故的三条回归：

1. 极验一直返回 ``code=100000``（验证码获取失败）：``handle_grpc_request`` 必须在
   连续 N 次「-352 且未取得 token」后**抛错返回**，而不是无限「重建设备 → 重试」；
2. 建 metadata 失败时 ``queue_num`` 必须归还（否则池子会被泄漏的配额占满，
   请求永久挂在 ``while 1 + sleep(1)`` 上）；
3. 反复取 metadata（池满后靠缓存复用）不会把 ``queue_num`` 越堆越高，
   也不会出现「永久 sleep」。
"""

import asyncio
import gzip
import threading
import time

import httpx
import pytest

from CONFIG import CONFIG
from Service.GrpcModule.Grpc import grpc_api
from Service.GrpcModule.Grpc.grpc_api import BiliGrpc
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    CaptchaServiceUnavailableError,
    CaptchaUnresolvableError,
    GrpcRequestBudgetExhausted,
    MetadataUnavailableError,
)
from Service.GrpcModule.Models.GrpcApiBaseModel import MetaDataBasicInfo, MetaDataWrapper

_LOCAL_EXIT = "http://127.0.0.1:3128"


class _FakeMsg:
    """最小的 protobuf 请求桩：只需要 identity / 可序列化。"""

    dynamic_id = "343543865"

    def SerializeToString(self) -> bytes:
        return b"\x00"

    def __str__(self) -> str:
        return f"FakeMsg(dynamic_id={self.dynamic_id})"


class _FakeTicketResp:
    created_at = int(time.time())
    ttl = 3600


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
    """绕过 ``__init__``（它会拉版本号 / 读 UA 文件）的最小实例。"""
    grpc = BiliGrpc.__new__(BiliGrpc)
    grpc.debug_mode = debug_mode
    grpc.latest_352_ts = 0
    grpc.grpc_api_any_log = grpc_api.BiliGrpcApi_logger
    grpc.my_proxy_addr = _LOCAL_EXIT
    grpc.metadata_list = []
    grpc.queue_num = 0
    grpc._pool_grpc_fail_streak = 0
    grpc._pool_grpc_fail_ts = 0
    grpc.timeout = 30
    grpc.channel = None
    grpc.proxy = None
    # 建链时随机取样的素材（真实实例在 __init__ 里从文件 / 配置加载）
    grpc.brand_list = ["Xiaomi"]
    grpc.Dalvik_list = ["Dalvik/2.1.0 (Linux; U; Android 13)"]
    grpc.version_name_build_list = [
        grpc_api.LatestVersionBuild(**{"build": 8000200, "version": "8.0.0"})
    ]
    grpc.channel_list = ["master"]
    return grpc


@pytest.fixture(autouse=True)
def _dalvik_always_usable(monkeypatch):
    """``_build_metadata`` 会用 ``is_useable_Dalvik`` 过滤 DALVIK UA（依赖真实文件）。"""
    monkeypatch.setattr(grpc_api, "is_useable_Dalvik", lambda _ua: True)


@pytest.fixture
def fast_sleep(monkeypatch):
    """把 ``asyncio.sleep`` 变成「只让出一次事件循环」，单测不必真等 3s / 30s。"""
    real_sleep = asyncio.sleep

    async def _no_sleep(_delay=0, *args, **kwargs):
        await real_sleep(0)

    monkeypatch.setattr(grpc_api.asyncio, "sleep", _no_sleep)
    return _no_sleep


@pytest.fixture
def local_exit(monkeypatch):
    monkeypatch.setattr(CONFIG, "my_ipv6_addr", _LOCAL_EXIT)
    return _LOCAL_EXIT


def _patch_no_side_effect(monkeypatch, grpc: BiliGrpc) -> None:
    """把代理记账 / 极验 / 设备池等外部副作用全部替换成内存桩。"""

    async def _noop(*args, **kwargs):
        return None

    monkeypatch.setattr(grpc_api, "handle_proxy_352", _noop)
    monkeypatch.setattr(grpc_api, "handle_proxy_succ", _noop)
    monkeypatch.setattr(grpc_api, "handle_proxy_request_fail", _noop)
    monkeypatch.setattr(grpc_api, "handle_proxy_unknown_err", _noop)
    monkeypatch.setattr(grpc_api, "resource_abtest_abserver", _noop)


# ---------------------------------------------------------------------------
# 1. 极验一直失败（code=100000）→ N 次后抛错，不再无限重试
# ---------------------------------------------------------------------------


async def test_captcha_outage_fails_fast(monkeypatch, fast_sleep, local_exit):
    grpc = _make_grpc()
    _patch_no_side_effect(monkeypatch, grpc)
    monkeypatch.setattr(CONFIG.grpc_device, "captcha_fail_streak_limit", 2)
    monkeypatch.setattr(CONFIG.grpc_device, "request_max_attempts", 5)
    monkeypatch.setattr(CONFIG.grpc_device, "request_budget_seconds", 120.0)
    # 本用例只验证「快速失败」这一段：显式关掉「换出口再试」，
    # 换出口的行为由 test_geetest_register_snapshot.py 单独覆盖。
    monkeypatch.setattr(CONFIG.grpc_device, "captcha_failover_max_attempts", 0)

    calls: list[int] = []

    async def _fake_request(**kwargs):
        calls.append(1)
        return httpx.Response(
            status_code=200,
            headers={
                "bili-status-code": "-352",
                "x-bili-gaia-vvoucher": "vvoucher",
                # 真实 -352 响应带 grpc trailer；缺失会先被「响应异常」分支拦下
                "Grpc-status": "0",
            },
            # raise_for_status 需要 request 实例
            request=httpx.Request("POST", kwargs.get("url", "https://x")),
        )

    async def _captcha_unavailable(**kwargs):
        # 极验链路失败：code=100000「验证码获取失败」，拿不到 token
        return ""

    async def _fake_productor(proxy):
        return _fake_md()

    monkeypatch.setattr(grpc_api.my_async_httpx, "request", _fake_request)
    monkeypatch.setattr(
        grpc_api.geetest_v3_breaker,
        "a_validate_form_voucher_ua",
        _captcha_unavailable,
    )
    monkeypatch.setattr(grpc, "metadata_productor", _fake_productor)

    started = time.monotonic()
    with pytest.raises(CaptchaServiceUnavailableError) as exc_info:
        await grpc.handle_grpc_request(
            "https://grpc.biliapi.net/bilibili.app.dynamic.v2.Dynamic/DynDetail",
            _FakeMsg(),
            object(),
            func_name="DynDetail",
        )
    elapsed = time.monotonic() - started

    # 只打了 2 次（= captcha_fail_streak_limit），没有走满 5 次尝试预算
    assert len(calls) == 2
    assert exc_info.value.token_acquired is False
    assert exc_info.value.streak == 2
    assert elapsed < 10  # 有 sleep 桩，真实耗时应该很小
    # 失败态不新增 metadata 配额
    assert grpc.queue_num == 0


async def test_captcha_unresolvable_stops_retry_immediately(
    monkeypatch, fast_sleep, local_exit
):
    """no_geetest 硬拒绝：当前请求直接快速失败，不做 captcha failover / 重试。"""
    grpc = _make_grpc()
    _patch_no_side_effect(monkeypatch, grpc)
    monkeypatch.setattr(CONFIG.grpc_device, "captcha_fail_streak_limit", 2)
    monkeypatch.setattr(CONFIG.grpc_device, "request_max_attempts", 5)
    monkeypatch.setattr(CONFIG.grpc_device, "captcha_failover_max_attempts", 1)

    calls: list[int] = []

    async def _fake_request(**kwargs):
        calls.append(1)
        return httpx.Response(
            status_code=200,
            headers={
                "bili-status-code": "-352",
                "x-bili-gaia-vvoucher": "vvoucher",
                "Grpc-status": "0",
            },
            request=httpx.Request("POST", kwargs.get("url", "https://x")),
        )

    async def _hard_reject(**kwargs):
        raise CaptchaUnresolvableError(
            "code=0 but no geetest", exit_key=_LOCAL_EXIT, buvid="buvid-test"
        )

    async def _fake_productor(proxy):
        return _fake_md()

    monkeypatch.setattr(grpc_api.my_async_httpx, "request", _fake_request)
    monkeypatch.setattr(
        grpc_api.geetest_v3_breaker, "a_validate_form_voucher_ua", _hard_reject
    )
    monkeypatch.setattr(grpc, "metadata_productor", _fake_productor)

    with pytest.raises(CaptchaUnresolvableError):
        await grpc.handle_grpc_request(
            "https://grpc.biliapi.net/bilibili.app.dynamic.v2.Dynamic/DynDetail",
            _FakeMsg(),
            object(),
            func_name="DynDetail",
        )

    # 只发了一次业务请求：没有第 2 次 register，也没有换出口重试
    assert len(calls) == 1
    assert grpc.queue_num == 0


async def test_captcha_failover_switches_exit_before_failing(
    monkeypatch, fast_sleep, local_exit
):
    """极验连续失败：先**换出口**再试（不换设备），换完仍失败才快速失败。

    2026-12-06 事故里 register 固定 100000，专线出口被标记后原实现在第 2 次就抛错，
    出口一次都没换过 —— 于是只要专线被标记，GET_DYN 就永久零产出。
    """
    grpc = _make_grpc(debug_mode=False)
    _patch_no_side_effect(monkeypatch, grpc)
    monkeypatch.setattr(CONFIG.grpc_device, "captcha_fail_streak_limit", 2)
    monkeypatch.setattr(CONFIG.grpc_device, "request_max_attempts", 5)
    monkeypatch.setattr(CONFIG.grpc_device, "captcha_failover_max_attempts", 1)
    monkeypatch.setattr(CONFIG.grpc_device, "prefer_local_352_window_seconds", 0.0)

    calls: list[int] = []
    seen_force_exit: list[bool | None] = []

    async def _fake_request(**kwargs):
        calls.append(1)
        return httpx.Response(
            status_code=200,
            headers={
                "bili-status-code": "-352",
                "x-bili-gaia-vvoucher": f"vvoucher-{len(calls)}",
                "Grpc-status": "0",
            },
            request=httpx.Request("POST", kwargs.get("url", "https://x")),
        )

    async def _captcha_unavailable(**kwargs):
        return ""

    async def _fake_productor(proxy):
        return _fake_md()

    async def _fake_channel(*args, **kwargs):
        return grpc._local_exit_proxy_tab(), None

    async def _spy_decide(self, **kwargs):
        seen_force_exit.append(kwargs.get("force_exit"))
        if kwargs.get("force_exit") is not None:
            return kwargs["force_exit"]
        return True  # 第一侧固定走池，便于观察 failover 是否切到专线

    monkeypatch.setattr(grpc_api.my_async_httpx, "request", _fake_request)
    monkeypatch.setattr(
        grpc_api.geetest_v3_breaker, "a_validate_form_voucher_ua", _captcha_unavailable
    )
    monkeypatch.setattr(grpc, "metadata_productor", _fake_productor)
    monkeypatch.setattr(grpc, "_get_random_channel", _fake_channel)
    monkeypatch.setattr(BiliGrpc, "_decide_use_proxy", _spy_decide)

    with pytest.raises(CaptchaServiceUnavailableError) as exc_info:
        await grpc.handle_grpc_request(
            "https://grpc.biliapi.net/bilibili.app.dynamic.v2.Dynamic/DynDetail",
            _FakeMsg(),
            object(),
            func_name="DynDetail",
        )

    # 2 次失败 → 换出口 → 再 2 次失败 → 抛错
    assert len(calls) == 4
    # attempt1/2 按规则选出口；attempt3 被显式切到**池**（排除刚失败的 key，
    # 不再只是 pool↔专线互切）；attempt4 回归规则
    assert seen_force_exit == [None, None, True, None]
    assert exc_info.value.token_acquired is False


async def test_request_budget_limits_attempts(monkeypatch, fast_sleep, local_exit):
    """连接层一直失败时按「最大尝试次数」快速失败，而不是 while 1。"""
    grpc = _make_grpc()
    _patch_no_side_effect(monkeypatch, grpc)
    monkeypatch.setattr(CONFIG.grpc_device, "request_max_attempts", 3)
    monkeypatch.setattr(CONFIG.grpc_device, "request_budget_seconds", 120.0)

    calls: list[int] = []

    async def _fake_request(**kwargs):
        calls.append(1)
        raise httpx.ConnectError("boom")

    async def _fake_productor(proxy):
        return _fake_md()

    monkeypatch.setattr(grpc_api.my_async_httpx, "request", _fake_request)
    monkeypatch.setattr(grpc, "metadata_productor", _fake_productor)

    with pytest.raises(GrpcRequestBudgetExhausted) as exc_info:
        await grpc.handle_grpc_request(
            "https://grpc.biliapi.net/bilibili.app.dynamic.v2.Dynamic/DynDetail",
            _FakeMsg(),
            object(),
            func_name="DynDetail",
        )

    assert len(calls) == 3
    assert exc_info.value.reason == "max_attempts"
    assert exc_info.value.attempts == 3


# ---------------------------------------------------------------------------
# 2. 建 metadata 失败不泄漏配额
# ---------------------------------------------------------------------------


class _FakePool:
    async def acquire(self, **kwargs):
        raise RuntimeError("设备池不可用")

    async def save(self, device):
        return None

    async def drop(self, device):
        return None

    async def note_prefix_risk(self, *args, **kwargs):
        return False


async def test_build_failure_releases_quota(monkeypatch, fast_sleep):
    grpc = _make_grpc()
    grpc.metadata_pool_size = 2
    monkeypatch.setattr(grpc_api, "get_pool", lambda: _FakePool())
    monkeypatch.setattr(CONFIG.grpc_device, "metadata_build_max_attempts", 2)
    monkeypatch.setattr(CONFIG.grpc_device, "metadata_build_timeout_seconds", 5.0)

    async def _make_metadata_fail(*args, **kwargs):
        raise RuntimeError("ticket 服务超时")

    monkeypatch.setattr(grpc_api, "make_metadata", _make_metadata_fail)

    with pytest.raises(MetadataUnavailableError):
        await grpc.metadata_productor({"proxy": {}})

    # 配额必须归还：否则每失败一次就永久占一个槽位
    assert grpc.queue_num == 0
    assert grpc.metadata_list == []


async def test_missing_ticket_does_not_hang_forever(monkeypatch, fast_sleep):
    """bili-ticket 一直拿不到：按建链尝试次数收敛为异常，而不是 sleep(30) 无限循环。"""
    grpc = _make_grpc()
    grpc.metadata_pool_size = 1
    monkeypatch.setattr(grpc_api, "get_pool", lambda: _FakePool())
    monkeypatch.setattr(CONFIG.grpc_device, "metadata_build_max_attempts", 2)
    monkeypatch.setattr(CONFIG.grpc_device, "metadata_build_timeout_seconds", 5.0)

    attempts: list[int] = []

    async def _make_metadata_no_ticket(*args, **kwargs):
        attempts.append(1)
        md = (("grpc-encoding", "identity"),)  # 没有 x-bili-ticket
        return md, _FakeTicketResp(), MetaDataBasicInfo(
            buvid="buvid-x",
            fp_local="fp-local",
            fp_remote="fp-remote",
            guestid=1,
            app_version_name="8.0.0",
            model="M",
            app_build=8000200,
            channel="master",
            osver="13",
            ticket="t",
            brand="Xiaomi",
        )

    monkeypatch.setattr(grpc_api, "make_metadata", _make_metadata_no_ticket)

    with pytest.raises(MetadataUnavailableError):
        await grpc.metadata_productor({"proxy": {}})

    assert len(attempts) == 2
    assert grpc.queue_num == 0


# ---------------------------------------------------------------------------
# 3. 反复取 metadata：池满后靠缓存复用，queue_num 不增长、不永久 sleep
# ---------------------------------------------------------------------------


async def test_repeated_metadata_acquire_keeps_quota_bounded(
    monkeypatch, fast_sleep
):
    grpc = _make_grpc()
    grpc.metadata_pool_size = 3
    monkeypatch.setattr(grpc_api, "get_pool", lambda: _FakePool())
    monkeypatch.setattr(CONFIG.grpc_device, "metadata_build_max_attempts", 3)
    monkeypatch.setattr(CONFIG.grpc_device, "metadata_build_timeout_seconds", 5.0)

    built: list[int] = []

    async def _make_metadata_ok(*args, **kwargs):
        built.append(1)
        md = (("x-bili-ticket", f"ticket-{len(built)}"), ("grpc-encoding", "identity"))
        return md, _FakeTicketResp(), MetaDataBasicInfo(
            buvid=f"buvid-{len(built)}",
            fp_local="fp-local",
            fp_remote="fp-remote",
            guestid=1,
            app_version_name="8.0.0",
            model="M",
            app_build=8000200,
            channel="master",
            osver="13",
            ticket="t",
            brand="Xiaomi",
        )

    monkeypatch.setattr(grpc_api, "make_metadata", _make_metadata_ok)

    for _ in range(30):
        md = await asyncio.wait_for(
            grpc.metadata_productor({"proxy": {}}), timeout=5
        )
        assert isinstance(md, MetaDataWrapper)

    # 只建到池上限那么多台，之后全部走缓存复用（旧实现里复用也要 +1）
    assert len(built) == grpc.metadata_pool_size
    assert grpc.queue_num == grpc.metadata_pool_size
    assert len(grpc.metadata_list) == grpc.metadata_pool_size


async def test_pool_wait_has_timeout(monkeypatch, fast_sleep):
    """池满 + 无缓存可用时，等待必须有超时（而不是 while 1 永久挂住）。"""
    grpc = _make_grpc()
    grpc.metadata_pool_size = 1
    # 模拟「配额被泄漏占满」且缓存里没有可复用项
    grpc.queue_num = 1
    grpc.metadata_list = []
    monkeypatch.setattr(CONFIG.grpc_device, "metadata_wait_timeout_seconds", 1.0)

    with pytest.raises(MetadataUnavailableError) as exc_info:
        await asyncio.wait_for(grpc.metadata_productor({"proxy": {}}), timeout=10)
    assert exc_info.value.reason == "pool_wait_timeout"


# ---------------------------------------------------------------------------
# 极验 MissingParam(data)：SDK 契约失效 → 闩锁 + 限流告警 + 快速失败
#
# 2026-12-17 事故：25h 内 1951 次 voucher 全部空转两次 simple_match 仍失败。
# 根因是 bili_ticket_gt_python 0.3.x 直连 Geetest v3 接口，与 B 站当前 gaia
# 不兼容；同一入口再调一次 simple_match 必然复现，所以只允许调用一次并闩锁。
# ---------------------------------------------------------------------------


def _missing_param_breaker(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from Utils.GrpcUtils.极验 import 极验点击验证码 as captcha_module

    breaker = captcha_module.GeetestV3Breaker()
    logs: list[str] = []
    breaker.log = SimpleNamespace(
        info=lambda *args, **kwargs: None,
        warning=lambda msg: logs.append(str(msg)),
        error=lambda msg: logs.append(str(msg)),
    )
    solve_calls: list[str] = []

    class _FakeClick:
        def simple_match_retry(self, gt, challenge):
            solve_calls.append("simple_match_retry")
            raise RuntimeError(
                'bili_ticket极验模块错误 { 错误类型: MissingParam("data") }'
            )

        def simple_match(self, gt, challenge):
            solve_calls.append("simple_match")
            return "validation"

    breaker.__dict__["click"] = _FakeClick()
    reg = SimpleNamespace(
        geetest_gt="gt", geetest_challenge="challenge", token="token"
    )
    monkeypatch.setattr(
        captcha_module, "get_geetest_reg_info", AsyncMock(return_value=reg)
    )
    monkeypatch.setattr(
        captcha_module, "validate_geetest", AsyncMock(return_value="vtoken")
    )
    return captcha_module, breaker, logs, solve_calls


async def test_geetest_missing_param_fast_fails_without_second_match(monkeypatch):
    """MissingParam(data)：一次识别失败即闩锁，不再回退 simple_match。"""
    _captcha_module, breaker, logs, solve_calls = _missing_param_breaker(monkeypatch)
    breaker._sdk_incompatible_until = 0.0
    breaker._sdk_incompatible_last_alert = 0.0
    token = await breaker.a_validate_form_voucher_ua(
        "voucher-123456", proxy="http://1.2.3.4:3128"
    )
    assert token == ""
    assert solve_calls == ["simple_match_retry"]
    assert any(
        "event=captcha_unavailable" in line and "missing_param" in line
        for line in logs
    )
    assert any("event=captcha_sdk_incompatible ALERT" in line for line in logs)
    assert breaker._sdk_incompatible_active() is True


async def test_geetest_missing_param_latch_skips_sdk_in_cooldown(monkeypatch):
    """闩锁生效时连一次 simple_match_retry 都不调用，直接快速失败。"""
    _captcha_module, breaker, _logs, solve_calls = _missing_param_breaker(monkeypatch)
    breaker._sdk_incompatible_until = time.monotonic() + 600
    token = await breaker.a_validate_form_voucher_ua(
        "voucher-123456", proxy="http://1.2.3.4:3128"
    )
    assert token == ""
    assert solve_calls == []


async def test_geetest_missing_param_raises_classified_error_when_required(monkeypatch):
    _captcha_module, breaker, logs, solve_calls = _missing_param_breaker(monkeypatch)
    breaker._sdk_incompatible_until = 0.0
    with pytest.raises(CaptchaServiceUnavailableError) as exc_info:
        await breaker.a_validate_form_voucher_ua(
            "voucher-123456", proxy="http://1.2.3.4:3128", raise_unresolvable=True
        )
    assert "MissingParam(data)" in str(exc_info.value)
    assert solve_calls == ["simple_match_retry"]
    assert any("event=captcha_unavailable" in line for line in logs)
    assert any("event=captcha_sdk_incompatible ALERT" in line for line in logs)


async def test_message_to_dict_async_offloop_and_bounded(monkeypatch):
    """MessageToDict 在 worker 线程执行，且受进程级并发信号量限制。"""
    from Utils.GrpcUtils import GrpcMsgTools

    loop_thread = threading.get_ident()
    active = 0
    peak = 0
    threads: set[int] = set()

    def _fake_to_dict(msg):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        threads.add(threading.get_ident())
        time.sleep(0.02)
        active -= 1
        return {"ok": msg}

    semaphore = asyncio.Semaphore(2)
    monkeypatch.setattr(GrpcMsgTools, "MessageToDict", _fake_to_dict)
    monkeypatch.setattr(
        GrpcMsgTools, "_get_message_to_dict_semaphore", lambda: semaphore
    )

    results = await asyncio.gather(
        *(GrpcMsgTools.message_to_dict_async(i) for i in range(6))
    )
    assert results == [{"ok": i} for i in range(6)]
    assert peak <= 2
    assert threads and loop_thread not in threads


async def test_raw_resp_content_2_dict_runs_off_event_loop(monkeypatch):
    """gRPC 响应解析路径的 MessageToDict 不再占用事件循环线程。"""
    from Utils.GrpcUtils import GrpcMsgTools

    class _Msg:
        def ParseFromString(self, data: bytes) -> None:
            self.data = data

    loop_thread = threading.get_ident()
    seen_threads: list[int] = []

    def _fake_to_dict(msg):
        seen_threads.append(threading.get_ident())
        return {"data": msg.data}

    monkeypatch.setattr(GrpcMsgTools, "MessageToDict", _fake_to_dict)

    compressed = gzip.compress(b"protobuf-bytes")
    frame = b"\x01" + len(compressed).to_bytes(4, "big") + compressed
    resp = httpx.Response(
        200,
        content=frame,
        request=httpx.Request("POST", "http://127.0.0.1/grpc"),
    )
    result = await GrpcMsgTools.raw_resp_content_2_dict(
        raw_resp=resp, protobuf_msg=_Msg(), is_gzip=True
    )
    assert result == {"data": b"protobuf-bytes"}
    assert seen_threads and loop_thread not in seen_threads


async def test_grpc_api_get_dyn_details_uses_offloop_conversion(monkeypatch):
    """DynDetails 的整包转换调用 message_to_dict_async 而非同步 MessageToDict。"""

    class _Proxy:
        proxy_id = 1
        proxy = "http://127.0.0.1:3128"
        status = 1

    class _Stub:
        def __init__(self, channel):
            pass

        async def DynDetails(self, req, metadata=None, timeout=None):
            return "fake-proto-reply"

    async def _prepare():
        return _Proxy(), object()

    async def _md(ack):
        return (("x-bili-ticket", "ticket"),), "", None

    async def _offloop(msg):
        assert msg == "fake-proto-reply"
        return {"dynamic_list": []}

    grpc = BiliGrpc.__new__(BiliGrpc)
    grpc.timeout = 5
    grpc.proxy = _Proxy()
    monkeypatch.setattr(grpc, "_prepare_channel_proxy", _prepare)
    monkeypatch.setattr(grpc_api, "DynamicStub", _Stub)
    monkeypatch.setattr(grpc_api, "make_metadata", _md)
    monkeypatch.setattr(grpc_api, "message_to_dict_async", _offloop)

    assert await grpc.grpc_api_get_DynDetails([123]) == {"dynamic_list": []}
