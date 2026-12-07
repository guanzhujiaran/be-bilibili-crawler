# -*- coding: utf-8 -*-
"""gaia-vgate register / validate 请求快照单测。

背景（2026-12-06 生产事故）：``POST /x/gaia-vgate/v1/register`` 固定返回
``{"code":100000,"message":"验证码获取失败"}``，单次启动累计 8,184 条，
``x-bili-gaia-vtoken`` 永远拿不到，``GET_DYN`` 零产出。

根因是「请求自证的身份不成立」：
- UA 里写着 ``BiliApp/8130300``（= 8.13.0），而 ``statistics.version`` 传 ``9.20.0``；
- 只带一个 buvid，没有 fp / session / guest / ticket 这些设备身份头；
- 出口还被 ``SealedRequests`` 强制改成直连（与签发 voucher 的出口漂移）。

这里用**整份快照**把参数、请求头顺序、版本口径钉住：以后谁再改字段 / 顺序 /
版本来源，用例直接失败，而不是等线上再攒 8,184 条 100000。
"""

import time

import pytest

from CONFIG import CONFIG
from Service.GrpcModule.Grpc import grpc_api
from Service.GrpcModule.Grpc.Bapi import GeetestHandler as gg
from Service.GrpcModule.Grpc.grpc_api import BiliGrpc
from Utils.代理.mdoel.RequestConf import RequestConf
from Utils.GrpcUtils.极验.models.captcha_models import GaiaRequestIdentity

#: 一台「自洽」的设备：UA 里的 build 与版本能对上（8.13.0 ↔ 8130300）
_H5_UA = (
    "Mozilla/5.0 (Linux; U; Android 9; PCRT00 Build/PQ3A.190605.05081124) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/91.0.4472.114 "
    "Mobile Safari/537.36 os/android model/PCRT00 build/8130300 osVer/9 sdkInt/28 "
    "network/2 BiliApp/8130300 mobi_app/android channel/master Buvid/BUVID123 "
    "sessionID/sess-abc innerVer/8130300 c_locale/zh_CN s_locale/zh_CN "
    "disable_rcmd/0 themeId/1 sh/24 8.13.0 os/android model/PCRT00 "
    "mobi_app/android build/8130300 channel/master innerVer/8130300 osVer/9 network/2"
)

_IDENTITY = GaiaRequestIdentity(
    buvid="BUVID123",
    fp_local="fp-local",
    fp_remote="fp-remote",
    session_id="sess-abc",
    guest_id="12345678901234",
    ticket="ticket-jwt",
    version="9.20.0",  # 故意与 UA 不一致：必须被 UA 校正
    build="9200000",
    channel="master",
    device_model="PCRT00",
    osver="9",
)

_EXIT = "http://203.0.113.9:8080"


@pytest.fixture(autouse=True)
def _reset_voucher_cache():
    """voucher 一次性记忆是模块级缓存，逐个用例清空，避免互相干扰。"""
    gg._USED_VOUCHERS.clear()
    yield
    gg._USED_VOUCHERS.clear()


@pytest.fixture
def freeze(monkeypatch):
    """冻结 ts / trace-id：快照才能逐字段比对。"""
    monkeypatch.setattr(gg.time, "time", lambda: 1767225600)
    monkeypatch.setattr(gg, "gen_trace_id", lambda: "trace-id-fake")


def _patch_request(monkeypatch, response: dict) -> list[dict]:
    captured: list[dict] = []

    async def _fake_request(**kwargs):
        captured.append(kwargs)
        return response

    monkeypatch.setattr(
        gg.request_with_proxy_internal, "request_with_proxy", _fake_request
    )
    return captured


_OK_RESPONSE = {
    "code": 0,
    "data": {
        "type": "geetest",
        "token": "reg-token",
        "geetest": {"challenge": "challenge-1", "gt": "gt-1"},
    },
}


def test_statistics_version_follows_ua():
    """统计版本必须取自 UA：UA 说 8.13.0，就不能在 statistics 里传 9.20.0。"""
    resolved = gg.resolve_identity_from_ua(_H5_UA, _IDENTITY)

    assert resolved.version == "8.13.0"
    assert resolved.build == "8130300"
    assert resolved.channel == "master"
    # 身份字段不受影响
    assert resolved.buvid == "BUVID123"
    assert resolved.fp_local == "fp-local"


def test_register_snapshot_params_and_headers(freeze):
    """register 的参数与请求头整份锁定（顺序即发送顺序）。"""
    snapshot = gg.build_register_snapshot(
        v_voucher="voucher_6512bc79-0000-1111-2222-333344445555",
        identity=gg.resolve_identity_from_ua(_H5_UA, _IDENTITY),
        h5_ua=_H5_UA,
    )

    keys = [key for key, _ in snapshot.params]
    assert keys == [
        "appkey",
        "build",
        "c_locale",
        "channel",
        "disable_rcmd",
        "mobi_app",
        "platform",
        "s_locale",
        "sign",
        "statistics",
        "ts",
        "v_voucher",
    ]
    params = snapshot.params_dict
    assert params["build"] == "8130300"
    assert params["c_locale"] == "zh_CN"
    assert params["channel"] == "master"
    assert params["ts"] == "1767225600"
    assert params["v_voucher"] == "voucher_6512bc79-0000-1111-2222-333344445555"
    assert params["statistics"] == (
        '{"appId":1,"platform":3,"version":"8.13.0","abtest":""}'
    )
    # 签名必须覆盖上面这份参数（appkey 是 android 的 appkey）
    assert params["appkey"] == "1d8b6e7d45233436"
    assert len(params["sign"]) == 32

    header_keys = [key for key, _ in snapshot.headers]
    assert header_keys == [
        "native_api_from",
        "app-key",
        "env",
        "accept",
        "accept-encoding",
        "user-agent",
        "x-bili-trace-id",
        "content-type",
        "referer",
        "buvid",
        "cookie",
        "fp_local",
        "fp_remote",
        "session_id",
        "guestid",
        "x-bili-ticket",
    ]
    headers = snapshot.headers_dict
    assert headers["native_api_from"] == "h5"
    assert headers["app-key"] == "android"
    assert headers["user-agent"] == _H5_UA
    assert headers["x-bili-trace-id"] == "trace-id-fake"
    assert headers["buvid"] == "BUVID123"
    assert headers["cookie"] == "Buvid=BUVID123"
    assert headers["fp_local"] == "fp-local"
    assert headers["fp_remote"] == "fp-remote"
    assert headers["session_id"] == "sess-abc"
    assert headers["guestid"] == "12345678901234"
    assert headers["x-bili-ticket"] == "ticket-jwt"
    # 空值头一个都不许有（空头本身就是「不是同一台设备」的强特征）
    assert all(value for _, value in snapshot.headers)


async def test_register_end_to_end_passes_identity_and_exit(monkeypatch, freeze):
    """整个调用链：身份头 + 固定出口 + 同会话都得住进请求里。"""
    captured = _patch_request(monkeypatch, _OK_RESPONSE)
    request_conf = RequestConf(
        is_use_custom_proxy=True, pinned_proxy=_EXIT, session_key="sess-abc"
    )

    reg_info = await gg.get_geetest_reg_info(
        "voucher_end2end",
        _H5_UA,
        request_conf=request_conf,
        identity=_IDENTITY,
    )

    assert reg_info is not False
    assert reg_info.geetest_gt == "gt-1"
    assert reg_info.geetest_challenge == "challenge-1"
    assert reg_info.token == "reg-token"
    assert len(captured) == 1
    sent = captured[0]
    assert sent["url"] == gg.URL_REGISTER_GEETEST
    assert sent["request_conf"].pinned_proxy == _EXIT
    assert sent["request_conf"].session_key == "sess-abc"
    headers = {key.lower(): value for key, value in sent["headers"].items()}
    assert headers["fp_local"] == "fp-local"
    assert headers["session_id"] == "sess-abc"


async def test_repeated_voucher_is_not_sent_twice(monkeypatch, freeze):
    """同一 v_voucher 只能请求一次：第二次直接跳过，不再打一次必然 100000 的请求。"""
    captured = _patch_request(monkeypatch, {"code": 100000, "message": "验证码获取失败"})

    first = await gg.get_geetest_reg_info(
        "voucher_single_use", _H5_UA, identity=_IDENTITY
    )
    second = await gg.get_geetest_reg_info(
        "voucher_single_use", _H5_UA, identity=_IDENTITY
    )

    assert first is False
    assert second is False
    assert len(captured) == 1


def test_validate_snapshot(freeze):
    """validate 的参数与 register 同口径（statistics / build / 身份头一致）。"""
    snapshot = gg.build_validate_snapshot(
        challenge="challenge-1",
        token="reg-token",
        validate="validate-1",
        identity=gg.resolve_identity_from_ua(_H5_UA, _IDENTITY),
        h5_ua=_H5_UA,
    )

    keys = [key for key, _ in snapshot.params]
    assert keys == [
        "appkey",
        "build",
        "c_locale",
        "challenge",
        "channel",
        "disable_rcmd",
        "mobi_app",
        "platform",
        "s_locale",
        "seccode",
        "sign",
        "statistics",
        "token",
        "ts",
        "validate",
    ]
    params = snapshot.params_dict
    assert params["seccode"] == "validate-1|jordan"
    assert params["token"] == "reg-token"
    assert params["build"] == "8130300"
    assert params["statistics"] == (
        '{"appId":1,"platform":3,"version":"8.13.0","abtest":""}'
    )


# ---------------------------------------------------------------------------
# grpc 侧：-352 专线优先窗口 / 极验失败换出口
# ---------------------------------------------------------------------------


def _make_grpc() -> BiliGrpc:
    grpc = BiliGrpc.__new__(BiliGrpc)
    grpc.debug_mode = False
    grpc.latest_352_ts = int(time.time())
    grpc.grpc_api_any_log = grpc_api.BiliGrpcApi_logger
    grpc.my_proxy_addr = "http://127.0.0.1:3128"
    grpc._pool_grpc_fail_streak = 0
    grpc._pool_grpc_fail_ts = 0
    return grpc


async def test_352_prefer_local_window_is_configurable(monkeypatch):
    """窗口以前硬编码 30 分钟：现在 0 = 关闭（-352 后不再无条件锁死专线）。"""
    grpc = _make_grpc()

    async def _no_block(_scope=None):
        return ""

    monkeypatch.setattr(grpc, "_local_exit_blocked_reason", _no_block)

    kwargs = {
        "force_proxy": False,
        "validate_token": "",
        "ipv6_proxy_weights": 0,
        # 权重只押代理池：能拿到 True 就说明「-352 优先专线」这一条没生效
        "real_proxy_weights": 1000.0,
    }

    monkeypatch.setattr(CONFIG.grpc_device, "prefer_local_352_window_seconds", 1800.0)
    assert await grpc._decide_use_proxy(**kwargs) is False

    monkeypatch.setattr(CONFIG.grpc_device, "prefer_local_352_window_seconds", 0.0)
    assert await grpc._decide_use_proxy(**kwargs) is True


async def test_force_exit_overrides_preference():
    """极验失败后的「换出口重试」直接指定一侧，不再被 -352 偏好覆盖。"""
    grpc = _make_grpc()
    common = {
        "force_proxy": False,
        "validate_token": "",
        "ipv6_proxy_weights": 0,
        "real_proxy_weights": 0.0,
    }
    assert await grpc._decide_use_proxy(**common, force_exit=True) is True
