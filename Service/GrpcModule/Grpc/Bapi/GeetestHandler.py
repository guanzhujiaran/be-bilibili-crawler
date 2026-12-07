# -*- coding: utf-8 -*-
"""gaia-vgate 极验链路（register / validate）的请求构造与发送。

背景（2026-12-06 生产事故）：gRPC ``DynDetail`` 每次 -352 之后都要走这里换
``x-bili-gaia-vtoken``，而 ``register`` 固定返回
``{"code":100000,"message":"验证码获取失败"}``（单次启动累计 8,184 条），
导致 ``x-bili-gaia-vtoken`` 永远拿不到、``GET_DYN`` 零产出。

结论与工程化处理：

1. **身份自洽**：``statistics.version`` 以前取 ``md.version_name``（如 9.20.0），
   而同一请求的 UA 写着 ``BiliApp/8130300``（= 8.13.0）——一个请求自证两个版本号。
   现在统一**以 UA 为准**（UA 是服务端逐字段比对的载体），见
   :func:`resolve_identity_from_ua`；
2. **身份同源**：register 必须带上触发 -352 那台设备的身份（buvid / fp_local /
   fp_remote / session_id / guestid / x-bili-ticket），而不是只有一个 buvid；
3. **同出口同会话**：出口由调用方通过 ``RequestConf.pinned_proxy`` 固定为
   「触发 -352 的那个出口」，会话键由 ``RequestConf.session_key`` 固定；
4. **可观测**：每次 register / validate 都记一行结构化日志
   （voucher 前缀 / statistics.version / UA / 出口 / code+msg）；
5. **voucher 一次性**：官方文档明确「同一有效 v_voucher 只能请求一次」，
   重复发送必然 100000，因此这里对重复 voucher 直接跳过、不再发请求。

参数 / 请求头的最终形态由 :func:`build_register_snapshot` 与
:func:`build_validate_snapshot` 产出，并且有单测整份比对
（``test/test_geetest_register_snapshot.py``），防止再次漂移。
"""

import json
import re
import time
from collections import OrderedDict

from CONFIG import CONFIG
from log.base_log import bapi_log
from Service.GrpcModule.Grpc.Bapi.BapiUtils import (
    appsign,
    gen_trace_id,
    request_wrapper,
)
from Service.GrpcModule.Grpc.Bapi.Constants import (
    URL_REGISTER_GEETEST,
    URL_VALIDATE_GEETEST,
)
from Utils.代理.mdoel.RequestConf import RequestConf
from Utils.代理.redisProxyRequest.RedisRequestProxy import request_with_proxy_internal
from Utils.GrpcUtils.极验.models.captcha_models import (
    GaiaRequestIdentity,
    GaiaRequestSnapshot,
    GeetestRegInfo,
)

#: 默认 h5 UA（调用方不传 UA 时的兜底，与历史默认值保持一致）
_DEFAULT_H5_UA = (
    "Mozilla/5.0 (Linux; Android 9; PCRT00 Build/PQ3A.190605.05081124; wv) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/91.0.4472.114 "
    "Mobile Safari/537.36 os/android model/PCRT00 build/8130300 osVer/9 sdkInt/28 "
    "network/2 BiliApp/8130300 mobi_app/android channel/master "
    "Buvid/XYC415CC0C4C410574E19A3772711795B96A8 sessionID/34420383 "
    "innerVer/8130300 c_locale/zh_CN s_locale/zh_CN disable_rcmd/0 themeId/1 "
    "sh/24 8.13.0 os/android model/PCRT00 mobi_app/android build/8130300 "
    "channel/master innerVer/8130300 osVer/9 network/2"
)

#: UA 里声明的 App 版本 / 构建号 / 渠道 / 机型 / 系统版本
#: （``statistics.version`` 必须与之一致，否则请求自证身份前后矛盾）
_UA_APP_VERSION_RE = re.compile(r"(\d+\.\d+\.\d+)\s+os/android")
_UA_APP_BUILD_RE = re.compile(r"(?:BiliApp|build)/(\d+)")
_UA_CHANNEL_RE = re.compile(r"channel/([\w.\-]+)")
_UA_MODEL_RE = re.compile(r"model/([^ ]+)")
_UA_OSVER_RE = re.compile(r"osVer/([^ ]+)")

#: 已请求过的 v_voucher（服务端只接受一次）。只保留最近若干个 + 短期 TTL，
#: 不落盘：它只是用来避免「重复发送必然 100000」这种确定性失败。
_USED_VOUCHERS: "OrderedDict[str, float]" = OrderedDict()
_USED_VOUCHERS_MAX = 512
_USED_VOUCHERS_TTL = 15 * 60


def _first_match(pattern: re.Pattern[str], text: str) -> str:
    match = pattern.search(text or "")
    return match.group(1) if match else ""


def resolve_identity_from_ua(
    h5_ua: str, identity: GaiaRequestIdentity
) -> GaiaRequestIdentity:
    """把请求要自证的身份与 UA 对齐（UA 优先）。

    线上问题是「UA 写 8.13.0、statistics 传 9.20.0」这类自相矛盾，
    而服务端只认 UA 里逐字段声明的内容，所以版本 / 构建号 / 渠道 / 机型
    一律以 UA 解析结果覆盖；UA 里解析不出来的字段保留原值（不编造）。
    """
    if not CONFIG.gaia_register.align_statistics_with_ua:
        return identity
    from_ua = GaiaRequestIdentity(
        version=_first_match(_UA_APP_VERSION_RE, h5_ua),
        build=_first_match(_UA_APP_BUILD_RE, h5_ua),
        channel=_first_match(_UA_CHANNEL_RE, h5_ua),
        device_model=_first_match(_UA_MODEL_RE, h5_ua),
        osver=_first_match(_UA_OSVER_RE, h5_ua),
    )
    return identity.merged_with(from_ua)


def _voucher_seen(voucher: str) -> bool:
    """该 voucher 是否已经发过一次（过期条目顺手清理）。"""
    now = time.time()
    while _USED_VOUCHERS:
        oldest_key, oldest_ts = next(iter(_USED_VOUCHERS.items()))
        if now - oldest_ts <= _USED_VOUCHERS_TTL and len(_USED_VOUCHERS) <= _USED_VOUCHERS_MAX:
            break
        _USED_VOUCHERS.pop(oldest_key, None)
    return bool(voucher) and voucher in _USED_VOUCHERS


def _mark_voucher_used(voucher: str) -> None:
    if voucher:
        _USED_VOUCHERS[voucher] = time.time()


def _log_prefix(value: str) -> str:
    """voucher 只落前缀：既能和线上日志对上，又不把完整凭据写进日志。"""
    if not value:
        return "-"
    limit = max(4, int(CONFIG.gaia_register.voucher_log_prefix_len))
    return value[:limit] + "…" if len(value) > limit else value


def _exit_label(request_conf: RequestConf) -> str:
    """本次请求的出口标识（日志 / 排障用；不打印账号密码）。"""
    if request_conf.pinned_proxy:
        return request_conf.pinned_proxy
    if request_conf.is_use_custom_proxy:
        return "专线(自建出口)"
    return "按档位(代理池/专线)"


def _identity_headers(identity: GaiaRequestIdentity) -> list[tuple[str, str]]:
    """设备身份头：与触发 -352 的 gRPC 请求同源。

    空值一律不发 —— 空头本身就是「不是同一台设备」的强特征。
    """
    candidates = [
        ("buvid", identity.buvid),
        ("cookie", f"Buvid={identity.buvid}" if identity.buvid else ""),
        ("fp_local", identity.fp_local),
        ("fp_remote", identity.fp_remote),
        ("session_id", identity.session_id),
        ("guestid", identity.guest_id),
        ("x-bili-ticket", identity.ticket),
    ]
    return [(key, value) for key, value in candidates if value]


def _gaia_headers(
    identity: GaiaRequestIdentity, h5_ua: str
) -> list[tuple[str, str]]:
    """register / validate 共用的请求头（顺序固定，便于单测快照比对）。"""
    headers: list[tuple[str, str]] = [
        ("native_api_from", "h5"),
        ("app-key", "android"),
        ("env", "prod"),
        ("accept", "application/json, text/plain, */*"),
        ("accept-encoding", "gzip"),
        ("user-agent", h5_ua),
        ("x-bili-trace-id", gen_trace_id()),
        ("content-type", "application/x-www-form-urlencoded; charset=utf-8"),
    ]
    if CONFIG.gaia_register.referer:
        headers.append(("referer", CONFIG.gaia_register.referer))
    if CONFIG.gaia_register.send_device_identity_headers:
        headers.extend(_identity_headers(identity))
    return headers


def _statistics(identity: GaiaRequestIdentity) -> str:
    payload = {
        "appId": 1,
        "platform": 3,
        "version": identity.version,
        "abtest": "",
    }
    return json.dumps(payload, separators=(",", ":"))


def _signed_snapshot(
    url: str,
    form: dict[str, str],
    identity: GaiaRequestIdentity,
    h5_ua: str,
) -> GaiaRequestSnapshot:
    """签名 + 固定顺序：``appsign`` 内部已按 key 排序，这里再固化一次。"""
    signed = appsign(dict(form))
    params = [(key, str(value)) for key, value in sorted(signed.items())]
    return GaiaRequestSnapshot(
        url=url,
        params=params,
        headers=_gaia_headers(identity, h5_ua),
    )


def build_register_snapshot(
    *,
    v_voucher: str,
    identity: GaiaRequestIdentity,
    h5_ua: str,
) -> GaiaRequestSnapshot:
    """register 请求快照（参数 / 头顺序即最终发送顺序）。"""
    form: dict[str, str] = {
        "disable_rcmd": "0",
        "mobi_app": "android",
        "platform": "android",
        "statistics": _statistics(identity),
        "ts": str(int(time.time())),
        "v_voucher": v_voucher,
    }
    if CONFIG.gaia_register.send_build_param:
        # App 端请求一律带 build / channel，缺了它服务端无法确认「这是哪个版本的客户端」
        if identity.build:
            form["build"] = identity.build
        if identity.channel:
            form["channel"] = identity.channel
        form["c_locale"] = "zh_CN"
        form["s_locale"] = "zh_CN"
    return _signed_snapshot(URL_REGISTER_GEETEST, form, identity, h5_ua)


def build_validate_snapshot(
    *,
    challenge: str,
    token: str,
    validate: str,
    identity: GaiaRequestIdentity,
    h5_ua: str,
) -> GaiaRequestSnapshot:
    """validate 请求快照（参数 / 头顺序即最终发送顺序）。"""
    form: dict[str, str] = {
        "challenge": challenge,
        "disable_rcmd": "0",
        "mobi_app": "android",
        "platform": "android",
        "seccode": validate + "|jordan",
        "statistics": _statistics(identity),
        "token": token,
        "ts": str(int(time.time())),
        "validate": validate,
    }
    if CONFIG.gaia_register.send_build_param:
        if identity.build:
            form["build"] = identity.build
        if identity.channel:
            form["channel"] = identity.channel
        form["c_locale"] = "zh_CN"
        form["s_locale"] = "zh_CN"
    return _signed_snapshot(URL_VALIDATE_GEETEST, form, identity, h5_ua)


def _log_outcome(
    *,
    event: str,
    snapshot: GaiaRequestSnapshot,
    identity: GaiaRequestIdentity,
    request_conf: RequestConf,
    ok: bool,
    code: int | str | None,
    message: str,
) -> None:
    """每次 register / validate 都记一行：voucher 前缀 / version / UA / 出口 / code+msg。

    这是排障的最小字段集（完整 body / headers 会把故障期日志打成几十 MB）。
    失败走 WARNING：日志 sink 只收 WARNING 以上，INFO 在线上看不到，
    而「每次失败都留痕」正是这次事故最缺的东西。
    """
    voucher = snapshot.params_dict.get("v_voucher", "") or snapshot.params_dict.get(
        "challenge", ""
    )
    line = (
        f"event={event} ok={ok} voucher={_log_prefix(voucher)} "
        f"version={identity.version or '-'} build={identity.build or '-'} "
        f"exit={_exit_label(request_conf)} code={code} msg={message} "
        f"ua={snapshot.headers_dict.get('user-agent', '')}"
    )
    if ok:
        bapi_log.info(line)
    else:
        bapi_log.warning(line)


def _identity_of(
    identity: GaiaRequestIdentity | None,
    *,
    buvid: str,
    ticket: str,
    version: str,
) -> GaiaRequestIdentity:
    """合并「调用方给的身份」与「旧签名的单字段参数」。"""
    base = identity or GaiaRequestIdentity()
    legacy = GaiaRequestIdentity(buvid=buvid, ticket=ticket, version=version)
    return legacy.merged_with(base)


@request_wrapper
async def get_geetest_reg_info(
    v_voucher: str,
    h5_ua: str = _DEFAULT_H5_UA,
    buvid: str = "",
    ori: str = "",
    ref: str = "",
    ticket: str = "",
    version: str = "8.9.0",
    request_conf: RequestConf = RequestConf(
        is_use_custom_proxy=True, is_use_available_proxy=False, is_use_cookie=False
    ),
    identity: GaiaRequestIdentity | None = None,
) -> GeetestRegInfo | bool:
    """向 gaia-vgate 申请极验挑战。

    :param v_voucher: -352 响应头 ``x-bili-gaia-vvoucher`` 里的 voucher（一次性）
    :param h5_ua: h5（App WebView）UA，``statistics.version`` 会与它对齐
    :param ori: 兼容旧签名，参考来源现由 ``CONFIG.gaia_register.referer`` 统一控制
    :param ref: 兼容旧签名，同上
    :param identity: 设备身份（必须与触发 -352 的请求同源）
    :param request_conf: 通道配置；``pinned_proxy`` / ``session_key`` 用于「同出口同会话」
    """
    resolved = resolve_identity_from_ua(
        h5_ua, _identity_of(identity, buvid=buvid, ticket=ticket, version=version)
    )
    if CONFIG.gaia_register.voucher_single_use and _voucher_seen(v_voucher):
        # 同 voucher 再发一次必然 100000，属于确定性失败：直接跳过，别刷日志
        bapi_log.warning(
            f"event=gaia_register_skip reason=voucher_used voucher={_log_prefix(v_voucher)} "
            f"version={resolved.version or '-'} exit={_exit_label(request_conf)}"
        )
        return False
    _mark_voucher_used(v_voucher)
    snapshot = build_register_snapshot(
        v_voucher=v_voucher, identity=resolved, h5_ua=h5_ua
    )
    resp_json = await request_with_proxy_internal.request_with_proxy(
        method="POST",
        url=snapshot.url,
        data=list(snapshot.params),
        headers=dict(snapshot.headers),
        request_conf=request_conf,
    )
    code = resp_json.get("code")
    message = str(resp_json.get("message", ""))
    data = resp_json.get("data") or {}
    geetest = data.get("geetest") if isinstance(data, dict) else None
    _log_outcome(
        event="gaia_register",
        snapshot=snapshot,
        identity=resolved,
        request_conf=request_conf,
        ok=code == 0 and bool(geetest),
        code=code,
        message=message,
    )
    if code != 0:
        return False
    if not geetest:
        bapi_log.warning(
            f"event=gaia_register_no_geetest 该风控无法通过 captcha 解除："
            f"voucher={_log_prefix(v_voucher)} code={code} msg={message}"
        )
        return False
    return GeetestRegInfo(
        type=data.get("type"),
        token=data.get("token"),
        geetest_challenge=geetest.get("challenge"),
        geetest_gt=geetest.get("gt"),
    )


@request_wrapper
async def validate_geetest(
    challenge: str,
    token: str,
    validate: str,
    h5_ua: str = _DEFAULT_H5_UA,
    buvid: str = "",
    ori: str = "",
    ref: str = "",
    ticket: str = "",
    version: str = "8.9.0",
    request_conf: RequestConf = RequestConf(
        is_use_custom_proxy=True, is_use_available_proxy=False, is_use_cookie=False
    ),
    identity: GaiaRequestIdentity | None = None,
) -> str:
    """提交极验结果，换回可用的 ``x-bili-gaia-vtoken``（成功返回 token，失败返回空串）。"""
    resolved = resolve_identity_from_ua(
        h5_ua, _identity_of(identity, buvid=buvid, ticket=ticket, version=version)
    )
    snapshot = build_validate_snapshot(
        challenge=challenge,
        token=token,
        validate=validate,
        identity=resolved,
        h5_ua=h5_ua,
    )
    resp_json = await request_with_proxy_internal.request_with_proxy(
        method="POST",
        url=snapshot.url,
        data=list(snapshot.params),
        headers=dict(snapshot.headers),
        request_conf=request_conf,
    )
    code = resp_json.get("code")
    message = str(resp_json.get("message", ""))
    ok = code == 0
    _log_outcome(
        event="gaia_validate",
        snapshot=snapshot,
        identity=resolved,
        request_conf=request_conf,
        ok=ok,
        code=code,
        message=message,
    )
    return token if ok else ""
