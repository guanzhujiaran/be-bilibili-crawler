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
5. **voucher 一次性（按响应消费）**：官方文档明确「同一有效 v_voucher 只能请求一次」，
   重复发送必然 100000。因此**收到响应后**才标记已消费、重复 voucher 直接跳过；
   网络层失败（超时 / 连接失败）没收到响应，允许同一 voucher 重试一次
   （``voucher_max_attempts`` 可配），避免「首次超时 → 重试被 skip → 必然拿不到 token」；
6. **硬拒绝（captcha_unresolvable）**：``code=0`` 但没有 ``data.geetest`` 表示
   「该出口无法通过 captcha 解除风控」，此时抛 :class:`CaptchaUnresolvableError`，
   由调用方立即停止重试、对 ``(出口前缀, 风控域)`` 做阶梯隔离；
   单出口命中不剔除设备，多出口前缀命中的设备才判定身份被咬死。

参数 / 请求头的最终形态由 :func:`build_register_snapshot` 与
:func:`build_validate_snapshot` 产出，并且有单测整份比对
（``test/test_geetest_register_snapshot.py``），防止再次漂移。
"""

import json
import re
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Awaitable, Callable

from bili_common.core.log_mask import mask_text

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
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    CaptchaUnresolvableError,
)
from Utils.通用.LogAggregator import LogAggregator, LogDecision
from Utils.GrpcUtils.极验.models.captcha_models import (
    GaiaRequestIdentity,
    GaiaRequestSnapshot,
    GeetestRegInfo,
)

#: 故障态日志聚合：极验风暴时同一事件每个窗口只放行 1 条 WARNING，
#: 其余降 debug，并在放行那条上带 suppressed 计数（不能把关键告警和累计次数一起丢掉）。
_LOG_AGG = LogAggregator()


def _aggregated(*parts: str) -> LogDecision:
    """按 ``(scope, reason...)`` 聚合的一次判定（间隔取 ``CONFIG.gaia_register``）。"""
    _LOG_AGG.interval = max(
        1.0, float(CONFIG.gaia_register.log_aggregate_interval_seconds)
    )
    return _LOG_AGG.hit(*parts)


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

#: 已**消费**过（收到响应）的 v_voucher。服务端只接受一次，收到响应后再标记：
#: 网络层失败（超时 / 连接失败）不代表服务端已经消费，允许同一 voucher 有限次重试。
_USED_VOUCHERS: "OrderedDict[str, float]" = OrderedDict()
#: voucher → (已发送次数, 最近一次发送时刻)。只保留最近若干个 + 短期 TTL，不落盘。
_VOUCHER_ATTEMPTS: "OrderedDict[str, tuple[int, float]]" = OrderedDict()
_USED_VOUCHERS_MAX = 512
_USED_VOUCHERS_TTL = 15 * 60


@dataclass
class _ExitCaptchaStats:
    """单个出口的 captcha 计数（进程内，排障 / 周期性 WARNING 汇总用）。

    - ``unresolvable``：``code=0`` 但无 geetest（硬拒绝，不可通过 captcha 解除）；
    - ``unavailable``：register 返回 ``code!=0``（服务端/验证码服务抖动）；
    - ``network_error``：网络层失败（超时 / 连接失败，没收到响应）；
    - ``token_ok / token_failed``：validate 换取 vtoken 的成功 / 失败。
    """

    register_ok: int = 0
    unresolvable: int = 0
    unavailable: int = 0
    network_error: int = 0
    token_ok: int = 0
    token_failed: int = 0


@dataclass
class _DeviceCaptchaStats:
    """单个设备（buvid）的 captcha 计数（按设备维度排障用）。"""

    unresolvable: int = 0
    unavailable: int = 0
    token_ok: int = 0
    token_failed: int = 0


#: 出口（pinned_proxy / 兜底标签）→ 计数；有界，避免长期运行无限增长
_EXIT_STATS: "OrderedDict[str, _ExitCaptchaStats]" = OrderedDict()
_EXIT_STATS_MAX = 512
#: 设备 buvid → 计数；有界
_DEVICE_STATS: "OrderedDict[str, _DeviceCaptchaStats]" = OrderedDict()
_DEVICE_STATS_MAX = 512
_STATS_LAST_LOG_TS = 0.0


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


def _prune_vouchers() -> None:
    """清理过期的 voucher 记账（与 MAX 共同保证内存有界）。"""
    now = time.time()
    for store in (_USED_VOUCHERS, _VOUCHER_ATTEMPTS):
        while store:
            oldest_key, oldest_value = next(iter(store.items()))
            if store is _USED_VOUCHERS:
                ts = float(oldest_value)
            else:
                ts = float(oldest_value[1])
            if now - ts <= _USED_VOUCHERS_TTL and len(store) <= _USED_VOUCHERS_MAX:
                break
            store.pop(oldest_key, None)


def _voucher_consumed(voucher: str) -> bool:
    """该 voucher 是否已经**收到过响应**（服务端已消费，不能再发）。"""
    _prune_vouchers()
    return bool(voucher) and voucher in _USED_VOUCHERS


def _voucher_attempts(voucher: str) -> int:
    """该 voucher 已经实际发送过几次（网络层失败也计数）。"""
    _prune_vouchers()
    record = _VOUCHER_ATTEMPTS.get(voucher)
    return record[0] if record else 0


def _note_voucher_attempt(voucher: str) -> None:
    """发请求前记一次：网络层失败时下一次允许重试（受 ``voucher_max_attempts`` 约束）。"""
    if voucher:
        _VOUCHER_ATTEMPTS[voucher] = (_voucher_attempts(voucher) + 1, time.time())


def _mark_voucher_used(voucher: str) -> None:
    """收到响应后标记消费：之后重复发送必然 100000，直接跳过。"""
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


def _exit_stats(exit_key: str) -> _ExitCaptchaStats:
    """取（或创建）某个出口的计数桶；超出上限时丢弃最老的出口。"""
    key = exit_key or "-"
    stats = _EXIT_STATS.get(key)
    if stats is None:
        while len(_EXIT_STATS) >= _EXIT_STATS_MAX:
            _EXIT_STATS.popitem(last=False)
        stats = _ExitCaptchaStats()
        _EXIT_STATS[key] = stats
    else:
        # 命中即移到队尾：汇总时优先保留最近活跃的出口
        _EXIT_STATS.move_to_end(key)
    return stats


def _device_stats(buvid: str) -> _DeviceCaptchaStats:
    """取（或创建）某个设备的计数桶；超出上限时丢弃最老的设备。"""
    key = buvid or "-"
    stats = _DEVICE_STATS.get(key)
    if stats is None:
        while len(_DEVICE_STATS) >= _DEVICE_STATS_MAX:
            _DEVICE_STATS.popitem(last=False)
        stats = _DeviceCaptchaStats()
        _DEVICE_STATS[key] = stats
    else:
        _DEVICE_STATS.move_to_end(key)
    return stats


def _log_captcha_stats_if_due(*, force: bool = False) -> None:
    """按出口 / 设备输出 captcha 统计汇总（WARNING，线上日志 sink 才收得到）。

    线上排障需要的关键拆分：

    - ``captcha_unresolvable``（no_geetest / 硬拒绝）与 ``captcha_unavailable``
      （code!=0 的验证码服务抖动 + 网络层失败）必须分开；
    - 哪个出口 / 哪台设备的硬拒绝最多；
    - token 获取成功 / 失败各多少次。

    INFO 在线上被过滤，所以这里用 WARNING；按
    ``gaia_register.captcha_stats_log_interval_seconds`` 聚合输出。
    """
    global _STATS_LAST_LOG_TS
    if not _EXIT_STATS and not _DEVICE_STATS:
        return
    interval = max(0.0, float(CONFIG.gaia_register.captcha_stats_log_interval_seconds))
    now = time.monotonic()
    if (
        not force
        and interval > 0
        and _STATS_LAST_LOG_TS > 0
        and now - _STATS_LAST_LOG_TS < interval
    ):
        return
    _STATS_LAST_LOG_TS = now
    total = _ExitCaptchaStats()
    for stats in _EXIT_STATS.values():
        total.register_ok += stats.register_ok
        total.unresolvable += stats.unresolvable
        total.unavailable += stats.unavailable
        total.network_error += stats.network_error
        total.token_ok += stats.token_ok
        total.token_failed += stats.token_failed
    top_exits = sorted(
        _EXIT_STATS.items(), key=lambda item: item[1].unresolvable, reverse=True
    )[:5]
    exit_detail = "; ".join(
        f"{mask_text(key)} ok={stats.register_ok} "
        f"unresolvable={stats.unresolvable} unavailable={stats.unavailable} "
        f"net_err={stats.network_error} "
        f"token_ok={stats.token_ok} token_fail={stats.token_failed}"
        for key, stats in top_exits
    )
    top_devices = sorted(
        _DEVICE_STATS.items(), key=lambda item: item[1].unresolvable, reverse=True
    )[:5]
    device_detail = "; ".join(
        f"{mask_text(buvid)} unresolvable={stats.unresolvable} "
        f"unavailable={stats.unavailable} "
        f"token_ok={stats.token_ok} token_fail={stats.token_failed}"
        for buvid, stats in top_devices
    )
    bapi_log.warning(
        f"event=gaia_captcha_stats exits={len(_EXIT_STATS)} devices={len(_DEVICE_STATS)} "
        f"register_ok={total.register_ok} "
        f"captcha_unresolvable={total.unresolvable} "
        f"captcha_unavailable={total.unavailable} "
        f"register_net_err={total.network_error} "
        f"token_ok={total.token_ok} token_failed={total.token_failed} "
        f"top_unresolvable_exits=[{exit_detail}] "
        f"top_unresolvable_devices=[{device_detail}]"
    )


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
        return
    decision = _aggregated(event, "fail", str(code), str(message)[:64])
    if decision.allowed:
        bapi_log.warning(f"{line} suppressed={decision.suppressed}")
    else:
        bapi_log.debug(f"{line}（已在窗口内聚合）")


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
    on_exit_unavailable: Callable[[str], Awaitable[None]] | None = None,
) -> GeetestRegInfo | bool:
    """向 gaia-vgate 申请极验挑战。

    :param v_voucher: -352 响应头 ``x-bili-gaia-vvoucher`` 里的 voucher（一次性）
    :param h5_ua: h5（App WebView）UA，``statistics.version`` 会与它对齐
    :param ori: 兼容旧签名，参考来源现由 ``CONFIG.gaia_register.referer`` 统一控制
    :param ref: 兼容旧签名，同上
    :param identity: 设备身份（必须与触发 -352 的请求同源）
    :param request_conf: 通道配置；``pinned_proxy`` / ``session_key`` 用于「同出口同会话」
    :param on_exit_unavailable: 收到 ``code=0`` 但**没有 geetest**（服务端明确不下发
        挑战）时回调，参数是本次出口串；调用方据此对该出口做阶梯冷却。
        这是唯一「该出口无法通过 captcha 解除风控」的信号，网络超时不会回调。
    :raises CaptchaUnresolvableError: ``code=0`` 且无 geetest（硬拒绝）。
        该 voucher 已按「收到响应」消费、不会重试；调用方不得再循环 register。
    """
    resolved = resolve_identity_from_ua(
        h5_ua, _identity_of(identity, buvid=buvid, ticket=ticket, version=version)
    )
    exit_key = _exit_label(request_conf)
    exit_stats = _exit_stats(exit_key)
    device_stats = _device_stats(resolved.buvid)
    max_attempts = max(1, int(CONFIG.gaia_register.voucher_max_attempts))
    if CONFIG.gaia_register.voucher_single_use:
        if _voucher_consumed(v_voucher):
            # 已收到过响应 = 服务端已消费，再发一次必然 100000：直接跳过，别刷日志
            decision = _aggregated("gaia_register_skip", "voucher_used")
            line = (
                f"event=gaia_register_skip reason=voucher_used "
                f"voucher={_log_prefix(v_voucher)} "
                f"version={resolved.version or '-'} exit={mask_text(exit_key)}"
            )
            if decision.allowed:
                bapi_log.warning(f"{line} suppressed={decision.suppressed}")
            else:
                bapi_log.debug(f"{line}（已在窗口内聚合）")
            _log_captcha_stats_if_due()
            return False
        tried = _voucher_attempts(v_voucher)
        if tried >= max_attempts:
            # 网络层失败允许重试一次，但不能无限重放同一张 voucher
            decision = _aggregated("gaia_register_skip", "voucher_attempts_exhausted")
            line = (
                f"event=gaia_register_skip reason=voucher_attempts_exhausted "
                f"voucher={_log_prefix(v_voucher)} tried={tried}/{max_attempts} "
                f"version={resolved.version or '-'} exit={mask_text(exit_key)}"
            )
            if decision.allowed:
                bapi_log.warning(f"{line} suppressed={decision.suppressed}")
            else:
                bapi_log.debug(f"{line}（已在窗口内聚合）")
            _log_captcha_stats_if_due()
            return False
        _note_voucher_attempt(v_voucher)
    snapshot = build_register_snapshot(
        v_voucher=v_voucher, identity=resolved, h5_ua=h5_ua
    )
    try:
        resp_json = await request_with_proxy_internal.request_with_proxy(
            method="POST",
            url=snapshot.url,
            data=list(snapshot.params),
            headers=dict(snapshot.headers),
            request_conf=request_conf,
        )
    except Exception as net_err:
        # 网络层失败（超时 / 连接失败）不代表服务端已消费 voucher：
        # 不标记 used，下一次尝试（受 voucher_max_attempts 约束）可以重发同一张。
        exit_stats.network_error += 1
        device_stats.unavailable += 1
        decision = _aggregated("gaia_register", "network_error", type(net_err).__name__)
        line = (
            f"event=gaia_register_network_error voucher={_log_prefix(v_voucher)} "
            f"exit={mask_text(exit_key)} attempts={_voucher_attempts(v_voucher)}/{max_attempts} "
            f"err={type(net_err).__name__}: {net_err}"
            f"（未收到响应，允许重试同一 voucher）"
        )
        if decision.allowed:
            bapi_log.warning(f"{line} suppressed={decision.suppressed}")
        else:
            bapi_log.debug(f"{line}（已在窗口内聚合）")
        _log_captcha_stats_if_due()
        raise
    # 收到响应 = voucher 已被服务端消费，之后同 voucher 不再发送
    _mark_voucher_used(v_voucher)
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
        exit_stats.unavailable += 1
        device_stats.unavailable += 1
        _log_captcha_stats_if_due()
        return False
    if not geetest:
        # 硬拒绝：服务端明确不下发挑战，captcha 无法解除该（出口 + 设备 + 指纹）风控。
        # 统计单独归类为 captcha_unresolvable，并且**不重试同一 voucher**（已按响应消费）。
        exit_stats.unresolvable += 1
        device_stats.unresolvable += 1
        decision = _aggregated("gaia_register", "no_geetest")
        line = (
            f"event=gaia_register_no_geetest captcha_unresolvable=True "
            f"该风控无法通过 captcha 解除：voucher={_log_prefix(v_voucher)} "
            f"code={code} msg={message} exit={mask_text(exit_key)} "
            f"buvid={mask_text(resolved.buvid) or '-'} "
            f"exit_unresolvable_total={exit_stats.unresolvable} "
            f"device_unresolvable_total={device_stats.unresolvable}"
        )
        if decision.allowed:
            bapi_log.warning(f"{line} suppressed={decision.suppressed}")
        else:
            bapi_log.debug(f"{line}（已在窗口内聚合）")
        if on_exit_unavailable is not None:
            try:
                # 只冷却出口（阶梯）；设备是否剔除由调用方按「多出口前缀命中」判定
                await on_exit_unavailable(request_conf.pinned_proxy or "")
            except Exception as hook_err:  # noqa: BLE001 冷却失败不能挡住硬拒绝
                hook_decision = _aggregated("gaia_register", "no_geetest_hook_failed")
                hook_line = (
                    f"event=gaia_register_no_geetest_hook_failed "
                    f"exit={mask_text(exit_key)} "
                    f"err={type(hook_err).__name__}: {hook_err}"
                )
                if hook_decision.allowed:
                    bapi_log.warning(f"{hook_line} suppressed={hook_decision.suppressed}")
                else:
                    bapi_log.debug(f"{hook_line}（已在窗口内聚合）")
        _log_captcha_stats_if_due()
        raise CaptchaUnresolvableError(
            f"gaia register 硬拒绝（code=0 但无 geetest）："
            f"exit={mask_text(exit_key)} buvid={mask_text(resolved.buvid) or '-'} "
            f"voucher={_log_prefix(v_voucher)} code={code} msg={message}",
            exit_key=request_conf.pinned_proxy or "",
            buvid=resolved.buvid,
        )
    exit_stats.register_ok += 1
    _log_captcha_stats_if_due()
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
    exit_status = _exit_stats(_exit_label(request_conf))
    device_status = _device_stats(resolved.buvid)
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
    if ok:
        exit_status.token_ok += 1
        device_status.token_ok += 1
    else:
        exit_status.token_failed += 1
        device_status.token_failed += 1
    _log_outcome(
        event="gaia_validate",
        snapshot=snapshot,
        identity=resolved,
        request_conf=request_conf,
        ok=ok,
        code=code,
        message=message,
    )
    _log_captcha_stats_if_due()
    return token if ok else ""
