"""直播抽奖 REST 客户端（接入微服务 Cookie 体系）。

接口与参数来自 APK 反编译的 Retrofit 声明 + 直播间 Web 前端 JS，见
``docs/直播抽奖数据爬虫计划书.md``。本模块是唯一把 HTTP 响应 JSON 转成
Pydantic 模型的地方（边界转换点）。

实测结论（2026-12-13）：

- App 端 ``getLotteryInfo`` 在当前服务器 IP 上稳定返回 ``-352``，不可用；
- Web 端 ``getLotteryInfoWeb`` 间歇可用（需重试），是金宝箱 / 红包 / 人气红包的唯一来源；
- ``Anchor/Check`` 无需登录、无 ``-352``，是天选时刻的稳定来源；
- 全站房间用 ``/room/v1/Area/getRoomList?parent_area_id=0&area_id=0`` 分页枚举；
- 代理池对直播接口基本不可用；默认出口策略 ``auto``：先走自建 IPv6 出口
  （``local_exit_only``）。412 的根因是请求太频繁，因此 Anchor/Check 按房间节流
  600s；一旦 412 / 专线被隔离，改走公共代理池 slow 档（换 IP + 正常节流），
  **不降级直连**（服务器 IP 稳定 412）；slow 也失败才让爬虫快速跳过房间。

请求链路：

``RequestConf(is_use_cookie=True)``
→ ``prepare_request_data()``（Cookie 池：Redis → 内存 → 现场模拟生成）
→ 自建 IPv6 出口 ``request_with_proxy_internal.request_with_proxy(local_exit_only=True)``
  → 412 / 不可用时改走 ``RequestConf(pool_only=True, tier=SLOW)``
→ JSON → Pydantic。
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Literal, TypeVar

from curl_cffi.requests import AsyncSession

from CONFIG import CONFIG
from dao.commStorageRedisObj import comm_storage_redis_obj
from Service.GrpcModule.Grpc.Bapi.RequestHandler import prepare_request_data
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    Request352Error,
    RequestKnownError,
)
from log.base_log import bapi_log
from Service.LiveLottery.models import (
    AnchorLottery,
    BiliEnvelope,
    LiveAreaListData,
    LiveAreaRef,
    LiveRoomItem,
    LotteryInfoData,
    LotterySnapshot,
    PopularRedPacketPanel,
    RedPacketResult,
)
from Utils.通用.LogAggregator import LogAggregator, LogDecision
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.network_loop import run_on_network_loop
from Utils.代理.mdoel.RequestConf import RequestConf
from Utils.代理.redisProxyRequest.RedisRequestProxy import request_with_proxy_internal
from Utils.加密.wbi加密 import get_wbi_params

T = TypeVar("T")

#: 同类事件日志聚合（-352 / slow 重试 / 房间采集失败）：故障态下防止每房间每条请求刷 WARNING。
_LOG_AGG = LogAggregator()


def _aggregated(*parts: str) -> LogDecision:
    _LOG_AGG.interval = max(
        1.0, float(CONFIG.live_lottery.log_aggregate_interval_seconds)
    )
    return _LOG_AGG.hit(*parts)


def _warn_aggregated(reason: str, line: str) -> None:
    decision = _aggregated("live_lottery", reason)
    if decision.allowed:
        bapi_log.warning(f"{line} suppressed={decision.suppressed}")
    else:
        bapi_log.debug(f"{line}（已在窗口内聚合）")

# 出口策略：auto=自建 IPv6 优先，412/隔离时改走 slow 代理池（不降级直连）；
# ipv6=只走自建 IPv6；direct=只直连；pool=公共代理池
EgressMode = Literal["auto", "ipv6", "direct", "pool"]

# 所有直播抽奖接口共用的请求头（专线 / slow 代理池一致）
_LIVE_EXTRA_HEADERS = {
    "accept": "application/json, text/plain, */*",
    "referer": "https://live.bilibili.com/",
}

BASE_URL = "https://api.live.bilibili.com"
PATH_LOTTERY_INFO = "/xlive/lottery-interface/v1/lottery/getLotteryInfo"
PATH_LOTTERY_INFO_WEB = "/xlive/lottery-interface/v1/lottery/getLotteryInfoWeb"
PATH_ANCHOR_CHECK = "/xlive/lottery-interface/v1/Anchor/Check"
PATH_RED_PACKET_RESULT = "/xlive/lottery-interface/v1/red_pocket/get_result"
PATH_POPULAR_RED_PACKET_DETAIL = (
    "/xlive/lottery-interface/v1/popularityRedPocket/RedPocketDetail"
)
# 用户等级（中奖用户展示用）：web 端卡片接口返回 card.level_info.current_level
URL_USER_CARD = "https://api.bilibili.com/x/web-interface/card"
# 房间发现（抽奖没有全站 id 列表时的退化方案）
PATH_AREA_LIST = "/xlive/app-interface/v2/index/getAreaList"
PATH_ROOM_LIST = "/room/v1/Area/getRoomList"
RISK_SCOPE = "web:live_lottery"
# 全站房间列表实测上限：page_size=99 时 page=250 仍可返回，page=280 为空
SITE_ROOM_MAX_PAGE = 250


class BiliApiError(RuntimeError):
    """B 站 REST 返回业务错误。"""

    def __init__(self, code: int, message: str, path: str) -> None:
        super().__init__(f"{path}: code={code}, message={message}")
        self.code = code
        self.message = message
        self.path = path


class BiliApiRiskError(BiliApiError):
    """风控拦截（如 ``-352``）：Cookie 池 / 出口需要换一个再试。"""


class LiveLotteryExitQuarantined(RuntimeError):
    """专线与 slow 代理池都被 412 拦截 / 不可用：本次快速跳过房间。

    处理顺序是「先降频（Anchor/Check 每房间节流）→ 412 换 slow 代理池重试」；
    只有换 IP 后仍被 412 才抛本异常，让爬虫层跳过房间并记日志。
    绝不降级直连（服务器 IP 稳定 412），也不使用 ``ignore_risk_cooldown`` 硬穿。
    """

    def __init__(self, message: str, *, retry_after_ts: int = 0) -> None:
        super().__init__(message)
        self.retry_after_ts = int(retry_after_ts or 0)


class LiveLotteryClient:
    """只读直播抽奖接口客户端；Cookie 复用微服务现有池。

    默认 ``egress_mode=auto``：先走自建 IPv6 出口，412 / 隔离时改走 slow 代理池；
    不降级直连（服务器 IP 对直播接口稳定 412）。
    """

    def __init__(
        self,
        *,
        proxy_tier: ProxyTier | None = None,
        egress_mode: EgressMode = "auto",
    ) -> None:
        self._proxy_tier = proxy_tier
        self._egress_mode = egress_mode

    def _request_conf(self, *, local_exit_only: bool = False) -> RequestConf:
        return RequestConf(
            is_use_cookie=True,
            tier=self._proxy_tier,
            risk_scope=RISK_SCOPE,
            local_exit_only=local_exit_only,
            # 直播抽奖绝不硬穿风控冷却：专线被隔离时换 slow 代理池，不绕过冷却
            ignore_risk_cooldown=False,
            # local_exit_only 本身已豁免节流；显式打开便于日志语义一致
            skip_throttle=local_exit_only,
        )

    async def _prepare(
        self, *, local_exit_only: bool
    ) -> tuple[RequestConf, Any, dict[str, str]]:
        """准备 Cookie / TLS 会话；IPv6 自建出口的 Cookie 必须同出口取证。"""
        request_conf = self._request_conf(local_exit_only=local_exit_only)
        cookie_data, headers = await prepare_request_data(
            request_conf, extra_headers=_LIVE_EXTRA_HEADERS
        )
        return request_conf, cookie_data, headers

    @staticmethod
    def _is_412(response: dict[str, Any]) -> bool:
        """识别「请求太频繁」的 412（兼容数值 / 字符串 / -412 三种形态）。"""
        return str(response.get("code", "")).lstrip("-") == "412"

    @staticmethod
    def _is_352(response: dict[str, Any]) -> bool:
        """识别风控挑战 -352（兼容数值 / 字符串 / -352 三种形态）。"""
        return str(response.get("code", "")).lstrip("-") == "352"

    async def _request_by_pool_slow(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
    ) -> dict[str, Any]:
        """412 / 专线隔离后改用公共代理池 slow 档请求（换 IP + 正常节流）。

        ``pool_only=True`` 保证不再碰自建出口；``tier=SLOW`` 走已验证代理 +
        低速探测；不打开 ``ignore_risk_cooldown``（不硬穿任何出口的冷却）。
        """
        request_conf = RequestConf(
            is_use_cookie=True,
            tier=ProxyTier.SLOW,
            pool_only=True,
            risk_scope=RISK_SCOPE,
            ignore_risk_cooldown=False,
            # 保留业务请求的浏览路径模拟 / 随机节流，进一步降低 412 概率
            skip_throttle=False,
        )
        cookie_data, headers = await prepare_request_data(
            request_conf, extra_headers=_LIVE_EXTRA_HEADERS
        )
        return await request_with_proxy_internal.request_with_proxy(
            request_conf=request_conf,
            cookie_data=cookie_data,
            method="GET",
            url=f"{BASE_URL}{path}",
            params=params,
            headers=headers,
        )

    async def _request_by_self_built_exit(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
    ) -> dict[str, Any]:
        """走自建 IPv6 出口（CONFIG.custom_proxy），不降级到公共代理池。"""
        request_conf, cookie_data, headers = await self._prepare(local_exit_only=True)
        return await request_with_proxy_internal.request_with_proxy(
            request_conf=request_conf,
            cookie_data=cookie_data,
            method="GET",
            url=f"{BASE_URL}{path}",
            params=params,
            headers=headers,
        )

    async def _request_direct(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
    ) -> dict[str, Any]:
        """直连（不走任何代理），复用 Cookie 池的 Cookie / UA。

        ``curl_cffi.AsyncSession`` 必须在网络 I/O 循环里创建 / 使用 / 关闭：
        放在主事件循环会把 libcurl multi 的 socket 回调挂到主循环上（event_loop_stall）。
        """
        _, _, headers = await self._prepare(local_exit_only=False)
        result = await run_on_network_loop(
            self._direct_get(f"{BASE_URL}{path}", dict(params), headers)
        )
        if result.status_code != 200:
            raise BiliApiError(result.status_code, f"http {result.status_code}", path)
        return result.json()

    @staticmethod
    async def _direct_get(
        url: str, params: dict[str, Any], headers: dict[str, str]
    ) -> Any:
        """实际直连请求体：由 ``run_on_network_loop`` 调度到网络循环执行。"""
        async with AsyncSession(impersonate="chrome") as session:
            return await session.get(
                url,
                params=params,
                headers=headers,
                timeout=15,
            )

    async def _request_json(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
    ) -> dict[str, Any]:
        """底层请求入口：-352 的处置收敛到 ``_request_json_once`` 内部换出口。

        2026-12-17 事故：出口级 -352 时这里在同一出口重试 3 次（4583 次/25h），
        对一个「换个 ip」的风控响应毫无意义。现在：

        - 出口级 -352：``_request_json_once`` 直接改走 slow 代理池（换 ip + 节流），
          不再同一出口退避重试；仍失败只抛风控错误，交给 ``collect_snapshot``
          保留 Anchor 数据，不触发整轮隔离；
        - 请求级 -352（``x-rid-result`` 非 0）：不重试、不换出口、不熔断本轮。

        这里只保留一层薄封装，避免任何「同出口重试」语义再次被加回来。
        """
        return await self._request_json_once(path, params)

    async def _request_json_once(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
    ) -> dict[str, Any]:
        """单次请求：按 ``egress_mode`` 选择出口，返回原始 JSON。

        - ``auto``（默认）：先走自建 IPv6；专线不可用、响应 ``code=412`` 或
          **出口级 -352**（``x-rid-result=0``，响应体「换个ip」）时改用公共代理池
          slow 档（换 IP + 正常节流），**不降级直连**；请求级 -352
          （``x-rid-result`` 非 0）换出口无意义，立即抛出、不重试；
          slow 仍 412 / 无可用代理才抛 :class:`LiveLotteryExitQuarantined`。
        - ``ipv6``：只走自建 IPv6，不做任何降级；
        - ``direct``：只直连；
        - ``pool``：公共代理池，按 ``proxy_tier`` 取代理。
        """
        used_slow = False
        try:
            if self._egress_mode == "pool":
                request_conf, cookie_data, headers = await self._prepare(
                    local_exit_only=False
                )
                response = await request_with_proxy_internal.request_with_proxy(
                    request_conf=request_conf,
                    cookie_data=cookie_data,
                    method="GET",
                    url=f"{BASE_URL}{path}",
                    params=params,
                    headers=headers,
                )
            elif self._egress_mode == "direct":
                response = await self._request_direct(path, params)
            else:
                try:
                    response = await self._request_by_self_built_exit(path, params)
                except Request352Error as error:
                    # -352 分两类，按响应头 x-rid-result 区分（见 RedisRequestProxy）：
                    # - 请求级（非 0）：签名 / 公共参数错误，换出口无意义，直接抛出；
                    # - 出口级（0 / 空）：「换个ip」风控，改走 slow 池换出口，
                    #   绝不降级直连、不硬穿 risk cooldown。
                    rid_result = str(getattr(error, "rid_result", "") or "") or "-"
                    if bool(getattr(error, "request_level", False)):
                        _warn_aggregated(
                            "352_request_level",
                            f"event=live_lottery_352_request_level path={path} "
                            f"x-rid-result={rid_result} "
                            f"（请求级签名/参数失败，不换出口、不重试）",
                        )
                        raise
                    if self._egress_mode == "ipv6":
                        raise
                    _warn_aggregated(
                        "352_exit_switch",
                        f"event=live_lottery_352_exit_switch path={path} "
                        f"x-rid-result={rid_result} "
                        f"（出口级风控，自建出口 → slow 池换 ip，不降级直连）",
                    )
                    response = await self._slow_after_egress_failure(
                        path, params, error
                    )
                    used_slow = True
                except (RequestKnownError, asyncio.TimeoutError) as error:
                    # 专线不可用（含风控隔离 / 冷却）：换 slow 代理池，不降级直连
                    if self._egress_mode == "ipv6":
                        raise
                    response = await self._slow_after_egress_failure(path, params, error)
                    used_slow = True
                else:
                    if self._is_412(response):
                        # 412 = 请求太频繁；同一房间已由 Anchor/Check 节流降频，
                        # 这里再换一条 slow 代理（新 IP + 浏览路径节流）重试。
                        if self._egress_mode == "ipv6":
                            raise BiliApiError(412, "code=412（请求太频繁）", path)
                        response = await self._slow_after_egress_failure(
                            path, params, None
                        )
                        used_slow = True
                    elif self._is_352(response):
                        # 响应体里的 -352（「换个ip」）：同样按出口级处理，换 slow 池。
                        # 请求级失败会由 RedisRequestProxy 抛 Request352Error 走上面的分支，
                        # 能走到这里的 body -352 都是出口/Cookie 级，换 ip 才有意义。
                        if self._egress_mode == "ipv6":
                            raise BiliApiRiskError(-352, str(response), path)
                        _warn_aggregated(
                            "352_exit_switch",
                            f"event=live_lottery_352_exit_switch path={path} "
                            f"source=response_body "
                            f"（出口级 -352，自建出口 → slow 池换 ip）",
                        )
                        response = await self._slow_after_egress_failure(
                            path, params, None
                        )
                        used_slow = True
                if used_slow and self._is_412(response):
                    # slow 代理也吃到 412：说明不是单 IP 频率问题，快速跳过房间，
                    # 由 crawler 记事件 / 熔断本轮，不再继续加重接口压力。
                    raise LiveLotteryExitQuarantined(
                        f"专线与 slow 代理池均被 412 拦截（{RISK_SCOPE}）：{path}"
                    )
        except Request352Error as error:
            # 352 分类：请求级签名/参数失败标记 request_level（不重试、不熔断）；
            # 出口级 -352 已在上面的 auto 分支换过 slow 出口，仍失败就交回
            # collect_snapshot 保留 Anchor 数据，不再同出口重试。
            risk_error = BiliApiRiskError(-352, str(error), path)
            if bool(getattr(error, "request_level", False)):
                risk_error.request_level = True
            if getattr(error, "rid_result", ""):
                risk_error.rid_result = error.rid_result
            raise risk_error from error
        if not isinstance(response, dict):
            raise BiliApiError(-1, f"非 JSON 对象响应: {type(response).__name__}", path)
        if self._is_352(response):
            message = str(response.get("message") or response.get("msg") or "-352")
            raise BiliApiRiskError(-352, message, path)
        return response

    async def _slow_after_egress_failure(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
        cause: BaseException | None,
    ) -> dict[str, Any]:
        """专线失败后改走 slow 代理池；slow 也不可用则交回爬虫快速跳过。"""
        _warn_aggregated(
            "slow_retry",
            f"event=live_lottery_slow_retry path={path} "
            f"cause={type(cause).__name__ if cause else 'code=412'} "
            f"（不降级直连、不硬穿风控冷却）",
        )
        try:
            return await self._request_by_pool_slow(path, params)
        except Request352Error:
            # 请求级 -352 不是「slow 代理池不可用」：不能让上层把它当出口隔离熔断
            raise
        except (RequestKnownError, asyncio.TimeoutError) as error:
            retry_after = int(getattr(cause, "retry_after_ts", 0) or 0) or int(
                getattr(error, "retry_after_ts", 0) or 0
            )
            raise LiveLotteryExitQuarantined(
                f"专线失效且 slow 代理池也不可用：{error}",
                retry_after_ts=retry_after,
            ) from error

    async def _fetch(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
        model: type[BiliEnvelope[T]],
    ) -> T:
        """唯一的网络→DTO 转换点；响应 dict 不跨越本函数边界。"""
        envelope = model.model_validate(await self._request_json(path, params))
        if envelope.risk_controlled:
            raise BiliApiRiskError(envelope.code, envelope.message, path)
        if not envelope.ok:
            raise BiliApiError(envelope.code, envelope.message, path)
        assert envelope.data is not None
        return envelope.data

    async def _fetch_optional(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
        model: type[BiliEnvelope[T]],
    ) -> T | None:
        """同 ``_fetch``，但允许 ``data=null``（如 Anchor/Check 无抽奖时）。"""
        envelope = model.model_validate(await self._request_json(path, params))
        if envelope.risk_controlled:
            raise BiliApiRiskError(envelope.code, envelope.message, path)
        if envelope.code != 0:
            raise BiliApiError(envelope.code, envelope.message, path)
        return envelope.data

    async def get_lottery_info(
        self, room_id: int, *, need_guard: bool = True, now: int | None = None
    ) -> LotterySnapshot:
        """App 端 ``getLotteryInfo``（保留兼容；实测当前 IP 稳定 -352）。"""
        data = await self._fetch(
            PATH_LOTTERY_INFO,
            (
                ("roomid", room_id),
                ("need_guard", int(need_guard)),
            ),
            BiliEnvelope[LotteryInfoData],
        )
        return LotterySnapshot.from_data(room_id, data, now=now)

    async def get_lottery_info_web(
        self, room_id: int, *, need_guard: bool = True, now: int | None = None
    ) -> LotterySnapshot:
        """Web 端 ``getLotteryInfoWeb``：金宝箱 / 红包 / 人气红包的唯一来源。

        参数来自 2026-12-16 真实浏览器抓包：
        ``roomid`` + ``need_guard`` + ``web_location=444.8`` + WBI 签名
        ``w_rid`` / ``wts``（``referer`` 必须为 live.bilibili.com）。
        缺签名或签名错误会返回 -352（响应头 ``x-rid-result`` 非 0），
        属于请求级校验失败而非出口风控。
        """
        params: dict[str, Any] = {
            "roomid": room_id,
            "need_guard": "true" if need_guard else "false",
            "web_location": "444.8",
        }
        params.update(await get_wbi_params(params))
        data = await self._fetch(
            PATH_LOTTERY_INFO_WEB,
            tuple(params.items()),
            BiliEnvelope[LotteryInfoData],
        )
        return LotterySnapshot.from_data(room_id, data, now=now)

    async def check_anchor_lottery(
        self, room_id: int, *, throttled: bool = True
    ) -> AnchorLottery | None:
        """``Anchor/Check``：天选时刻来源（无需登录，无 -352）。

        412 的根因是请求太频繁，因此采集路径按房间做最小间隔节流：
        窗口内直接返回 ``None``（Web 响应里的 anchor 仍会被保留）。
        Redis 故障时降级为不节流，不阻断采集。

        :param throttled: 采集传 ``True``；开奖回查传 ``False``，避免拖慢中奖回写。
        """
        cfg = CONFIG.live_lottery
        if throttled and cfg.anchor_check_interval_seconds > 0:
            key = f"{cfg.anchor_check_key_prefix}{room_id}"
            try:
                if await comm_storage_redis_obj.get_val(key):
                    return None
                # 请求前落键：无论本次成功失败，窗口内都不再重复打接口（降频是目的）
                await comm_storage_redis_obj.set_val_with_ttl(
                    key, "1", cfg.anchor_check_interval_seconds
                )
            except Exception as error:  # noqa: BLE001
                _warn_aggregated(
                    "anchor_throttle_failed",
                    f"event=live_anchor_throttle_failed room={room_id} "
                    f"error={type(error).__name__}: {error}（降级为不节流）",
                )
        return await self._fetch_optional(
            PATH_ANCHOR_CHECK,
            (("roomid", room_id),),
            BiliEnvelope[AnchorLottery],
        )

    async def get_user_level(self, uid: int) -> int:
        """查询 B 站用户等级（LV）；失败返回 0，不阻断中奖回写。"""
        if uid <= 0:
            return 0
        # x/web-interface/card 需要 WBI 鉴权：mid + w_rid + wts
        # 自建出口被 -352 时换公共池/直连再试一次，仍失败返回 0
        for local_exit_only in (True, False):
            try:
                params: dict[str, int | str] = {"mid": uid}
                params.update(await get_wbi_params(params))
                request_conf, cookie_data, headers = await self._prepare(
                    local_exit_only=local_exit_only
                )
                data = await request_with_proxy_internal.request_with_proxy(
                    request_conf=request_conf,
                    cookie_data=cookie_data,
                    method="GET",
                    url=URL_USER_CARD,
                    params=tuple(params.items()),
                    headers=headers,
                )
                if not isinstance(data, dict) or data.get("code") != 0:
                    continue
                card = (data.get("data") or {}).get("card") or {}
                level = (card.get("level_info") or {}).get("current_level")
                if level:
                    return int(level)
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
        return 0

    async def collect_snapshot(
        self, room_id: int, *, need_guard: bool = True
    ) -> LotterySnapshot:
        """组合采集：Web（主数据源）+ Anchor/Check（可选补充）。

        - 专线被风控隔离时上抛 :class:`LiveLotteryExitQuarantined`，让爬虫快速跳过；
        - Anchor/Check 失败只告警，不中断 Web 采集与落库（它是可选项）；
        - Web 业务错误（含 -352 风控）保留已拿到的 Anchor 结果；
        - 两个来源**都报错**才抛业务错误，避免用空快照覆盖上一次的 Redis 数据。
        """
        anchor: AnchorLottery | None = None
        anchor_failed = False
        try:
            anchor = await self.check_anchor_lottery(room_id)
        except LiveLotteryExitQuarantined:
            raise
        except (BiliApiError, Request352Error, RequestKnownError, asyncio.TimeoutError) as error:
            anchor_failed = True
            _warn_aggregated(
                "snapshot_anchor_failed",
                f"event=live_snapshot_anchor_failed room={room_id} "
                f"error={type(error).__name__}: {error}"
                f"（Anchor/Check 为可选项，继续采集 Web）",
            )
        web: LotterySnapshot | None = None
        web_failed = False
        try:
            web = await self.get_lottery_info_web(room_id, need_guard=need_guard)
        except LiveLotteryExitQuarantined:
            raise
        except (BiliApiError, Request352Error, RequestKnownError, asyncio.TimeoutError) as error:
            web_failed = True
            _warn_aggregated(
                "snapshot_web_failed",
                f"event=live_snapshot_web_failed room={room_id} "
                f"error={type(error).__name__}: {error}"
                f"（保留已采集的 Anchor 结果）",
            )
        if anchor_failed and web_failed:
            raise BiliApiError(-1, "Anchor/Check 与 Web 采集均失败", "collect_snapshot")
        return LotterySnapshot(
            room_id=room_id,
            captured_at=int(time.time()),
            gold_box=web.gold_box if web is not None else None,
            anchor=anchor or (web.anchor if web is not None else None),
            red_packet=web.red_packet if web is not None else None,
            popular_red_packets=(
                web.popular_red_packets if web is not None else []
            ),
        )


    async def get_red_packet_result(self, lottery_id: int, server_hash: int) -> RedPacketResult:
        """查询已参与红包的抽奖结果（只读）。"""
        return await self._fetch(
            PATH_RED_PACKET_RESULT,
            (("id", lottery_id), ("serverHash", server_hash)),
            BiliEnvelope[RedPacketResult],
        )

    async def get_popular_red_packet_detail(
        self, room_id: int, ruid: int, rp_type: int
    ) -> PopularRedPacketPanel:
        """查询人气红包面板配置（只读）。"""
        return await self._fetch(
            PATH_POPULAR_RED_PACKET_DETAIL,
            (
                ("room_id", room_id),
                ("ruid", ruid),
                ("rp_type", rp_type),
            ),
            BiliEnvelope[PopularRedPacketPanel],
        )

    async def list_areas(self) -> tuple[LiveAreaRef, ...]:
        """取一级直播主分区（``parent_area_id=主分区 id``、``area_id=0``）；用于房间发现。

        只返回 13 个真实主分区，跳过 ``id=0 推荐`` 聚合组与重复子分区：
        ``getRoomList(area_id=0)`` 本身就覆盖该主分区下全部子分区房间。
        """
        data = await self._fetch(
            PATH_AREA_LIST, (), BiliEnvelope[LiveAreaListData]
        )
        return data.flatten()

    async def list_area_rooms(
        self,
        parent_area_id: int,
        area_id: int,
        *,
        page: int,
        page_size: int,
        sort_type: str,
    ) -> tuple[int, ...]:
        """按分区分页取直播间 room_id；返回 room_id 元组。

        ``data`` 是**裸数组**（不是 ``{"list": [...], "has_more": 0}``），实测
        2026-12-13 生产响应：``{"code":0,"msg":"success","data":[{roomid,...}]}``。
        循环终止由「本页返回空」决定，不依赖 ``has_more``。
        """
        data = await self._fetch(
            PATH_ROOM_LIST,
            (
                ("parent_area_id", parent_area_id),
                ("cate_id", 0),
                ("area_id", area_id),
                ("sort_type", sort_type),
                ("page", page),
                ("page_size", page_size),
            ),
            BiliEnvelope[list[LiveRoomItem]],
        )
        return tuple(room.room_id for room in data if room.room_id > 0)

    async def list_site_rooms(
        self,
        *,
        page: int,
        page_size: int = 99,
        sort_type: str = "online",
    ) -> tuple[int, ...]:
        """全站直播间分页（``parent_area_id=0&area_id=0``，data 为裸列表）。

        实测：``page_size<=99`` 按请求数量返回；``>=100`` 会降级为 20；
        ``page_size=99`` 时 page<=250 仍有数据，page>=280 为空。
        """
        data = await self._fetch(
            PATH_ROOM_LIST,
            (
                ("parent_area_id", 0),
                ("cate_id", 0),
                ("area_id", 0),
                ("sort_type", sort_type),
                ("page", page),
                ("page_size", page_size),
            ),
            BiliEnvelope[list[LiveRoomItem]],
        )
        return tuple(room.room_id for room in data if room.room_id > 0)

