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
  （``local_exit_only``），失败再降级直连，**不使用公共代理池**。

请求链路：

``RequestConf(is_use_cookie=True)``
→ ``prepare_request_data()``（Cookie 池：Redis → 内存 → 现场模拟生成）
→ 自建 IPv6 出口 ``request_with_proxy_internal.request_with_proxy(local_exit_only=True)``
   或直连 ``curl_cffi``
→ JSON → Pydantic。
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Literal, TypeVar

from curl_cffi.requests import AsyncSession

from Service.GrpcModule.Grpc.Bapi.RequestHandler import prepare_request_data
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    Request352Error,
    RequestKnownError,
)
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
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.RequestConf import RequestConf
from Utils.代理.redisProxyRequest.RedisRequestProxy import request_with_proxy_internal
from Utils.加密.wbi加密 import get_wbi_params

T = TypeVar("T")

# 出口策略：auto=自建 IPv6 优先、失败降级直连（不碰公共代理池）；
# ipv6=只走自建 IPv6；direct=只直连；pool=公共代理池（旧行为，仅应急）
EgressMode = Literal["auto", "ipv6", "direct", "pool"]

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


class LiveLotteryClient:
    """只读直播抽奖接口客户端；Cookie 复用微服务现有池。

    默认 ``egress_mode=auto``：先走自建 IPv6 出口，失败降级直连；
    不使用公共代理池（``pool`` 仅保留作应急）。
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
            # local_exit_only 本身已豁免节流；显式打开便于日志语义一致
            skip_throttle=local_exit_only,
        )

    async def _prepare(
        self, *, local_exit_only: bool
    ) -> tuple[RequestConf, Any, dict[str, str]]:
        """准备 Cookie / TLS 会话；IPv6 自建出口的 Cookie 必须同出口取证。"""
        request_conf = self._request_conf(local_exit_only=local_exit_only)
        cookie_data, headers = await prepare_request_data(
            request_conf,
            extra_headers={
                "accept": "application/json, text/plain, */*",
                "referer": "https://live.bilibili.com/",
            },
        )
        return request_conf, cookie_data, headers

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
        """直连（不走任何代理），复用 Cookie 池的 Cookie / UA。"""
        _, _, headers = await self._prepare(local_exit_only=False)
        async with AsyncSession(impersonate="chrome") as session:
            result = await session.get(
                f"{BASE_URL}{path}",
                params=dict(params),
                headers=headers,
                timeout=15,
            )
        if result.status_code != 200:
            raise BiliApiError(result.status_code, f"http {result.status_code}", path)
        return result.json()

    async def _request_json(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
    ) -> dict[str, Any]:
        """底层请求：按 ``egress_mode`` 选择出口，返回原始 JSON。

        - ``auto``（默认）：先自建 IPv6，失败（出口不可用 / 网络 / -352）降级直连；
        - ``ipv6``：只走自建 IPv6；
        - ``direct``：只直连；
        - ``pool``：公共代理池（旧行为，仅应急）。
        """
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
            except (RequestKnownError, asyncio.TimeoutError):
                if self._egress_mode == "ipv6":
                    raise
                # auto：自建出口失败，直连兜底；不碰公共代理池
                response = await self._request_direct(path, params)
        if not isinstance(response, dict):
            raise BiliApiError(-1, f"非 JSON 对象响应: {type(response).__name__}", path)
        return response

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

        参数与直播间前端 JS 保持一致（``need_guard=true``）。接口会间歇返回
        ``-352``，调用方需按风控错误处理（下一轮或退避后重试）。
        """
        data = await self._fetch(
            PATH_LOTTERY_INFO_WEB,
            (
                ("roomid", room_id),
                ("need_guard", "true" if need_guard else "false"),
            ),
            BiliEnvelope[LotteryInfoData],
        )
        return LotterySnapshot.from_data(room_id, data, now=now)

    async def check_anchor_lottery(self, room_id: int) -> AnchorLottery | None:
        """``Anchor/Check``：天选时刻的稳定来源（无需登录，无 -352）。

        无抽奖时 ``data=null``；有抽奖时返回完整天选数据（``id`` 即抽奖 id）。
        """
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
        """组合采集：Anchor/Check（稳定）+ getLotteryInfoWeb（间歇可用）。

        Web 端业务错误（含 -352 风控）时保留 Anchor 结果，不让整次采集失败；
        Anchor 失败（如 Cookie/网络异常）仍然抛出，交给爬虫框架重试。
        """
        anchor = await self.check_anchor_lottery(room_id)
        try:
            web = await self.get_lottery_info_web(room_id, need_guard=need_guard)
        except (BiliApiError, Request352Error):
            # Web 端业务错误（含 -352 风控）不丢弃已拿到的 Anchor 结果
            web = None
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
        """取直播分区树并摊平为 (parent_id, area_id)；用于房间发现。"""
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

