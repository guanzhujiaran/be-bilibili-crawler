"""直播抽奖 REST 客户端（接入微服务 Cookie / 代理体系）。

接口与参数来自 APK 反编译的 Retrofit 声明，见 ``docs/直播抽奖数据爬虫计划书.md``。
本模块是唯一把 HTTP 响应 JSON 转成 Pydantic 模型的地方（边界转换点）。

请求链路与项目其他 B 站 REST 爬虫一致：

``RequestConf(is_use_cookie=True)``
→ ``prepare_request_data()``（Cookie 池：Redis → 内存 → 现场模拟生成）
→ ``request_with_proxy_internal.request_with_proxy()``（代理池 + 风控记账）
→ JSON → Pydantic。
"""

from __future__ import annotations

from typing import Any, TypeVar

from Service.GrpcModule.Grpc.Bapi.RequestHandler import prepare_request_data
from Service.LiveLottery.models import (
    BiliEnvelope,
    LiveAreaListData,
    LiveAreaRef,
    LiveRoomListData,
    LotteryInfoData,
    LotterySnapshot,
    PopularRedPacketPanel,
    RedPacketResult,
)
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.RequestConf import RequestConf
from Utils.代理.redisProxyRequest.RedisRequestProxy import request_with_proxy_internal

T = TypeVar("T")

BASE_URL = "https://api.live.bilibili.com"
PATH_LOTTERY_INFO = "/xlive/lottery-interface/v1/lottery/getLotteryInfo"
PATH_RED_PACKET_RESULT = "/xlive/lottery-interface/v1/red_pocket/get_result"
PATH_POPULAR_RED_PACKET_DETAIL = (
    "/xlive/lottery-interface/v1/popularityRedPocket/RedPocketDetail"
)
# 房间发现（抽奖没有全站 id 列表时的退化方案）
PATH_AREA_LIST = "/xlive/app-interface/v2/index/getAreaList"
PATH_ROOM_LIST = "/room/v1/Area/getRoomList"
RISK_SCOPE = "web:live_lottery"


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
    """只读直播抽奖接口客户端；Cookie 与代理完全复用微服务现有池。"""

    def __init__(self, *, proxy_tier: ProxyTier | None = None) -> None:
        self._proxy_tier = proxy_tier

    def _request_conf(self) -> RequestConf:
        return RequestConf(
            is_use_cookie=True,
            tier=self._proxy_tier,
            risk_scope=RISK_SCOPE,
        )

    async def _fetch(
        self,
        path: str,
        params: tuple[tuple[str, Any], ...],
        model: type[BiliEnvelope[T]],
    ) -> T:
        """唯一的网络→DTO 转换点；响应 dict 不跨越本函数边界。"""
        request_conf = self._request_conf()
        cookie_data, headers = await prepare_request_data(
            request_conf,
            extra_headers={
                "accept": "application/json, text/plain, */*",
                "referer": "https://live.bilibili.com/",
            },
        )
        response = await request_with_proxy_internal.request_with_proxy(
            request_conf=request_conf,
            cookie_data=cookie_data,
            method="GET",
            url=f"{BASE_URL}{path}",
            params=params,
            headers=headers,
        )
        envelope = model.model_validate(response)
        if envelope.risk_controlled:
            raise BiliApiRiskError(envelope.code, envelope.message, path)
        if not envelope.ok:
            raise BiliApiError(envelope.code, envelope.message, path)
        assert envelope.data is not None
        return envelope.data

    async def get_lottery_info(
        self, room_id: int, *, need_guard: bool = True, now: int | None = None
    ) -> LotterySnapshot:
        """采集直播间快照，覆盖金宝箱 / 天选时刻 / 红包。"""
        data = await self._fetch(
            PATH_LOTTERY_INFO,
            (
                ("roomid", room_id),
                ("need_guard", int(need_guard)),
            ),
            BiliEnvelope[LotteryInfoData],
        )
        return LotterySnapshot.from_data(room_id, data, now=now)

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
        """按分区分页取直播间 room_id；返回 room_id 元组。"""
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
            BiliEnvelope[LiveRoomListData],
        )
        return tuple(room.room_id for room in data.rooms if room.room_id > 0)
