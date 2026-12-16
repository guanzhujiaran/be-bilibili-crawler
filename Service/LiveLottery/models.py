"""直播抽奖数据模型。

字段规则来自 APK 反编译产物：

- ``work/out/java78/sources/com/bilibili/bililive/videoliveplayer/net/beans/lottery/LiveRoomLotteryInfo.java``
- ``.../livebox/BiliLiveboxStatus.java``、``.../BiliLiveBoxRoundInfo.java``
- ``.../lottery/LiveAnchorLottery.java``、``.../LiveRoomRedPacketLotteryInfo.java``
- ``.../lottery/LivePopularRedPacketLotteryInfo.java``

所有时间字段统一为秒级 int 时间戳（或秒数），见 ``.codebuddy/rules/unix-timestamp.mdc``。
本模块只做字段映射，不触发任何 IO。
"""

from __future__ import annotations

import time
from enum import StrEnum
from typing import Annotated, Generic, TypeVar

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator

T = TypeVar("T")


def _cents_or_zero(value: object) -> int:
    """金额字段容错：单位是分，服务端可能给 int / 字符串 / 小数。"""
    if value is None or value == "":
        return 0
    try:
        return int(round(float(value)))
    except (TypeError, ValueError):
        return 0


#: 以「分」为单位的金额字段；对外换算成元时 ÷100
AwardCents = Annotated[int, BeforeValidator(_cents_or_zero)]


class LiveLotteryType(StrEnum):
    """直播抽奖类型；与 ``t_live_lottery.lottery_type`` 一致。"""

    GOLD_BOX = "gold_box"
    ANCHOR = "anchor"
    RED_POCKET = "red_pocket"
    POPULAR_RED_POCKET = "popular_red_pocket"


class BiliModel(BaseModel):
    """所有直播抽奖 DTO 的基类：容忍服务端新增字段，同时允许按字段名构造。"""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")


class BiliEnvelope(BiliModel, Generic[T]):
    """B 站 REST 通用外层响应；``data`` 在客户端边界处一次转成具体模型。"""

    code: int
    message: str = ""
    ttl: int = 1
    data: T | None = None

    @property
    def ok(self) -> bool:
        return self.code == 0 and self.data is not None

    @property
    def risk_controlled(self) -> bool:
        return self.code in (-352, -403)


class GoldBoxRound(BiliModel):
    """金宝箱单轮次；``start_time`` / ``end_time`` 均为秒级时间戳。"""

    round_num: int = Field(alias="round_num")
    start_time: int = Field(alias="join_start_time")
    end_time: int = Field(alias="join_end_time")
    status: int = -999

    @property
    def is_joined(self) -> bool:
        return self.status == 1

    def has_started(self, now: int | None = None) -> bool:
        return (time.time() if now is None else now) >= self.start_time

    def has_ended(self, now: int | None = None) -> bool:
        return (time.time() if now is None else now) >= self.end_time


class GoldBoxStatus(BiliModel):
    """直播间金宝箱状态（JSON 字段 ``activity_box``）。"""

    activity_id: int = Field(default=0, alias="activity_id")
    title: str = ""
    activity_pic: str = ""
    background: str = ""
    jump_url: str = ""
    title_color: str = ""
    closeable: int = 0
    weight: int = 0
    current_round: int = 0
    rounds: list[GoldBoxRound] = Field(default_factory=list, alias="typeB")

    @field_validator("rounds", mode="before")
    @classmethod
    def _none_to_empty_list(cls, value):
        """Web 端未配置轮次时可能返回 ``typeB: null``。"""
        return value or []

    def current_round_info(self) -> GoldBoxRound | None:
        for item in self.rounds:
            if item.round_num == self.current_round:
                return item
        return None

    @property
    def active(self) -> bool:
        return bool(self.rounds) and self.current_round_info() is not None


class AnchorLotteryAwardUser(BiliModel):
    """天选时刻中奖用户。"""

    uid: int = Field(default=0, alias="uid")
    uname: str = ""
    face: str = ""
    level: int = 0


class AnchorLottery(BiliModel):
    """天选时刻 / 主播抽奖（JSON 字段 ``anchor``）。"""

    id: int = 0
    room_id: int = Field(default=0, alias="room_id")
    status: int = 0
    lot_status: int = Field(default=0, alias="lot_status")
    join_type: int = Field(default=0, alias="join_type")
    gift_id: int = Field(default=0, alias="gift_id")
    gift_name: str = ""
    gift_num: int = Field(default=0, alias="gift_num")
    cur_gift_num: int = Field(default=0, alias="cur_gift_num")
    award_num: int = Field(default=0, alias="award_num")
    # 人均奖品金额，单位为分（÷100 = 元）；未配置时为 0
    award_per_capita: AwardCents = Field(default=0, alias="award_per_capita")
    award_name: str = ""
    award_image: str = ""
    asset_icon: str = ""
    require_type: int = Field(default=0, alias="require_type")
    require_value: int = Field(default=0, alias="require_value")
    require_text: str = ""
    ruid: int = Field(default=0, alias="ruid")
    time: int = 0
    max_time: int = Field(default=0, alias="max_time")
    goaway_time: int = Field(default=0, alias="goaway_time")
    url: str = ""
    danmu: str = ""
    award_users: list[AnchorLotteryAwardUser] = Field(
        default_factory=list, alias="award_users"
    )

    @field_validator("award_users", mode="before")
    @classmethod
    def _none_to_empty_list(cls, value):
        """Web 端未开奖时可能返回 ``award_users: null``。"""
        return value or []

    @property
    def is_ongoing(self) -> bool:
        return self.lot_status == 0

    @property
    def is_ended(self) -> bool:
        return self.lot_status == 1

    @property
    def is_awarded(self) -> bool:
        return self.lot_status == 2


class RedPacketLottery(BiliModel):
    """直播间普通红包（JSON 字段 ``red_pocket``）。"""

    id: int = 0
    num: int = 0
    # 人均红包金额，单位为分（÷100 = 元）；未配置时为 0
    award_per_capita: AwardCents = Field(default=0, alias="award_per_capita")
    server_hash: int = Field(default=1, alias="server_hash")
    sender_uid: int = Field(default=0, alias="sender_uid")
    sender_name: str = ""
    sender_face: str = ""
    require_message: str = ""
    remain_time: int = Field(default=0, alias="remain_time")
    duration: int = 0
    content: str = Field(default="", alias="new_content")

    @property
    def active(self) -> bool:
        return self.id > 0 and self.remain_time > 0


class PopularRedPacketInfo(BiliModel):
    """人气红包条目（JSON 字段 ``popularity_red_pocket`` 数组元素）。"""

    lot_id: int = Field(default=0, alias="lot_id")
    lot_status: int = Field(default=0, alias="lot_status")
    rp_type: int = Field(default=0, alias="rp_type")
    sender_uid: int = Field(default=0, alias="sender_uid")
    sender_name: str = ""
    sender_face: str = ""
    start_time: int = Field(default=0, alias="start_time")
    end_time: int = Field(default=0, alias="end_time")
    wait_num: int = Field(default=0, alias="wait_num_v2")
    user_status: int = Field(default=0, alias="user_status")
    join_requirement: int = Field(default=0, alias="join_requirement")
    battery_num: int = Field(default=0, alias="battery_num")
    total_battery: int = Field(default=0, alias="total_battery")
    h5_url: str = Field(default="", alias="h5_url")


class LotteryInfoData(BiliModel):
    """``getLotteryInfo`` 的 ``data`` 节点。"""

    gold_box: GoldBoxStatus | None = Field(default=None, alias="activity_box")
    anchor: AnchorLottery | None = None
    anchor_lottery_info: BiliModel | None = None
    red_packet: RedPacketLottery | None = Field(default=None, alias="red_pocket")
    popular_red_packets: list[PopularRedPacketInfo] = Field(
        default_factory=list, alias="popularity_red_pocket"
    )

    @field_validator("popular_red_packets", mode="before")
    @classmethod
    def _none_to_empty_list(cls, value):
        """Web 端在无人气红包时返回 ``popularity_red_pocket: null``。"""
        return value or []

    def has_any(self) -> bool:
        return any(
            (
                self.gold_box is not None,
                self.anchor is not None,
                self.red_packet is not None,
                bool(self.popular_red_packets),
            )
        )


class LotterySnapshot(BiliModel):
    """一次采集的归一化快照；业务层只接触该模型。"""

    room_id: int
    captured_at: int
    gold_box: GoldBoxStatus | None = None
    anchor: AnchorLottery | None = None
    red_packet: RedPacketLottery | None = None
    popular_red_packets: list[PopularRedPacketInfo] = Field(default_factory=list)

    @classmethod
    def from_data(cls, room_id: int, data: LotteryInfoData, *, now: int | None = None) -> LotterySnapshot:
        """唯一的装配点：把 API data 转成对外快照，不触发 IO。"""
        return cls(
            room_id=room_id,
            captured_at=int(time.time()) if now is None else now,
            gold_box=data.gold_box,
            anchor=data.anchor,
            red_packet=data.red_packet,
            popular_red_packets=data.popular_red_packets,
        )

    @property
    def kinds(self) -> tuple[str, ...]:
        """本快照中实际存在的抽奖类型，便于增量去重。"""
        result: list[str] = []
        if self.gold_box is not None:
            result.append("gold_box")
        if self.anchor is not None:
            result.append("anchor")
        if self.red_packet is not None:
            result.append("red_packet")
        if self.popular_red_packets:
            result.append("popular_red_packet")
        return tuple(result)


class RedPacketResult(BiliModel):
    """``red_pocket/get_result`` 响应：``num`` 为抽到的金额，单位由服务端决定。"""

    amount: int = Field(default=-1, alias="num")


class PopularRedPacketAwardInfo(BiliModel):
    award_id: int = Field(default=0, alias="award_id")
    award_name: str = ""
    award_num: int = Field(default=0, alias="award_num")
    award_pic: str = ""


class PopularRedPacketItem(BiliModel):
    red_packet_id: int = Field(default=0, alias="id")
    rp_type: int = Field(default=0, alias="rp_type")
    gold_num: int = Field(default=0, alias="gold_num")
    award_total_num: int = Field(default=0, alias="award_total_num")
    can_send: int = Field(default=0, alias="can")
    tips: str = ""
    award_info: list[PopularRedPacketAwardInfo] = Field(default_factory=list, alias="award_info")

    @field_validator("award_info", mode="before")
    @classmethod
    def _none_to_empty_list(cls, value):
        return value or []


class PopularRedPacketPanel(BiliModel):
    """``popularityRedPocket/RedPocketDetail`` 响应。"""

    default_lot_id: int = Field(default=0, alias="default_lot_id")
    rule_url: str = Field(default="", alias="rule_url")
    duration_options: list[int] = Field(default_factory=list, alias="duration_options")
    items: list[PopularRedPacketItem] = Field(default_factory=list, alias="item")

    @field_validator("duration_options", "items", mode="before")
    @classmethod
    def _none_to_empty_list(cls, value):
        return value or []


class LiveAreaRef(BiliModel):
    """直播分区查询参数；``parent_id`` 为一级主分区 id，``id=0`` 表示该主分区全部子分区。"""

    id: int
    parent_id: int = Field(default=0, alias="parent_id")
    name: str = ""


class LiveAreaGroup(BiliModel):
    """``getAreaList`` 的一个一级分区。"""

    id: int
    name: str = ""
    sub_areas: list[LiveAreaRef] = Field(default_factory=list, alias="area_list")

    @field_validator("sub_areas", mode="before")
    @classmethod
    def _none_to_empty_list(cls, value):
        return value or []


class LiveAreaListData(BiliModel):
    """``getAreaList`` 的 data 节点。"""

    groups: list[LiveAreaGroup] = Field(default_factory=list, alias="list")

    @field_validator("groups", mode="before")
    @classmethod
    def _none_to_empty_list(cls, value):
        return value or []

    def flatten(self) -> tuple[LiveAreaRef, ...]:
        """只返回一级主分区的查询参数：``parent_area_id=group.id``、``area_id=0``。

        2026-12-16 实测 ``getAreaList``：

        - ``data.list`` 共 14 组，其中 ``id=0「推荐」`` 不是真实 ``parent_area_id``，
          它的 ``area_list`` 只是各主分区热门子集（子分区会跨组重复）；
        - 其余 13 个 ``id>0`` 是真实一级主分区，每个都带 ``id=0「全部XX」``；
        - ``getRoomList(parent_area_id=<主分区>, area_id=0)`` 返回该主分区下全部子分区
          的房间（已核对「娱乐」「聊天室」：主分区 ``area_id=0`` 全量 roomid 集合与
          所有子分区并集一致，首页响应包含多个不同 ``area_id``）。

        因此只请求 13 个主分区，不再逐页遍历 463 个子分区（含跨组重复）。
        """
        result: list[LiveAreaRef] = []
        seen: set[int] = set()
        for group in self.groups:
            # id=0 是「推荐」聚合组，作为 parent_area_id 会命中全站范围
            if group.id <= 0 or group.id in seen:
                continue
            seen.add(group.id)
            result.append(LiveAreaRef(id=0, parent_id=group.id, name=group.name))
        return tuple(result)


class LiveRoomItem(BiliModel):
    """房间列表条目（``BiliLiveV2.roomid``）。

    ``getRoomList`` 的 ``data`` 是**裸数组**（实测 2026-12-13：区服 / 全站查询都是
    ``{"code":0,"msg":"success","data":[{roomid,uid,title,...}]}``），没有
    ``list`` / ``has_more`` 包装，因此边界类型直接用 ``list[LiveRoomItem]``
    （见 ``LiveLotteryClient.list_area_rooms`` / ``list_site_rooms``）。
    """

    room_id: int = Field(alias="roomid")
    uid: int = Field(default=0, alias="uid")
    title: str = ""
