from bili_common.models import StrEnumAutoDoc
from bili_common.models import IntEnumAutoDoc
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, Union
from pydantic import BaseModel, Field, ConfigDict, field_validator
from pydantic import computed_field

from Models.base.custom_pydantic import CustomBaseModel
from Models.base.str_int import StrInt

# 排序/时间筛选枚举已统一迁移至 bili_common.models，此处 re-export 供存量引用兼容
from bili_common.models import (
    LotteryDataSortEnum,
    SortOrderEnum,
    OthersLotDynSortEnum,
    OthersLotDynSortOrderEnum,
    TimePresetEnum,
)


class LotdataResp(CustomBaseModel):
    @computed_field
    @property
    def business_id_str(self) -> str:
        return str(self.business_id)

    @computed_field
    @property
    def sender_uid_str(self) -> str:
        return str(self.sender_uid)

    lottery_id: int | None
    business_id: int | None
    status: int | None
    lottery_time: int | None
    lottery_at_num: int | None
    lottery_feed_limit: int | None
    first_prize: int | None
    second_prize: int | None
    third_prize: int | None
    lottery_result: str | None
    first_prize_cmt: str | None
    second_prize_cmt: str | None
    third_prize_cmt: str | None
    first_prize_pic: str | None
    second_prize_pic: str | None
    third_prize_pic: str | None
    need_post: int | None
    business_type: int | None
    sender_uid: int | None
    prize_type_first: str | None
    prize_type_second: str | None
    prize_type_third: str | None
    pay_status: int | None
    ts: int | None
    _gt_: int | None
    has_charge_right: str | None
    lottery_detail_url: str | None
    participants: int | None
    participated: str | None
    vip_batch_sign: str | None
    exclusive_level: str | None
    followed: int | None
    reposted: int | None
    custom_extra_key: str | None
    created_at: datetime | None
    updated_at: datetime | None

    model_config = ConfigDict(from_attributes=True)


class reserveInfo(BaseModel):
    reserve_url: str  # 空间动态链接 like https://space.bilibili.com/1927279531
    lottery_prize_info: str  # 奖品名称
    etime: int  # 结束时间(秒)
    jump_url: str  # 单独抽奖的跳转链接，like https://www.bilibili.com/h5/lottery/result?business_id=3640758&business_type=10
    reserve_sid: int  # 直播预约sid
    available: bool  # 预约是否正常存在


class TUpReserveRelationInfoResp(CustomBaseModel):
    @computed_field
    @property
    def upmid_str(self) -> str:
        if self.upmid:
            return str(self.upmid)
        return "0"

    @computed_field
    @property
    def oid_str(self) -> str:
        if self.oid:
            return str(self.oid)
        return "0"

    @computed_field
    @property
    def dynamicId_str(self) -> str:
        if self.dynamicId:
            return str(self.dynamicId)
        return "0"

    ids: int | None  # 主键
    code: int | None
    message: str | None
    ttl: int | None
    sid: int | None
    name: str | None
    total: int | None
    stime: int | None
    etime: int | None
    isFollow: int | None
    state: int | None
    oid: str | None
    type: int | None
    upmid: int | None
    reserveRecordCtime: int | None
    livePlanStartTime: int | None
    upActVisible: int | None
    lotteryType: int | None
    text: str | None
    jumpUrl: str | None
    dynamicId: str | None
    reserveTotalShowLimit: int | None
    desc: str | None
    start_show_time: int | None
    BaseJumpUrl: str | None  # 可能为空，设置为 Optional 并提供默认值
    OidView: int | None  # 可能为空，设置为 Optional 并提供默认值
    hide: str | None  # 可能为空，设置为 Optional 并提供默认值
    ext: str | None  # 可能为空，设置为 Optional 并提供默认值
    subType: str | None  # 可能为空，设置为 Optional 并提供默认值
    productIdPrice: str | Dict | None  # JSON 字段，可能为空
    reserve_products: str | Dict | None  # JSON 字段，可能为空
    raw_JSON: str | Dict | None  # JSON 字段，可能为空
    reserve_round_id: int | None
    new_field: str | Dict | None  # 是否有新的字段，默认为 None

    model_config = ConfigDict(from_attributes=True)


class ReserveInfoResp(reserveInfo):
    app_sche: str
    reserve_url: str  # 空间动态链接 like https://space.bilibili.com/1927279531
    lottery_prize_info: str  # 奖品名称
    etime: int  # 结束时间(秒)
    jump_url: str  # 单独抽奖的跳转链接，like https://www.bilibili.com/h5/lottery/result?business_id=3640758&business_type=10
    reserve_sid: int  # 直播预约sid
    lottery_id: int | None = Field(
        default=None, description="lotdata 主键 lottery_id（对外互动资源 ID）"
    )
    available: bool  # 预约是否正常存在
    raw: TUpReserveRelationInfoResp | None
    dynamic_id: int | None
    total: int | None
    extra_info: "OfficialLotExtraInfoResp | None" = Field(
        default=None, description="抽奖附加信息（对应 t_lot_extra_info 表）"
    )

    @computed_field
    @property
    def dynamic_id_str(self) -> str | None:
        return str(self.dynamic_id) if self.dynamic_id else None


class OfficialLotType(StrEnumAutoDoc):
    """官方抽奖类型枚举"""

    reserve_lot = "预约抽奖"
    charge_lot = "充电抽奖"
    official_lot = "官方抽奖"
    lot_dyn_origin_dyn = "抽奖动态的源动态"


class LotExtraInfoLotType(StrEnumAutoDoc):
    """t_lot_extra_info 表的 lot_type 枚举"""

    common = "common"
    official = "official"
    reserve = "reserve"
    charge = "charge"


# lotdata.business_type 取值（与 LotteryBusinessType 一致，此处避免循环导入直接写常量）
_BUSINESS_TYPE_OFFICIAL = 1  # 官方/转发抽奖
_BUSINESS_TYPE_RESERVE = 10  # 预约抽奖
_BUSINESS_TYPE_CHARGE = 12  # 充电抽奖


class OfficialLotExtraInfoResp(BaseModel):
    """官方/预约/充电抽奖附加信息响应。

    官方抽奖的抽奖方式（是否需转发/评论、是否话题抽奖等）已由 lottery_type
    （即 lotdata.business_type）固定，无需落库，因此 is_lot / need_comment /
    need_repost 不再作为存储字段，而是在响应中根据 lottery_type 由 property 计算得出。
    is_grand_prize / judge_reason / judge_version 由大模型判断并落库。
    """

    # lottery_type 即 lotdata.business_type：1-官方/转发抽奖, 10-预约抽奖, 12-充电抽奖
    lottery_type: int | None = Field(
        default=None,
        description="抽奖类型（lotdata.business_type）：1-官方/转发抽奖, 10-预约抽奖, 12-充电抽奖",
    )
    is_grand_prize: bool | None = Field(
        default=None, description="大奖标志: true-大奖, false-非大奖, null-未判断"
    )
    judge_reason: str | None = Field(
        default=None, description="大奖判定理由（LLM 输出，便于回溯）"
    )
    judge_version: int | None = Field(
        default=None,
        description="大奖判定规则/输入版本号；版本或输入指纹变化后会自动重判",
    )

    @computed_field
    @property
    def is_lot(self) -> bool | None:
        return True

    @computed_field
    @property
    def need_comment(self) -> bool | None:
        """官方抽奖均无需评论参与。"""
        return False

    @computed_field
    @property
    def need_repost(self) -> bool | None:
        """仅官方/转发抽奖(business_type=1)需转发参与。"""
        if self.lottery_type is None:
            return None
        return self.lottery_type == _BUSINESS_TYPE_OFFICIAL


class LotteryDetailResp(BaseModel):
    """单条抽奖卡片详情响应（前端卡片详情页按 lottery_id 拉取完整卡片数据）。

    raw 为 lotdata 原始行（LotdataResp 形态，与 GetOfficialLottery 列表项的 raw 一致），
    extra_info 为 t_lot_extra_info 附加信息；前端 normalizeLotteryData 解包 raw 渲染完整卡片。
    注意：不直接从 Lotdata ORM 行构建本模型——ORM 同名 `extra_info` 关系会触发懒加载
    （DetachedInstanceError），因此 raw 单独经 LotdataResp.model_validate(行) 映射列字段。
    """

    raw: LotdataResp
    extra_info: OfficialLotExtraInfoResp | None = Field(
        default=None, description="抽奖附加信息（对应 t_lot_extra_info 表）"
    )


class GetLotteryDetailReq(BaseModel):
    """按 lottery_id 获取单个抽奖卡片详情的请求体。"""

    lottery_id: int = Field(description="lotdata 主键 lottery_id（对外互动资源 ID）")


class LotteryDetailListResp(BaseModel):
    """批量抽奖卡片详情响应（前端列表页一次拉多张卡片，替代逐张 GetLotteryDetail）。

    items 与请求的 lottery_ids 顺序一致（重复 id 只返回一次），形态与 GetLotteryDetail
    的 data 完全一致（raw + extra_info），前端可复用同一套 normalizeLotteryData 渲染。

    missing_ids 为请求里未在 lotdata 命中的 id（已删除 / 不存在），便于前端区分
    「未请求」与「不存在」，无需再对缺失项单独补查。
    """

    items: list[LotteryDetailResp] = Field(
        default_factory=list, description="命中抽奖的卡片详情列表（与请求顺序一致）"
    )
    missing_ids: list[int] = Field(
        default_factory=list, description="未命中的 lottery_id 列表（lotdata 中不存在）"
    )


class TopLotteryByParticipantsResp(LotteryDetailListResp):
    """按参与人数排序的热门抽奖分页响应（GetTopLotteryByParticipants）。

    在批量详情响应之上补 ``total``：该口径按 offset/limit 分页（热门榜要能翻到
    20 名之后），前端需要总条数才能渲染页码；``missing_ids`` 恒为空（按排序直取，
    不按 id 回捞）。
    """

    total: int = Field(
        default=0, description="符合口径（进行中且未过开奖时间）的抽奖总条数，用于分页"
    )


class HotLotteryActiveIdsResp(BaseModel):
    """热门抽奖榜「未开奖」过滤用的进行中资源主键（GetHotLotteryActiveIds）。

    - ``lottery_ids``：官方 / 预约 / 充电抽奖中 status=unfinished 且未过开奖时间的
      lottery_id（预约同样只保留有效预约）；
    - ``others_lot_dyn_ids``：近 7 天发布且判定为抽奖的第三方动态 dynId（沿用第三方
      列表默认 pub_time_preset=7d 的近似开奖状态口径）。
    """

    lottery_ids: list[int] = Field(
        default_factory=list,
        description="进行中的官方 / 预约 / 充电抽奖 lottery_id 列表",
    )
    others_lot_dyn_ids: list[int] = Field(
        default_factory=list,
        description="近 7 天发布的第三方抽奖动态 dynId 列表",
    )


class GetOthersLotDynDetailReq(BaseModel):
    """按 dynId 获取单个第三方抽奖动态详情的请求体（2.61.0）。

    第三方抽奖动态没有 `lottery_id`，互动 / 详情一律以 `dynId` 定位
    （对应 be-message 的 `others_lot_dyn` 资源类型，bizType=15）。

    `dyn_id` 是 19 位雪花 ID，超过 JS `Number` 安全整数范围：前端 / 网关一旦
    经过 JS Number 就会丢精度（`...52360` → `...52400`）导致查询 404，
    故入参用 `StrInt` 接受字符串，由后端归一为 int（前端统一以字符串传）。
    """

    dyn_id: StrInt = Field(
        description="第三方抽奖动态 dynId（biliopusdb.t_lotdyninfo.dynId；雪花 ID，支持字符串传参避免 JS 精度丢失）"
    )


class CommonLotExtraInfoResp(BaseModel):
    """普通/第三方抽奖附加信息 — 对应数据库 t_lot_extra_info 表中 lot_type=common 的记录

    普通抽奖的奖品信息由 LLM 从动态正文提取，因此额外包含 prize_names / lottery_time。
    赋值需传入 LLM 提取的 prize_names / lottery_time，相较官方抽奖多这两个必填（可空）参数。
    """

    is_lot: bool | None = Field(
        default=None, description="LLM 判断是否为抽奖: true-是, false-否, null-未抽取"
    )
    is_grand_prize: bool | None = Field(
        default=None, description="大奖标志: true-大奖, false-非大奖, null-未判断"
    )
    need_comment: bool | None = Field(
        default=None, description="是否需要评论, null-未知"
    )
    need_repost: bool | None = Field(
        default=None, description="是否需要转发, null-未知"
    )
    required_topic_text: str | None = Field(
        default=None, description="转发/评论所需携带的话题文本，如 #抽奖#"
    )
    prize_names: list[str] | None = Field(
        default=None, description="LLM 提取的奖品名称列表"
    )
    lottery_time: str | None = Field(
        default=None, description="LLM 提取的开奖时间字符串"
    )
    lot_type: str | None = Field(default=None, description="抽奖类型: common")
    predicted_at: datetime | None = Field(default=None, description="LLM 判断时间")


class CommonLotteryResp(BaseModel):
    @computed_field
    @property
    def up_uid_str(self) -> str:
        return str(self.up_uid)

    dynId: str
    dynamicUrl: str
    authorName: str
    up_uid: int
    pubTime: datetime
    dynContent: str
    commentCount: Optional[int] = 0
    repostCount: Optional[int] = 0
    likeCount: Optional[int] = 0
    officialLotType: OfficialLotType | None
    officialLotId: str = ""
    isOfficialAccount: int
    created_at: datetime | None = Field(
        default=None, description="数据库创建时间（对应 t_lotdyninfo.created_at）"
    )
    extra_info: CommonLotExtraInfoResp | None = Field(
        default=None, description="抽奖附加信息（对应 t_lot_extra_info 表）"
    )

    @field_validator("officialLotType", mode="before")
    @classmethod
    def _empty_str_to_none_official_lot_type(cls, v):
        # 数据库中可能存储了空字符串，需转换为 None 以通过枚举校验
        if v == "" or v is None:
            return None
        return v

    @field_validator(
        "officialLotId", "dynamicUrl", "authorName", "dynContent", mode="before"
    )
    @classmethod
    def _str_none_to_empty(cls, v):
        # 数据库中这些文本字段可能为 None，转为空字符串
        if v is None:
            return ""
        return v

    @field_validator("isOfficialAccount", "up_uid", mode="before")
    @classmethod
    def _int_none_to_zero(cls, v):
        # 数据库中这些整数字段可能为 None，转为 0
        if v is None:
            return 0
        return v

    @field_validator("pubTime", mode="before")
    @classmethod
    def _pubtime_none_to_epoch(cls, v):
        # 数据库中 pubTime 可能为 None，转为 Unix epoch
        if v is None:
            return datetime.fromtimestamp(0)
        return v


class OfficialLotteryResp(BaseModel):
    @computed_field
    @property
    def lottery_id_str(self) -> str:
        return str(self.lottery_id)

    jump_url: str
    app_sche: str
    lottery_text: str
    lottery_time: int
    dynId: str
    sender_uid: str
    lottery_id: int
    extra_info: OfficialLotExtraInfoResp | None = Field(
        default=None, description="抽奖附加信息"
    )
    raw: LotdataResp


class ChargeLotteryResp(BaseModel):
    @computed_field
    @property
    def lottery_id_str(self) -> str:
        return str(self.lottery_id)

    jump_url: str
    app_sche: str
    lottery_text: str
    lottery_time: int
    dynId: str
    sender_uid: str
    lottery_id: int
    upower_level_str: str
    extra_info: OfficialLotExtraInfoResp | None = Field(
        default=None, description="抽奖附加信息"
    )
    raw: LotdataResp


class TopicLotteryResp(BaseModel):
    jump_url: str
    app_sche: str
    title: str
    end_date_str: str
    lot_type_text: str
    lottery_pool_text: str
    lottery_sid: Optional[str]


class LiveLotteryResp(CustomBaseModel):
    @computed_field
    @property
    def anchor_uid_str(self) -> str:
        return str(self.anchor_uid)

    @computed_field
    @property
    def room_id_str(self) -> str:
        return str(self.room_id)

    @computed_field
    @property
    def lot_id_str(self) -> str:
        return str(self.lot_id)

    live_room_url: str
    app_schema: str
    award_name: str
    type: str
    end_time: int
    total_price: int
    danmu: str
    anchor_uid: int
    room_id: int
    lot_id: int
    require_type: int


class AllLotteryResp(CustomBaseModel):
    common_lottery: list[CommonLotteryResp] = Field(
        ..., description="一般抽奖（分页后）"
    )
    common_lottery_total: int = Field(
        default=0, description="一般抽奖总数（分页前），用于前端计算总页数"
    )
    must_join_common_lottery: list[CommonLotteryResp] = Field(
        ..., description="必抽的一般抽奖（来自当前页）"
    )
    reserve_lottery: list[ReserveInfoResp] = Field(..., description="必抽的预约抽奖")
    official_lottery: list[OfficialLotteryResp] = Field(
        ..., description="必抽的官方抽奖"
    )


class BaseAddLotteryResp(CustomBaseModel):
    """添加抽奖响应基类"""

    msg: str = Field(..., description="操作消息")
    is_succ: bool = Field(..., description="是否成功")
    is_new: bool = Field(..., description="是否是新的内容")


class AddDynamicLotteryResp(BaseAddLotteryResp):
    """添加动态抽奖响应"""

    dynamic_id_or_url: str = Field(..., description="提交的动态ID或URL")


class AddDynamicLotteryReq(CustomBaseModel):
    dynamic_id_or_url: str


class BulkAddDynamicLotteryReq(CustomBaseModel):
    dynamic_id_or_urls: list[str]


class BiliUserInfoSimple(BaseModel):
    uid: str
    name: str
    face: str


class AddTopicLotteryReq(CustomBaseModel):
    topic_id: int | str


class BulkAddTopicLotteryReq(CustomBaseModel):
    topic_ids: list[int | str]


class BulkAddOthersLotDynReq(CustomBaseModel):
    dynamic_id_or_urls: list[str]


class AddTopicLotteryResp(BaseAddLotteryResp):
    """添加话题抽奖响应"""

    topic_id: str | int = Field(..., description="提交的话题 ID")


# region Description：抽奖信息统计模型
class WinnerInfo(BaseModel):
    user: BiliUserInfoSimple
    count: int
    rank: int


class BiliLotStatisticInfoResp(BaseModel):
    sync_ts: int
    winners: list[WinnerInfo]
    total: int


class AtariLotRankEnum(IntEnumAutoDoc):
    first_prize = 1
    second_prize = 2
    third_prize = 3


class BiliLotStatisticLotteryResultResp(CustomBaseModel):
    user: BiliUserInfoSimple
    prize_result: list[dict]
    total: int


class BiliLotteryStatusEnum(IntEnumAutoDoc):
    not_drawn = 0
    end = 2
    canceled = -1


class BiliBusinessTypeEnum(IntEnumAutoDoc):
    official = 1
    reserve = 10
    charge = 12


class BiliLotStatisticLotTypeEnum(StrEnumAutoDoc):
    official = "official"
    reserve = "reserve"
    charge = "charge"
    total = "total"

    @property
    def business_type(self) -> BiliBusinessTypeEnum | None:
        mapping = {
            self.official: BiliBusinessTypeEnum.official,
            self.reserve: BiliBusinessTypeEnum.reserve,
            self.charge: BiliBusinessTypeEnum.charge,
        }
        return mapping.get(self)


class BiliLotStatisticRankTypeEnum(StrEnumAutoDoc):
    first = "first"
    second = "second"
    third = "third"
    total = "total"

    @property
    def rank_enum(self) -> AtariLotRankEnum | None:
        mapping = {
            self.first: AtariLotRankEnum.first_prize,
            self.second: AtariLotRankEnum.second_prize,
            self.third: AtariLotRankEnum.third_prize,
        }
        return mapping.get(self)


class BiliLotStatisticRankDateTypeEnum(StrEnumAutoDoc):
    month = "month"  # 当月
    pre_month = "pre_month"  # 上月
    year = "year"
    pre_year = "pre_year"
    total = "total"  # 总计

    def get_start_end_ts(self) -> tuple[int, int]:
        now = datetime.now()
        if self.value == "total":
            return 0, 0
        elif self.value == "month":
            start_ts = datetime(now.year, now.month, 1)  # 本月1号
            end_ts = now
        elif self.value == "pre_month":
            start_ts = datetime(now.year, now.month - 1, 1)  # 上月1号
            end_ts = datetime(now.year, now.month, 1) - timedelta(
                seconds=1
            )  # 上月最后一天
        elif self.value == "year":
            start_ts = datetime(now.year, 1, 1)  # 本年1号
            end_ts = now
        elif self.value == "pre_year":
            start_ts = datetime(now.year - 1, 1, 1)  # 上年1号
            end_ts = datetime(now.year, 1, 1) - timedelta(seconds=1)  # 上年最后一天
        else:
            raise ValueError(f"Invalid rank date type: {self.value}")
        return int(start_ts.timestamp()), int(end_ts.timestamp())

    def get_start_end_datetime(self) -> tuple[datetime | None, datetime | None]:
        now = datetime.now()
        if self.value == "total":
            return None, None
        elif self.value == "month":
            start_ts = datetime(now.year, now.month, 1)  # 本月1号
            end_ts = now
        elif self.value == "pre_month":
            start_ts = datetime(now.year, now.month - 1, 1)  # 上月1号
            end_ts = datetime(now.year, now.month, 1) - timedelta(
                seconds=1
            )  # 上月最后一天
        elif self.value == "year":
            start_ts = datetime(now.year, 1, 1)  # 本年1号
            end_ts = now
        elif self.value == "pre_year":
            start_ts = datetime(now.year - 1, 1, 1)  # 上年1号
            end_ts = datetime(now.year, 1, 1) - timedelta(seconds=1)  # 上年最后一天
        else:
            raise ValueError(f"Invalid rank date type: {self.value}")
        return start_ts, end_ts


# endregion


# region 第三方抽奖动态列表模型
# 注意：OthersLotDynSortEnum / OthersLotDynSortOrderEnum / LotteryDataSortEnum /
# SortOrderEnum / TimePresetEnum 已统一迁移至 bili_common.models，
# 请通过 `from bili_common.models import ...` 引用。


class OthersLotDynItem(BaseModel):
    """第三方抽奖动态条目

    奖品信息（prize_names / lottery_time）已并入 extra_info（t_lot_extra_info），
    接口统一通过 extra_info 返回，不再使用独立的 prize_info 字段。
    """

    @computed_field
    @property
    def dynId_str(self) -> str:
        return str(self.dynId)

    @computed_field
    @property
    def up_uid_str(self) -> str | None:
        return str(self.up_uid) if self.up_uid else None

    dynId: int
    dynamicUrl: str | None
    authorName: str | None
    up_uid: int | None
    pubTime: datetime | None
    dynContent: str | None
    commentCount: int | None
    repostCount: int | None
    likeCount: int | None
    officialLotType: OfficialLotType | None
    isOfficialAccount: int | None
    created_at: datetime | None  # 数据库创建时间
    isManualReply: bool | None = None
    extra_info: CommonLotExtraInfoResp | None = Field(
        default=None,
        description="抽奖附加信息（含奖品名/开奖时间，统一来自 t_lot_extra_info）",
    )

    model_config = ConfigDict(from_attributes=True)

    @field_validator("officialLotType", mode="before")
    @classmethod
    def _empty_str_to_none(cls, v):
        # 数据库中可能存储了空字符串，需转换为 None 以通过枚举校验
        if v == "" or v is None:
            return None
        return v

    @field_validator("isManualReply", mode="before")
    @classmethod
    def _to_bool(cls, v):
        # 兼容旧数据：'人工判断'/1/True -> True，''/0/None/False -> False
        if v is None:
            return None
        if isinstance(v, str):
            return v == "人工判断"
        return bool(v)


class OthersLotDynDetailListResp(BaseModel):
    """批量第三方抽奖动态详情响应（热门榜卡片一次回捞，2.71.0）。

    ``items`` 与请求的 ``dyn_ids`` 顺序一致（重复 id 只返回一次），元素形态与
    ``GetOthersLotDynDetail`` / ``GetOthersLotDynList`` 的 item 完全一致（含
    ``extra_info``），前端 ``normalizeLotteryData`` 可直接识别为 ``THIRD_PARTY``。

    ``missing_ids`` 为请求里未在 ``t_lotdyninfo`` 命中的 dynId（已删除 / 不存在）。
    """

    items: list[OthersLotDynItem] = Field(
        default_factory=list, description="命中的第三方抽奖动态（与请求顺序一致）"
    )
    missing_ids: list[int] = Field(
        default_factory=list, description="未命中的 dynId 列表（t_lotdyninfo 中不存在）"
    )


class FilterParamTypeEnum(StrEnumAutoDoc):
    """筛选参数类型枚举"""

    INT = "int"
    STR = "str"
    ENUM = "enum"
    BOOL = "bool"
    DATETIME_RANGE = "datetime_range"


class FilterEnumValue(CustomBaseModel):
    """枚举选项值"""

    label: str = Field(..., description="显示名称")
    value: str = Field(..., description="实际值")


class FilterParamMeta(CustomBaseModel):
    """单个筛选参数元数据"""

    param_name: str = Field(..., description="API 参数名")
    display_name: str = Field(..., description="中文显示名称")
    param_type: str = Field(..., description="后端接收的参数类型: int/str/enum/bool")
    widget: str = Field(
        default="input",
        description="前端UI组件类型: input/number/datetime/select/switch",
    )
    enum_values: Optional[list[FilterEnumValue]] = Field(
        default=None, description="枚举选项（仅枚举类型）"
    )
    default_value: Optional[Any] = Field(default=None, description="默认值")
    description: str = Field(default="", description="参数说明")
    required: bool = Field(default=False, description="是否必填")
    placeholder: Optional[str] = Field(default=None, description="输入框占位提示")


class EndpointFilterMeta(CustomBaseModel):
    """端点筛选参数元数据"""

    endpoint_path: str = Field(..., description="API 端点路径")
    display_name: str = Field(..., description="端点中文名称")
    params: list[FilterParamMeta] = Field(
        default_factory=list, description="筛选参数列表"
    )


class LotteryFilterParamsResp(CustomBaseModel):
    """抽奖查询筛选参数响应"""

    endpoints: list[EndpointFilterMeta] = Field(
        default_factory=list, description="各端点筛选参数列表"
    )


# region 筛选参数元数据 — 自动生成工具


class FilterWidgetType(StrEnumAutoDoc):
    """前端控件类型"""

    INPUT = "input"
    NUMBER = "number"
    DATETIME = "datetime"
    SELECT = "select"
    SWITCH = "switch"


def _infer_param_type(annotation: Any) -> str:
    """从 Python 类型注解推断 param_type

    注意：bool 是 int 的子类，StrEnum 是 str 的子类，
    检查顺序必须为 bool → (StrEnum/Enum) → int → str。
    """
    origin = getattr(annotation, "__origin__", None)
    args = getattr(annotation, "__args__", ())
    # 解 Optional / Union with None
    if origin is Union:
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            annotation = non_none[0]
    if isinstance(annotation, type):
        if issubclass(annotation, bool):
            return "bool"
        if issubclass(annotation, (StrEnumAutoDoc, IntEnumAutoDoc)):
            return "enum"
        if issubclass(annotation, int):
            return "int"
        if issubclass(annotation, str):
            return "str"
    return "str"


def _extract_enum_values(annotation: Any) -> list[FilterEnumValue] | None:
    """从 StrEnum 类型提取枚举值列表"""
    origin = getattr(annotation, "__origin__", None)
    args = getattr(annotation, "__args__", ())
    # 解 Optional
    if origin is Union:
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            annotation = non_none[0]
    if isinstance(annotation, type) and issubclass(annotation, StrEnumAutoDoc):
        return [
            FilterEnumValue(label=member.value, value=member.value)
            for member in annotation
        ]
    return None


def _get_field_default(field_info) -> Any:
    """安全获取 Pydantic 字段默认值"""
    from pydantic.fields import PydanticUndefined

    default = field_info.default
    if default is PydanticUndefined:
        return None
    # 如果是 default_factory，尝试调用
    if field_info.default_factory and field_info.default_factory is not None:
        try:
            return field_info.default_factory()
        except Exception:
            return None
    return default


def pydantic_model_to_filter_params(
    model_cls: type[CustomBaseModel | BaseModel],
) -> list[FilterParamMeta]:
    """将 Pydantic 模型字段自省为 FilterParamMeta 列表

    模型字段上的 json_schema_extra 中包含 filter_* 键的会被提取用于前端元数据。
    不包含 filter_display_name 的字段将自动推导名称与类型。
    """
    params: list[FilterParamMeta] = []
    for field_name, field_info in model_cls.model_fields.items():
        extra = (
            (field_info.json_schema_extra or {}) if field_info.json_schema_extra else {}
        )

        display_name = extra.get("filter_display_name", field_name)
        param_type = extra.get("filter_param_type") or _infer_param_type(
            field_info.annotation
        )
        widget = extra.get("filter_widget", "input")
        description = extra.get("filter_description", field_info.description or "")
        placeholder = extra.get("filter_placeholder")
        required = extra.get("filter_required", field_info.is_required())
        default_value = (
            extra.get("filter_default")
            if "filter_default" in extra
            else _get_field_default(field_info)
        )

        # 枚举值：优先用 json_schema_extra 中声明的，否则从 StrEnum 注解自动提取
        enum_values = extra.get("filter_enum_values")
        if enum_values is None and param_type == "enum":
            enum_values = _extract_enum_values(field_info.annotation)

        params.append(
            FilterParamMeta(
                param_name=field_name,
                display_name=display_name,
                param_type=param_type,
                widget=widget,
                enum_values=enum_values,
                default_value=default_value,
                description=description,
                required=required,
                placeholder=placeholder,
            )
        )
    return params


# endregion


# region 管理端抽奖数据汇总（GetLotteryDataSummary）
class LotterySummaryRow(BaseModel):
    """管理端数据汇总的单个统计行（一个数据源 / 一种抽奖类型）。

    字段为 ``None`` 表示该数据源不具备该统计所需的字段（例如话题抽奖活动表没有收录时间，
    无法计算「昨日/本周/本月新增」），前端以「—」展示。
    """

    key: str  # 行标识：official/reserve/charge/topic/live/others_dyn
    type_name: str  # 中文名（官方抽奖/预约抽奖/充电抽奖/话题抽奖/直播抽奖/第三方动态抽奖）
    source: str  # 数据源说明，便于管理端识别口径
    total: int = 0  # 累计总量
    not_drawn: int | None = None  # 还没到开奖时间的数量（lottery_time > now 且未开奖）
    drawing_soon_24h: int | None = None  # 24 小时内即将开奖的数量
    pending_result: int | None = None  # 已过开奖时间但仍未抓到开奖结果的积压数
    grand_prize: int | None = None  # 大奖数量
    new_yesterday: int | None = None  # 昨日新增（按收录时间 created_at）
    new_prev_day: int | None = None  # 前日新增（用于环比对比）
    new_this_week: int | None = None  # 本周新增
    new_this_month: int | None = None  # 本月新增
    participants_avg: int | None = None  # 平均参与人数
    participants_max: int | None = None  # 单场最大参与人数
    participants_total: int | None = None  # 参与人数合计


class LotteryTrendPoint(BaseModel):
    """近 N 天每日趋势点（新增 / 开奖）；counts 的 key 与 LotterySummaryRow.key 对应。"""

    date: str  # YYYY-MM-DD
    counts: dict[str, int] = Field(default_factory=dict)


class UpcomingLotteryItem(BaseModel):
    """即将开奖的明细（按 lottery_time 升序取最近若干条，仅限 24 小时内）。

    2.67.0：随明细一次下发卡片内容（``raw`` + ``extra_info``，与 GetLotteryDetail
    的 data 同形态），首页 / 轮播直接渲染，不再二次调用 GetLotteryDetailList 回捞。
    """

    lottery_id: int
    business_id: int | None = None
    business_type: int
    key: str = ""  # 抽奖类型标识：official/reserve/charge，便于前端按类型筛选
    type_name: str
    lottery_time: int
    participants: int | None = None
    sender_uid: int | None = None
    raw: LotdataResp | None = None  # 卡片原始字段（lotdata 行）
    extra_info: OfficialLotExtraInfoResp | None = None  # 附加信息（t_lot_extra_info）


class LotteryDataSummaryResp(BaseModel):
    """管理端 bili-crawler 数据汇总响应。

    2.67.0：**不再下发即将开奖明细**（原 `upcoming` 字段），明细改走独立分页接口
    `GET /lottery_database/bili/GetUpcomingLottery`（items + total，无条数上限）。
    """

    generated_at: int  # 生成时间（Unix 秒）
    latest_created_at: int | None = None  # 全表最新收录时间（判断爬虫是否在跑）
    rows: list[LotterySummaryRow] = Field(default_factory=list)
    trend: list[LotteryTrendPoint] = Field(default_factory=list)  # 近 N 天每日新增
    # 今天起未来 N 天每日开奖排期（按 lottery_time 所在自然日，排除已取消/已删除；
    # 仅 official/reserve/charge）
    draw_trend: list[LotteryTrendPoint] = Field(default_factory=list)


# endregion


if __name__ == "__main__":
    print(BiliLotStatisticLotTypeEnum.charge.business_type)
