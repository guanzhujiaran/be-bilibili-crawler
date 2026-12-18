"""
单轮回复
"""

import time
import json
import datetime
from typing import Annotated, List, Optional
from Models.lottery_database.bili.LotteryDataModels import EndpointFilterMeta
from fastapi import Query, Body, Request, Depends
from pydantic import BaseModel
from fastapi_cache.decorator import cache
from bili_common.models.response import StandardResponse as CommonResponseModel
from bili_common.models.pagination import ResponsePaginationItems
from Models.lottery_database.bili.LotteryDataBaseQueryModels import (
    BiliLotDataQueryModel,
    ReserveLotteryQueryParams,
)
from Models.lottery_database.bili.LotteryDataModels import (
    AddDynamicLotteryResp,
    OfficialLotteryResp,
    AllLotteryResp,
    ChargeLotteryResp,
    ReserveInfoResp,
    TopicLotteryResp,
    LiveLotteryResp,
    AddDynamicLotteryReq,
    AddTopicLotteryReq,
    AddTopicLotteryResp,
    BulkAddDynamicLotteryReq,
    BulkAddTopicLotteryReq,
    BulkAddOthersLotDynReq,
    LotdataResp,
    OthersLotDynItem,
    OthersLotDynSortEnum,
    OthersLotDynSortOrderEnum,
    TimePresetEnum,
    LotteryFilterParamsResp,
    CommonLotExtraInfoResp,
    OfficialLotExtraInfoResp,
)
from bili_common.models import (
    LotteryPaginationParams,
    LotterySearchPaginationParams,
    LotteryAdvancedQueryParams,
    OthersLotDynListFilterMetadata,
    LiveLotteryFilterMetadata,
    LotteryDataSortEnum,
    SortOrderEnum,
)
from Models.lottery_database.bili.LotteryDataModels import (
    pydantic_model_to_filter_params,
    LotteryDetailResp,
    LotteryDetailListResp,
    TopLotteryByParticipantsResp,
    HotLotteryActiveIdsResp,
    OthersLotDynDetailListResp,
    LotteryDataSummaryResp,
    LotterySummaryRow,
    LotteryTrendPoint,
    UpcomingLotteryItem,
)
from Models.base.str_int import StrInt
from Service.LangChainCompo.text_embed import (
    get_lottery_entity_num,
    search_lottery_by_keyword,
)
from Service.GrpcModule.GrpcSrc.SQLObject.models import Lotdata
from Service.GrpcModule.GrpcSrc.SQLObject.DynDetailSqlHelperMysqlVer import (
    grpc_sql_helper,
)
from Service.lottery_database.bili_lotterty import (
    bos,
    get_reserve_lottery,
    get_official_lottery,
    get_all_lottery,
    get_charge_lottery,
    get_topic_lottery,
    get_live_lottery,
    get_top_lottery_by_participants,
    get_hot_lottery_active_ids,
    add_dynamic_lottery_by_dynamic_id,
    add_topic_lottery,
    add_others_lot_dyn_by_dynamic_id,
    process_others_lot_dyn,
)
from Models.lottery_database.bili.comm import BiliLotDataStatusEnum, LotteryBusinessType
from Utils.通用.Common import asyncio_gather
from Utils.网关.gateway_auth import require_gateway_login, GatewayUserInfo
from ApiRoutes import RouterPaths, RouterNames
from fastapi import BackgroundTasks
from sqlalchemy import select
from Models.lottery_database.bili.LiveLotteryModels import (
    LiveLotteryAwardUser,
    LiveLotteryItem,
    LiveLotteryStatsResp,
    LiveLotteryType,
    LiveLotteryTypeStat,
)
from Service.GetOthersLotDyn.Sql.live_lottery_query import live_lottery_read_helper
from Service.GetOthersLotDyn.Sql.sql_helper import SqlHelper
from Service.GetOthersLotDyn.Sql.models import TLotExtraInfo
from Service.opus新版官方抽奖.活动抽奖.话题抽奖.SqlHelper import topic_sqlhelper

from .base import NoCacheTs, lottery_query_cache_key, new_router

# 写 / 控制面路由：写入（Add* 系列）与爬虫进程内状态查询等"有副作用"的接口。
# 爬虫角色（main.py）同时挂载 router 与 query_router，对外路径与拆分前完全一致。
router = new_router()

# 只读查询路由：只读库 / 只读 redis 的接口，无写入、无抓取、不读进程内调度状态。
# 查询角色（query_main.py）只挂载本 router，因此该进程即使指向只读账号也不会报权限错。
query_router = new_router()

# 管理端数据汇总（GetLotteryDataSummary）：趋势天数 / 即将开奖时间窗口
SUMMARY_TREND_DAYS = 14
# 新增趋势回看过去 N 天；开奖趋势看未来 N 天（含今天），两者方向相反
SUMMARY_DRAW_TREND_DAYS = 14
# 即将开奖明细走独立分页接口（GetUpcomingLottery）：24h 窗口、不设条数上限，
# page_size 由调用方决定（UPCOMING_PAGE_SIZE_MAX 仅防恶意大页），与普通抽奖列表同范式
SUMMARY_UPCOMING_HOURS = 24
UPCOMING_PAGE_SIZE_MAX = 50

# lotdata 主表按 business_type 分组的展示顺序、行标识与中文名
_LOTDATA_TYPE_KEYS: List[tuple[int, str, str]] = [
    (int(LotteryBusinessType.Official), "official", "官方抽奖"),
    (int(LotteryBusinessType.Reserve), "reserve", "预约抽奖"),
    (int(LotteryBusinessType.Charge), "charge", "充电抽奖"),
]
_BUSINESS_TYPE_NAME = {bt: name for bt, _, name in _LOTDATA_TYPE_KEYS}
_BUSINESS_TYPE_KEY = {bt: key for bt, key, _ in _LOTDATA_TYPE_KEYS}
# 趋势图展示的数据源：话题抽奖没有收录时间，无法按天统计新增；
# 直播抽奖虽已落库（first_seen_at），但属于独立数据源，本轮只在其汇总行统计新增，
# 暂不并入趋势图。
_SUMMARY_TREND_KEYS = ("official", "reserve", "charge", "others_dyn")
# 开奖趋势只统计 lotdata 三类：它们有权威的开奖时间（lottery_time），
# 第三方动态的开奖时间只是 LLM 从文本提取的字符串，口径不可靠，故不纳入。
_SUMMARY_DRAW_TREND_KEYS = ("official", "reserve", "charge")


def _day_keys(range_start: datetime.datetime, days: int) -> list[str]:
    """生成从 range_start 起连续 days 天的日期字符串（YYYY-MM-DD）。"""
    return [
        (range_start + datetime.timedelta(days=i)).strftime("%Y-%m-%d")
        for i in range(days)
    ]


def _safe_int(value, default: int = 0) -> int:
    """把聚合结果（可能为 None / Decimal）归一为 int。"""
    if value is None:
        return default
    return int(value)


def _parse_status(status: Optional[str]) -> BiliLotDataStatusEnum:
    """将字符串状态转为 BiliLotDataStatusEnum；不传时默认按「未开奖」过滤

    抽奖查询接口默认只返回仍可参与（未开奖且 lottery_time 未过期）的记录，
    避免把已开奖/已取消/已删除的数据返回给调用方（前端、RPA 等）。
    """
    if not status:
        return BiliLotDataStatusEnum.UNFINISHED
    status_map = {
        "unfinished": BiliLotDataStatusEnum.UNFINISHED,
        "finished": BiliLotDataStatusEnum.FINISHED,
        "canceled": BiliLotDataStatusEnum.CANCELED,
        "deleted": BiliLotDataStatusEnum.DELETED,
        "unknown": BiliLotDataStatusEnum.UNKNOWN,
    }
    return status_map.get(status.lower(), BiliLotDataStatusEnum.UNFINISHED)


class _OthersLotDynDetailQuery(BaseModel):
    """GetOthersLotDynDetail 的 GET 查询参数。

    必须用普通 pydantic 模型 + ``Depends()`` 展开成 query：``dyn_id`` 是 19 位雪花 ID，
    走 ``StrInt``（anyOf[int,str]，接受字符串避免 JS 精度丢失）；模型字段上的
    ``BeforeValidator`` 才会把字符串归一为 ``int``（与改造前的 POST body 模型口径一致）。
    直接在函数签名里写 ``dyn_id: StrInt = Query(...)`` 时，FastAPI 的标量 Union 解析
    会绕过该 validator 而返回 str，故这里改用模型依赖。
    """

    dyn_id: StrInt
    t: Optional[int] = None


def _build_others_lot_dyn_extra_info(
    cached: TLotExtraInfo | None,
) -> CommonLotExtraInfoResp | None:
    """``t_lot_extra_info`` 行 → 第三方抽奖动态卡片附加信息。

    无记录时返回 None（不捏造默认值），与列表 / 详情接口口径一致。
    """
    if cached is None:
        return None
    return CommonLotExtraInfoResp(
        is_lot=bool(cached.is_lot),
        is_grand_prize=bool(cached.is_grand_prize),
        need_comment=bool(cached.need_comment),
        need_repost=bool(cached.need_repost),
        required_topic_text=cached.required_topic_text,
        prize_names=cached.prize_names or [],
        lottery_time=cached.lottery_time,
        lot_type=cached.lot_type,
        predicted_at=cached.predicted_at,
    )


def _pagination_query(
    page_num: int = Query(default=1, ge=1, description="页码，从 1 开始，最小值为 1"),
    page_size: int = Query(default=10, ge=1, description="每页数量，最小值为 1"),
    t: NoCacheTs = None,
) -> LotteryPaginationParams:
    """把 GET 查询参数解析为 ``LotteryPaginationParams``。

    SQLModel 的 ``__init__`` 签名是 ``(self, data)``，FastAPI 无法像普通 Pydantic
    模型那样在 ``Depends()`` 下自动展开为查询参数，故用显式标量 Query 参数的依赖函数
    承接，再构造模型返回（同时保留完整的 OpenAPI 查询参数契约）。
    """
    return LotteryPaginationParams(page_num=page_num, page_size=page_size)


def _advanced_query(
    page_num: int = Query(default=1, ge=1, description="页码，从 1 开始，最小值为 1"),
    page_size: int = Query(default=10, ge=1, description="每页数量，最小值为 1"),
    start_ts: Optional[int] = Query(default=None, ge=0, description="开奖起始时间（Unix 秒）"),
    end_ts: Optional[int] = Query(default=None, ge=0, description="开奖结束时间（Unix 秒）"),
    sender_uid: Optional[int] = Query(default=None, ge=0, description="UP主UID"),
    min_participants: Optional[int] = Query(default=None, ge=0, description="最小参与人数"),
    max_participants: Optional[int] = Query(default=None, ge=0, description="最大参与人数"),
    status: Optional[str] = Query(
        default=None,
        description="抽奖状态: unfinished/finished/canceled/deleted/unknown；不传默认 unfinished（仅返回未开奖且未超时）",
    ),
    is_grand_prize: Optional[bool] = Query(
        default=None, description="是否大奖: true/false，不传不过滤"
    ),
    keyword: Optional[str] = Query(default=None, max_length=100, description="关键词"),
    sort_by: Optional[LotteryDataSortEnum] = Query(default=None, description="排序字段"),
    sort_order: Optional[SortOrderEnum] = Query(default=None, description="排序方向"),
    created_at_preset: Optional[TimePresetEnum] = Query(
        default=None, description="收录时间快捷筛选: 1d/3d/5d/7d/14d/30d..."
    ),
    pub_time_preset: Optional[TimePresetEnum] = Query(
        default=None, description="发布时间快捷筛选: 1d/3d/5d/7d/14d/30d..."
    ),
    t: NoCacheTs = None,
) -> LotteryAdvancedQueryParams:
    """把 GET 查询参数解析为 ``LotteryAdvancedQueryParams``（预约/官方/充电/话题抽奖共用）。"""
    return LotteryAdvancedQueryParams(
        page_num=page_num,
        page_size=page_size,
        start_ts=start_ts,
        end_ts=end_ts,
        sender_uid=sender_uid,
        min_participants=min_participants,
        max_participants=max_participants,
        status=status,
        is_grand_prize=is_grand_prize,
        keyword=keyword,
        sort_by=sort_by,
        sort_order=sort_order,
        created_at_preset=created_at_preset,
        pub_time_preset=pub_time_preset,
    )


def _reserve_advanced_query(
    page_num: int = Query(default=1, ge=1, description="页码，从 1 开始，最小值为 1"),
    page_size: int = Query(default=10, ge=1, description="每页数量，最小值为 1"),
    start_ts: Optional[int] = Query(default=None, ge=0, description="开奖起始时间（Unix 秒）"),
    end_ts: Optional[int] = Query(default=None, ge=0, description="开奖结束时间（Unix 秒）"),
    sender_uid: Optional[int] = Query(default=None, ge=0, description="UP主UID"),
    min_participants: Optional[int] = Query(default=None, ge=0, description="最小参与人数"),
    max_participants: Optional[int] = Query(default=None, ge=0, description="最大参与人数"),
    status: Optional[str] = Query(
        default=None,
        description="抽奖状态: unfinished/finished/canceled/deleted/unknown；不传默认 unfinished（仅返回未开奖且未超时）",
    ),
    is_grand_prize: Optional[bool] = Query(
        default=None, description="是否大奖: true/false，不传不过滤"
    ),
    keyword: Optional[str] = Query(default=None, max_length=100, description="关键词"),
    sort_by: Optional[LotteryDataSortEnum] = Query(default=None, description="排序字段"),
    sort_order: Optional[SortOrderEnum] = Query(default=None, description="排序方向"),
    created_at_preset: Optional[TimePresetEnum] = Query(
        default=None, description="收录时间快捷筛选: 1d/3d/5d/7d/14d/30d..."
    ),
    pub_time_preset: Optional[TimePresetEnum] = Query(
        default=None, description="发布时间快捷筛选: 1d/3d/5d/7d/14d/30d..."
    ),
    only_available: bool = Query(
        default=True,
        description="仅返回预约仍有效（未取消/未失效）的记录；仅在 status=unfinished 时生效",
    ),
    t: NoCacheTs = None,
) -> ReserveLotteryQueryParams:
    """预约抽奖的 GET 查询参数。

    与 ``_advanced_query`` 的唯一差别是 ``only_available``：预约是否已取消 / 已失效
    由预约关系表决定（不在 lotdata.status 上），所以只有预约抽奖端点需要这个参数。
    """
    return ReserveLotteryQueryParams(
        page_num=page_num,
        page_size=page_size,
        start_ts=start_ts,
        end_ts=end_ts,
        sender_uid=sender_uid,
        min_participants=min_participants,
        max_participants=max_participants,
        status=status,
        is_grand_prize=is_grand_prize,
        keyword=keyword,
        sort_by=sort_by,
        sort_order=sort_order,
        created_at_preset=created_at_preset,
        pub_time_preset=pub_time_preset,
        only_available=only_available,
    )


# region get方法
@query_router.get(
    RouterPaths.GET_RESERVE_LOTTERY,
    name=RouterNames.GET_RESERVE_LOTTERY,
    summary="获取必抽的预约抽奖数据",
    response_model=CommonResponseModel[ResponsePaginationItems[ReserveInfoResp]],
    description="""获取必抽的预约抽奖数据，支持高级筛选（GET 查询，参数走 query string，
前端每次请求附带 t 时间戳防浏览器缓存）。
当 page_num 和 page_size 任一为 0 时，返回 svm 判断过的必抽的数据
否则返回分页数据（未传 status 时默认只返回未开奖且未超时的有效记录；
status=unfinished 时默认 only_available=true，过滤掉预约已取消/已失效的记录）""",
)
@cache(expire=180)
async def api_GetMustReserveLottery(
    background_task: BackgroundTasks,
    pagination: ReserveLotteryQueryParams = Depends(_reserve_advanced_query),
):
    result_items, total = await get_reserve_lottery(
        q=BiliLotDataQueryModel(
            business_type=LotteryBusinessType.Reserve,
            status=_parse_status(pagination.status),
            page_num=pagination.page_num,
            page_size=pagination.page_size,
            start_ts=pagination.start_ts,
            end_ts=pagination.end_ts,
            sender_uid=pagination.sender_uid,
            min_participants=pagination.min_participants,
            max_participants=pagination.max_participants,
            keyword=pagination.keyword,
            created_at_preset=pagination.created_at_preset,
            pub_time_preset=pagination.pub_time_preset,
            sort_by=pagination.sort_by,
            sort_order=pagination.sort_order,
            is_grand_prize=pagination.is_grand_prize,
            only_available=pagination.only_available,
        ),
        background_task=background_task,
    )
    return CommonResponseModel(
        data=ResponsePaginationItems[ReserveInfoResp](items=result_items, total=total)
    )


@query_router.get(
    RouterPaths.GET_OFFICIAL_LOTTERY,
    name=RouterNames.GET_OFFICIAL_LOTTERY,
    summary="获取必抽的官方抽奖数据",
    response_model=CommonResponseModel[ResponsePaginationItems[OfficialLotteryResp]],
    description="""获取必抽的官方抽奖数据，支持高级筛选（GET 查询，参数走 query string，
前端每次请求附带 t 时间戳防浏览器缓存）。
当 page_num 和 page_size 任一为 0 时，返回 svm 判断过的必抽的数据
否则返回分页数据（未传 status 时默认只返回未开奖且未超时的有效记录）""",
)
@cache(expire=180)
async def api_GetMustOfficialLottery(
    pagination: LotteryAdvancedQueryParams = Depends(_advanced_query),
):
    result_items, total = await get_official_lottery(
        q=BiliLotDataQueryModel(
            business_type=LotteryBusinessType.Official,
            status=_parse_status(pagination.status),
            page_num=pagination.page_num,
            page_size=pagination.page_size,
            start_ts=pagination.start_ts,
            end_ts=pagination.end_ts,
            sender_uid=pagination.sender_uid,
            min_participants=pagination.min_participants,
            max_participants=pagination.max_participants,
            keyword=pagination.keyword,
            created_at_preset=pagination.created_at_preset,
            pub_time_preset=pagination.pub_time_preset,
            sort_by=pagination.sort_by,
            sort_order=pagination.sort_order,
            is_grand_prize=pagination.is_grand_prize,
        )
    )
    return CommonResponseModel(
        data=ResponsePaginationItems[OfficialLotteryResp](
            items=result_items, total=total
        )
    )


@query_router.get(
    RouterPaths.GET_CHARGE_LOTTERY,
    name=RouterNames.GET_CHARGE_LOTTERY,
    summary="获取必抽的充电抽奖数据",
    response_model=CommonResponseModel[ResponsePaginationItems[ChargeLotteryResp]],
    description="""获取必抽的充电抽奖数据，支持高级筛选（GET 查询，参数走 query string，
前端每次请求附带 t 时间戳防浏览器缓存）。
当 page_num 和 page_size 任一为 0 时，返回 svm 判断过的必抽的数据
否则返回分页数据（未传 status 时默认只返回未开奖且未超时的有效记录）""",
)
@cache(expire=180)
async def api_GetChargeLottery(
    pagination: LotteryAdvancedQueryParams = Depends(_advanced_query),
):
    result_items, total = await get_charge_lottery(
        q=BiliLotDataQueryModel(
            business_type=LotteryBusinessType.Charge,
            status=_parse_status(pagination.status),
            page_num=pagination.page_num,
            page_size=pagination.page_size,
            start_ts=pagination.start_ts,
            end_ts=pagination.end_ts,
            sender_uid=pagination.sender_uid,
            min_participants=pagination.min_participants,
            max_participants=pagination.max_participants,
            keyword=pagination.keyword,
            created_at_preset=pagination.created_at_preset,
            pub_time_preset=pagination.pub_time_preset,
            sort_by=pagination.sort_by,
            sort_order=pagination.sort_order,
            is_grand_prize=pagination.is_grand_prize,
        )
    )
    return CommonResponseModel(
        data=ResponsePaginationItems[ChargeLotteryResp](items=result_items, total=total)
    )


@query_router.get(
    RouterPaths.GET_LIVE_LOTTERY,
    name=RouterNames.GET_LIVE_LOTTERY,
    summary="获取所有直播抽奖数据（分页）",
    response_model=CommonResponseModel[ResponsePaginationItems[LiveLotteryResp]],
    response_model_exclude_none=True,
    description="GET 查询，参数走 query string，前端每次请求附带 t 时间戳防浏览器缓存",
)
@cache(expire=180)
async def api_GetLiveLottery(
    pagination: LotteryPaginationParams = Depends(_pagination_query),
):
    result_items, total = await get_live_lottery(
        pagination.page_num, pagination.page_size
    )
    return CommonResponseModel(
        data=ResponsePaginationItems[LiveLotteryResp](items=result_items, total=total)
    )


# ==================== 直播抽奖落库数据（t_live_lottery）====================

# 分类统计的固定展示顺序：与前端筛选标签顺序一致
_LIVE_LOTTERY_TYPE_ORDER = (
    LiveLotteryType.GOLD_BOX.value,
    LiveLotteryType.ANCHOR.value,
    LiveLotteryType.RED_POCKET.value,
    LiveLotteryType.POPULAR_RED_POCKET.value,
)
_LIVE_LOTTERY_SORT_KEYS = ("id", "start_time", "end_time", "first_seen_at", "last_seen_at")


def _live_lottery_ts(value) -> int:
    """TIMESTAMP → 秒级 int（未知为 0），与契约层统一时间形态保持一致。"""
    return int(value.timestamp()) if value is not None else 0


def _live_lottery_raw(row) -> dict:
    """读取 ``t_live_lottery.raw_json``（驱动可能返回 dict 或 JSON 文本）。"""
    raw = getattr(row, "raw_json", None)
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw:
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except (TypeError, ValueError):
            return {}
    return {}


def _live_lottery_award_amount(lottery_type: str, raw: dict) -> float | None:
    """人均金额（元）：``award_per_capita`` 单位为分，仅天选时刻 / 普通红包有值。"""
    if lottery_type not in (
        LiveLotteryType.ANCHOR.value,
        LiveLotteryType.RED_POCKET.value,
    ):
        return None
    try:
        cents = int(round(float(raw.get("award_per_capita") or 0)))
    except (TypeError, ValueError):
        return None
    return round(cents / 100, 2) if cents > 0 else None


def _to_live_lottery_item(row) -> LiveLotteryItem:
    """``t_live_lottery`` 行 → 对外条目（奖品图 / 数量 / 金额 / 参与条件从 raw_json 透出）。"""
    raw = _live_lottery_raw(row)
    last_seen_ts = _live_lottery_ts(row.last_seen_at)
    end_time = int(row.end_time or 0)
    # anchor / red_pocket 落库时 end_time=0，真实结束时间只能由「采集时刻 + raw 剩余秒」推导。
    # 推导结果即使已过期也必须回传：前端靠 end_time 判定结束，若回 0 会退回 raw status
    # 把已过期记录显示成「进行中」，与 status=-1 的进行中筛选口径不一致。
    if end_time == 0 and last_seen_ts > 0:
        raw_status = int(row.status or 0)
        if str(row.lottery_type) == LiveLotteryType.ANCHOR.value and raw_status == 0:
            remain = int(raw.get("time") or 0)
        elif str(row.lottery_type) == LiveLotteryType.RED_POCKET.value and raw_status == 1:
            remain = int(raw.get("remain_time") or 0)
        else:
            remain = 0
        if remain > 0:
            end_time = last_seen_ts + remain
    award_users = [
        LiveLotteryAwardUser(
            uid=int(item.get("uid") or 0),
            uname=str(item.get("uname") or ""),
            face=str(item.get("face") or ""),
            level=int(item.get("level") or 0),
        )
        for item in (raw.get("award_users") or [])
        if isinstance(item, dict)
    ]
    return LiveLotteryItem(
        id=int(row.id),
        lottery_type=str(row.lottery_type),
        lottery_id=int(row.lottery_id or 0),
        room_id=int(row.room_id or 0),
        title=row.title,
        status=int(row.status or 0),
        start_time=int(row.start_time or 0),
        end_time=end_time,
        gift_id=int(row.gift_id or 0),
        gift_name=row.gift_name,
        award_name=row.award_name,
        sender_uid=int(row.sender_uid or 0),
        sender_name=row.sender_name,
        first_seen_at=_live_lottery_ts(row.first_seen_at),
        last_seen_at=last_seen_ts,
        award_num=int(raw.get("award_num") or raw.get("num") or 0),
        award_image=raw.get("award_image") or raw.get("asset_icon") or None,
        award_amount=_live_lottery_award_amount(str(row.lottery_type), raw),
        require_type=int(raw.get("require_type") or 0),
        require_value=int(raw.get("require_value") or 0),
        require_text=raw.get("require_text") or raw.get("require_message") or None,
        join_type=int(raw.get("join_type") or 0),
        gift_num=int(raw.get("gift_num") or 0),
        danmu=raw.get("danmu") or None,
        ruid=int(raw.get("ruid") or 0),
        award_users=award_users,
    )


@query_router.get(
    RouterPaths.GET_LIVE_LOTTERY_LIST,
    name=RouterNames.GET_LIVE_LOTTERY_LIST,
    summary="获取直播抽奖落库列表（金宝箱 / 天选时刻 / 红包 / 人气红包）",
    response_model=CommonResponseModel[ResponsePaginationItems[LiveLotteryItem]],
    description="""分页返回爬虫按直播间采集并写入 biliopusdb.t_live_lottery 的记录，
按 lottery_type + lottery_id 去重，支持按类型 / 房间 / 状态 / 关键词筛选。
status=-1 为跨类型「进行中」哨兵（含 end_time 未过期判定）；不传 status 时
查看全部并把进行中记录置顶。GET 查询，前端每次请求附带 t 时间戳防浏览器缓存。""",
)
@cache(expire=180, key_builder=lottery_query_cache_key)
async def api_GetLiveLotteryList(
    page_num: int = Query(default=1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量，最大 100"),
    lottery_type: Optional[str] = Query(
        default=None,
        description="抽奖类型: gold_box / anchor / red_pocket / popular_red_pocket，不传为全部",
    ),
    room_id: Optional[int] = Query(default=None, ge=0, description="直播间 id"),
    status: Optional[int] = Query(
        default=None,
        description="抽奖状态：-1=跨类型进行中（默认口径由前端显式传入）；其他值按类型原始 status 精确匹配；不传=全部（进行中置顶）",
    ),
    keyword: Optional[str] = Query(
        default=None, max_length=100, description="关键词（标题 / 礼物 / 奖品 / 发送者）"
    ),
    sort_by: str = Query(
        default="last_seen_at", description="排序字段: id/start_time/end_time/first_seen_at/last_seen_at"
    ),
    sort_order: str = Query(default="desc", description="排序方向: asc/desc"),
    t: NoCacheTs = None,
):
    if lottery_type not in (None, "", *_LIVE_LOTTERY_TYPE_ORDER):
        return CommonResponseModel(
            code=400,
            msg="lottery_type 仅支持 gold_box / anchor / red_pocket / popular_red_pocket",
            data=None,
        )
    if sort_by not in _LIVE_LOTTERY_SORT_KEYS or sort_order not in ("asc", "desc"):
        return CommonResponseModel(
            code=400,
            msg=f"sort_by 仅支持 {'/'.join(_LIVE_LOTTERY_SORT_KEYS)}，sort_order 仅支持 asc/desc",
            data=None,
        )

    rows, total = await live_lottery_read_helper.list_items(
        page_num=page_num,
        page_size=page_size,
        lottery_type=lottery_type or None,
        room_id=room_id,
        status=status,
        keyword=keyword,
        sort_by=sort_by,
        sort_order=sort_order,
        ongoing_first=status is None,
    )
    return CommonResponseModel(
        data=ResponsePaginationItems[LiveLotteryItem](
            items=[_to_live_lottery_item(row) for row in rows],
            total=total,
        )
    )


@query_router.get(
    RouterPaths.GET_LIVE_LOTTERY_STATS,
    name=RouterNames.GET_LIVE_LOTTERY_STATS,
    summary="获取直播抽奖落库分类统计",
    response_model=CommonResponseModel[LiveLotteryStatsResp],
    description="返回 t_live_lottery 按抽奖类型聚合的记录数，供前端筛选标签展示数量。",
)
@cache(expire=180, key_builder=lottery_query_cache_key)
async def api_GetLiveLotteryStats(t: NoCacheTs = None):
    stats, total = await live_lottery_read_helper.stats_by_type()
    stats_map = dict(stats)
    # 固定四类顺序在前，未知类型（历史脏数据）按名称追加在后
    ordered_types = list(_LIVE_LOTTERY_TYPE_ORDER) + sorted(
        set(stats_map) - set(_LIVE_LOTTERY_TYPE_ORDER)
    )
    return CommonResponseModel(
        data=LiveLotteryStatsResp(
            rows=[
                LiveLotteryTypeStat(lottery_type=key, total=stats_map.get(key, 0))
                for key in ordered_types
            ],
            total=total,
            generated_at=int(time.time()),
        )
    )


@query_router.get(
    RouterPaths.GET_TOPIC_LOTTERY,
    name=RouterNames.GET_TOPIC_LOTTERY,
    summary="获取所有话题抽奖数据（分页+筛选）",
    response_model=CommonResponseModel[ResponsePaginationItems[TopicLotteryResp]],
    response_model_exclude_none=True,
    description="GET 查询，参数走 query string，前端每次请求附带 t 时间戳防浏览器缓存",
)
@cache(expire=180)
async def api_GetTopicLottery(
    pagination: LotteryAdvancedQueryParams = Depends(_advanced_query),
):
    result_items, total = await get_topic_lottery(
        pagination.page_num,
        pagination.page_size,
        keyword=pagination.keyword,
    )
    return CommonResponseModel(
        data=ResponsePaginationItems[TopicLotteryResp](items=result_items, total=total)
    )


@query_router.get(
    RouterPaths.GET_LOTTERY_DATA_SUMMARY,
    name=RouterNames.GET_LOTTERY_DATA_SUMMARY,
    summary="获取管理端抽奖数据汇总",
    response_model=CommonResponseModel[LotteryDataSummaryResp],
    description="""按抽奖类型汇总 bili-crawler 的抽奖数据（管理端使用）：
未开奖数（还没到开奖时间）、昨日/本周/本月新增、累计总量、24 小时内即将开奖、
待抓开奖结果积压、大奖数量、参与人数分布、近 14 天新增趋势、
今天起未来 14 天开奖趋势（按开奖时间排期，含今天），
并额外汇总话题抽奖 / 直播抽奖 / 第三方动态抽奖等独立数据源。
GET 查询，前端每次请求附带 t 时间戳防浏览器缓存（后端不使用该值）。""",
)
@cache(expire=180, key_builder=lottery_query_cache_key)
async def api_GetLotteryDataSummary(t: NoCacheTs = None):
    # 时间边界按服务端本地时区计算，与库内 created_at（TIMESTAMP）直接比较
    now_dt = datetime.datetime.now()
    today_start = now_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    yesterday_start = today_start - datetime.timedelta(days=1)
    prev_day_start = today_start - datetime.timedelta(days=2)
    week_start = today_start - datetime.timedelta(days=today_start.weekday())
    month_start = today_start.replace(day=1)
    trend_start = today_start - datetime.timedelta(days=SUMMARY_TREND_DAYS - 1)
    # 开奖趋势是「未来排期」：从今天 00:00 起连续 N 天
    draw_trend_start = today_start
    draw_trend_end = today_start + datetime.timedelta(days=SUMMARY_DRAW_TREND_DAYS)
    now_ts = int(time.time())
    business_types = [bt for bt, _, _ in _LOTDATA_TYPE_KEYS]

    # 12 个数据源互不依赖，全部并发；asyncio_gather 内部捕获异常并返回 None，
    # 单个查询失败只让对应指标缺省，与原「逐段 try/except」的降级口径一致。
    (
        base_stats,
        live_stats,
        pending_stats,
        participant_stats,
        grand_by_bt,
        latest_created_at,
        daily_trend,
        daily_draw_trend,
        others_summary,
        others_trend,
        topic_stats,
        live_summary,
    ) = await asyncio_gather(
        grpc_sql_helper.get_lottery_base_stats(
            yesterday_start=yesterday_start,
            prev_day_start=prev_day_start,
            today_start=today_start,
            week_start=week_start,
            month_start=month_start,
            business_types=business_types,
        ),
        grpc_sql_helper.get_lottery_live_stats(now_ts, business_types),
        grpc_sql_helper.get_lottery_pending_stats(now_ts, business_types),
        grpc_sql_helper.get_lottery_participants_stats(business_types),
        grpc_sql_helper.get_lottery_grand_prize_stats(),
        grpc_sql_helper.get_lottery_latest_created_at(),
        grpc_sql_helper.get_lottery_daily_new_trend(trend_start),
        grpc_sql_helper.get_lottery_daily_draw_trend(
            int(draw_trend_start.timestamp()), int(draw_trend_end.timestamp())
        ),
        SqlHelper.get_others_lot_summary(
            yesterday_start=yesterday_start,
            prev_day_start=prev_day_start,
            today_start=today_start,
            week_start=week_start,
            month_start=month_start,
        ),
        SqlHelper.get_others_lot_daily_new_trend(trend_start),
        topic_sqlhelper.get_traffic_card_summary(),
        live_lottery_read_helper.summary_stats(
            yesterday_start=yesterday_start,
            prev_day_start=prev_day_start,
            today_start=today_start,
            week_start=week_start,
            month_start=month_start,
            now_ts=now_ts,
        ),
    )

    lot_ok = base_stats is not None
    live_ok = live_stats is not None
    pending_ok = pending_stats is not None
    participants_ok = participant_stats is not None
    grand_ok = grand_by_bt is not None

    # 4 条 lotdata 查询按 business_type 合并成一份
    stats_by_bt: dict[int, dict] = {}
    for stats_rows in (base_stats, live_stats, pending_stats, participant_stats):
        for stat in stats_rows or []:
            stats_by_bt.setdefault(
                _safe_int(stat.get("business_type"), -1), {}
            ).update(stat)

    rows: List[LotterySummaryRow] = []
    for business_type, key, type_name in _LOTDATA_TYPE_KEYS:
        stat = stats_by_bt.get(business_type) or {}
        rows.append(
            LotterySummaryRow(
                key=key,
                type_name=type_name,
                source="lotdata",
                total=_safe_int(stat.get("total")) if lot_ok else 0,
                not_drawn=_safe_int(stat.get("not_drawn")) if live_ok else None,
                drawing_soon_24h=_safe_int(stat.get("drawing_soon_24h"))
                if live_ok
                else None,
                pending_result=_safe_int(stat.get("pending_result"))
                if pending_ok
                else None,
                grand_prize=grand_by_bt.get(business_type, 0) if grand_ok else None,
                new_yesterday=_safe_int(stat.get("new_yesterday")) if lot_ok else None,
                new_prev_day=_safe_int(stat.get("new_prev_day")) if lot_ok else None,
                new_this_week=_safe_int(stat.get("new_this_week")) if lot_ok else None,
                new_this_month=_safe_int(stat.get("new_this_month"))
                if lot_ok
                else None,
                participants_avg=_safe_int(stat.get("participants_avg"))
                if participants_ok and stat.get("participants_avg") is not None
                else None,
                participants_max=_safe_int(stat.get("participants_max"))
                if participants_ok and stat.get("participants_max") is not None
                else None,
                participants_total=_safe_int(stat.get("participants_total"))
                if participants_ok
                else None,
            )
        )

    # 近 N 天新增趋势（缺失的天 / 数据源补 0，保证折线连续）
    trend_counts: dict[str, dict[str, int]] = {}
    for day, business_type, cnt in daily_trend or []:
        key = _BUSINESS_TYPE_KEY.get(int(business_type))
        if key:
            trend_counts.setdefault(str(day), {})[key] = int(cnt)

    # ---- 第三方抽奖动态（t_lotdyninfo）：仅按收录时间统计新增 ----
    others_row = LotterySummaryRow(
        key="others_dyn", type_name="第三方动态抽奖", source="t_lotdyninfo"
    )
    if others_summary:
        others_row.total = _safe_int(others_summary.get("total"))
        others_row.new_yesterday = _safe_int(others_summary.get("new_yesterday"))
        others_row.new_prev_day = _safe_int(others_summary.get("new_prev_day"))
        others_row.new_this_week = _safe_int(others_summary.get("new_this_week"))
        others_row.new_this_month = _safe_int(others_summary.get("new_this_month"))
    for day, cnt in others_trend or []:
        trend_counts.setdefault(str(day), {})["others_dyn"] = int(cnt)
    rows.append(others_row)

    # ---- 话题抽奖（t_traffic_card）：无收录时间，仅统计总量与未截止数 ----
    topic_row = LotterySummaryRow(
        key="topic", type_name="话题抽奖", source="t_traffic_card"
    )
    if topic_stats:
        topic_row.total = _safe_int(topic_stats.get("total"))
        topic_row.not_drawn = _safe_int(topic_stats.get("not_drawn"))
    rows.append(topic_row)

    # ---- 直播抽奖（t_live_lottery）：总量 / 进行中 / 24h 内开奖 / 各时间窗口新增 ----
    live_row = LotterySummaryRow(
        key="live", type_name="直播抽奖", source="t_live_lottery"
    )
    if live_summary:
        live_row.total = live_summary.get("total", 0)
        live_row.not_drawn = live_summary.get("not_drawn")
        live_row.drawing_soon_24h = live_summary.get("drawing_soon_24h")
        live_row.new_yesterday = live_summary.get("new_yesterday")
        live_row.new_prev_day = live_summary.get("new_prev_day")
        live_row.new_this_week = live_summary.get("new_this_week")
        live_row.new_this_month = live_summary.get("new_this_month")
    rows.append(live_row)

    # ---- 近 N 天新增趋势（缺失的天 / 数据源补 0，保证折线连续） ----
    trend = [
        LotteryTrendPoint(
            date=day,
            counts={
                key: trend_counts.get(day, {}).get(key, 0)
                for key in _SUMMARY_TREND_KEYS
            },
        )
        for day in _day_keys(trend_start, SUMMARY_TREND_DAYS)
    ]

    # ---- 未来 N 天开奖趋势（今天起，按开奖时间所在自然日聚合，缺失的天补 0） ----
    draw_trend_counts: dict[str, dict[str, int]] = {}
    for day, business_type, cnt in daily_draw_trend or []:
        key = _BUSINESS_TYPE_KEY.get(int(business_type))
        if key:
            draw_trend_counts.setdefault(str(day), {})[key] = int(cnt)
    draw_trend = [
        LotteryTrendPoint(
            date=day,
            counts={
                key: draw_trend_counts.get(day, {}).get(key, 0)
                for key in _SUMMARY_DRAW_TREND_KEYS
            },
        )
        for day in _day_keys(draw_trend_start, SUMMARY_DRAW_TREND_DAYS)
    ]

    return CommonResponseModel(
        data=LotteryDataSummaryResp(
            generated_at=now_ts,
            latest_created_at=int(latest_created_at.timestamp())
            if latest_created_at
            else None,
            rows=rows,
            trend=trend,
            draw_trend=draw_trend,
        )
    )


async def _build_upcoming_items(rows: list[Lotdata]) -> list[UpcomingLotteryItem]:
    """即将开奖明细装配：明细字段 + 卡片 `raw` + `extra_info`。

    `extra_info` 一次批量查（`t_lot_extra_info`），与行数无关（无 N+1）。
    """
    extra_map = await bos.get_extra_info_map([int(r.lottery_id) for r in rows])
    return [
        UpcomingLotteryItem(
            lottery_id=int(r.lottery_id),
            business_id=int(r.business_id) if r.business_id is not None else None,
            business_type=int(r.business_type),
            key=_BUSINESS_TYPE_KEY.get(int(r.business_type), ""),
            type_name=_BUSINESS_TYPE_NAME.get(int(r.business_type), "未知类型"),
            lottery_time=int(r.lottery_time or 0),
            participants=int(r.participants) if r.participants is not None else None,
            sender_uid=int(r.sender_uid) if r.sender_uid is not None else None,
            raw=LotdataResp.model_validate(r),
            extra_info=(
                OfficialLotExtraInfoResp(
                    lottery_type=int(r.business_type),
                    is_grand_prize=bool(extra_map[int(r.lottery_id)].is_grand_prize),
                    judge_reason=extra_map[int(r.lottery_id)].judge_reason,
                    judge_version=extra_map[int(r.lottery_id)].judge_version,
                )
                if int(r.lottery_id) in extra_map
                else None
            ),
        )
        for r in rows
    ]


@query_router.get(
    RouterPaths.GET_UPCOMING_LOTTERY,
    name=RouterNames.GET_UPCOMING_LOTTERY,
    summary=f"即将开奖明细（分页，默认 {SUMMARY_UPCOMING_HOURS} 小时内，无条数截断）",
    response_model=CommonResponseModel[ResponsePaginationItems[UpcomingLotteryItem]],
    response_model_exclude_none=True,
    description=f"""即将开奖明细分页查询（首页轮播 / 数据汇总页共用，2.67.0）。

- 窗口：`within_hours`（默认 {SUMMARY_UPCOMING_HOURS} 小时），只取 `status=0` 且开奖时间未到的记录；
- 分页：`page_num` / `page_size`（上限 {UPCOMING_PAGE_SIZE_MAX}），与普通抽奖列表（GetOfficialLottery 等）同范式，
  **不设条数上限、不做静默截断**，`total` 为窗口内总数；
- 类型：`key` 可筛 official / reserve / charge（topic / others_dyn 不在 lotdata，返回空页）；
- 排序：开奖时间升序（最近开奖的在前）；
- 每条明细自带卡片 `raw` + `extra_info`，前端可直接 normalizeLotteryData 渲染；
- 固定 2 条 SQL（count + 分页查询）+ 1 次批量 extra_info，成本与页大小无关。""",
)
async def api_GetUpcomingLottery(
    page_num: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(
        8,
        ge=1,
        le=UPCOMING_PAGE_SIZE_MAX,
        description=f"每页条数（上限 {UPCOMING_PAGE_SIZE_MAX}）",
    ),
    key: Optional[str] = Query(
        None, description="抽奖类型筛选：official / reserve / charge，缺省=全部"
    ),
    within_hours: int = Query(
        SUMMARY_UPCOMING_HOURS, ge=1, le=72, description="开奖时间窗口（小时）"
    ),
    t: NoCacheTs = None,
):
    business_types: list[int] | None = None
    if key:
        business_types = [bt for bt, k in _BUSINESS_TYPE_KEY.items() if k == key]
        if not business_types:
            # 非 lotdata 类型（topic / others_dyn）或拼错：明确空页，不查库
            return CommonResponseModel(
                data=ResponsePaginationItems[UpcomingLotteryItem](items=[], total=0)
            )
    rows, total = await grpc_sql_helper.get_upcoming_lottery(
        int(time.time()),
        page_size,
        within_hours,
        offset=(page_num - 1) * page_size,
        business_types=business_types,
    )
    items = await _build_upcoming_items(list(rows))
    return CommonResponseModel(
        data=ResponsePaginationItems[UpcomingLotteryItem](items=items, total=total)
    )


@query_router.get(
    RouterPaths.GET_ALL_LOTTERY,
    name=RouterNames.GET_ALL_LOTTERY,
    summary="获取所有抽奖信息（按收录时间和发布时间过滤，支持分页）",
    response_model=CommonResponseModel[AllLotteryResp],
    description="""
获取svm判断过的必抽的预约抽奖数据和官方抽奖数据，按收录时间(created_at)和发布时间(pubTime)过滤普通抽奖
普通抽奖列表支持分页：page_num 从 0 开始，page_size 默认 1000（最大 1000），page_size=0 时返回全部。
GET 查询，前端每次请求附带 t 时间戳防浏览器缓存。
        """,
)
async def api_GetAllLottery(
    created_at_preset: TimePresetEnum | None = Query(
        default=None,
        description="收录时间快捷筛选: 1d/3d/5d/7d/14d/30d，默认不筛选",
    ),
    created_at_start: int | None = Query(
        default=None,
        ge=0,
        description="收录起始时间（Unix 秒），preset 优先级高于此字段",
    ),
    created_at_end: int | None = Query(
        default=None, ge=0, description="收录结束时间（Unix 秒）"
    ),
    pub_time_preset: TimePresetEnum | None = Query(
        default=None,
        description="发布时间快捷筛选: 1d/3d/5d/7d/14d/30d，默认不筛选",
    ),
    pub_time_start: int | None = Query(
        default=None,
        ge=0,
        description="发布起始时间（Unix 秒），preset 优先级高于此字段",
    ),
    pub_time_end: int | None = Query(
        default=None, ge=0, description="发布结束时间（Unix 秒）"
    ),
    page_num: int = Query(default=1, ge=1, description="页码，从 1 开始，最小值为 1"),
    page_size: int = Query(
        default=1000,
        ge=1,
        le=1000,
        description="每页数量，最大 1000，默认 1000，最小值为 1",
    ),
    t: NoCacheTs = None,
):
    result: AllLotteryResp = await get_all_lottery(
        created_at_preset=created_at_preset,
        created_at_start=created_at_start,
        created_at_end=created_at_end,
        pub_time_preset=pub_time_preset,
        pub_time_start=pub_time_start,
        pub_time_end=pub_time_end,
        page_num=page_num,
        page_size=page_size,
    )
    return CommonResponseModel(data=result)


# endregion


@router.post(
    RouterPaths.ADD_DYNAMIC_LOTTERY,
    name=RouterNames.ADD_DYNAMIC_LOTTERY,
    summary="提交抽奖动态(官抽，预约，充电)，自动解析抽奖信息",
    response_model=CommonResponseModel[AddDynamicLotteryResp],
    response_model_exclude_none=True,
)
@cache(8 * 3600)
async def api_AddLottery(
    data: AddDynamicLotteryReq = Body(...),
):
    resp: AddDynamicLotteryResp = await add_dynamic_lottery_by_dynamic_id(
        data.dynamic_id_or_url
    )
    return CommonResponseModel(data=resp)


@router.post(
    RouterPaths.BULK_ADD_DYNAMIC_LOTTERY,
    name=RouterNames.BULK_ADD_DYNAMIC_LOTTERY,
    summary="批量提交抽奖动态(官抽，预约，充电)，自动解析抽奖信息",
    response_model=CommonResponseModel[list[AddDynamicLotteryResp]],
    response_model_exclude_none=True,
)
@cache(8 * 3600)
async def api_BulkAddLottery(
    data: BulkAddDynamicLotteryReq = Body(...),
):
    resp = await asyncio_gather(
        *[add_dynamic_lottery_by_dynamic_id(d) for d in data.dynamic_id_or_urls]
    )
    return CommonResponseModel(data=resp)


@router.post(
    RouterPaths.ADD_TOPIC_LOTTERY,
    name=RouterNames.ADD_TOPIC_LOTTERY,
    summary="提交话题抽奖",
    response_model=CommonResponseModel[AddTopicLotteryResp],
    response_model_exclude_none=True,
)
@cache(8 * 3600)
async def api_AddTopicLottery(
    data: AddTopicLotteryReq = Body(...),
):
    resp: AddTopicLotteryResp = await add_topic_lottery(
        data.topic_id
    )  # 先同步执行一次，看看能不能成功，如果不成功就不加入后台任务了
    return CommonResponseModel(data=resp)


@router.post(
    RouterPaths.BULK_ADD_TOPIC_LOTTERY,
    name=RouterNames.BULK_ADD_TOPIC_LOTTERY,
    summary="批量提交话题抽奖",
    response_model=CommonResponseModel[list[AddTopicLotteryResp]],
    response_model_exclude_none=True,
)
@cache(8 * 3600)
async def api_BulkAddTopicLottery(
    data: BulkAddTopicLotteryReq = Body(...),
):
    resp = await asyncio_gather(*[add_topic_lottery(tid) for tid in data.topic_ids])
    return CommonResponseModel(data=resp)


@router.post(
    RouterPaths.ADD_OTHERS_LOT_DYN,
    name=RouterNames.ADD_OTHERS_LOT_DYN,
    summary="提交第三方抽奖动态，自动解析抽奖信息",
    response_model=CommonResponseModel[AddDynamicLotteryResp],
    response_model_exclude_none=True,
)
async def api_AddOthersLotDyn(
    data: AddDynamicLotteryReq = Body(...),
    background_tasks: BackgroundTasks = BackgroundTasks(),
    user: GatewayUserInfo = Depends(require_gateway_login),
):
    """提交第三方抽奖动态

    需要登录态：通过网关注入的 ``x-bili-*`` 头校验用户有效登录状态，
    未登录或校验失败则拒绝访问（HTTP 401）。

    校验动态ID并查重后，通过后台任务获取动态详情、解析并入库
    :param data: 包含 dynamic_id_or_url 的请求体
    :param background_tasks: FastAPI 后台任务
    :param user: 网关鉴权解析出的登录用户信息
    """
    resp, dynamic_id, lot_round_id = await add_others_lot_dyn_by_dynamic_id(
        data.dynamic_id_or_url
    )
    if dynamic_id is not None and lot_round_id is not None:
        background_tasks.add_task(process_others_lot_dyn, dynamic_id, lot_round_id)
    return CommonResponseModel(data=resp)


@router.post(
    RouterPaths.BULK_ADD_OTHERS_LOT_DYN,
    name=RouterNames.BULK_ADD_OTHERS_LOT_DYN,
    summary="批量提交第三方抽奖动态，自动解析抽奖信息",
    response_model=CommonResponseModel[list[AddDynamicLotteryResp]],
    response_model_exclude_none=True,
)
async def api_BulkAddOthersLotDyn(
    data: BulkAddOthersLotDynReq = Body(...),
    background_tasks: BackgroundTasks = BackgroundTasks(),
    user: GatewayUserInfo = Depends(require_gateway_login),
):
    """批量提交第三方抽奖动态

    需要登录态：通过网关注入的 ``x-bili-*`` 头校验用户有效登录状态，
    未登录或校验失败则拒绝访问（HTTP 401）。

    并行校验所有动态ID并查重，对通过校验的项通过后台任务获取动态详情、解析并入库
    :param data: 包含 dynamic_id_or_urls 的请求体
    :param background_tasks: FastAPI 后台任务
    :param user: 网关鉴权解析出的登录用户信息
    """
    results = await asyncio_gather(
        *[add_others_lot_dyn_by_dynamic_id(url) for url in data.dynamic_id_or_urls]
    )
    for resp, dynamic_id, lot_round_id in results:
        if dynamic_id is not None and lot_round_id is not None:
            background_tasks.add_task(process_others_lot_dyn, dynamic_id, lot_round_id)
    return CommonResponseModel(data=[r[0] for r in results])


@query_router.post(
    RouterPaths.SEARCH_LOTTERY_BY_KEYWORD,
    name=RouterNames.SEARCH_LOTTERY_BY_KEYWORD,
    summary="根据关键词搜索抽奖信息",
    response_model=CommonResponseModel[ResponsePaginationItems[LotdataResp]],
    response_model_exclude_none=True,
)
async def api_Search(
    pagination: LotterySearchPaginationParams,
):
    # 转换为 offset-limit 形式传递给底层函数
    # max(0, ...) 防止 page_num=0 时 offset 为负数导致 SQL 语法错误
    offset = max(0, (pagination.page_num - 1) * pagination.page_size)
    # 字面匹配（含 2-gram 拆词）：结果一定包含关键词或其中文片段；
    # 不做向量兜底，避免短中文关键词被 e5 排到无关奖品上。
    # 命中总数由底层返回真实值，不再用分页推导。
    result, total = await search_lottery_by_keyword(
        pagination.keyword, limit=pagination.page_size, offset=offset
    )
    # ORM 行必须显式转成 LotdataResp：ResponsePaginationItems 不参数化时泛型 T 退化为 Any，
    # 不会对 items 做 from_attributes 转换，直接塞 ORM 对象会在序列化阶段抛
    # PydanticSerializationError（unknown type Lotdata）
    items = [LotdataResp.model_validate(r) for r in result]
    return CommonResponseModel(
        data=ResponsePaginationItems[LotdataResp](items=items, total=total)
    )


@query_router.get(
    RouterPaths.GET_OTHERS_LOT_DYN_LIST,
    name=RouterNames.GET_OTHERS_LOT_DYN_LIST,
    summary="获取第三方抽奖动态列表（分页+排序+时间筛选）",
    description="GET 查询，所有筛选/分页参数走 query string，前端每次请求附带 t 时间戳防浏览器缓存",
    response_model=CommonResponseModel[ResponsePaginationItems[OthersLotDynItem]],
)
@cache(expire=180)
async def api_GetOthersLotDynList(
    pagination: LotteryPaginationParams = Depends(_pagination_query),
    sort_by: OthersLotDynSortEnum = OthersLotDynSortEnum.created_at,
    sort_order: OthersLotDynSortOrderEnum = OthersLotDynSortOrderEnum.desc,
    is_lot: bool | None = None,
    is_grand_prize: bool | None = Query(
        default=None,
        description="大奖筛选: True-只看大奖 / False-排除大奖 / 不传-不过滤",
        json_schema_extra={
            "filter_display_name": "只看大奖",
            "filter_widget": "switch",
            "filter_description": "只返回 LLM 判定为大奖的抽奖动态",
        },
    ),
    created_at_preset: TimePresetEnum | None = None,
    pub_time_preset: TimePresetEnum | None = None,
    pub_time_start: int | None = None,
    pub_time_end: int | None = None,
    created_at_start: int | None = None,
    created_at_end: int | None = None,
    user: GatewayUserInfo = Depends(require_gateway_login),
):
    """获取第三方抽奖动态列表，支持分页、排序和时间筛选

    需要登录态：通过网关注入的 ``x-bili-*`` 头校验用户有效登录状态，
    未登录或校验失败则拒绝访问（HTTP 401）。

    :param pagination: 分页参数
    :param sort_by: 排序字段，pubTime 或 created_at
    :param sort_order: 排序方向，asc 或 desc
    :param is_lot: 是否只返回抽奖动态，None 表示不过滤
    :param is_grand_prize: 大奖筛选：True-只看大奖 / False-排除大奖 / None-不过滤
    :param created_at_preset: 收录时间快捷筛选（1d/3d/5d/7d/14d/30d），优先级高于 created_at_start
    :param pub_time_preset: 发布时间快捷筛选（1d/3d/5d/7d/14d/30d），优先级高于 pub_time_start
    :param pub_time_start: 发布时间起始（Unix 时间戳，秒）
    :param pub_time_end: 发布时间截止（Unix 时间戳，秒）
    :param created_at_start: 数据库收录时间起始（Unix 时间戳，秒）
    :param created_at_end: 数据库收录时间截止（Unix 时间戳，秒）
    :param user: 网关鉴权解析出的登录用户信息
    """
    # 时间快捷筛选处理
    if created_at_preset is not None:
        days = int(created_at_preset.value.replace("d", ""))
        created_at_start = int(time.time() - days * 86400)
    if pub_time_preset is not None:
        days = int(pub_time_preset.value.replace("d", ""))
        pub_time_start = int(time.time() - days * 86400)

    # 单个 session 内完成主分页查询 + 奖品关联查询，减少数据库往返
    items, total, cached_infos = await SqlHelper.getLotDynListPaginatedWithPrizes(
        page_num=pagination.page_num,
        page_size=pagination.page_size,
        sort_by=sort_by.value,
        sort_order=sort_order.value,
        is_lot=is_lot,
        is_grand_prize=is_grand_prize,
        pub_time_start=pub_time_start,
        pub_time_end=pub_time_end,
        created_at_start=created_at_start,
        created_at_end=created_at_end,
    )

    # 构建响应，附加 extra_info（已合并 prize_names / lottery_time，统一来自 t_lot_extra_info）
    result_items: list[OthersLotDynItem] = []
    for item in items:
        obj = OthersLotDynItem.model_validate(item)
        cached = cached_infos.get(item.dynId)
        # 有 extra_info 数据时填充，否则直接为 None（不捏造默认值）
        obj.extra_info = (
            CommonLotExtraInfoResp(
                is_lot=bool(cached.is_lot),
                is_grand_prize=bool(cached.is_grand_prize),
                need_comment=bool(cached.need_comment),
                need_repost=bool(cached.need_repost),
                required_topic_text=cached.required_topic_text,
                prize_names=cached.prize_names or [],
                lottery_time=cached.lottery_time,
                lot_type=cached.lot_type,
                predicted_at=cached.predicted_at,
            )
            if cached
            else None
        )
        result_items.append(obj)

    return CommonResponseModel(
        data=ResponsePaginationItems[OthersLotDynItem](
            items=result_items,
            total=total,
        )
    )


@query_router.get(
    RouterPaths.GET_LOTTERY_FILTER_PARAMS,
    name=RouterNames.GET_LOTTERY_FILTER_PARAMS,
    summary="获取各抽奖查询接口的筛选参数元数据（供前端动态生成筛选UI）",
    response_model=CommonResponseModel[LotteryFilterParamsResp],
    response_model_exclude_none=True,
)
async def api_GetLotteryFilterParams():
    """返回各抽奖查询接口的筛选参数元数据。
    元数据直接从对应的 Pydantic 筛选模型自省生成，
    与端点处理函数实际接收的参数完全一致（单一来源）。
    """

    endpoints = [
        EndpointFilterMeta(
            endpoint_path="GetReserveLottery",
            display_name="预约抽奖",
            params=pydantic_model_to_filter_params(ReserveLotteryQueryParams),
        ),
        EndpointFilterMeta(
            endpoint_path="GetOfficialLottery",
            display_name="官方抽奖",
            params=pydantic_model_to_filter_params(LotteryAdvancedQueryParams),
        ),
        EndpointFilterMeta(
            endpoint_path="GetChargeLottery",
            display_name="充电抽奖",
            params=pydantic_model_to_filter_params(LotteryAdvancedQueryParams),
        ),
        EndpointFilterMeta(
            endpoint_path="GetTopicLottery",
            display_name="话题抽奖",
            params=pydantic_model_to_filter_params(LotteryAdvancedQueryParams),
        ),
        EndpointFilterMeta(
            endpoint_path="GetOthersLotDynList",
            display_name="第三方抽奖动态列表",
            params=pydantic_model_to_filter_params(OthersLotDynListFilterMetadata),
        ),
        EndpointFilterMeta(
            endpoint_path="GetLiveLotteryList",
            display_name="直播抽奖",
            params=pydantic_model_to_filter_params(LiveLotteryFilterMetadata),
        ),
    ]
    return CommonResponseModel(data=LotteryFilterParamsResp(endpoints=endpoints))


@query_router.get(
    RouterPaths.GET_LOTTERY_DETAIL,
    name=RouterNames.GET_LOTTERY_DETAIL,
    summary="按 lottery_id 获取单个抽奖卡片详情",
    response_model=CommonResponseModel[LotteryDetailResp],
    response_model_exclude_none=True,
    description="""供前端抽奖卡片详情页（/app/lot-data/card-detail?id=）按规范互动资源 ID
（dyndetail.lotdata.lottery_id）拉取完整卡片数据：lotdata 原始行 + t_lot_extra_info 附加信息，
形态与 GetOfficialLottery 列表项的 raw + extra_info 对齐，前端可直接 normalizeLotteryData 渲染。
注意：预约 sid（business_id）/ 天选 lot_id / 第三方 dynId 均不是本接口的合法入参。
GET 查询，lottery_id 走 query string，前端每次请求附带 t 时间戳防浏览器缓存。""",
)
@cache(expire=60)
async def api_GetLotteryDetail(
    lottery_id: int = Query(..., description="lotdata 主键 lottery_id（对外互动资源 ID）"),
    t: NoCacheTs = None,
):
    async with grpc_sql_helper.async_session() as session:
        row = (
            await session.execute(
                select(Lotdata).where(Lotdata.lottery_id == lottery_id).limit(1)
            )
        ).scalar_one_or_none()
    if row is None:
        return CommonResponseModel(code=404, msg="抽奖不存在", data=None)
    # extra_info 单独批量查（与主表解耦），仅落库 is_grand_prize，
    # lottery_type 等与 GetOfficialLottery 同口径由 OfficialLotExtraInfoResp 计算
    _ei = (await bos.get_extra_info_map([lottery_id])).get(lottery_id)
    return CommonResponseModel(
        data=LotteryDetailResp(
            raw=LotdataResp.model_validate(row),
            extra_info=(
                OfficialLotExtraInfoResp(
                    lottery_type=row.business_type,
                    is_grand_prize=bool(_ei.is_grand_prize),
                    judge_reason=_ei.judge_reason,
                    judge_version=_ei.judge_version,
                )
                if _ei
                else None
            ),
        )
    )


#: 批量详情单次允许的最大 lottery_id 个数（与批量互动态 /interaction/status 的 50 口径一致）
LOTTERY_DETAIL_BATCH_LIMIT = 50


@query_router.get(
    RouterPaths.GET_LOTTERY_DETAIL_LIST,
    name=RouterNames.GET_LOTTERY_DETAIL_LIST,
    summary=f"按 lottery_ids 批量获取抽奖卡片详情（列表页专用，限 {LOTTERY_DETAIL_BATCH_LIMIT} 个）",
    response_model=CommonResponseModel[LotteryDetailListResp],
    response_model_exclude_none=True,
    description=f"""列表页专用批量版本：一次查询多条抽奖的卡片详情，替代逐张调用 GetLotteryDetail。

- 入参 lottery_ids 为逗号分隔的 lotdata 主键（超过 {LOTTERY_DETAIL_BATCH_LIMIT} 个按顺序截断，
  前端需自行分片；重复 id 只返回一次），与批量互动态 /interaction/status 的 bizIds 同口径；
- 单次请求固定 2 条 SQL：lotdata 一次 ``IN`` 查询 + t_lot_extra_info 一次批量查询，
  与 id 数量无关（无 N+1）；
- 返回 items 与请求顺序一致，元素形态与 GetLotteryDetail 的 data 完全一致（raw + extra_info）；
  missing_ids 为 lotdata 中未命中的 id（单个版本此时返回 code=404）；
- GET 查询，前端每次请求附带 t 时间戳防浏览器缓存。""",
)
@cache(expire=60)
async def api_GetLotteryDetailList(
    lottery_ids: str = Query(
        ...,
        description=f"逗号分隔的 lottery_id 列表（lotdata 主键，限 {LOTTERY_DETAIL_BATCH_LIMIT} 个）",
    ),
    t: NoCacheTs = None,
):
    raw_ids = [part.strip() for part in lottery_ids.split(",") if part.strip()]
    if not raw_ids:
        return CommonResponseModel(code=400, msg="lottery_ids 不能为空")

    # 去重保序后再截断：批量入参可能有重复 id，重复查询无意义且会打乱前端渲染顺序
    ids: list[int] = []
    seen: set[int] = set()
    for part in raw_ids:
        if not part.isdigit():
            return CommonResponseModel(code=400, msg=f"lottery_ids 含非法 lottery_id：{part}")
        _id = int(part)
        if _id in seen:
            continue
        seen.add(_id)
        ids.append(_id)
        if len(ids) >= LOTTERY_DETAIL_BATCH_LIMIT:
            break

    async with grpc_sql_helper.async_session() as session:
        rows = (
            await session.execute(select(Lotdata).where(Lotdata.lottery_id.in_(ids)))
        ).scalars().all()
    row_map = {row.lottery_id: row for row in rows}
    # extra_info 单独批量查（与主表解耦），仅落库 is_grand_prize，
    # lottery_type 等与 GetOfficialLottery 同口径由 OfficialLotExtraInfoResp 计算
    extra_map = await bos.get_extra_info_map(ids)

    items: list[LotteryDetailResp] = []
    missing_ids: list[int] = []
    for _id in ids:
        row = row_map.get(_id)
        if row is None:
            missing_ids.append(_id)
            continue
        _ei = extra_map.get(_id)
        items.append(
            LotteryDetailResp(
                raw=LotdataResp.model_validate(row),
                extra_info=(
                    OfficialLotExtraInfoResp(
                        lottery_type=row.business_type,
                        is_grand_prize=bool(_ei.is_grand_prize),
                        judge_reason=_ei.judge_reason,
                        judge_version=_ei.judge_version,
                    )
                    if _ei
                    else None
                ),
            )
        )
    return CommonResponseModel(
        data=LotteryDetailListResp(items=items, missing_ids=missing_ids)
    )


@query_router.get(
    RouterPaths.GET_TOP_LOTTERY_BY_PARTICIPANTS,
    name=RouterNames.GET_TOP_LOTTERY_BY_PARTICIPANTS,
    summary="按抓取时参与人数获取进行中的热门抽奖卡片（分页，带 total）",
    response_model=CommonResponseModel[TopLotteryByParticipantsResp],
    response_model_exclude_none=True,
    description="""按 lotdata.participants（爬虫抓取时快照）降序分页返回进行中的抽奖卡片。

- 仅 status=unfinished 且未过开奖时间，避免历史抽奖霸榜；
- 覆盖官方 / 预约 / 充电抽奖；预约会过滤已取消 / 已失效记录；
- offset/limit 分页，total 为符合口径（进行中）的总条数，供前端渲染页码；
- 返回形态与 GetLotteryDetailList 的 items 完全一致（raw + extra_info）；
- 参与人数为抓取时快照，可能不是实时值。""",
)
@cache(expire=60)
async def api_GetTopLotteryByParticipants(
    limit: int = Query(default=10, ge=1, le=50, description="每页条数上限"),
    offset: int = Query(
        default=0, ge=0, le=10000, description="偏移量（(页码-1)*每页条数）"
    ),
    t: NoCacheTs = None,
):
    items, total = await get_top_lottery_by_participants(
        offset=offset, limit=limit
    )
    return CommonResponseModel(
        data=TopLotteryByParticipantsResp(
            items=items, missing_ids=[], total=total
        )
    )


@query_router.get(
    RouterPaths.GET_HOT_LOTTERY_ACTIVE_IDS,
    name=RouterNames.GET_HOT_LOTTERY_ACTIVE_IDS,
    summary="获取热门抽奖榜未开奖过滤用的进行中资源主键",
    response_model=CommonResponseModel[HotLotteryActiveIdsResp],
    response_model_exclude_none=True,
    description="""返回热门抽奖榜按本站浏览记录排序前用于过滤已开奖资源的进行中主键集合。

- ``lottery_ids``：官方 / 预约 / 充电抽奖中 ``status=unfinished`` 且未过开奖时间的
  lottery_id（预约同样只保留有效预约，与 GetTopLotteryByParticipants 同口径）；
- ``others_lot_dyn_ids``：近 7 天发布且判定为抽奖的第三方动态 dynId（沿用第三方列表
  默认 pub_time_preset=7d 的近似开奖状态口径）；
- 只返回主键，轻量查询，供 be-message 热门抽奖榜过滤已开奖项。""",
)
@cache(expire=60)
async def api_GetHotLotteryActiveIds(t: NoCacheTs = None):
    data = await get_hot_lottery_active_ids()
    return CommonResponseModel(data=data)


@query_router.get(
    RouterPaths.GET_OTHERS_LOT_DYN_DETAIL,
    name=RouterNames.GET_OTHERS_LOT_DYN_DETAIL,
    summary="按 dynId 获取单个第三方抽奖动态详情",
    response_model=CommonResponseModel[OthersLotDynItem],
    response_model_exclude_none=True,
    description="""供前端第三方抽奖动态详情页按 dynId 拉取单条数据，形态与 GetOthersLotDynList
列表项完全一致（含 t_lot_extra_info 附加信息），可直接 normalizeLotteryData 渲染。
第三方抽奖动态没有 lottery_id，**不能**走 GetLotteryDetail（那按 lotdata 主键查）。
GET 查询，dyn_id 走 query string（19 位雪花 ID 请以字符串传），前端每次请求附带 t 时间戳防浏览器缓存。""",
)
@cache(expire=60)
async def api_GetOthersLotDynDetail(
    params: _OthersLotDynDetailQuery = Depends(),
):
    # 普通 pydantic 依赖模型展开为 query；StrInt 已把字符串雪花 ID 归一为 int
    dyn_id = params.dyn_id
    row = await SqlHelper.get_dyn_info_by_dyn_id(dyn_id)
    if row is None:
        return CommonResponseModel(code=404, msg="第三方抽奖动态不存在", data=None)
    obj = OthersLotDynItem.model_validate(row)
    cached = (
        await SqlHelper.get_extra_info_map_by_ref_ids([int(row.dynId)], "common")
    ).get(int(row.dynId))
    if cached:
        obj.extra_info = CommonLotExtraInfoResp(
            is_lot=bool(cached.is_lot),
            is_grand_prize=bool(cached.is_grand_prize),
            need_comment=bool(cached.need_comment),
            need_repost=bool(cached.need_repost),
            required_topic_text=cached.required_topic_text,
            prize_names=cached.prize_names or [],
            lottery_time=cached.lottery_time,
            lot_type=cached.lot_type,
            predicted_at=cached.predicted_at,
        )
    return CommonResponseModel(data=obj)


#: 第三方动态批量详情单次上限（与 GetLotteryDetailList / interaction/status 的 50 口径一致）
OTHERS_LOT_DYN_DETAIL_BATCH_LIMIT = 50


@query_router.get(
    RouterPaths.GET_OTHERS_LOT_DYN_DETAIL_LIST,
    name=RouterNames.GET_OTHERS_LOT_DYN_DETAIL_LIST,
    summary=f"按 dyn_ids 批量获取第三方抽奖动态详情（热门榜卡片回捞，限 {OTHERS_LOT_DYN_DETAIL_BATCH_LIMIT} 个）",
    response_model=CommonResponseModel[OthersLotDynDetailListResp],
    description=f"""热门榜「第三方动态」口径专用批量版本：一次查询多条第三方抽奖动态，
替代逐条调用 GetOthersLotDynDetail。

- 入参 dyn_ids 为逗号分隔的 dynId（19 位雪花 ID，请以字符串传；超过
  {OTHERS_LOT_DYN_DETAIL_BATCH_LIMIT} 个按顺序截断，重复 id 只返回一次）；
- 单次请求固定 2 条 SQL：t_lotdyninfo 一次 IN 查询 + t_lot_extra_info 一次批量查询，
  与 id 数量无关（无 N+1）；
- 返回 items 与请求顺序一致，元素形态与 GetOthersLotDynDetail 的 data 完全一致
  （含 extra_info），前端 normalizeLotteryData 可直接识别为 THIRD_PARTY；
  missing_ids 为未命中的 dynId；
- 供服务端内部回捞使用，不做登录校验；GET 查询，附带 t 时间戳防浏览器缓存。""",
)
@cache(expire=60)
async def api_GetOthersLotDynDetailList(
    dyn_ids: str = Query(
        ...,
        description=f"逗号分隔的 dynId 列表（限 {OTHERS_LOT_DYN_DETAIL_BATCH_LIMIT} 个）",
    ),
    t: NoCacheTs = None,
):
    raw_ids = [part.strip() for part in dyn_ids.split(",") if part.strip()]
    if not raw_ids:
        return CommonResponseModel(code=400, msg="dyn_ids 不能为空")

    # 去重保序后再截断：批量入参可能有重复 id，重复查询无意义且会打乱调用方顺序
    ids: list[int] = []
    seen: set[int] = set()
    for part in raw_ids:
        if not part.isdigit():
            return CommonResponseModel(code=400, msg=f"dyn_ids 含非法 dynId：{part}")
        _id = int(part)
        if _id in seen:
            continue
        seen.add(_id)
        ids.append(_id)
        if len(ids) >= OTHERS_LOT_DYN_DETAIL_BATCH_LIMIT:
            break

    row_map = await SqlHelper.get_dyn_info_map_by_dyn_ids(ids)
    extra_map = await SqlHelper.get_extra_info_map_by_ref_ids(ids, "common")

    items: list[OthersLotDynItem] = []
    missing_ids: list[int] = []
    for _id in ids:
        row = row_map.get(_id)
        if row is None:
            missing_ids.append(_id)
            continue
        obj = OthersLotDynItem.model_validate(row)
        obj.extra_info = _build_others_lot_dyn_extra_info(extra_map.get(_id))
        items.append(obj)

    return CommonResponseModel(
        data=OthersLotDynDetailListResp(items=items, missing_ids=missing_ids)
    )
