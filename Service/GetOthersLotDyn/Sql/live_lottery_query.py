"""直播抽奖落库数据只读查询（biliopusdb.t_live_lottery）。

与 ``Service/LiveLottery/repository.py``（爬虫写路径）分离：本模块只做 SELECT，
供 query 角色（``query_main.py``）使用。刻意不放在 ``Service/LiveLottery`` 包内，
避免查询进程因包 ``__init__`` 连带导入 Cookie 池 / 代理请求等爬虫依赖。
"""

from __future__ import annotations

import time
from datetime import datetime

from sqlalchemy import Integer, and_, case, func, or_, select

from CONFIG import CONFIG
from Service.GetOthersLotDyn.Sql.models import TLiveLottery
from Service.GetOthersLotDyn.Sql.sql_helper import SqlHelper
from Utils.通用.Common import log_sql_retry_wrapper

# 允许的排序字段：全部是 t_live_lottery 的真实列，避免 getattr 被任意字符串注入
LIVE_LOTTERY_SORT_COLUMNS = {
    "id": TLiveLottery.id,
    "start_time": TLiveLottery.start_time,
    "end_time": TLiveLottery.end_time,
    "first_seen_at": TLiveLottery.first_seen_at,
    "last_seen_at": TLiveLottery.last_seen_at,
}

# status=-1 是「跨类型进行中」哨兵：各类型原始 status 语义不同，不能用单一数值表示
LIVE_LOTTERY_ONGOING_STATUS = -1


def _raw_expire_ts(raw_key: str):
    """``last_seen_at + raw_json 中的剩余秒``，提供 end_time 缺失时的动态过期时间。

    天选时刻只有 ``time``（剩余秒），普通红包只有 ``remain_time``（剩余秒）；
    这些记录落库时 ``end_time=0``，必须按「采集时刻 + 剩余秒」判断是否过期，
    否则已开奖/已过期的记录会一直留在「进行中」列表里。
    """
    remain = func.cast(func.json_extract(TLiveLottery.raw_json, raw_key), Integer)
    return func.unix_timestamp(TLiveLottery.last_seen_at) + remain


def live_lottery_ongoing_condition(now_ts: int | None = None):
    """跨类型「进行中」复合条件；未传 ``now_ts`` 时按查询时刻动态计算。

    - 金宝箱：``status`` 是「用户是否已参与」（1=已参与），与轮次是否进行中无关；
      用当前轮次落库的 ``start_time``（join_start_time）/ ``end_time``（join_end_time）
      判定轮次窗口，避免把「已参与但仍在开奖中」的记录排除；
    - 天选时刻：原始 ``status=0`` 为进行中；
    - 人气红包：原始 ``status=1`` 为进行中、``status=2`` 为已结束（库中不存在 0）；
    - 普通红包：原始 ``status=1``（remain_time > 0）才仍可领取；
    - ``end_time`` 已过期（且非 0）一律视为结束；
    - ``end_time=0`` 的天选 / 红包 / 人气红包用 ``last_seen_at + raw 剩余秒`` 动态判定，
      避免 status 回写滞后导致已开奖记录仍被返回。
    """
    if now_ts is None:
        now_ts = int(time.time())
    end_not_expired = or_(TLiveLottery.end_time == 0, TLiveLottery.end_time > now_ts)
    anchor_expire = _raw_expire_ts("$.time")
    red_remain = _raw_expire_ts("$.remain_time")
    # 刚开奖的记录短暂保留，供前端展示 30 秒抽奖结果
    recent_awarded = and_(
        TLiveLottery.lottery_type == "anchor",
        TLiveLottery.status == 2,
        func.json_extract(TLiveLottery.raw_json, "$.awarded_at")
        >= now_ts - int(CONFIG.live_lottery.award_result_visible_seconds),
    )
    return or_(
        recent_awarded,
        and_(
            TLiveLottery.lottery_type == "gold_box",
            # status 只表示用户是否参与，不能作为轮次进行中的门槛；
            # start_time=0 表示轮次开始时间未知，与 end_time=0 一样不做过期排除。
            or_(TLiveLottery.start_time == 0, TLiveLottery.start_time <= now_ts),
            end_not_expired,
        ),
        and_(
            TLiveLottery.lottery_type == "anchor",
            TLiveLottery.status == 0,
            or_(
                TLiveLottery.end_time > now_ts,
                and_(TLiveLottery.end_time == 0, anchor_expire > now_ts),
            ),
        ),
        and_(
            TLiveLottery.lottery_type == "popular_red_pocket",
            # 人气红包 lot_status：1=进行中、2=已开奖；end_time 缺失时按 raw 剩余秒兜底
            TLiveLottery.status == 1,
            or_(
                TLiveLottery.end_time > now_ts,
                and_(TLiveLottery.end_time == 0, red_remain > now_ts),
            ),
        ),
        and_(
            TLiveLottery.lottery_type == "red_pocket",
            TLiveLottery.status == 1,
            or_(
                TLiveLottery.end_time > now_ts,
                and_(TLiveLottery.end_time == 0, red_remain > now_ts),
            ),
        ),
    )


class LiveLotteryReadHelper:
    """t_live_lottery 只读查询器。

    复用 ``SqlHelper``（biliopusdb）的只读连接池，避免查询进程再建一套引擎；
    只做 SELECT，不参与爬虫写入。
    """

    @log_sql_retry_wrapper()
    async def list_items(
        self,
        *,
        page_num: int = 1,
        page_size: int = 20,
        lottery_type: str | None = None,
        room_id: int | None = None,
        status: int | None = None,
        keyword: str | None = None,
        sort_by: str = "last_seen_at",
        sort_order: str = "desc",
        ongoing_first: bool = False,
    ) -> tuple[list[TLiveLottery], int]:
        """分页查询直播抽奖记录，返回 ``(items, total)``。

        ``status=-1`` 表示跨类型「进行中」；``ongoing_first=True`` 用于在
        「全部」视图里把进行中记录置顶（排在用户指定的排序字段之前）。
        """
        conditions = []
        if lottery_type:
            conditions.append(TLiveLottery.lottery_type == lottery_type)
        if room_id is not None:
            conditions.append(TLiveLottery.room_id == room_id)

        need_ongoing = status == LIVE_LOTTERY_ONGOING_STATUS or ongoing_first
        ongoing_cond = live_lottery_ongoing_condition() if need_ongoing else None
        if status == LIVE_LOTTERY_ONGOING_STATUS:
            conditions.append(ongoing_cond)
        elif status is not None:
            conditions.append(TLiveLottery.status == status)
        if keyword:
            like = f"%{keyword}%"
            conditions.append(
                or_(
                    TLiveLottery.title.like(like),
                    TLiveLottery.gift_name.like(like),
                    TLiveLottery.award_name.like(like),
                    TLiveLottery.sender_name.like(like),
                )
            )

        sort_column = LIVE_LOTTERY_SORT_COLUMNS.get(
            sort_by, TLiveLottery.last_seen_at
        )
        orders = []
        if ongoing_first and ongoing_cond is not None:
            orders.append(case((ongoing_cond, 0), else_=1).asc())
        orders.append(sort_column.asc() if sort_order == "asc" else sort_column.desc())
        orders.append(TLiveLottery.id.desc())
        offset = max(0, (page_num - 1) * page_size)

        async with SqlHelper.async_session() as session:
            total = (
                await session.execute(
                    select(func.count()).select_from(TLiveLottery).where(*conditions)
                )
            ).scalar() or 0
            rows = (
                await session.execute(
                    select(TLiveLottery)
                    .where(*conditions)
                    .order_by(*orders)
                    .offset(offset)
                    .limit(page_size)
                )
            ).scalars().all()
        return list(rows), int(total)

    @log_sql_retry_wrapper()
    async def stats_by_type(self) -> tuple[list[tuple[str, int]], int]:
        """按抽奖类型聚合数量，返回 ``([(lottery_type, total)], 总行数)``。"""
        async with SqlHelper.async_session() as session:
            rows = (
                await session.execute(
                    select(TLiveLottery.lottery_type, func.count()).group_by(
                        TLiveLottery.lottery_type
                    )
                )
            ).all()
        stats = [(str(row[0]), int(row[1])) for row in rows]
        return stats, sum(total for _, total in stats)

    @log_sql_retry_wrapper()
    async def summary_stats(
        self,
        *,
        yesterday_start: datetime,
        prev_day_start: datetime,
        today_start: datetime,
        week_start: datetime,
        month_start: datetime,
        now_ts: int | None = None,
    ) -> dict[str, int]:
        """数据汇总（GetLotteryDataSummary）用的直播抽奖统计。

        背景：汇总行原先读 Redis ``all_live_lot``，但直播抽奖已改为落库
        ``t_live_lottery``，Redis 键不再更新，导致汇总恒为 0。这里统一以数据库为准：
        - ``not_drawn``：按跨类型「进行中」条件统计，与直播抽奖列表的 status=-1 同口径；
        - ``drawing_soon_24h``：进行中且 ``end_time`` 落在未来 24 小时内
          （``end_time=0`` 的记录结束时间未知，不计入）；
        - 新增类指标按 ``first_seen_at``（首次收录时间）分窗口统计。
        """
        if now_ts is None:
            now_ts = int(time.time())
        ongoing_cond = live_lottery_ongoing_condition(now_ts)
        # 天选时刻用 raw.time，普通红包 / 人气红包用 raw.remain_time：这些类型落库时
        # end_time 可能为 0，真实结束时间要从 raw_json 剩余秒推导，否则「24h 内开奖」
        # 统计不到（与直播列表 status=-1 的过期判定保持同一口径）。
        effective_end = case(
            (
                and_(
                    TLiveLottery.lottery_type == "anchor",
                    TLiveLottery.end_time == 0,
                ),
                _raw_expire_ts("$.time"),
            ),
            (
                and_(
                    TLiveLottery.lottery_type.in_(
                        ["popular_red_pocket", "red_pocket"]
                    ),
                    TLiveLottery.end_time == 0,
                ),
                _raw_expire_ts("$.remain_time"),
            ),
            else_=TLiveLottery.end_time,
        )
        soon_cond = and_(
            ongoing_cond,
            effective_end > now_ts,
            effective_end <= now_ts + 86400,
        )
        first_seen = TLiveLottery.first_seen_at

        async with SqlHelper.async_session() as session:
            row = (
                await session.execute(
                    select(
                        func.count().label("total"),
                        func.sum(case((ongoing_cond, 1), else_=0)).label("not_drawn"),
                        func.sum(case((soon_cond, 1), else_=0)).label(
                            "drawing_soon_24h"
                        ),
                        func.sum(
                            case(
                                (
                                    and_(
                                        first_seen >= yesterday_start,
                                        first_seen < today_start,
                                    ),
                                    1,
                                ),
                                else_=0,
                            )
                        ).label("new_yesterday"),
                        func.sum(
                            case(
                                (
                                    and_(
                                        first_seen >= prev_day_start,
                                        first_seen < yesterday_start,
                                    ),
                                    1,
                                ),
                                else_=0,
                            )
                        ).label("new_prev_day"),
                        func.sum(
                            case((first_seen >= week_start, 1), else_=0)
                        ).label("new_this_week"),
                        func.sum(
                            case((first_seen >= month_start, 1), else_=0)
                        ).label("new_this_month"),
                    )
                )
            ).one()
        return {key: int(value or 0) for key, value in row._mapping.items()}


live_lottery_read_helper = LiveLotteryReadHelper()
