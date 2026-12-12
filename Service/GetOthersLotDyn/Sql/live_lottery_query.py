"""直播抽奖落库数据只读查询（biliopusdb.t_live_lottery）。

与 ``Service/LiveLottery/repository.py``（爬虫写路径）分离：本模块只做 SELECT，
供 query 角色（``query_main.py``）使用。刻意不放在 ``Service/LiveLottery`` 包内，
避免查询进程因包 ``__init__`` 连带导入 Cookie 池 / 代理请求等爬虫依赖。
"""

from __future__ import annotations

from sqlalchemy import func, or_, select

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
    ) -> tuple[list[TLiveLottery], int]:
        """分页查询直播抽奖记录，返回 ``(items, total)``。"""
        conditions = []
        if lottery_type:
            conditions.append(TLiveLottery.lottery_type == lottery_type)
        if room_id is not None:
            conditions.append(TLiveLottery.room_id == room_id)
        if status is not None:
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
        order_clause = (
            sort_column.asc() if sort_order == "asc" else sort_column.desc()
        )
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
                    .order_by(order_clause, TLiveLottery.id.desc())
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


live_lottery_read_helper = LiveLotteryReadHelper()
