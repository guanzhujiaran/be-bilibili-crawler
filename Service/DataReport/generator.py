"""抽奖数据报告生成（周报 / 月报，2.73.0）。

**为什么由系统生成而不是用户发布**：报告是对抽奖 / 中奖数据的聚合解读，属于站点自身
产出的内容，不应挂在某个用户账下；用户的想法与文章仍走动态（TMoment）。

生成结果写入 dyndetail 库 `data_report`，同一期幂等覆盖。正文刻意做成「六段式解读」
（概览 / 趋势 / 亮点 / 中奖 / 展望 / 口径），而不是把数据库字段直接倒给读者——这是内容，不是接口面板。
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import func, select

from Models.lottery_database.bili.comm import (
    BiliLotDataStatusEnum,
    LotteryBusinessType,
)
from Service.DataReport.sql_helper import report_sql_helper
from Service.GrpcModule.GrpcSrc.SQLObject.models import (
    BiliAtariInfo,
    BiliUserInfo,
    LotExtraInfo,
    Lotdata,
)
from Service.GrpcModule.GrpcSrc.SQLObject.DynDetailSqlHelperMysqlVer import (
    grpc_sql_helper,
)

__all__ = [
    "generate_weekly_report",
    "generate_monthly_report",
    "generate_yearly_report",
    "generate_report",
]

#: business_type → 中文名（只覆盖 lotdata 里实际存在的三类）
_BUSINESS_TYPE_LABEL: dict[int, str] = {
    int(LotteryBusinessType.Official): "官方转发抽奖",
    int(LotteryBusinessType.Reserve): "预约抽奖",
    int(LotteryBusinessType.Charge): "充电抽奖",
}

_TITLE_MAX = 60

#: 中奖名次（bili_atari_info.atari_lot_rank）→ 中文名，与中奖名人堂口径一致
_RANK_LABEL: dict[int, str] = {1: "一等奖", 2: "二等奖", 3: "三等奖"}

#: 站外跳转链接模板：用户空间 / 抽奖结果页 / 动态页
_SPACE_URL = "https://space.bilibili.com/{uid}"
_LOTTERY_RESULT_URL = (
    "https://www.bilibili.com/h5/lottery/result"
    "?business_id={business_id}&business_type={business_type}&lottery_id={lottery_id}"
)
_OPUS_URL = "https://www.bilibili.com/opus/{dyn_id}"

#: 每个中奖用户最多带出的奖品明细条数（避免榜单 JSON 无限膨胀）
_WINNER_PRIZE_LIMIT = 10

#: 中奖矩阵每个分类保留的用户数（格子前端展示前 5 位，抽屉展示完整 Top20）
_WINNER_GROUP_LIMIT = 20

#: 各类榜单 TopN 与「未来 N 天开奖日历」窗口
_TOP_LIMIT = 5
#: 参与人数榜单独放宽到 Top10
_PARTICIPANT_TOP_LIMIT = 10
_THIRD_PARTY_TOP_LIMIT = 3
_UPCOMING_DAYS = 7


def _rank_label(rank: int | None) -> str:
    value = int(rank or 0)
    return _RANK_LABEL.get(value, "未知奖项")


def _lottery_result_url(
    lottery_id: int,
    business_id: int | None,
    business_type: int | None,
    detail_url: str | None,
) -> str:
    """抽奖条目的站外跳转链接。

    优先用入库时抓到的 ``lotdata.lottery_detail_url``；缺失时按业务类型兜底：
    官方转发抽奖的 business_id 即动态 ID（跳 opus），其余跳 H5 开奖结果页。
    """
    if detail_url and str(detail_url).strip():
        return str(detail_url).strip()
    if business_id and int(business_type or 0) == int(LotteryBusinessType.Official):
        return _OPUS_URL.format(dyn_id=int(business_id))
    if business_id and business_type:
        return _LOTTERY_RESULT_URL.format(
            business_id=int(business_id),
            business_type=int(business_type),
            lottery_id=int(lottery_id),
        )
    return ""


def _lottery_summary_item(row: Any) -> dict[str, Any]:
    """抽奖条目摘要（榜单 / 大奖 / 前瞻共用）。

    入参行需要包含 lottery_id / business_id / business_type / first_prize_cmt /
    participants / lottery_detail_url 六列。
    """
    business_type = int(row.business_type or 0)
    return {
        "lotteryId": int(row.lottery_id),
        "businessType": business_type,
        "label": _BUSINESS_TYPE_LABEL.get(business_type, "其他抽奖"),
        "prize": _shorten(row.first_prize_cmt),
        "participants": int(row.participants or 0),
        "url": _lottery_result_url(
            int(row.lottery_id),
            row.business_id,
            row.business_type,
            row.lottery_detail_url,
        ),
    }


def _shorten(text: str | None, limit: int = _TITLE_MAX) -> str:
    """压缩奖品 / 动态文案：去换行、折叠空白、超长截断。"""
    if not text:
        return "未命名奖品"
    value = re.sub(r"\s+", " ", str(text)).strip()
    return value if len(value) <= limit else value[: limit - 1] + "…"


def _delta(cur: int, prev: int) -> str:
    """纯幅度文案：增长 5.0% / 下降 3.0% / 基本持平 / 无同类数据。"""
    if prev <= 0:
        return "无同类数据"
    rate = (cur - prev) / prev * 100
    if abs(rate) < 0.5:
        return "基本持平"
    return f"{'增长' if rate > 0 else '下降'} {abs(rate):.1f}%"


def _pct(cur: int, prev: int, label: str = "上期") -> str:
    """对比文案（对比期为 0 时不显示百分比，避免除零）。"""
    value = _delta(cur, prev)
    if value == "无同类数据":
        return f"{label}无同类数据"
    if value == "基本持平":
        return f"与{label}基本持平"
    return f"较{label}{value}"


def _window(period_type: str, now: datetime | None = None) -> tuple[datetime, datetime]:
    """返回本期统计窗口 [start, end)。

    - week：上一个完整自然周（周一 00:00 ~ 下周一 00:00）；
    - month：上一个完整自然月（1 日 00:00 ~ 下月 1 日 00:00）；
    - year：上一个完整自然年（1 月 1 日 ~ 次年 1 月 1 日）。
    """
    now = now or datetime.now()
    if period_type == "year":
        year_start = now.replace(
            month=1, day=1, hour=0, minute=0, second=0, microsecond=0
        )
        return year_start.replace(year=year_start.year - 1), year_start
    if period_type == "month":
        month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        prev_start = (month_start - timedelta(days=1)).replace(day=1)
        return prev_start, month_start
    week_start = (now - timedelta(days=now.weekday())).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return week_start - timedelta(days=7), week_start


def _prev_window(period_type: str, start: datetime, end: datetime) -> tuple[datetime, datetime]:
    """上一期窗口（用于环比）。"""
    if period_type == "year":
        return start.replace(year=start.year - 1), end.replace(year=end.year - 1)
    if period_type == "month":
        prev_end = start
        prev_start = (start - timedelta(days=1)).replace(day=1)
        return prev_start, prev_end
    span = end - start
    return start - span, start


def _yoy_window(period_type: str, start: datetime, end: datetime) -> tuple[datetime, datetime]:
    """去年同期窗口（用于同比）。

    周报按 364 天前对齐（52 周，保证星期几一致）；月报对齐到去年同月，
    2 月 29 日回退到 2 月 28 日；年报对齐到前一年。
    """

    def _minus_one_year(value: datetime) -> datetime:
        try:
            return value.replace(year=value.year - 1)
        except ValueError:
            return value.replace(year=value.year - 1, day=28)

    if period_type in ("month", "year"):
        return _minus_one_year(start), _minus_one_year(end)
    offset = timedelta(days=364)
    return start - offset, end - offset


async def _collect_period_metrics(
    start: datetime, end: datetime
) -> dict[str, int]:
    """某一周期内的核心指标（用于环比 / 同比）。"""
    start_ts, end_ts = int(start.timestamp()), int(end.timestamp())
    async with grpc_sql_helper.async_session() as session:
        total, participants = (
            await session.execute(
                select(
                    func.count(),
                    func.coalesce(func.sum(Lotdata.participants), 0),
                ).where(Lotdata.created_at >= start, Lotdata.created_at < end)
            )
        ).one()
        finished = (
            await session.execute(
                select(func.count())
                .select_from(Lotdata)
                .where(
                    Lotdata.status == BiliLotDataStatusEnum.FINISHED,
                    Lotdata.lottery_time >= start_ts,
                    Lotdata.lottery_time < end_ts,
                )
            )
        ).scalar_one()
        winner_records, winner_users = (
            await session.execute(
                select(
                    func.count(),
                    func.count(func.distinct(BiliAtariInfo.mid)),
                ).where(
                    BiliAtariInfo.atari_timestamp >= start,
                    BiliAtariInfo.atari_timestamp < end,
                )
            )
        ).one()
    return {
        "total": int(total or 0),
        "participants": int(participants or 0),
        "finished": int(finished or 0),
        "winnerRecords": int(winner_records or 0),
        "winnerUsers": int(winner_users or 0),
    }


async def _build_winner_prizes(
    session,
    winner_uids: list[int],
    start: datetime,
    end: datetime,
) -> dict[int, list[dict[str, Any]]]:
    """按中奖用户聚合某窗口内的奖品明细（生成报告与历史报告补查共用）。"""
    if not winner_uids:
        return {}
    prize_rows = (
        await session.execute(
            select(
                BiliAtariInfo.mid,
                BiliAtariInfo.atari_lot_rank,
                BiliAtariInfo.atari_lot_id,
                Lotdata.business_id,
                Lotdata.business_type,
                Lotdata.first_prize_cmt,
                Lotdata.second_prize_cmt,
                Lotdata.third_prize_cmt,
                Lotdata.lottery_detail_url,
            )
            .select_from(BiliAtariInfo)
            .outerjoin(Lotdata, Lotdata.lottery_id == BiliAtariInfo.atari_lot_id)
            .where(
                BiliAtariInfo.atari_timestamp >= start,
                BiliAtariInfo.atari_timestamp < end,
                BiliAtariInfo.mid.in_(winner_uids),
            )
            .order_by(BiliAtariInfo.atari_timestamp.desc())
        )
    ).all()
    prizes_by_uid: dict[int, list[dict[str, Any]]] = {}
    for (
        mid,
        rank,
        lot_id,
        business_id,
        business_type,
        first_cmt,
        second_cmt,
        third_cmt,
        detail_url,
    ) in prize_rows:
        rank_value = int(rank or 0)
        prize_text = (
            {1: first_cmt, 2: second_cmt, 3: third_cmt}.get(rank_value)
            or first_cmt
            or second_cmt
            or third_cmt
        )
        prizes_by_uid.setdefault(int(mid), []).append(
            {
                "prize": _shorten(prize_text, 40),
                "rank": _rank_label(rank_value),
                "lotteryId": int(lot_id),
                "url": _lottery_result_url(
                    int(lot_id), business_id, business_type, detail_url
                ),
            }
        )
    return prizes_by_uid


def _merge_winner_user(
    bucket: dict[int, dict[str, Any]], mid: Any, name: Any, count: Any = 1
) -> None:
    """把某位用户的中奖次数累加进分类桶。"""
    uid = int(mid)
    item = bucket.get(uid)
    count_value = int(count or 0)
    if item is None:
        bucket[uid] = {
            "uid": str(uid),
            "name": _shorten(name, 20) if name else "B站用户",
            "count": count_value,
            "spaceUrl": _SPACE_URL.format(uid=uid),
        }
    else:
        item["count"] += count_value


def _top_winner_users(bucket: dict[int, dict[str, Any]]) -> list[dict[str, Any]]:
    """按中奖次数倒序取前 N 位用户（次数相同按 UID 升序，保证结果稳定）。"""
    ordered = sorted(bucket.values(), key=lambda u: (-u["count"], int(u["uid"])))
    return [dict(item) for item in ordered[:_WINNER_GROUP_LIMIT]]


def _winner_matrix_from_rows(rows: list[Any]) -> dict[str, Any]:
    """把 (奖项等级, 抽奖类型, 中奖用户, 昵称, 记录数) 聚合成前端矩阵结构。"""
    cell_buckets: dict[tuple[int, int], dict[int, dict[str, Any]]] = {}
    rank_buckets: dict[int, dict[int, dict[str, Any]]] = {}
    type_buckets: dict[int, dict[int, dict[str, Any]]] = {}
    all_bucket: dict[int, dict[str, Any]] = {}
    cell_counts: dict[tuple[int, int], int] = {}
    rank_counts: dict[int, int] = {}
    type_counts: dict[int, int] = {}
    rank_values: set[int] = {1, 2, 3}
    type_values: set[int] = set()
    has_other = False
    grand_total = 0
    for rank, lot_type, mid, name, count in rows:
        rank_value = int(rank or 0)
        rank_values.add(rank_value)
        type_value = (
            0
            if lot_type is None or int(lot_type) not in _BUSINESS_TYPE_LABEL
            else int(lot_type)
        )
        if type_value == 0:
            has_other = True
        else:
            type_values.add(type_value)
        count_value = int(count or 0)
        key = (rank_value, type_value)
        cell_counts[key] = cell_counts.get(key, 0) + count_value
        rank_counts[rank_value] = rank_counts.get(rank_value, 0) + count_value
        type_counts[type_value] = type_counts.get(type_value, 0) + count_value
        grand_total += count_value
        _merge_winner_user(cell_buckets.setdefault(key, {}), mid, name, count_value)
        _merge_winner_user(
            rank_buckets.setdefault(rank_value, {}), mid, name, count_value
        )
        _merge_winner_user(
            type_buckets.setdefault(type_value, {}), mid, name, count_value
        )
        _merge_winner_user(all_bucket, mid, name, count_value)
    if not cell_counts:
        return {
            "types": [],
            "rows": [],
            "totals": [],
            "grandTotal": 0,
            "grandUsers": [],
            "userLimit": _WINNER_GROUP_LIMIT,
        }
    ordered_types = [t for t in (1, 10, 12) if t in type_values]
    if has_other:
        ordered_types.append(0)
    ordered_ranks = [1, 2, 3]
    ordered_ranks += sorted(r for r in rank_values if r not in (1, 2, 3))
    rows_out: list[dict[str, Any]] = []
    for rank_value in ordered_ranks:
        cells = []
        for type_value in ordered_types:
            key = (rank_value, type_value)
            cells.append(
                {
                    "businessType": type_value,
                    "count": cell_counts.get(key, 0),
                    "users": _top_winner_users(cell_buckets.get(key, {})),
                }
            )
        rows_out.append(
            {
                "rank": rank_value,
                "label": _rank_label(rank_value),
                "cells": cells,
                "total": rank_counts.get(rank_value, 0),
                "users": _top_winner_users(rank_buckets.get(rank_value, {})),
            }
        )
    return {
        "types": [
            {"businessType": t, "label": _BUSINESS_TYPE_LABEL.get(t, "其他抽奖")}
            for t in ordered_types
        ],
        "rows": rows_out,
        "totals": [
            {
                "businessType": t,
                "count": type_counts.get(t, 0),
                "users": _top_winner_users(type_buckets.get(t, {})),
            }
            for t in ordered_types
        ],
        "grandTotal": grand_total,
        "grandUsers": _top_winner_users(all_bucket),
        "userLimit": _WINNER_GROUP_LIMIT,
    }


def _fill_matrix_prizes(
    matrix: dict[str, Any], detail_rows: list[Any]
) -> dict[str, Any]:
    """把 Top 用户的中奖记录填入矩阵：格子 / 行合计 / 列合计 / 总计各按自身维度取数。"""
    by_cell: dict[tuple[int, int, int], list[dict[str, Any]]] = {}
    by_rank: dict[tuple[int, int], list[dict[str, Any]]] = {}
    by_type: dict[tuple[int, int], list[dict[str, Any]]] = {}
    by_all: dict[int, list[dict[str, Any]]] = {}
    for (
        rank,
        lot_type,
        mid,
        lot_id,
        business_id,
        business_type,
        first_cmt,
        second_cmt,
        third_cmt,
        detail_url,
    ) in detail_rows:
        rank_value = int(rank or 0)
        type_value = (
            0
            if lot_type is None or int(lot_type) not in _BUSINESS_TYPE_LABEL
            else int(lot_type)
        )
        prize_text = (
            {1: first_cmt, 2: second_cmt, 3: third_cmt}.get(rank_value)
            or first_cmt
            or second_cmt
            or third_cmt
        )
        prize = {
            "prize": _shorten(prize_text, 40),
            "rank": _rank_label(rank_value),
            "lotteryId": int(lot_id),
            "url": _lottery_result_url(
                int(lot_id), business_id, business_type, detail_url
            ),
        }
        uid = int(mid)
        for index, key in (
            (by_cell, (rank_value, type_value, uid)),
            (by_rank, (rank_value, uid)),
            (by_type, (type_value, uid)),
            (by_all, uid),
        ):
            bucket = index.setdefault(key, [])
            if len(bucket) < _WINNER_PRIZE_LIMIT:
                bucket.append(prize)
    for row in matrix["rows"]:
        rank_value = int(row["rank"])
        for cell in row["cells"]:
            type_value = int(cell["businessType"])
            for user in cell["users"]:
                user["prizes"] = by_cell.get(
                    (rank_value, type_value, int(user["uid"])), []
                )
        for user in row["users"]:
            user["prizes"] = by_rank.get((rank_value, int(user["uid"])), [])
    for cell in matrix["totals"]:
        type_value = int(cell["businessType"])
        for user in cell["users"]:
            user["prizes"] = by_type.get((type_value, int(user["uid"])), [])
    for user in matrix["grandUsers"]:
        user["prizes"] = by_all.get(int(user["uid"]), [])
    return matrix


async def _build_winner_matrix(
    session, start: datetime, end: datetime
) -> dict[str, Any]:
    """按「奖项等级 × 抽奖类型 × 中奖用户」聚合，再为 Top 用户补奖品明细。"""
    grouped_rows = (
        await session.execute(
            select(
                BiliAtariInfo.atari_lot_rank,
                BiliAtariInfo.atari_lot_type,
                BiliAtariInfo.mid,
                BiliUserInfo.name,
                func.count(),
            )
            .select_from(BiliAtariInfo)
            .outerjoin(BiliUserInfo, BiliUserInfo.uid == BiliAtariInfo.mid)
            .where(
                BiliAtariInfo.atari_timestamp >= start,
                BiliAtariInfo.atari_timestamp < end,
            )
            .group_by(
                BiliAtariInfo.atari_lot_rank,
                BiliAtariInfo.atari_lot_type,
                BiliAtariInfo.mid,
                BiliUserInfo.name,
            )
        )
    ).all()
    matrix = _winner_matrix_from_rows(grouped_rows)
    if not matrix["rows"]:
        return matrix
    uids: set[int] = set()
    for row in matrix["rows"]:
        uids.update(int(user["uid"]) for user in row["users"])
        for cell in row["cells"]:
            uids.update(int(user["uid"]) for user in cell["users"])
    for cell in matrix["totals"]:
        uids.update(int(user["uid"]) for user in cell["users"])
    uids.update(int(user["uid"]) for user in matrix["grandUsers"])
    if not uids:
        return matrix
    detail_rows = (
        await session.execute(
            select(
                BiliAtariInfo.atari_lot_rank,
                BiliAtariInfo.atari_lot_type,
                BiliAtariInfo.mid,
                BiliAtariInfo.atari_lot_id,
                Lotdata.business_id,
                Lotdata.business_type,
                Lotdata.first_prize_cmt,
                Lotdata.second_prize_cmt,
                Lotdata.third_prize_cmt,
                Lotdata.lottery_detail_url,
            )
            .select_from(BiliAtariInfo)
            .outerjoin(Lotdata, Lotdata.lottery_id == BiliAtariInfo.atari_lot_id)
            .where(
                BiliAtariInfo.atari_timestamp >= start,
                BiliAtariInfo.atari_timestamp < end,
                BiliAtariInfo.mid.in_(uids),
            )
            .order_by(BiliAtariInfo.atari_timestamp.desc())
        )
    ).all()
    return _fill_matrix_prizes(matrix, detail_rows)


async def _build_top_by_participants(
    session, start: datetime, end: datetime
) -> list[dict[str, Any]]:
    """本期参与人数 Top10（生成报告与历史报告补查共用）。"""
    rows = (
        await session.execute(
            select(
                Lotdata.lottery_id,
                Lotdata.business_id,
                Lotdata.business_type,
                Lotdata.first_prize_cmt,
                Lotdata.participants,
                Lotdata.lottery_detail_url,
            )
            .where(
                Lotdata.created_at >= start,
                Lotdata.created_at < end,
                Lotdata.participants.is_not(None),
            )
            .order_by(Lotdata.participants.desc())
            .limit(_PARTICIPANT_TOP_LIMIT)
        )
    ).all()
    return [_lottery_summary_item(row) for row in rows]


async def _build_type_top_lottery(
    session, start: datetime, end: datetime, business_type: int
) -> dict[str, Any] | None:
    """某一抽奖类型本期参与人数最高的一场（生成与历史报告补查共用）。"""
    row = (
        await session.execute(
            select(
                Lotdata.lottery_id,
                Lotdata.business_id,
                Lotdata.business_type,
                Lotdata.first_prize_cmt,
                Lotdata.participants,
                Lotdata.lottery_detail_url,
            )
            .where(
                Lotdata.created_at >= start,
                Lotdata.created_at < end,
                Lotdata.business_type == business_type,
                Lotdata.participants.is_not(None),
            )
            .order_by(Lotdata.participants.desc())
            .limit(1)
        )
    ).first()
    return _lottery_summary_item(row) if row is not None else None


def _matrix_has_users(matrix: dict[str, Any]) -> bool:
    """矩阵是否已是当前结构（带 userLimit 标记、每格用户及其奖品）。

    旧结构没有 userLimit / users；上一版有 users 但没有 prizes，都需要重算。
    """
    if matrix.get("userLimit") != _WINNER_GROUP_LIMIT:
        return False
    for row in matrix.get("rows") or []:
        for cell in row.get("cells") or []:
            if not isinstance(cell, dict) or "users" not in cell:
                continue
            users = cell.get("users") or []
            if not users or "prizes" in users[0]:
                return True
    return False


async def enrich_winner_stats(
    stats: dict[str, Any], start: datetime, end: datetime
) -> None:
    """给历史报告补查中奖用户 / 分类型数据（旧报告缺 prizes、矩阵用户、Top10、类型最热）。

    只在读取报告详情时调用；查到后仅回填响应，不写回数据库。
    """
    top_winners = stats.get("topWinners") or []
    missing_uids = [
        int(item["uid"])
        for item in top_winners
        if item.get("uid") and not item.get("prizes")
    ]
    matrix = stats.get("winnerMatrix") or {}
    need_matrix = not matrix.get("rows") or not _matrix_has_users(matrix)
    participants_top = stats.get("topByParticipants") or []
    need_participants = (
        int(stats.get("total") or 0) > len(participants_top)
        and len(participants_top) < _PARTICIPANT_TOP_LIMIT
    )
    missing_type_top = [
        int(item["businessType"])
        for item in (stats.get("byType") or [])
        if int(item.get("businessType") or 0) in _BUSINESS_TYPE_LABEL
        and not item.get("topLottery")
    ]
    if (
        not missing_uids
        and not need_matrix
        and not need_participants
        and not missing_type_top
    ):
        return
    async with grpc_sql_helper.async_session() as session:
        if missing_uids:
            prizes_by_uid = await _build_winner_prizes(
                session, missing_uids, start, end
            )
            for item in top_winners:
                if not item.get("prizes"):
                    item["prizes"] = prizes_by_uid.get(int(item["uid"]), [])[
                        :_WINNER_PRIZE_LIMIT
                    ]
        if need_matrix:
            stats["winnerMatrix"] = await _build_winner_matrix(session, start, end)
        if need_participants:
            stats["topByParticipants"] = await _build_top_by_participants(
                session, start, end
            )
        if missing_type_top:
            for item in stats.get("byType") or []:
                business_type = int(item.get("businessType") or 0)
                if business_type in missing_type_top:
                    item["topLottery"] = await _build_type_top_lottery(
                        session, start, end, business_type
                    )


async def _collect_stats(
    start: datetime, end: datetime
) -> dict[str, Any]:
    """聚合本期数据快照（只读）。

    中奖用户维度只展示「中奖次数 + UID / 入库时昵称」，与站点既有的
    中奖名人堂口径一致；不输出联系方式等私人信息。
    """
    start_ts, end_ts = int(start.timestamp()), int(end.timestamp())
    stats: dict[str, Any] = {
        "total": 0,
        "participants": 0,
        "maxParticipants": 0,
        "finished": 0,
        "winnerRecords": 0,
        "winnerUsers": 0,
        "repeatWinners": 0,
        "winnerByRank": [],
        "winnerMatrix": {},
        "topWinners": [],
        "byType": [],
        "topLottery": None,
        "topByParticipants": [],
        "grandPrizes": [],
        "grandPrizeTotal": 0,
        "thirdParty": {
            "total": 0,
            "likes": 0,
            "reposts": 0,
            "comments": 0,
            "top": None,
            "tops": [],
            "authors": [],
        },
        "trends": {"daily": [], "drawHeatmap": []},
        "compare": {},
        "upcoming": {"windowDays": _UPCOMING_DAYS, "nextDraws": [], "calendar": []},
    }

    async with grpc_sql_helper.async_session() as session:
        total, participants, max_participants = (
            await session.execute(
                select(
                    func.count(),
                    func.coalesce(func.sum(Lotdata.participants), 0),
                    func.coalesce(func.max(Lotdata.participants), 0),
                ).where(Lotdata.created_at >= start, Lotdata.created_at < end)
            )
        ).one()
        stats["total"] = int(total or 0)
        stats["participants"] = int(participants or 0)
        stats["maxParticipants"] = int(max_participants or 0)

        rows = (
            await session.execute(
                select(
                    Lotdata.business_type,
                    func.count(),
                    func.coalesce(func.sum(Lotdata.participants), 0),
                )
                .where(Lotdata.created_at >= start, Lotdata.created_at < end)
                .group_by(Lotdata.business_type)
            )
        ).all()
        stats["byType"] = [
            {
                "businessType": int(bt or 0),
                "label": _BUSINESS_TYPE_LABEL.get(int(bt or 0), "其他抽奖"),
                "count": int(cnt or 0),
                "participants": int(ppl or 0),
                "topLottery": None,
            }
            for bt, cnt, ppl in rows
        ]

        stats["finished"] = int(
            (
                await session.execute(
                    select(func.count())
                    .select_from(Lotdata)
                    .where(
                        Lotdata.status == BiliLotDataStatusEnum.FINISHED,
                        Lotdata.lottery_time >= start_ts,
                        Lotdata.lottery_time < end_ts,
                    )
                )
            ).scalar_one()
        )

        winner_records, winner_users = (
            await session.execute(
                select(
                    func.count(),
                    func.count(func.distinct(BiliAtariInfo.mid)),
                ).where(
                    BiliAtariInfo.atari_timestamp >= start,
                    BiliAtariInfo.atari_timestamp < end,
                )
            )
        ).one()
        stats["winnerRecords"] = int(winner_records or 0)
        stats["winnerUsers"] = int(winner_users or 0)

        # 中奖用户分析：奖项等级分布 / 重复中奖 / 中奖次数 Top5
        # 口径与站点既有的「中奖名人堂」一致（UID + 入库时昵称快照），
        # 只展示公开可查的聚合结果，不输出任何私人联系方式。
        rank_rows = (
            await session.execute(
                select(BiliAtariInfo.atari_lot_rank, func.count())
                .where(
                    BiliAtariInfo.atari_timestamp >= start,
                    BiliAtariInfo.atari_timestamp < end,
                )
                .group_by(BiliAtariInfo.atari_lot_rank)
                .order_by(BiliAtariInfo.atari_lot_rank)
            )
        ).all()
        stats["winnerByRank"] = [
            {
                "rank": int(rank or 0),
                "label": _rank_label(rank),
                "count": int(count or 0),
            }
            for rank, count in rank_rows
        ]
        # 奖项等级 × 抽奖类型的矩阵（前端「中奖用户分析」网格）
        stats["winnerMatrix"] = await _build_winner_matrix(session, start, end)

        repeat_users = (
            await session.execute(
                select(func.count()).select_from(
                    select(BiliAtariInfo.mid)
                    .where(
                        BiliAtariInfo.atari_timestamp >= start,
                        BiliAtariInfo.atari_timestamp < end,
                    )
                    .group_by(BiliAtariInfo.mid)
                    .having(func.count() >= 2)
                    .subquery()
                )
            )
        ).scalar_one()
        stats["repeatWinners"] = int(repeat_users or 0)

        top_winners = (
            await session.execute(
                select(
                    BiliAtariInfo.mid,
                    BiliUserInfo.name,
                    func.count().label("cnt"),
                    func.min(BiliAtariInfo.atari_lot_rank).label("best"),
                )
                .select_from(BiliAtariInfo)
                .outerjoin(BiliUserInfo, BiliUserInfo.uid == BiliAtariInfo.mid)
                .where(
                    BiliAtariInfo.atari_timestamp >= start,
                    BiliAtariInfo.atari_timestamp < end,
                )
                .group_by(BiliAtariInfo.mid, BiliUserInfo.name)
                .order_by(func.count().desc(), BiliAtariInfo.mid)
                .limit(5)
            )
        ).all()
        stats["topWinners"] = [
            {
                "uid": str(int(mid)),
                "name": _shorten(name, 30) if name else "B站用户",
                "count": int(count or 0),
                "bestRank": _rank_label(best),
                "spaceUrl": _SPACE_URL.format(uid=int(mid)),
            }
            for mid, name, count, best in top_winners
        ]

        # 中奖次数对应的奖品明细：Top 用户的每一条中奖记录都带上奖品名 / 名次 / 抽奖 ID
        # 与 B 站开奖页链接，前端据此渲染可点击的奖品。
        winner_uids = [int(item["uid"]) for item in stats["topWinners"]]
        if winner_uids:
            prizes_by_uid = await _build_winner_prizes(
                session, winner_uids, start, end
            )
            for item in stats["topWinners"]:
                item["prizes"] = prizes_by_uid.get(int(item["uid"]), [])[
                    : _WINNER_PRIZE_LIMIT
                ]

        # 参与人数 Top10（Top1 仍保留在 topLottery，兼容旧前台字段）
        stats["topByParticipants"] = await _build_top_by_participants(
            session, start, end
        )
        stats["topLottery"] = (
            stats["topByParticipants"][0] if stats["topByParticipants"] else None
        )

        # 各类型本期最热一场（给「分类型数据」图表下方的跳转入口）
        for item in stats["byType"]:
            business_type = int(item["businessType"])
            if business_type not in _BUSINESS_TYPE_LABEL:
                continue
            top = await _build_type_top_lottery(
                session, start, end, business_type
            )
            if top is not None:
                item["topLottery"] = top

        # 本期大奖（大模型 is_grand_prize=1），带判定理由，按热度排序
        grand_rows = (
            await session.execute(
                select(
                    Lotdata.lottery_id,
                    Lotdata.business_id,
                    Lotdata.business_type,
                    Lotdata.first_prize_cmt,
                    Lotdata.participants,
                    Lotdata.lottery_detail_url,
                    LotExtraInfo.judge_reason,
                )
                .join(LotExtraInfo, LotExtraInfo.lottery_id == Lotdata.lottery_id)
                .where(
                    Lotdata.created_at >= start,
                    Lotdata.created_at < end,
                    LotExtraInfo.is_grand_prize == 1,
                )
                .order_by(Lotdata.participants.desc())
                .limit(_TOP_LIMIT)
            )
        ).all()
        stats["grandPrizes"] = [
            {
                **_lottery_summary_item(row),
                "reason": _shorten(row.judge_reason, 80) if row.judge_reason else "",
            }
            for row in grand_rows
        ]
        stats["grandPrizeTotal"] = int(
            (
                await session.execute(
                    select(func.count())
                    .select_from(Lotdata)
                    .join(
                        LotExtraInfo, LotExtraInfo.lottery_id == Lotdata.lottery_id
                    )
                    .where(
                        Lotdata.created_at >= start,
                        Lotdata.created_at < end,
                        LotExtraInfo.is_grand_prize == 1,
                    )
                )
            ).scalar_one()
        )

        # 每日走势：收录 / 开奖 / 中奖记录按天聚合（补零到完整窗口）
        collected_day = func.date_format(Lotdata.created_at, "%Y-%m-%d")
        collected_rows = (
            await session.execute(
                select(collected_day, func.count())
                .where(Lotdata.created_at >= start, Lotdata.created_at < end)
                .group_by(collected_day)
            )
        ).all()
        finished_day = func.date_format(
            func.from_unixtime(Lotdata.lottery_time), "%Y-%m-%d"
        )
        finished_rows = (
            await session.execute(
                select(finished_day, func.count())
                .where(
                    Lotdata.status == BiliLotDataStatusEnum.FINISHED,
                    Lotdata.lottery_time >= start_ts,
                    Lotdata.lottery_time < end_ts,
                )
                .group_by(finished_day)
            )
        ).all()
        winner_day = func.date_format(BiliAtariInfo.atari_timestamp, "%Y-%m-%d")
        winner_rows = (
            await session.execute(
                select(winner_day, func.count())
                .where(
                    BiliAtariInfo.atari_timestamp >= start,
                    BiliAtariInfo.atari_timestamp < end,
                )
                .group_by(winner_day)
            )
        ).all()
        collected_map = {str(day): int(count or 0) for day, count in collected_rows}
        finished_map = {str(day): int(count or 0) for day, count in finished_rows}
        winner_map = {str(day): int(count or 0) for day, count in winner_rows}
        daily: list[dict[str, Any]] = []
        cursor = start.date()
        while cursor < end.date():
            key = cursor.isoformat()
            daily.append(
                {
                    "date": key,
                    "collected": collected_map.get(key, 0),
                    "finished": finished_map.get(key, 0),
                    "winners": winner_map.get(key, 0),
                }
            )
            cursor += timedelta(days=1)

        # 开奖时段分布：星期 × 小时（只统计未取消 / 未删除的排期）
        weekday_expr = func.dayofweek(func.from_unixtime(Lotdata.lottery_time))
        hour_expr = func.hour(func.from_unixtime(Lotdata.lottery_time))
        heat_rows = (
            await session.execute(
                select(weekday_expr, hour_expr, func.count())
                .where(
                    Lotdata.status.in_(
                        (
                            int(BiliLotDataStatusEnum.UNFINISHED),
                            int(BiliLotDataStatusEnum.FINISHED),
                        )
                    ),
                    Lotdata.lottery_time >= start_ts,
                    Lotdata.lottery_time < end_ts,
                )
                .group_by(weekday_expr, hour_expr)
            )
        ).all()
        draw_heatmap: list[dict[str, int]] = []
        for weekday, hour, count in heat_rows:
            if weekday is None or hour is None:
                continue
            # MySQL DAYOFWEEK：1=周日 … 7=周六 → 统一成 1=周一 … 7=周日
            iso_weekday = ((int(weekday) + 5) % 7) + 1
            draw_heatmap.append(
                {
                    "weekday": iso_weekday,
                    "hour": int(hour),
                    "count": int(count or 0),
                }
            )
        stats["trends"] = {"daily": daily, "drawHeatmap": draw_heatmap}

    # 第三方抽奖动态在 biliopusdb（另一个库），单独聚合
    stats["thirdParty"].update(await _collect_third_party(start, end))

    return stats


async def _collect_third_party(start: datetime, end: datetime) -> dict[str, Any]:
    """聚合第三方抽奖动态（biliopusdb）。

    延迟导入：`Service.GetOthersLotDyn` 的包初始化会拉起机器人 / gRPC 依赖，
    报告生成只在 crawler 角色的定时任务里执行，没必要让整个模块在导入期就背这些依赖。
    """
    try:
        from Service.GetOthersLotDyn.Sql.models import TLotdyninfo
        from Service.GetOthersLotDyn.Sql.sql_helper import SqlHelper as OtherLotDynSqlHelper

        async with OtherLotDynSqlHelper.async_session() as session:
            total, likes, reposts, comments = (
                await session.execute(
                    select(
                        func.count(),
                        func.coalesce(func.sum(TLotdyninfo.likeCount), 0),
                        func.coalesce(func.sum(TLotdyninfo.repostCount), 0),
                        func.coalesce(func.sum(TLotdyninfo.commentCount), 0),
                    ).where(
                        TLotdyninfo.created_at >= start,
                        TLotdyninfo.created_at < end,
                    )
                )
            ).one()
            result: dict[str, Any] = {
                "total": int(total or 0),
                "likes": int(likes or 0),
                "reposts": int(reposts or 0),
                "comments": int(comments or 0),
                "top": None,
                "tops": [],
                "authors": [],
            }
            top_rows = (
                await session.execute(
                    select(
                        TLotdyninfo.dynId,
                        TLotdyninfo.dynContent,
                        TLotdyninfo.likeCount,
                        TLotdyninfo.dynamicUrl,
                    )
                    .where(
                        TLotdyninfo.created_at >= start,
                        TLotdyninfo.created_at < end,
                    )
                    .order_by(TLotdyninfo.likeCount.desc())
                    .limit(_THIRD_PARTY_TOP_LIMIT)
                )
            ).all()
            result["tops"] = [
                {
                    "dynId": int(row.dynId),
                    "prize": _shorten(row.dynContent),
                    "likes": int(row.likeCount or 0),
                    "url": str(row.dynamicUrl or "").strip()
                    or _OPUS_URL.format(dyn_id=int(row.dynId)),
                }
                for row in top_rows
            ]
            result["top"] = result["tops"][0] if result["tops"] else None

            # 第三方高产作者榜（按收录条数，条数相同看点赞）
            author_rows = (
                await session.execute(
                    select(
                        TLotdyninfo.up_uid,
                        TLotdyninfo.authorName,
                        func.count().label("cnt"),
                        func.coalesce(func.sum(TLotdyninfo.likeCount), 0).label(
                            "likes"
                        ),
                    )
                    .where(
                        TLotdyninfo.created_at >= start,
                        TLotdyninfo.created_at < end,
                        TLotdyninfo.up_uid.is_not(None),
                    )
                    .group_by(TLotdyninfo.up_uid, TLotdyninfo.authorName)
                    .order_by(
                        func.count().desc(),
                        func.coalesce(func.sum(TLotdyninfo.likeCount), 0).desc(),
                    )
                    .limit(_TOP_LIMIT)
                )
            ).all()
            result["authors"] = [
                {
                    "uid": str(int(uid)),
                    "name": _shorten(name, 30) if name else "B站用户",
                    "count": int(cnt or 0),
                    "likes": int(author_likes or 0),
                    "spaceUrl": _SPACE_URL.format(uid=int(uid)),
                }
                for uid, name, cnt, author_likes in author_rows
            ]
            return result
    except Exception:  # noqa: BLE001
        # 第三方库弱依赖：取不到不影响报告主体，口径段落会照常说明
        return {"unavailable": True}


async def _collect_upcoming(now: datetime) -> dict[str, Any]:
    """生成时刻起未来 N 天的开奖排期（「下期值得蹲」+ 开奖日历）。"""
    now_ts = int(now.timestamp())
    end_ts = int((now + timedelta(days=_UPCOMING_DAYS)).timestamp())
    async with grpc_sql_helper.async_session() as session:
        upcoming_rows = (
            await session.execute(
                select(
                    Lotdata.lottery_id,
                    Lotdata.business_id,
                    Lotdata.business_type,
                    Lotdata.first_prize_cmt,
                    Lotdata.participants,
                    Lotdata.lottery_detail_url,
                    Lotdata.lottery_time,
                )
                .where(
                    Lotdata.status == BiliLotDataStatusEnum.UNFINISHED,
                    Lotdata.lottery_time > now_ts,
                    Lotdata.participants.is_not(None),
                )
                .order_by(Lotdata.participants.desc())
                .limit(_TOP_LIMIT)
            )
        ).all()
        next_draws = [
            {
                **_lottery_summary_item(row),
                "lotteryTime": int(row.lottery_time or 0),
            }
            for row in upcoming_rows
        ]

        day_expr = func.date_format(
            func.from_unixtime(Lotdata.lottery_time), "%Y-%m-%d"
        )
        calendar_rows = (
            await session.execute(
                select(day_expr, func.count())
                .where(
                    Lotdata.status.in_(
                        (
                            int(BiliLotDataStatusEnum.UNFINISHED),
                            int(BiliLotDataStatusEnum.FINISHED),
                        )
                    ),
                    Lotdata.lottery_time >= now_ts,
                    Lotdata.lottery_time < end_ts,
                )
                .group_by(day_expr)
            )
        ).all()

    calendar_map = {str(day): int(count or 0) for day, count in calendar_rows}
    calendar: list[dict[str, Any]] = []
    for offset in range(_UPCOMING_DAYS):
        key = (now.date() + timedelta(days=offset)).isoformat()
        calendar.append({"date": key, "count": calendar_map.get(key, 0)})
    return {
        "windowDays": _UPCOMING_DAYS,
        "nextDraws": next_draws,
        "calendar": calendar,
    }


def _build_body(stats: dict[str, Any], prev_total: int, period_label: str) -> list[dict[str, Any]]:
    """把统计快照组织成六段式正文（面向读者，而非接口字段说明）。"""
    total = int(stats["total"])
    participants = int(stats["participants"])
    winner_records = int(stats.get("winnerRecords") or 0)
    winner_users = int(stats.get("winnerUsers") or 0)
    repeat_winners = int(stats.get("repeatWinners") or 0)
    winner_by_rank = stats.get("winnerByRank") or []
    top_winners = stats.get("topWinners") or []
    by_type = stats["byType"]
    type_text = "、".join(
        f"{item['label']} {item['count']} 条" for item in by_type
    ) or "暂无可分类数据"
    top_lottery = stats.get("topLottery")
    third = stats.get("thirdParty") or {}
    third_top = third.get("top")
    compare = stats.get("compare") or {}
    prev_metrics = compare.get("prev") or {}
    yoy_metrics = compare.get("yoy") or {}
    grand_prizes = stats.get("grandPrizes") or []
    grand_prize_total = int(stats.get("grandPrizeTotal") or 0)
    upcoming = stats.get("upcoming") or {}
    next_draws = upcoming.get("nextDraws") or []

    overview = [
        f"{period_label} 共收录抽奖 {total} 条（{type_text}），累计参与 {participants:,} 人次。",
        f"单场参与人数最高为 {int(stats['maxParticipants']):,} 人；本期开奖 {int(stats['finished'])} 场，"
        f"记录到中奖信息 {winner_records} 条，涉及 {winner_users} 位用户。",
    ]

    trend = [f"本期收录量{_pct(total, prev_total)}。"]
    if prev_metrics:
        trend.append(
            f"参与人次{_pct(participants, int(prev_metrics.get('participants') or 0))}；"
            f"中奖记录{_pct(winner_records, int(prev_metrics.get('winnerRecords') or 0))}。"
        )
    if yoy_metrics:
        trend.append(
            f"与去年同期相比，收录量{_delta(total, int(yoy_metrics.get('total') or 0))}，"
            f"参与人次{_delta(participants, int(yoy_metrics.get('participants') or 0))}。"
        )
    if by_type:
        parts = "；".join(
            f"{item['label']} {item['count']} 条、约 {item['participants']:,} 人次参与"
            for item in by_type
        )
        trend.append(f"分类型看：{parts}。")
    trend.append(
        "转发类抽奖通常占收录量的大头，预约与充电类数量少但单场参与更集中；"
        "如果某一类的占比突然抬升，往往是平台活动周期或大额奖品集中开奖带来的。"
    )

    highlights: list[str] = []
    if top_lottery:
        highlights.append(
            f"本期参与人数最高的是「{top_lottery['prize']}」（{top_lottery['label']}），"
            f"参与 {top_lottery['participants']:,} 人。"
        )
    if grand_prizes:
        top_grand = grand_prizes[0]
        highlights.append(
            f"本期共收录大奖 {grand_prize_total} 个，大奖榜热度最高的是「{top_grand['prize']}」，"
            f"参与 {top_grand['participants']:,} 人。"
        )
    if third_top:
        highlights.append(
            f"第三方动态里互动最高的是「{third_top['prize']}」，点赞 {third_top['likes']:,}。"
        )
    if third.get("unavailable"):
        highlights.append("第三方动态库本次未能取数，相关数据不计入本期。")
    elif third.get("total"):
        highlights.append(
            f"本期第三方抽奖动态 {third['total']} 条，合计点赞 {third['likes']:,}、"
            f"转发 {third['reposts']:,}、评论 {third['comments']:,}。"
        )
    if not highlights:
        highlights.append("本期没有足够的数据用于排名，下一期会继续累计。")

    winner_paragraphs: list[str] = []
    if winner_records:
        avg = winner_records / winner_users if winner_users else 0
        repeat_ratio = repeat_winners / winner_users * 100 if winner_users else 0
        winner_paragraphs.append(
            f"本期 {winner_records} 条中奖记录分布在 {winner_users} 位用户身上，人均 {avg:.1f} 条；"
            f"其中重复中奖（2 条及以上）{repeat_winners} 位，占中奖用户的 {repeat_ratio:.1f}%。"
        )
    if winner_by_rank:
        rank_text = "、".join(
            f"{item['label']} {item['count']} 条" for item in winner_by_rank
        )
        winner_paragraphs.append(f"按奖项等级看：{rank_text}。")
    if top_winners:
        winner_paragraphs.append(
            "中奖次数靠前的用户："
            + "；".join(
                f"「{item['name']}」（UID {item['uid']}）{item['count']} 次，最高{item['bestRank']}"
                for item in top_winners[:3]
            )
            + "。"
        )
    if not winner_paragraphs:
        winner_paragraphs.append("本期没有可统计的中奖用户数据，下一期会继续累计。")
    winner_paragraphs.append(
        "中奖名单来自 B 站公开开奖结果的入库记录，昵称是入库时的快照，可能与用户当前昵称不同；"
        "这里只展示公开可查的中奖次数与名次，不涉及任何私人联系方式。"
        "下方榜单中的用户名可点击进入对应 B 站空间，奖品名称可点击查看该场开奖结果。"
    )

    outlook: list[str] = []
    if next_draws:
        soonest = next_draws[0]
        window_days = int(upcoming.get("windowDays") or _UPCOMING_DAYS)
        outlook.append(
            f"截至本期生成时，未来 {window_days} 天内有开奖排期的热门抽奖里，"
            f"最受关注的是「{soonest['prize']}」，已有 {soonest['participants']:,} 人参与。"
        )
        outlook.append("下期报告会继续跟踪这些抽奖的开奖结果与中奖情况；以上参与人数为报告生成时的快照。")
    else:
        outlook.append("截至本期生成时，暂未收录到待开奖的热门抽奖，下期会继续累计。")

    method = [
        "统计窗口为上一个完整周期；抽奖以「收录时间」计入本期，开奖场次以「开奖时间」计入。",
        "数据来自 B 站公开页面与公开接口，仅做聚合展示，不代表官方口径；"
        "收录时间、参与人数与 B 站原页可能存在延迟或偏差。",
        "官方转发抽奖、预约抽奖、充电抽奖来自抽奖库；第三方抽奖动态来自独立动态库，"
        "两类数据分开统计，不重复计入。充电抽奖需要付费充电才能参与，请按自身情况判断。",
    ]

    return [
        {"heading": "本期概览", "paragraphs": overview},
        {"heading": "类型与趋势", "paragraphs": trend},
        {"heading": "亮点与异常", "paragraphs": highlights},
        {"heading": "中奖用户分析", "paragraphs": winner_paragraphs},
        {"heading": "下期展望", "paragraphs": outlook},
        {"heading": "口径说明", "paragraphs": method},
    ]


async def generate_report(
    period_type: str, *, now: datetime | None = None
) -> int:
    """生成（或覆盖）一期报告，返回 report_id。

    Args:
        period_type: ``week`` / ``month`` / ``year``。
        now: 生成时刻（默认当前时间，测试可注入）。
    """
    if period_type not in ("week", "month", "year"):
        raise ValueError(f"不支持的报告粒度: {period_type!r}")

    now = now or datetime.now()
    start, end = _window(period_type, now)
    prev_start, prev_end = _prev_window(period_type, start, end)
    yoy_start, yoy_end = _yoy_window(period_type, start, end)
    stats = await _collect_stats(start, end)
    prev_metrics = await _collect_period_metrics(prev_start, prev_end)
    yoy_metrics = await _collect_period_metrics(yoy_start, yoy_end)
    stats["compare"] = {"prev": prev_metrics, "yoy": yoy_metrics}
    stats["upcoming"] = await _collect_upcoming(now)

    if period_type == "year":
        title = f"B站抽奖年报 · {start.year} 年"
        period_label = f"{start.year} 年"
    elif period_type == "month":
        title = f"B站抽奖月报 · {start.year} 年 {start.month} 月"
        period_label = f"{start.year} 年 {start.month} 月"
    else:
        title = (
            f"B站抽奖周报 · {start:%Y-%m-%d} ~ "
            f"{(end - timedelta(days=1)):%Y-%m-%d}"
        )
        period_label = f"{start:%Y-%m-%d} 至 {(end - timedelta(days=1)):%Y-%m-%d}"

    body = _build_body(stats, prev_metrics["total"], period_label)
    summary = (
        f"{period_label} 共收录抽奖 {stats['total']} 条，累计参与 "
        f"{stats['participants']:,} 人次；开奖 {stats['finished']} 场，"
        f"记录中奖信息 {stats['winnerRecords']} 条，本期大奖 "
        f"{stats.get('grandPrizeTotal', 0)} 个。"
    )

    return await report_sql_helper.upsert_report(
        {
            "period_type": period_type,
            "period_start": int(start.timestamp()),
            "period_end": int(end.timestamp()),
            "title": title,
            "summary": summary,
            "body": body,
            "stats": stats,
        }
    )


async def generate_weekly_report() -> int:
    """周报入口（调度器调用）。"""
    return await generate_report("week")


async def generate_monthly_report() -> int:
    """月报入口（调度器调用）。"""
    return await generate_report("month")


async def generate_yearly_report() -> int:
    """年报入口（调度器调用）：统计上一个完整自然年。"""
    return await generate_report("year")
