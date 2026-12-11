"""抽奖数据报告生成（周报 / 月报，2.73.0）。

**为什么由系统生成而不是用户发布**：报告是对抽奖 / 中奖数据的聚合解读，属于站点自身
产出的内容，不应挂在某个用户账下；用户的想法与文章仍走动态（TMoment）。

生成结果写入 dyndetail 库 `data_report`，同一期幂等覆盖。正文刻意做成「四段式解读」
（概览 / 趋势 / 亮点 / 口径），而不是把数据库字段直接倒给读者——这是内容，不是接口面板。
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
from Service.GrpcModule.GrpcSrc.SQLObject.models import BiliAtariInfo, Lotdata
from Service.GrpcModule.GrpcSrc.SQLObject.DynDetailSqlHelperMysqlVer import (
    grpc_sql_helper,
)

__all__ = ["generate_weekly_report", "generate_monthly_report", "generate_report"]

#: business_type → 中文名（只覆盖 lotdata 里实际存在的三类）
_BUSINESS_TYPE_LABEL: dict[int, str] = {
    int(LotteryBusinessType.Official): "官方转发抽奖",
    int(LotteryBusinessType.Reserve): "预约抽奖",
    int(LotteryBusinessType.Charge): "充电抽奖",
}

_TITLE_MAX = 60


def _shorten(text: str | None, limit: int = _TITLE_MAX) -> str:
    """压缩奖品 / 动态文案：去换行、折叠空白、超长截断。"""
    if not text:
        return "未命名奖品"
    value = re.sub(r"\s+", " ", str(text)).strip()
    return value if len(value) <= limit else value[: limit - 1] + "…"


def _pct(cur: int, prev: int) -> str:
    """环比文案（上一期为 0 时不显示百分比，避免除零）。"""
    if prev <= 0:
        return "上期无同类数据"
    rate = (cur - prev) / prev * 100
    if abs(rate) < 0.5:
        return "与上期基本持平"
    return f"较上期{'增长' if rate > 0 else '下降'} {abs(rate):.1f}%"


def _window(period_type: str, now: datetime | None = None) -> tuple[datetime, datetime]:
    """返回本期统计窗口 [start, end)。

    - week：上一个完整自然周（周一 00:00 ~ 下周一 00:00）；
    - month：上一个完整自然月（1 日 00:00 ~ 下月 1 日 00:00）。
    """
    now = now or datetime.now()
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
    if period_type == "month":
        prev_end = start
        prev_start = (start - timedelta(days=1)).replace(day=1)
        return prev_start, prev_end
    span = end - start
    return start - span, start


async def _count_lottery(start: datetime, end: datetime) -> int:
    async with grpc_sql_helper.async_session() as session:
        return int(
            (
                await session.execute(
                    select(func.count())
                    .select_from(Lotdata)
                    .where(Lotdata.created_at >= start, Lotdata.created_at < end)
                )
            ).scalar_one()
        )


async def _collect_stats(
    start: datetime, end: datetime
) -> dict[str, Any]:
    """聚合本期数据快照（只读；不含任何用户身份信息）。"""
    start_ts, end_ts = int(start.timestamp()), int(end.timestamp())
    stats: dict[str, Any] = {
        "total": 0,
        "participants": 0,
        "maxParticipants": 0,
        "finished": 0,
        "winnerRecords": 0,
        "winnerUsers": 0,
        "byType": [],
        "topLottery": None,
        "thirdParty": {"total": 0, "likes": 0, "reposts": 0, "comments": 0, "top": None},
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

        top = (
            await session.execute(
                select(
                    Lotdata.lottery_id,
                    Lotdata.business_type,
                    Lotdata.first_prize_cmt,
                    Lotdata.participants,
                )
                .where(
                    Lotdata.created_at >= start,
                    Lotdata.created_at < end,
                    Lotdata.participants.is_not(None),
                )
                .order_by(Lotdata.participants.desc())
                .limit(1)
            )
        ).first()
        if top is not None:
            stats["topLottery"] = {
                "lotteryId": int(top.lottery_id),
                "businessType": int(top.business_type or 0),
                "label": _BUSINESS_TYPE_LABEL.get(
                    int(top.business_type or 0), "其他抽奖"
                ),
                "prize": _shorten(top.first_prize_cmt),
                "participants": int(top.participants or 0),
            }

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
            }
            top_dyn = (
                await session.execute(
                    select(
                        TLotdyninfo.dynId,
                        TLotdyninfo.dynContent,
                        TLotdyninfo.likeCount,
                    )
                    .where(
                        TLotdyninfo.created_at >= start,
                        TLotdyninfo.created_at < end,
                    )
                    .order_by(TLotdyninfo.likeCount.desc())
                    .limit(1)
                )
            ).first()
            if top_dyn is not None:
                result["top"] = {
                    "dynId": int(top_dyn.dynId),
                    "prize": _shorten(top_dyn.dynContent),
                    "likes": int(top_dyn.likeCount or 0),
                }
            return result
    except Exception:  # noqa: BLE001
        # 第三方库弱依赖：取不到不影响报告主体，口径段落会照常说明
        return {"unavailable": True}


def _build_body(stats: dict[str, Any], prev_total: int, period_label: str) -> list[dict[str, Any]]:
    """把统计快照组织成四段式正文（面向读者，而非接口字段说明）。"""
    total = int(stats["total"])
    participants = int(stats["participants"])
    by_type = stats["byType"]
    type_text = "、".join(
        f"{item['label']} {item['count']} 条" for item in by_type
    ) or "暂无可分类数据"
    top_lottery = stats.get("topLottery")
    third = stats.get("thirdParty") or {}
    third_top = third.get("top")

    overview = [
        f"{period_label} 共收录抽奖 {total} 条（{type_text}），累计参与 {participants:,} 人次。",
        f"单场参与人数最高为 {int(stats['maxParticipants']):,} 人；本期开奖 {int(stats['finished'])} 场，"
        f"记录到中奖信息 {int(stats['winnerRecords'])} 条，涉及 {int(stats['winnerUsers'])} 位用户（不展示个人身份信息）。",
    ]

    trend = [f"本期收录量与上期相比：{_pct(total, prev_total)}。"]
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
        {"heading": "口径说明", "paragraphs": method},
    ]


async def generate_report(
    period_type: str, *, now: datetime | None = None
) -> int:
    """生成（或覆盖）一期报告，返回 report_id。

    Args:
        period_type: ``week`` / ``month``。
        now: 生成时刻（默认当前时间，测试可注入）。
    """
    if period_type not in ("week", "month"):
        raise ValueError(f"不支持的报告粒度: {period_type!r}")

    start, end = _window(period_type, now)
    prev_start, prev_end = _prev_window(period_type, start, end)
    stats = await _collect_stats(start, end)
    prev_total = await _count_lottery(prev_start, prev_end)

    if period_type == "month":
        title = f"B站抽奖月报 · {start.year} 年 {start.month} 月"
        period_label = f"{start.year} 年 {start.month} 月"
    else:
        title = (
            f"B站抽奖周报 · {start:%Y-%m-%d} ~ "
            f"{(end - timedelta(days=1)):%Y-%m-%d}"
        )
        period_label = f"{start:%Y-%m-%d} 至 {(end - timedelta(days=1)):%Y-%m-%d}"

    body = _build_body(stats, prev_total, period_label)
    summary = (
        f"{period_label} 共收录抽奖 {stats['total']} 条，累计参与 "
        f"{stats['participants']:,} 人次；开奖 {stats['finished']} 场，"
        f"记录中奖信息 {stats['winnerRecords']} 条。"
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
