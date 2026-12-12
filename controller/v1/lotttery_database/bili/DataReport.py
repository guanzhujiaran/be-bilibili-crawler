"""数据报告查询接口（2.73.0）。

只读：报告由 crawler 定时任务生成（`Service.DataReport.generator`），
本模块只负责列表 / 详情输出，不提供写入口。
"""

from __future__ import annotations

from datetime import datetime

from fastapi import Query

from ApiRoutes import RouterNames, RouterPaths
from bili_common.models.response import StandardResponse as CommonResponseModel
from controller.v1.lotttery_database.bili.base import NoCacheTs, new_router
from Models.lottery_database.bili.DataReportModels import (
    DataReportBlock,
    DataReportDetail,
    DataReportItem,
    DataReportListResp,
)
from Service.DataReport.generator import enrich_winner_stats
from Service.DataReport.sql_helper import report_sql_helper
from Service.GrpcModule.GrpcSrc.SQLObject.report_models import DataReport

query_router = new_router()

__all__ = ["query_router"]


def _ts(value) -> int:
    """TIMESTAMP → 秒级 int（契约层统一时间形态）。"""
    return int(value.timestamp()) if value is not None else 0


def _to_item(row: DataReport) -> DataReportItem:
    return DataReportItem(
        reportId=int(row.report_id),
        periodType=str(row.period_type),
        periodStart=int(row.period_start),
        periodEnd=int(row.period_end),
        title=str(row.title),
        summary=str(row.summary or ""),
        createdAt=_ts(row.created_at),
    )


@query_router.get(
    RouterPaths.GET_DATA_REPORT_LIST,
    name=RouterNames.GET_DATA_REPORT_LIST,
    summary="获取数据报告列表（周报 / 月报 / 年报）",
    response_model=CommonResponseModel[DataReportListResp],
    description="""
按统计窗口倒序返回周报 / 月报 / 年报。报告由定时任务按抽奖数据自动生成，
不含个人作者；详情页支持点赞 / 收藏 / 评论 / 分享。
GET 查询，前端每次请求附带 t 时间戳防浏览器缓存。
    """,
)
async def api_GetDataReportList(
    page_num: int = Query(default=1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(
        default=20, ge=1, le=100, description="每页条数，默认 20，最大 100"
    ),
    period_type: str | None = Query(
        default=None, description="报告粒度筛选：week / month，不传为全部"
    ),
    t: NoCacheTs = None,
):
    if period_type not in (None, "", "week", "month", "year"):
        return CommonResponseModel(
            code=400, msg="period_type 仅支持 week / month / year", data=None
        )
    rows, total = await report_sql_helper.list_reports(
        page_num=page_num,
        page_size=page_size,
        period_type=period_type or None,
    )
    return CommonResponseModel(
        data=DataReportListResp(
            items=[_to_item(row) for row in rows],
            total=total,
            pageNum=page_num,
            pageSize=page_size,
        )
    )


@query_router.get(
    RouterPaths.GET_DATA_REPORT_DETAIL,
    name=RouterNames.GET_DATA_REPORT_DETAIL,
    summary="获取数据报告详情",
    response_model=CommonResponseModel[DataReportDetail],
    description="按 report_id 取一期报告的正文段落与数据快照。",
)
async def api_GetDataReportDetail(
    report_id: int = Query(..., description="data_report.reportId（互动资源 bizId）"),
    t: NoCacheTs = None,
):
    row = await report_sql_helper.get_report(report_id)
    if row is None:
        return CommonResponseModel(code=404, msg="报告不存在", data=None)
    body = row.body or []
    # 历史报告 stats 里没有 topWinners.prizes / winnerMatrix：读取时按报告窗口补查一次
    stats = row.stats or {}
    await enrich_winner_stats(
        stats,
        datetime.fromtimestamp(int(row.period_start)),
        datetime.fromtimestamp(int(row.period_end)),
    )
    return CommonResponseModel(
        data=DataReportDetail(
            **_to_item(row).model_dump(),
            body=[
                DataReportBlock(
                    heading=str(block.get("heading", "")),
                    paragraphs=[str(p) for p in (block.get("paragraphs") or [])],
                )
                for block in body
                if isinstance(block, dict)
            ],
            stats=stats,
        )
    )
