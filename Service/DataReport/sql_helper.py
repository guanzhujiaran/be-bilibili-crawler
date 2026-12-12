"""数据报告读写（dyndetail 库，2.73.0）。

只做「报告表」的存取，不做任何业务判断：生成逻辑在 `generator.py`，
对外契约在 `controller/v1/lotttery_database/bili/DataReport.py`。
"""

from __future__ import annotations

from typing import Any, Sequence

from sqlalchemy import func, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import load_only

from CONFIG import CONFIG
from Service.GrpcModule.GrpcSrc.SQLObject.report_models import DataReport
from dao.base.sqlHelperBase import SqlHelperBase

__all__ = ["report_sql_helper", "ReportSqlHelper"]


class ReportSqlHelper(SqlHelperBase):
    """报告表数据访问（dyndetail 库，与 lotdata 同库）。"""

    def __init__(self, mysql_db_url: str | None = None):
        super().__init__(
            mysql_db_url=mysql_db_url or CONFIG.database.MYSQL.dyn_detail_URI,
            is_crawler=True,
        )

    async def upsert_report(self, values: dict[str, Any]) -> int:
        """按 (period_type, period_start) 幂等写入一期报告，返回 report_id。

        定时任务重跑同一期时只更新正文 / 快照，不新增行。
        """
        stmt = mysql_insert(DataReport).values(**values)
        stmt = stmt.on_duplicate_key_update(
            period_end=stmt.inserted.period_end,
            title=stmt.inserted.title,
            summary=stmt.inserted.summary,
            body=stmt.inserted.body,
            stats=stmt.inserted.stats,
        )
        async with self.async_session() as session:
            await session.execute(stmt)
            await session.commit()
            row = (
                await session.execute(
                    select(DataReport.report_id).where(
                        DataReport.period_type == values["period_type"],
                        DataReport.period_start == values["period_start"],
                    )
                )
            ).scalar_one()
            return int(row)

    async def list_reports(
        self,
        *,
        page_num: int = 1,
        page_size: int = 20,
        period_type: str | None = None,
    ) -> tuple[list[DataReport], int]:
        """分页取报告（按统计窗口倒序）。"""
        conditions = []
        if period_type:
            conditions.append(DataReport.period_type == period_type)
        async with self.async_session() as session:
            total = int(
                (
                    await session.execute(
                        select(func.count())
                        .select_from(DataReport)
                        .where(*conditions)
                    )
                ).scalar_one()
            )
            rows = (
                (
                    await session.execute(
                        select(DataReport)
                        # 列表只需要卡片字段：body / stats 是可到 MB 级的 JSON，
                        # 带进 ORDER BY 的 filesort 会触发 MySQL「Out of sort memory」
                        .options(
                            load_only(
                                DataReport.report_id,
                                DataReport.period_type,
                                DataReport.period_start,
                                DataReport.period_end,
                                DataReport.title,
                                DataReport.summary,
                                DataReport.created_at,
                            )
                        )
                        .where(*conditions)
                        .order_by(
                            DataReport.period_start.desc(),
                            DataReport.report_id.desc(),
                        )
                        .offset(max(0, (page_num - 1) * page_size))
                        .limit(page_size)
                    )
                )
                .scalars()
                .all()
            )
            return list(rows), total

    async def get_report(self, report_id: int) -> DataReport | None:
        async with self.async_session() as session:
            return (
                await session.execute(
                    select(DataReport).where(DataReport.report_id == report_id)
                )
            ).scalar_one_or_none()

    async def get_reports_by_ids(self, report_ids: Sequence[int]) -> list[DataReport]:
        """按 reportId 批量取报告（存在性校验用，缺的 id 不出现在结果里）。"""
        ids = [int(i) for i in report_ids]
        if not ids:
            return []
        async with self.async_session() as session:
            rows = (
                (
                    await session.execute(
                        select(DataReport).where(DataReport.report_id.in_(ids))
                    )
                )
                .scalars()
                .all()
            )
            return list(rows)

    async def get_existing_report_ids(self, report_ids: Sequence[int]) -> set[int]:
        ids = [int(i) for i in report_ids]
        if not ids:
            return set()
        async with self.async_session() as session:
            rows = (
                (
                    await session.execute(
                        select(DataReport.report_id).where(
                            DataReport.report_id.in_(ids)
                        )
                    )
                )
                .scalars()
                .all()
            )
            return {int(r) for r in rows}


report_sql_helper = ReportSqlHelper()
