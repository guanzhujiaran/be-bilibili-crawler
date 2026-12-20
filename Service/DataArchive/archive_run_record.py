"""冷数据归档执行记录的落库工具（BiliRPADB · `coldarchiverunrecord`）。

职责单一：把「一轮归档跑出了什么结果」写进数据库，**不参与任何归档/删库判断**。
落库失败只打 ERROR 并返回 0，绝不能让归档任务因此失败（归档本身已经完成）。

连接隔离：单独建一个轻量 `SqlHelperBase`（业务池 10+5），不复用爬虫池，
避免归档这种长事务把爬虫的取数连接挤掉。
"""

import datetime
from collections.abc import Sequence
from dataclasses import dataclass

from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from CONFIG import CONFIG
from Models.database_archive.archive_run_record_model import (
    ArchiveRecordBase,
    ArchiveRunStatus,
    ColdArchiveRunRecord,
)
from Models.database_archive.cold_data_archive_models import TableWatermark
from dao.base.sqlHelperBase import SqlHelperBase
from log.base_log import myfastapi_logger


@dataclass(frozen=True, slots=True)
class TableDeletedRows:
    """某张表在指定时间范围内的归档删除行数汇总。"""

    table_name: str
    deleted_rows: int = 0


class ArchiveRunRecordData:
    """一条待落库的执行记录（与 ORM 列一一对应，避免用裸 dict 传参）。"""

    __slots__ = (
        "table_name",
        "db_alias",
        "period",
        "file_path",
        "row_count",
        "expected_rows",
        "deleted_rows",
        "file_size",
        "elapsed_ms",
        "status",
        "is_verified",
        "is_deleted",
        "error",
    )

    def __init__(
        self,
        table_name: str,
        *,
        db_alias: str = "",
        period: str = "",
        file_path: str = "",
        row_count: int = 0,
        expected_rows: int = 0,
        deleted_rows: int = 0,
        file_size: int = 0,
        elapsed_ms: int = 0,
        status: str = ArchiveRunStatus.SUCCESS,
        is_verified: bool = False,
        is_deleted: bool = False,
        error: str = "",
    ) -> None:
        self.table_name = table_name
        self.db_alias = db_alias
        self.period = period
        self.file_path = file_path
        self.row_count = row_count
        self.expected_rows = expected_rows
        self.deleted_rows = deleted_rows
        self.file_size = file_size
        self.elapsed_ms = elapsed_ms
        self.status = status
        self.is_verified = is_verified
        self.is_deleted = is_deleted
        self.error = error


class ArchiveRunRecorder:
    """把一轮归档的执行记录批量写进 BiliRPADB。"""

    def __init__(self, sql_helper: SqlHelperBase | None = None) -> None:
        self.log = myfastapi_logger
        self._sql_helper = sql_helper
        self._table_ready = False

    @property
    def sql_helper(self) -> SqlHelperBase:
        # 延迟到第一次真正写入时才建 Engine：纯 dry_run / 校验失败重跑等场景
        # 不会因为「连不上 BiliRPADB」把归档任务带崩。
        if self._sql_helper is None:
            self._sql_helper = SqlHelperBase(CONFIG.database.MYSQL.rpa_db_URI)
        return self._sql_helper

    async def _ensure_table(self, session: AsyncSession) -> None:
        if self._table_ready:
            return
        # checkfirst=True：已存在时是空操作，不会改动 RPA 侧任何已有表
        connection = await session.connection()
        await connection.run_sync(ArchiveRecordBase.metadata.create_all)
        self._table_ready = True

    async def record(
        self,
        rows: list[ArchiveRunRecordData],
        *,
        run_id: str,
        started_at: datetime.datetime,
        finished_at: datetime.datetime,
    ) -> int:
        """批量写入；返回写入行数（失败返回 0，仅告警）。"""
        if not rows:
            return 0
        payload = [
            {
                "run_id": run_id,
                "run_started_at": started_at,
                "run_finished_at": finished_at,
                "table_name": row.table_name,
                "db_alias": row.db_alias,
                "period": row.period,
                "file_path": row.file_path,
                "row_count": row.row_count,
                "expected_rows": row.expected_rows,
                "deleted_rows": row.deleted_rows,
                "file_size": row.file_size,
                "elapsed_ms": row.elapsed_ms,
                "status": row.status,
                "is_verified": int(row.is_verified),
                "is_deleted": int(row.is_deleted),
                "error": row.error or None,
            }
            for row in rows
        ]
        try:
            async with self.sql_helper.async_session() as session:
                await self._ensure_table(session)
                await session.execute(insert(ColdArchiveRunRecord), payload)
                await session.commit()
        except Exception as e:  # noqa: BLE001 记录失败不能影响已完成的归档
            self.log.error(
                f"event=archive_run_record_write_failed run_id={run_id} "
                f"rows={len(payload)} error={e.__class__.__name__}: {e}"
            )
            return 0
        self.log.warning(
            f"event=archive_run_record_written run_id={run_id} rows={len(payload)}"
        )
        return len(payload)

    async def latest_success_periods(
        self, table_names: Sequence[str]
    ) -> list[TableWatermark]:
        """每张表最近一次 ``status=success`` 的归档月份（watermark）。

        查询失败（表不存在 / 库不可用）只返回空列表并记 WARNING，调用方
        回退到「从最早数据开始」的旧逻辑，不因 watermark 查询失败阻塞归档。
        """
        names = [name for name in table_names if name]
        if not names:
            return []
        try:
            async with self.sql_helper.async_session() as session:
                rows = (
                    await session.execute(
                        select(
                            ColdArchiveRunRecord.table_name,
                            func.max(ColdArchiveRunRecord.period),
                        )
                        .where(
                            ColdArchiveRunRecord.table_name.in_(names),
                            ColdArchiveRunRecord.status == ArchiveRunStatus.SUCCESS,
                            ColdArchiveRunRecord.period != "",
                        )
                        .group_by(ColdArchiveRunRecord.table_name)
                    )
                ).all()
        except Exception as e:  # noqa: BLE001 watermark 只优化扫描起点，失败不阻塞
            self.log.warning(
                f"event=archive_watermark_query_failed error={e.__class__.__name__}: {e}"
            )
            return []
        return [
            TableWatermark(table=str(table), period=str(period))
            for table, period in rows
            if table and period
        ]

    async def deleted_rows_since(
        self, since: datetime.datetime, table_names: Sequence[str] | None = None
    ) -> list[TableDeletedRows]:
        """按表汇总 ``run_started_at >= since`` 的归档删除行数（每日统计用）。"""
        try:
            async with self.sql_helper.async_session() as session:
                stmt = (
                    select(
                        ColdArchiveRunRecord.table_name,
                        func.coalesce(
                            func.sum(ColdArchiveRunRecord.deleted_rows), 0
                        ),
                    )
                    .where(ColdArchiveRunRecord.run_started_at >= since)
                    .group_by(ColdArchiveRunRecord.table_name)
                )
                if table_names:
                    stmt = stmt.where(
                        ColdArchiveRunRecord.table_name.in_(
                            [name for name in table_names if name]
                        )
                    )
                rows = (await session.execute(stmt)).all()
        except Exception as e:  # noqa: BLE001 统计查询失败不阻塞维护
            self.log.warning(
                f"event=archive_deleted_rows_query_failed "
                f"error={e.__class__.__name__}: {e}"
            )
            return []
        return [
            TableDeletedRows(table_name=str(table), deleted_rows=int(counter or 0))
            for table, counter in rows
            if table
        ]
