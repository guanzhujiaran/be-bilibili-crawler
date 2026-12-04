"""冷数据归档执行记录的落库工具（BiliRPADB · `coldarchiverunrecord`）。

职责单一：把「一轮归档跑出了什么结果」写进数据库，**不参与任何归档/删库判断**。
落库失败只打 ERROR 并返回 0，绝不能让归档任务因此失败（归档本身已经完成）。

连接隔离：单独建一个轻量 `SqlHelperBase`（业务池 10+5），不复用爬虫池，
避免归档这种长事务把爬虫的取数连接挤掉。
"""

import datetime

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession

from CONFIG import CONFIG
from Models.database_archive.archive_run_record_model import (
    ArchiveRecordBase,
    ArchiveRunStatus,
    ColdArchiveRunRecord,
)
from dao.base.sqlHelperBase import SqlHelperBase
from log.base_log import myfastapi_logger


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
