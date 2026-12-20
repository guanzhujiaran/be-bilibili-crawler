"""表空间维护：回收冷数据归档删库后残留的 InnoDB 空洞。

为什么需要单独的步骤（而不是归档时顺手做）：

- InnoDB 的 `DELETE` 只把页标记为可复用，`innodb_file_per_table=ON` 时 `.ibd`
  文件不会缩小，`data_free` 会长期占着磁盘；
- 三张归档表仍在持续写入，空洞会被新行复用，所以**不需要每次删库都重建**；
  只有一次删掉大量历史数据、`data_free` 长期偏高时才值得整表重写；
- 整表重建（`ALTER TABLE ... FORCE`，等价于 `OPTIMIZE TABLE`）的代价是
  「重写整表 + 产生同量级 binlog + 需要接近表大小的临时磁盘」，放在每天 0 点的
  归档任务里做会把低峰窗口占满，因此改为每月跑一次。

每次维护对每张表做三件事：

1. `ANALYZE TABLE`：大 DELETE 后统计信息会失真（优化器可能选错索引，归档表靠
   主键 / 时间字段索引翻页，尤其敏感），同时 InnoDB 的 `DATA_FREE` 也依赖这份统计，
   不先刷新的话 `information_schema` 里的空洞经常恒为 0；
2. 查 `information_schema.TABLES` 的 `data_length` / `data_free`；
3. 空洞占比与绝对值**同时**超过阈值，且 `innodb_file_per_table=ON` 时，
   `ALTER TABLE ... FORCE` 重建表，把空洞还给操作系统。

注意：重建要求磁盘有接近表大小的余量，失败（如磁盘写满）只会记在结果里，
不会影响其他表；MySQL 可能留下临时文件，需要人工清理 datadir 下的 `#innodb_temp`
/ `.ibd` 中间文件。
"""

import datetime
import re
import time

from sqlalchemy import text

from CONFIG import settings
from Models.database_archive.tablespace_maintenance_models import (
    TableTablespaceResult,
    TablespaceMaintenanceConf,
    TablespaceMaintenanceResult,
)
from Service.DataArchive.archive_run_record import ArchiveRunRecorder
from Service.DataArchive.targets import BaseColdArchiveTarget, build_default_targets
from Utils.通用.Tool import format_duration
from Utils.推送.PushMe import PushSubject, a_push_error, a_pushme
from dao.commStorageRedisObj import comm_storage_redis_obj
from log.base_log import myfastapi_logger

_BYTES_PER_GB = 1024**3
# DDL 等 MDL 的上限（秒）：宁可失败等下一次，也不要长时间把业务查询挡在表后面
_LOCK_WAIT_TIMEOUT_SECONDS = 30
# 表名来自 SQLAlchemy 模型的 __tablename__，这里只做一次「能安全拼进 DDL」的校验
_SAFE_TABLE_NAME = re.compile(r"^[A-Za-z0-9_]+$")
#: 归档任务的调度名（与 BackgroundServiceName.DYN_DETAIL_DATABASE_CLEANER 一致）。
#: 这里写字面量而不是 import 枚举模块：枚举模块会连带拉起 BaseCrawler 插件体系，
#: 本模块只需要两个 Redis 键名，没必要为此引入整条依赖链。
_ARCHIVE_JOB_NAME = "DYN_DETAIL_DATABASE_CLEANER"
_MAINTENANCE_JOB_NAME = "TABLESPACE_MAINTENANCE"

_STAT_SQL = text(
    """
    SELECT TABLE_SCHEMA AS db_name,
           TABLE_NAME   AS table_name,
           DATA_LENGTH  AS data_bytes,
           DATA_FREE    AS free_bytes,
           TABLE_ROWS   AS table_rows
    FROM information_schema.TABLES
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = :table_name
    """
)
_FILE_PER_TABLE_SQL = text("SHOW VARIABLES LIKE 'innodb_file_per_table'")


class TablespaceMaintenance:
    """按阈值回收归档表空洞的统一入口。"""

    def __init__(self, conf: TablespaceMaintenanceConf | None = None):
        self.conf = conf or TablespaceMaintenanceConf()
        self.log = myfastapi_logger
        self.min_free_pct = (
            self.conf.min_free_pct
            if self.conf.min_free_pct is not None
            else settings.TABLESPACE_MAINTENANCE_MIN_FREE_PCT
        )
        self.min_free_bytes = (
            self.conf.min_free_bytes
            if self.conf.min_free_bytes is not None
            else int(settings.TABLESPACE_MAINTENANCE_MIN_FREE_GB * _BYTES_PER_GB)
        )
        self.targets = build_default_targets()

    # region 对外入口
    async def run_all(self) -> TablespaceMaintenanceResult:
        """维护所有选中的表；单表失败不影响其他表。"""
        selected = [t for t in self.targets if t.table_name in self.conf.tables]
        self.log.info(
            f"表空间维护开始：表={[t.table_name for t in selected]}"
            f" 阈值=空闲占比>={self.min_free_pct}% 且空闲>="
            f"{self.min_free_bytes / _BYTES_PER_GB:.2f}GB"
            f" dry_run={self.conf.is_dry_run}"
        )
        result = TablespaceMaintenanceResult()
        for target in selected:
            try:
                table_result = await self.maintain_table(target)
            except Exception as e:
                self.log.exception(f"[{target.table_name}] 表空间维护失败：{e}")
                table_result = TableTablespaceResult(
                    table=target.table_name,
                    db_alias=target.db_alias,
                    error=f"{e.__class__.__name__}: {e}",
                )
            result.tables.append(table_result)
            result.total_reclaimed_bytes += table_result.reclaimed_bytes
        self.log.info(
            f"表空间维护结束：重建 {result.optimized_count} 张表，"
            f"回收 {result.total_reclaimed_bytes / _BYTES_PER_GB:.2f}GB"
        )
        return result

    # endregion

    # region 单表维护
    async def maintain_table(
        self, target: BaseColdArchiveTarget
    ) -> TableTablespaceResult:
        table_name = target.table_name
        result = TableTablespaceResult(table=table_name, db_alias=target.db_alias)
        # 必须先 ANALYZE 再读 information_schema：InnoDB 的 DATA_FREE 来自缓存的
        # 表空间统计，大 DELETE 之后不会自动刷新，直接读经常恒为 0（永远不触发重建）。
        if not self.conf.is_dry_run:
            await self._analyze(target)

        stat = await self._query_stat(target)
        if stat is None:
            result.skip_reason = "表不存在"
            self.log.warning(f"[{table_name}] 在库中不存在，跳过")
            return result

        db_name, data_bytes, free_bytes, table_rows = stat
        result.db_name = db_name
        result.data_bytes = data_bytes
        result.free_bytes = free_bytes
        result.row_count = table_rows
        total_bytes = data_bytes + free_bytes
        result.free_pct = (free_bytes / total_bytes * 100) if total_bytes else 0.0
        self.log.info(
            f"[{table_name}] 数据 {data_bytes / _BYTES_PER_GB:.2f}GB"
            f" 空洞 {free_bytes / _BYTES_PER_GB:.2f}GB"
            f"（{result.free_pct:.1f}%）"
        )

        if self.conf.is_dry_run:
            result.skip_reason = "dry_run（未刷新统计，空洞数值可能偏小）"
            return result

        if free_bytes < self.min_free_bytes:
            result.skip_reason = (
                f"空洞 {free_bytes / _BYTES_PER_GB:.2f}GB 未达阈值"
                f" {self.min_free_bytes / _BYTES_PER_GB:.2f}GB"
            )
        elif result.free_pct < self.min_free_pct:
            result.skip_reason = (
                f"空洞占比 {result.free_pct:.1f}% 未达阈值 {self.min_free_pct}%"
            )
        elif not await self._is_file_per_table(target):
            result.skip_reason = "innodb_file_per_table=OFF，重建不会释放磁盘"
        if result.skip_reason:
            self.log.info(f"[{table_name}] 不重建：{result.skip_reason}")
            return result

        result.is_optimized = True
        result.reclaimed_bytes = await self._rebuild(target, data_bytes + free_bytes)
        self.log.info(
            f"[{table_name}] 重建完成，回收 "
            f"{result.reclaimed_bytes / _BYTES_PER_GB:.2f}GB"
        )
        return result

    async def _query_stat(
        self, target: BaseColdArchiveTarget
    ) -> tuple[str, int, int, int] | None:
        async with target.sql_helper.async_session() as session:
            row = (
                await session.execute(_STAT_SQL, {"table_name": target.table_name})
            ).mappings().first()
        if row is None:
            return None
        return (
            str(row["db_name"]),
            int(row["data_bytes"] or 0),
            int(row["free_bytes"] or 0),
            int(row["table_rows"] or 0),
        )

    async def _is_file_per_table(self, target: BaseColdArchiveTarget) -> bool:
        async with target.sql_helper.async_session() as session:
            rows = (await session.execute(_FILE_PER_TABLE_SQL)).all()
        if not rows:
            return False
        return str(rows[0][1]).upper() == "ON"

    async def _analyze(self, target: BaseColdArchiveTarget) -> None:
        """刷新统计信息；失败只记录警告，后续用（可能滞后的）旧统计做判断。"""
        if not _SAFE_TABLE_NAME.match(target.table_name):
            return
        sql = f"ANALYZE TABLE `{target.table_name}`"
        try:
            async with target.sql_helper.async_session() as session:
                await session.execute(text(sql))
                await session.commit()
        except Exception as e:
            self.log.warning(f"[{target.table_name}] {sql} 失败：{e}")

    async def _rebuild(
        self, target: BaseColdArchiveTarget, before_total_bytes: int
    ) -> int:
        """整表重建（`ALTER TABLE ... FORCE`），返回估算的回收字节数。

        用 FORCE 而不是显式 `ALGORITHM=INPLACE, LOCK=NONE`：带 FULLTEXT 索引的表
        不允许 LOCK=NONE，交给服务端自己选算法更稳；8.0+ 的 InnoDB 重建本身就是
        online DDL，重建期间读写不阻塞，只在首尾有短暂的元数据锁。
        """
        if not _SAFE_TABLE_NAME.match(target.table_name):
            raise ValueError(f"表名不安全，拒绝重建：{target.table_name!r}")
        sql = f"ALTER TABLE `{target.table_name}` FORCE"
        started_at = time.perf_counter()
        async with target.sql_helper.async_session() as session:
            await session.execute(
                text(f"SET SESSION lock_wait_timeout = {_LOCK_WAIT_TIMEOUT_SECONDS}")
            )
            await session.execute(text(sql))
            await session.commit()
        elapsed = time.perf_counter() - started_at
        self.log.info(f"[{target.table_name}] {sql} 耗时 {format_duration(elapsed)}")

        stat = await self._query_stat(target)
        if stat is None:
            return 0
        _, data_bytes, free_bytes, _ = stat
        return max(0, before_total_bytes - (data_bytes + free_bytes))

    # endregion


async def is_archive_finished_today() -> tuple[bool, str]:
    """最近一次归档成功是否晚于上一次表空间维护（决定本轮要不要检查重建）。

    历史实现要求「当天归档成功才重建」，导致 2026-12-06 删出的空洞要等到
    2027-01-01 才能回收。现在改为事件推进：

    - ``DYN_DETAIL_DATABASE_CLEANER_last_attempt_time.txt``：本轮尝试开始时间；
    - ``DYN_DETAIL_DATABASE_CLEANER_last_exec_time.txt``：仅成功结束才推进；
    - ``TABLESPACE_MAINTENANCE_last_exec_time.txt``：上一次维护成功结束时间。

    判据：
    1. 最近一次归档尝试已成功结束（``attempt`` 存在且 ``last_exec >= attempt``，
       仍在跑 / 最近一次失败时跳过，避免与归档抢临时磁盘）；
    2. ``last_exec`` 晚于上一次表空间维护（或从未维护过）。

    返回 ``(是否可以维护, 说明文字)``。
    """
    exec_key = f"{_ARCHIVE_JOB_NAME}_last_exec_time.txt"
    attempt_key = f"{_ARCHIVE_JOB_NAME}_last_attempt_time.txt"
    maintenance_key = f"{_MAINTENANCE_JOB_NAME}_last_exec_time.txt"
    try:
        exec_raw = await comm_storage_redis_obj.get_val(exec_key)
        attempt_raw = await comm_storage_redis_obj.get_val(attempt_key)
        maintenance_raw = await comm_storage_redis_obj.get_val(maintenance_key)
    except Exception as e:  # noqa: BLE001 读不到状态时不冒险重建
        return False, f"读取归档任务状态失败：{e.__class__.__name__}: {e}"
    if not attempt_raw:
        return False, "没有任何归档尝试记录"
    try:
        attempt_at = datetime.datetime.fromtimestamp(float(attempt_raw))
    except (TypeError, ValueError):
        return False, f"归档尝试时间格式异常：{attempt_raw!r}"
    if not exec_raw:
        return False, f"{attempt_at:%Y-%m-%d %H:%M} 开始的归档从未成功结束"
    try:
        last_exec_at = datetime.datetime.fromtimestamp(float(exec_raw))
    except (TypeError, ValueError):
        return False, f"归档成功时间格式异常：{exec_raw!r}"
    if last_exec_at < attempt_at:
        return False, (
            f"{attempt_at:%Y-%m-%d %H:%M} 开始的归档未成功结束"
            f"（最近成功结束 {last_exec_at:%Y-%m-%d %H:%M}）"
        )
    maintenance_at: datetime.datetime | None = None
    if maintenance_raw:
        try:
            maintenance_at = datetime.datetime.fromtimestamp(float(maintenance_raw))
        except (TypeError, ValueError):
            return False, f"表空间维护时间格式异常：{maintenance_raw!r}"
    if maintenance_at is not None and last_exec_at <= maintenance_at:
        return False, (
            f"最近一次归档成功（{last_exec_at:%Y-%m-%d %H:%M}）"
            f"不晚于上次表空间维护（{maintenance_at:%Y-%m-%d %H:%M}）"
        )
    last_maint_text = (
        f"{maintenance_at:%Y-%m-%d %H:%M}"
        if maintenance_at is not None
        else "从未维护"
    )
    return True, (
        f"最近一次归档已于 {last_exec_at:%Y-%m-%d %H:%M} 成功结束，"
        f"晚于上次维护（{last_maint_text}）"
    )


def _format_daily_stat_line(
    item: TableTablespaceResult,
    deleted_today: int,
) -> str:
    """每日统计单表一行（WARNING，LOG_LEVEL=WARNING 下可追溯）。"""
    return (
        f"event=tablespace_daily_stats table={item.table} db={item.db_alias} "
        f"data_length_bytes={item.data_bytes} data_free_bytes={item.free_bytes} "
        f"free_pct={item.free_pct:.1f} rows={item.row_count} "
        f"deleted_today={deleted_today} rebuilt={item.is_optimized} "
        f"reclaimed_bytes={item.reclaimed_bytes} "
        f"skip_reason={item.skip_reason or '-'} error={item.error or '-'}"
    )


async def _emit_daily_stats_and_alerts(
    maintenance: TablespaceMaintenance,
    result: TablespaceMaintenanceResult,
) -> None:
    """输出每日统计并推送告警（超阈值 / 失败）。"""
    day_start = datetime.datetime.now().replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    table_names = [t.table_name for t in maintenance.targets]
    deletions = await ArchiveRunRecorder().deleted_rows_since(
        day_start, table_names
    )
    deleted_map = {item.table_name: item.deleted_rows for item in deletions}
    alerts: list[str] = []
    has_error = False
    for item in result.tables:
        deleted_today = deleted_map.get(item.table, 0)
        line = _format_daily_stat_line(item, deleted_today)
        result.daily_stat_lines.append(line)
        myfastapi_logger.warning(line)
        over_threshold = (
            item.free_bytes >= maintenance.min_free_bytes
            and item.free_pct >= maintenance.min_free_pct
        )
        if item.error:
            has_error = True
            alerts.append(
                f"{item.table}: 重建失败（空洞 {item.free_pct:.1f}% / "
                f"{item.free_bytes / _BYTES_PER_GB:.2f}GB）：{item.error}"
            )
        elif over_threshold and not item.is_optimized:
            alerts.append(
                f"{item.table}: 空洞 {item.free_pct:.1f}% / "
                f"{item.free_bytes / _BYTES_PER_GB:.2f}GB 超阈值，"
                f"未重建（{item.skip_reason or '-'}）"
            )
        elif over_threshold and item.is_optimized:
            alerts.append(
                f"{item.table}: 空洞超阈值已重建，回收 "
                f"{item.reclaimed_bytes / _BYTES_PER_GB:.2f}GB"
            )
    if not alerts:
        return
    content = "每日统计：\n" + "\n".join(result.daily_stat_lines)
    content += "\n\n告警明细：\n" + "\n".join(alerts[:20])
    try:
        if has_error:
            await a_push_error(subject="表空间维护失败", content=content)
        else:
            await a_pushme(
                "表空间维护告警",
                content,
                subject=PushSubject.WARNING,
            )
    except Exception as e:  # noqa: BLE001 推送失败不影响维护结果
        myfastapi_logger.error(
            f"event=tablespace_maintenance stage=push_failed error={e!r}"
        )


async def run_monthly_maintenance() -> TablespaceMaintenanceResult:
    """定时任务入口：检查「最近归档成功晚于上次维护」后按阈值回收空洞。

    每日调度（cron 可配置），不再要求同一天归档成功；归档仍在跑 / 失败时跳过。
    维护完成后输出每日统计（data_length/data_free/行数/本日删除/重建结果），
    超阈值或失败时推送告警。手工维护请直接调
    ``TablespaceMaintenance(conf).run_all()``，不受此保护限制。
    """
    is_ready, reason = await is_archive_finished_today()
    if not is_ready:
        myfastapi_logger.warning(
            f"event=tablespace_maintenance_skipped reason=archive_not_newer "
            f"detail={reason}"
        )
        # 即使不重建，每日仍输出一张只读统计（不 ANALYZE、不改表），保证可追溯
        readonly = TablespaceMaintenance(
            TablespaceMaintenanceConf(is_dry_run=True)
        )
        readonly_result = await readonly.run_all()
        readonly_result.skip_reason = (
            f"最近归档未产生新的冷数据删除，跳过表空间重建：{reason}"
        )
        try:
            await _emit_daily_stats_and_alerts(readonly, readonly_result)
        except Exception as e:  # noqa: BLE001 统计/告警失败不阻塞调度
            myfastapi_logger.error(
                f"event=tablespace_daily_stats stage=failed error={e!r}"
            )
        return readonly_result
    myfastapi_logger.warning(
        f"event=tablespace_maintenance_start 归档前置检查通过：{reason}"
    )
    maintenance = TablespaceMaintenance()
    result = await maintenance.run_all()
    try:
        await _emit_daily_stats_and_alerts(maintenance, result)
    except Exception as e:  # noqa: BLE001 统计/告警失败不改变维护结果
        myfastapi_logger.error(
            f"event=tablespace_daily_stats stage=failed error={e!r}"
        )
    return result


#: 语义化别名（每日调度入口）
run_daily_maintenance = run_monthly_maintenance
