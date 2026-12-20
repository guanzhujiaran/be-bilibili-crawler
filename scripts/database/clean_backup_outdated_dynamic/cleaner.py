"""定时任务入口：月度 dyn_backup（抽奖信息导出 + 冷数据归档）。

由 `Service/BackgroundService/CrawlerScheduler.py` 的 DYN_DETAIL_DATABASE_CLEANER
**每月 1 号 05:00** 触发（产物按月分片，按天调度只会反复空跑同一批月份）。
两件事共用同一套产物格式与落盘根目录（`settings.DYN_BACKUP_DIR`）：

产物统一为「里层标准 CSV + 外层 gzip 压缩」（`.csv.gz`，见 `csv_gz_io`）：

1. **抽奖信息导出**（`Service/DataArchive/lot_dyn_info_export.py`）：
   `{root}/lot_dyn_info/{年}/{YYYY_MM}_lot_dyn_info.csv.gz`（按月分片），只读不删库；
2. **冷数据归档**（`Service/DataArchive/cold_data_archiver.py`）：
   - dyndetail 库 · `bilidyndetail`（动态详情，dynData 大字段）
   - biliopusdb 库 · `t_lotdyninfo`（第三方抽奖动态元数据）
   - biliopusdb 库 · `t_lotdyninfo_raw`（rawJsonStr 垂直分表，窗口与主表一致 180 天）
   - biliopusdb 库 · `t_lotuserspaceresp`（用户空间分页响应，spaceRespJson 大字段）
   产物按月分片：`{root}/{表名}/{年}/{YYYY_MM}_{表名}.csv.gz`，
   校验通过后按保留窗口删库，回收服务器磁盘。

顺序不能反：抽奖信息要读 `bilidyndetail.dynData`，所以先导业务数据再归档删库
（即便当天数据落在保留窗口内不会被删，先导出也能避免「删了才发现没导」）。

**可验证性（2026-12-03 事故后补）**：那轮归档在 Redis 里被记为成功，但产物目录
0 个 `.csv.gz`、库内一行未删，只靠日志完全查不出来。所以本轮结束时会：
1. 逐表逐分片回读校验「文件存在 + 包内行数 == 本次导出 + 历史续写」；
2. 任何不符都用 **ERROR** 记录（`LOG_LEVEL=WARNING` 下 WARNING 不进 error 日志）
   并推送告警；
3. 把每条「表 / 月份 / 文件 / 行数 / 删除行数 / 耗时 / 失败原因」写进
   BiliRPADB 的 `coldarchiverunrecord`（见 `Service/DataArchive/archive_run_record.py`），
   容器重启也不会丢。
"""

import asyncio
import datetime
import os
import shutil
import time
import uuid

from CONFIG import settings
from Models.database_archive.archive_run_record_model import ArchiveRunStatus
from Models.database_archive.cold_data_archive_models import (
    ColdArchiveConf,
    TableArchiveResult,
)
from Models.database_archive.daily_backup_models import MonthlyBackupResult
from Models.database_archive.lot_dyn_info_models import (
    LotDynInfoExportConf,
    LotDynInfoExportResult,
)
from Service.DataArchive.archive_run_record import (
    ArchiveRunRecordData,
    ArchiveRunRecorder,
)
from Service.DataArchive.cold_data_archiver import (
    ColdDataArchiver,
    prune_expired_archive_files,
)
from Service.DataArchive.csv_gz_io import count_csv_gz_rows_async
from Service.DataArchive.lot_dyn_info_export import LotDynInfoExportJob
from Utils.推送.PushMe import a_push_error
from log.base_log import myfastapi_logger

#: 抽奖信息导出在执行记录表里的「表名」（它不是一张表，但同样按月分片、需要可追溯）
_LOT_DYN_INFO_JOB_NAME = "lot_dyn_info"
#: 开跑前磁盘预检在执行记录表里的标记（任务没真正开始，也要留痕）
_PREFLIGHT_SUBJECT = "preflight_disk_check"
_BYTES_PER_GB = 1024**3


def _check_disk_free(root_dir: str, is_dry_run: bool) -> str | None:
    """检查归档根目录所在磁盘剩余空间是否够本轮使用。

    返回 `None` 表示可以开跑；否则返回给人看的错误描述（调用方 ERROR + 告警 + 落记录）。
    `root_dir` 可能还不存在（首次运行），沿父目录向上找到第一个已存在的路径再取磁盘用量。
    """
    if is_dry_run:
        return None
    required = int(settings.COLD_ARCHIVE_MIN_FREE_GB * _BYTES_PER_GB)
    probe = root_dir
    while not os.path.exists(probe):
        parent = os.path.dirname(probe)
        if parent == probe:
            return f"归档根目录不可用：{root_dir}（向上找不到可写目录）"
        probe = parent
    if not os.path.isdir(probe):
        probe = os.path.dirname(probe)
    try:
        usage = shutil.disk_usage(probe)
    except OSError as e:
        return f"读取磁盘剩余空间失败：{probe}（{e}）"
    if usage.free < required:
        return (
            f"磁盘剩余空间不足：{probe} 剩 "
            f"{usage.free / _BYTES_PER_GB:.2f}GB < 要求 "
            f"{settings.COLD_ARCHIVE_MIN_FREE_GB:.2f}GB"
            f"（归档根目录 {root_dir}，可用 COLD_ARCHIVE_MIN_FREE_GB 调整）"
        )
    myfastapi_logger.warning(
        f"event=monthly_backup stage=preflight_ok root_dir={root_dir} "
        f"free={usage.free / _BYTES_PER_GB:.2f}GB "
        f"required={settings.COLD_ARCHIVE_MIN_FREE_GB:.2f}GB"
    )
    return None


async def do_clean(conf: ColdArchiveConf | None = None) -> list[TableArchiveResult]:
    """只跑冷数据归档（保留原入口，便于单独调用 / 手测）。

    单独调用（CLI `--jobs archive` / 脚本）时同样补齐 watermark 起点，
    避免绕过每日入口后从历史空月重扫。
    """
    conf = await _with_watermarks(conf or ColdArchiveConf())
    archiver = ColdDataArchiver(conf)
    return await archiver.archive_all()


async def do_export_lot_dyn_info(
    conf: LotDynInfoExportConf | None = None,
) -> LotDynInfoExportResult:
    """只跑抽奖信息导出。"""
    return await LotDynInfoExportJob().export_all(conf)


async def run_lot_dyn_info_export(
    lot_dyn_info_conf: LotDynInfoExportConf | None = None,
) -> MonthlyBackupResult:
    """独立执行「抽奖信息导出」（月度调度，只读不删库、自校验落记录）。"""
    started_at = datetime.datetime.now()
    started_perf = time.monotonic()
    run_id = f"{started_at:%Y%m%d%H%M%S}-{uuid.uuid4().hex[:8]}"
    conf = lot_dyn_info_conf or LotDynInfoExportConf()
    myfastapi_logger.warning(
        f"event=lot_dyn_info_export stage=start run_id={run_id} "
        f"root_dir={os.path.abspath(conf.root_dir)} months={conf.months} "
        f"dry_run={conf.is_dry_run}"
    )

    problems: list[str] = []
    lot_dyn_info_result = LotDynInfoExportResult()
    records: list[ArchiveRunRecordData] = []
    try:
        lot_dyn_info_result = await do_export_lot_dyn_info(conf)
        problems.extend(
            _validate_lot_dyn_info(lot_dyn_info_result, is_dry_run=conf.is_dry_run)
        )
        records = _build_run_records([], lot_dyn_info_result)
    except Exception as e:  # noqa: BLE001 导出失败独立收口，不阻塞归档
        error = f"抽奖信息导出异常：{e.__class__.__name__}: {e}"
        myfastapi_logger.error(
            f"event=lot_dyn_info_export stage=exception run_id={run_id} {error}"
        )
        problems.append(error)
        records = [
            ArchiveRunRecordData(
                _LOT_DYN_INFO_JOB_NAME,
                status=ArchiveRunStatus.FAILED,
                error=error,
            )
        ]

    finished_at = datetime.datetime.now()
    recorded_rows = await ArchiveRunRecorder().record(
        records, run_id=run_id, started_at=started_at, finished_at=finished_at
    )
    if records and recorded_rows == 0:
        problems.append(
            f"执行记录落库失败（应有 {len(records)} 行，"
            "BiliRPADB.coldarchiverunrecord 写入 0 行）"
        )
    result = MonthlyBackupResult(
        run_id=run_id,
        lot_dyn_info=lot_dyn_info_result,
        problems=problems,
        recorded_rows=recorded_rows,
        elapsed_seconds=round(time.monotonic() - started_perf, 2),
    )
    await _report(result)
    return result


async def run_daily_archive(
    archive_conf: ColdArchiveConf | None = None,
) -> MonthlyBackupResult:
    """每日冷数据归档入口：watermark 起点 → 导出校验 → 删库 → 落记录。"""
    started_at = datetime.datetime.now()
    started_perf = time.monotonic()
    run_id = f"{started_at:%Y%m%d%H%M%S}-{uuid.uuid4().hex[:8]}"
    archive_conf = archive_conf or ColdArchiveConf()
    # 归档文件生命周期：每日扫描删除超期 csv.gz（dry_run 时内部跳过）
    try:
        await prune_expired_archive_files(is_dry_run=archive_conf.is_dry_run)
    except Exception as e:  # noqa: BLE001 文件清理失败不阻塞归档
        myfastapi_logger.error(
            f"event=daily_archive stage=prune_failed run_id={run_id} error={e!r}"
        )
    archive_conf = await _with_watermarks(archive_conf)
    root_dir = os.path.abspath(archive_conf.root_dir)
    myfastapi_logger.warning(
        f"event=daily_archive stage=start run_id={run_id} "
        f"root_dir={root_dir} "
        f"tables={archive_conf.tables} delete={not archive_conf.is_dry_run} "
        f"dry_run={archive_conf.is_dry_run}（归档 IO 已全部下沉线程池）"
    )

    # 开跑前先看盘：空间不够就整轮不跑（ERROR + 告警），绝不写出半截大包。
    disk_problem = _check_disk_free(root_dir, archive_conf.is_dry_run)
    if disk_problem:
        myfastapi_logger.error(
            f"event=daily_archive stage=preflight_failed run_id={run_id} "
            f"{disk_problem}"
        )
        try:
            await a_push_error(
                subject="冷数据归档磁盘空间不足",
                content=f"run_id={run_id}\n{disk_problem}",
            )
        except Exception as e:  # noqa: BLE001 推送失败不能掩盖预检结论
            myfastapi_logger.error(
                f"event=daily_archive stage=push_failed run_id={run_id} error={e!r}"
            )
        recorded = await ArchiveRunRecorder().record(
            [
                ArchiveRunRecordData(
                    _PREFLIGHT_SUBJECT,
                    status=ArchiveRunStatus.FAILED,
                    error=disk_problem,
                )
            ],
            run_id=run_id,
            started_at=started_at,
            finished_at=datetime.datetime.now(),
        )
        return MonthlyBackupResult(
            run_id=run_id,
            problems=[disk_problem],
            recorded_rows=recorded,
            elapsed_seconds=round(time.monotonic() - started_perf, 2),
        )

    problems: list[str] = []
    archive_results: list[TableArchiveResult] = []
    records: list[ArchiveRunRecordData] = []
    try:
        archive_results = await do_clean(archive_conf)
        myfastapi_logger.warning(
            f"event=daily_archive stage=cold_archive_done run_id={run_id} "
            f"elapsed={time.monotonic() - started_perf:.2f}s "
            f"rows={sum(r.total_rows for r in archive_results)} "
            f"deleted={sum(r.deleted_rows for r in archive_results)}"
        )
        problems.extend(
            await _validate_archive_results(
                archive_results,
                is_delete=not archive_conf.is_dry_run,
                is_dry_run=archive_conf.is_dry_run,
            )
        )
        records = _build_run_records(archive_results, LotDynInfoExportResult())
    except Exception as e:  # noqa: BLE001 归档异常落记录 + 告警，不向上抛
        error = f"冷数据归档异常：{e.__class__.__name__}: {e}"
        myfastapi_logger.error(
            f"event=daily_archive stage=exception run_id={run_id} {error}"
        )
        problems.append(error)
        records = [
            ArchiveRunRecordData(
                "cold_archive",
                status=ArchiveRunStatus.FAILED,
                error=error,
            )
        ]

    finished_at = datetime.datetime.now()
    recorded_rows = await ArchiveRunRecorder().record(
        records, run_id=run_id, started_at=started_at, finished_at=finished_at
    )
    if records and recorded_rows == 0:
        problems.append(
            f"执行记录落库失败（应有 {len(records)} 行，"
            "BiliRPADB.coldarchiverunrecord 写入 0 行）"
        )

    result = MonthlyBackupResult(
        run_id=run_id,
        archive=archive_results,
        problems=problems,
        recorded_rows=recorded_rows,
        elapsed_seconds=round(time.monotonic() - started_perf, 2),
    )
    await _report(result)
    return result


async def run_daily_archive_job() -> MonthlyBackupResult | None:
    """调度器入口：按 COLD_ARCHIVE_SCHEDULE_ENABLED 启停每日归档。"""
    if not settings.COLD_ARCHIVE_SCHEDULE_ENABLED:
        myfastapi_logger.warning(
            "event=daily_archive stage=skipped reason=COLD_ARCHIVE_SCHEDULE_ENABLED=false"
        )
        return None
    result = await run_daily_archive()
    if not result.is_ok:
        # 校验/删库失败时不能让调度器把 last_exec_time 记为成功：
        # 表空间维护判据依赖「最近一次归档成功时间」。
        raise RuntimeError(
            f"冷数据归档存在 {len(result.problems)} 项失败："
            + "；".join(result.problems[:3])
        )
    return result


async def run_lot_dyn_info_export_job() -> MonthlyBackupResult | None:
    """调度器入口：按 COLD_ARCHIVE_SCHEDULE_ENABLED 启停月度抽奖信息导出。"""
    if not settings.COLD_ARCHIVE_SCHEDULE_ENABLED:
        myfastapi_logger.warning(
            "event=lot_dyn_info_export stage=skipped "
            "reason=COLD_ARCHIVE_SCHEDULE_ENABLED=false"
        )
        return None
    return await run_lot_dyn_info_export()


async def _with_watermarks(archive_conf: ColdArchiveConf) -> ColdArchiveConf:
    """为归档配置补上每表 watermark（最近一次 success 的 period）。"""
    if archive_conf.watermarks:
        return archive_conf
    watermarks = await ArchiveRunRecorder().latest_success_periods(
        archive_conf.tables
    )
    if not watermarks:
        return archive_conf
    myfastapi_logger.warning(
        "event=archive_watermarks "
        + ",".join(f"{w.table}={w.period}" for w in watermarks)
    )
    return archive_conf.model_copy(update={"watermarks": watermarks})


async def run_monthly_backup(
    archive_conf: ColdArchiveConf | None = None,
    lot_dyn_info_conf: LotDynInfoExportConf | None = None,
) -> MonthlyBackupResult:
    """手工串联入口：依次执行抽奖信息导出与冷数据归档，互不阻塞。

    定时调度已拆成两个独立任务（`DYN_DETAIL_DATABASE_CLEANER` 每日归档、
    `LOT_DYN_INFO_EXPORT` 月度导出）；本函数保留给脚本 / 人工调用。
    """
    export_result = await run_lot_dyn_info_export(lot_dyn_info_conf)
    archive_result = await run_daily_archive(archive_conf)
    return MonthlyBackupResult(
        run_id=f"{export_result.run_id}+{archive_result.run_id}",
        lot_dyn_info=export_result.lot_dyn_info,
        archive=archive_result.archive,
        problems=export_result.problems + archive_result.problems,
        recorded_rows=export_result.recorded_rows + archive_result.recorded_rows,
        elapsed_seconds=round(
            export_result.elapsed_seconds + archive_result.elapsed_seconds, 2
        ),
    )


#: 兼容旧调用名（调度器已改用 run_daily_archive / run_lot_dyn_info_export）
run_daily_backup = run_monthly_backup


async def _validate_archive_results(
    results: list[TableArchiveResult],
    *,
    is_delete: bool | None,
    is_dry_run: bool,
) -> list[str]:
    """回读校验本轮产出的**每一个分片**：文件存在 + 包内行数 == 期望行数。

    `expected_rows` 的定义：本次从库里导出的行数（`row_count`）加上历史续写进
    同一个包里的行数（`file_row_count`）；重新解压数一遍是有成本的，但这正是
    「归档产物是否真的落地」的唯一证据，必须每轮都做（每月一次，可接受）。

    删库校验同时覆盖：开启删除时，有数据的月份必须真删（`is_deleted`），且
    导出行数与删除行数在同一张表内一致。
    """
    if is_dry_run:
        return []
    problems: list[str] = []
    for table_result in results:
        if not table_result.files:
            # 表级异常（get_earliest_ts / 连库失败等）只在这种形态下出现
            problems.extend(
                f"[{table_result.table}] {failure}"
                for failure in table_result.failures
            )
            continue
        for file_result in table_result.files:
            label = f"[{table_result.table}] {file_result.period}"
            if file_result.is_failed:
                problems.append(f"{label} 归档失败：{file_result.error}")
                continue
            if not file_result.file_path:
                # 无数据 / 历史已归档 → 本月合法跳过
                continue
            if not await asyncio.to_thread(os.path.exists, file_result.file_path):
                problems.append(f"{label} 归档文件不存在：{file_result.file_path}")
                continue
            actual_rows = await count_csv_gz_rows_async(file_result.file_path)
            expected_rows = file_result.file_row_count or file_result.row_count
            if actual_rows != expected_rows:
                problems.append(
                    f"{label} 归档包行数不符：期望 {expected_rows} 实际 {actual_rows}"
                    f"（{file_result.file_path}）"
                )
            if is_delete and file_result.row_count > 0 and not file_result.is_deleted:
                problems.append(
                    f"{label} 未删库：导出 {file_result.row_count} 行但 is_deleted=False"
                )
    return problems


def _validate_lot_dyn_info(
    result: LotDynInfoExportResult, *, is_dry_run: bool = False
) -> list[str]:
    """抽奖信息导出只读不删库，校验口径简单：有文件的月份必须回读通过。"""
    if is_dry_run:
        return []
    problems: list[str] = []
    for file_result in result.files:
        if file_result.is_skipped:
            continue
        label = f"[{_LOT_DYN_INFO_JOB_NAME}] {file_result.period}"
        if file_result.error:
            problems.append(f"{label} 导出失败：{file_result.error}")
            continue
        if file_result.row_count > 0 and not file_result.is_verified:
            problems.append(
                f"{label} 导出未通过回读校验（{file_result.file_path or '无文件路径'}）"
            )
    return problems


def _build_run_records(
    archive_results: list[TableArchiveResult],
    lot_dyn_info_result: LotDynInfoExportResult,
) -> list[ArchiveRunRecordData]:
    """把结果模型摊平成「一表一月一行」的执行记录（写 BiliRPADB）。"""
    records: list[ArchiveRunRecordData] = []
    for file_result in lot_dyn_info_result.files:
        if file_result.is_failed:
            status = ArchiveRunStatus.FAILED
        elif file_result.is_skipped:
            status = ArchiveRunStatus.SKIPPED
        else:
            status = ArchiveRunStatus.SUCCESS
        records.append(
            ArchiveRunRecordData(
                _LOT_DYN_INFO_JOB_NAME,
                period=file_result.period,
                file_path=file_result.file_path,
                row_count=file_result.row_count,
                expected_rows=file_result.row_count,
                file_size=file_result.file_size,
                elapsed_ms=file_result.elapsed_ms,
                status=status,
                is_verified=file_result.is_verified,
                error=file_result.error or file_result.skip_reason,
            )
        )

    for table_result in archive_results:
        if not table_result.files:
            # 整表跳过（无数据 / 全在保留窗口内）也要留痕，否则「这表到底跑没跑」
            # 事后完全无从判断
            records.append(
                ArchiveRunRecordData(
                    table_result.table,
                    db_alias=table_result.db_alias,
                    status=ArchiveRunStatus.SKIPPED
                    if not table_result.is_failed
                    else ArchiveRunStatus.FAILED,
                    error=table_result.skip_reason
                    or "；".join(table_result.failures),
                )
            )
            continue
        for file_result in table_result.files:
            if file_result.is_failed:
                status = ArchiveRunStatus.FAILED
            elif not file_result.file_path:
                status = ArchiveRunStatus.SKIPPED
            else:
                status = ArchiveRunStatus.SUCCESS
            records.append(
                ArchiveRunRecordData(
                    table_result.table,
                    db_alias=table_result.db_alias,
                    period=file_result.period,
                    file_path=file_result.file_path,
                    row_count=file_result.row_count,
                    expected_rows=file_result.file_row_count
                    or file_result.row_count,
                    deleted_rows=file_result.row_count
                    if file_result.is_deleted
                    else 0,
                    file_size=file_result.file_size,
                    elapsed_ms=file_result.elapsed_ms,
                    status=status,
                    is_verified=file_result.is_verified,
                    is_deleted=file_result.is_deleted,
                    error=file_result.error,
                )
            )
    return records


async def _report(result: MonthlyBackupResult) -> None:
    """成功用 WARNING 汇总，失败用 ERROR 明细 + 推送（WARNING 不进 error 日志）。"""
    tables = len(result.archive)
    files = sum(len(table.files) for table in result.archive) + len(
        result.lot_dyn_info.files
    )
    if not result.problems:
        myfastapi_logger.warning(
            f"event=monthly_backup stage=done run_id={result.run_id} status=ok "
            f"tables={tables} files={files} "
            f"archive_rows={sum(r.total_rows for r in result.archive)} "
            f"deleted_rows={sum(r.deleted_rows for r in result.archive)} "
            f"records={result.recorded_rows} elapsed={result.elapsed_seconds}s"
        )
        return

    for problem in result.problems:
        myfastapi_logger.error(
            f"event=monthly_backup stage=verify_failed run_id={result.run_id} "
            f"problem={problem}"
        )
    myfastapi_logger.error(
        f"event=monthly_backup stage=done run_id={result.run_id} status=failed "
        f"problems={len(result.problems)} tables={tables} files={files} "
        f"records={result.recorded_rows} elapsed={result.elapsed_seconds}s"
    )
    try:
        await a_push_error(
            subject="冷数据归档校验失败",
            content=(
                f"run_id={result.run_id}\n"
                f"失败项 {len(result.problems)} 条：\n"
                + "\n".join(result.problems[:20])
                + ("\n…（其余见 error 日志）" if len(result.problems) > 20 else "")
            ),
        )
    except Exception as e:  # noqa: BLE001 推送失败不能影响任务收尾
        myfastapi_logger.error(
            f"event=monthly_backup stage=push_failed run_id={result.run_id} error={e!r}"
        )
