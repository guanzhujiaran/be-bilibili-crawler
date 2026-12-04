"""冷数据归档服务：按月把冷数据导出成 csv.gz，校验通过后可选删库。

整体流程（单表、单月）：

1. 按「归档分片字段」分批取该月所有行（主键 keyset 翻页，不整表进内存）；
2. 边读边写 `{root}/{表名}/{年}/{YYYY_MM}_{表名}.csv.gz.new.tmp`；
3. 关闭后原子改名为正式文件：避免半截压缩包被误当成有效归档；
4. 回读 gzip 统计行数，必须与写入行数一致，否则视为失败、**不删库**；
5. 校验通过且开启删除时，按主键分批删除这批行。

按月而不是按天：清理是「回收磁盘」的运维动作，没必要每天切一个文件，
月度分片能把小文件数量和上传网盘的对象数降一个量级，也让删除批次的提交
次数更少；代价是当前这个月要等到整月过完且越过保留窗口才会归档。

文件格式与路径由 `csv_gz_io` 统一提供（里层标准 CSV、外层 gzip），
与业务导出（抽奖信息）完全同构。

安全边界：
- 截止点是**月界**（`resolve_month_cutoff_ts`）：保留 N 天先落到「窗口边界日所在月」，
  再取该月 1 日 00:00 作为截止，归档截止点之前的完整月份，即一直归档到上一个月
  的 23:59:59（例：now=2026-12-04、N=180 → 截止 2026-06-01 00:00 → 归档到 2026_05
  为止，含 05-31 23:59:59）；不碰保留窗口内的数据，也不碰还在写入的当月；
- 当月没有数据、或历史上已归档过（文件存在且本次读到 0 行）时跳过，绝不覆盖已有归档；
- 任意一步失败只影响当月，其他月继续；删库只会发生在该月校验通过之后。
"""

import asyncio
import csv
import datetime
import os
import time
import zlib
from collections.abc import Iterator

from CONFIG import settings
from log.base_log import myfastapi_logger
from Models.database_archive.cold_data_archive_models import (
    ArchiveFileResult,
    ColdArchiveConf,
    TableArchiveResult,
)
from Service.DataArchive.csv_gz_io import (
    AsyncCsvGzWriter,
    build_monthly_file_path,
    count_csv_gz_rows,
    get_file_size_async,
    iter_csv_gz_rows,
    iter_month_ranges,
    month_bounds,
    remove_file_async,
    replace_file_async,
    verify_csv_gz_async,
    write_csv_gz,
)
from Service.DataArchive.targets import BaseColdArchiveTarget, build_default_targets

_SECONDS_PER_DAY = 86400
#: 事件循环侧攒多少行交给线程池压缩一次（写文件全程不在 loop 里）
_WRITE_BATCH_ROWS = 1000


def resolve_month_cutoff_ts(keep_days: int, end_ts: int) -> int:
    """把「保留 N 天」换算成**按月对齐**的归档截止时间（某月 1 日 00:00:00）。

    规则：先看 `end_ts - keep_days 天` 落在哪个月，取**该月 1 日 00:00** 作为截止点，
    归档截止点之前的**完整月份**——也就是一直归档到上一个月的最后一秒
    （`last_month_end = cutoff_ts - 1`，含 23:59:59）。

    例：`end_ts` = 2026-12-04、`keep_days` = 180 → 窗口边界日 2026-06-07 落在 6 月
    → 截止 2026-06-01 00:00 → 归档 2025_03 ~ 2026_05（含 05-31 23:59:59），
    2026_06 及之后一个字节都不动。

    为什么不用 `end_ts - keep_days*86400` 这个「窗口内的任意时刻」当截止：那样截止点
    不是月界，同一批月度分片的「冷/热」判定会随执行日漂移，且日志里出现的分界时间
    （如 2026-06-07 16:00）无法直接对应到任何一个归档分片，事后对账容易误判。
    """
    window_boundary_start, _ = month_bounds(end_ts - keep_days * _SECONDS_PER_DAY)
    return window_boundary_start


def resolve_is_delete(conf: ColdArchiveConf | None = None) -> bool:
    """解析「本轮是否真的删库」：显式参数优先，否则取 `COLD_ARCHIVE_DELETE_AFTER`。

    归档器与上层校验（`cleaner._validate_archive_results`）必须用同一个口径，
    否则「只导不删」的正常运行会被当成「该删没删」误报。
    """
    conf = conf or ColdArchiveConf()
    if conf.is_delete_after_archive is not None:
        return conf.is_delete_after_archive
    return bool(settings.COLD_ARCHIVE_DELETE_AFTER)


class ColdDataArchiver:
    """冷数据导出 / 校验 / 清理的统一入口。"""

    def __init__(self, conf: ColdArchiveConf | None = None):
        self.conf = conf or ColdArchiveConf()
        self.log = myfastapi_logger
        self.is_delete = resolve_is_delete(self.conf)
        self.targets = build_default_targets()

    # region 对外入口
    async def archive_all(self) -> list[TableArchiveResult]:
        """归档所有选中表；单表失败不影响其他表。"""
        selected = [t for t in self.targets if t.table_name in self.conf.tables]
        self.log.info(
            f"冷数据归档开始：表={[t.table_name for t in selected]}"
            f" 根目录={self.conf.root_dir} 删除={self.is_delete}"
            f" dry_run={self.conf.is_dry_run}"
        )
        results: list[TableArchiveResult] = []
        for target in selected:
            try:
                results.append(await self.archive_table(target))
            except Exception as e:
                self.log.exception(f"[{target.table_name}] 冷数据归档失败：{e}")
                results.append(
                    TableArchiveResult(
                        table=target.table_name,
                        db_alias=target.db_alias,
                        keep_days=0,
                        cutoff_ts=0,
                        is_skipped=True,
                        skip_reason=f"归档异常：{e}",
                        failures=[f"表级异常：{e.__class__.__name__}: {e}"],
                    )
                )
        total_rows = sum(r.total_rows for r in results)
        total_files = sum(len(r.files) for r in results)
        total_deleted = sum(r.deleted_rows for r in results)
        self.log.info(
            f"冷数据归档结束：文件 {total_files} 个，行 {total_rows}，删除 {total_deleted}"
        )
        return results

    # endregion

    # region 单表归档
    async def archive_table(
        self, target: BaseColdArchiveTarget
    ) -> TableArchiveResult:
        keep_days = (
            self.conf.keep_days_override
            if self.conf.keep_days_override is not None
            else target.get_default_keep_days()
        )
        cutoff_ts = resolve_month_cutoff_ts(keep_days, self.conf.end_ts)
        result = TableArchiveResult(
            table=target.table_name,
            db_alias=target.db_alias,
            keep_days=keep_days,
            cutoff_ts=cutoff_ts,
        )
        earliest_ts = await target.get_earliest_ts()
        if earliest_ts is None:
            result.is_skipped = True
            result.skip_reason = "表内无数据"
            self.log.info(f"[{target.table_name}] 表内无数据，跳过")
            return result
        if earliest_ts >= cutoff_ts:
            result.is_skipped = True
            result.skip_reason = (
                f"最早数据 {datetime.datetime.fromtimestamp(earliest_ts)}"
                f" 落在保留窗口内（{keep_days} 天）"
            )
            self.log.info(f"[{target.table_name}] {result.skip_reason}，跳过")
            return result

        self.log.info(
            f"[{target.table_name}] 开始归档：最早数据="
            f"{datetime.datetime.fromtimestamp(earliest_ts)}"
            f" 冷热分界={datetime.datetime.fromtimestamp(cutoff_ts):%Y-%m-%d %H:%M:%S}"
            f"（月界，最后归档到 "
            f"{datetime.datetime.fromtimestamp(cutoff_ts - 1):%Y-%m-%d %H:%M:%S}）"
            f" 保留 {keep_days} 天"
        )
        processed_months = 0
        for month_start, month_end in iter_month_ranges(earliest_ts, cutoff_ts):
            # 首次上线可能要处理好几年历史，用 max_months_per_run 限制单次运行的月数，
            # 让任务可以在多次调度里分批推进，避免一次跑太久。
            if (
                self.conf.max_months_per_run
                and processed_months >= self.conf.max_months_per_run
            ):
                self.log.info(
                    f"[{target.table_name}] 达到单次运行上限 "
                    f"{self.conf.max_months_per_run} 个月，本轮先停在这里"
                )
                break
            processed_months += 1
            period = datetime.date.fromtimestamp(month_start).strftime("%Y_%m")
            month_started_at = time.perf_counter()
            try:
                file_result = await self._archive_one_month(
                    target, month_start, month_end
                )
            except Exception as e:
                # 单月失败（校验不通过 / 删库出错）只影响当月，剩下的月继续
                self.log.exception(
                    f"[{target.table_name}] {period} 归档失败：{e}"
                )
                file_result = ArchiveFileResult(
                    period=period,
                    row_count=0,
                    error=f"{e.__class__.__name__}: {e}",
                )
            file_result.period = file_result.period or period
            if not file_result.elapsed_ms:
                file_result.elapsed_ms = int(
                    (time.perf_counter() - month_started_at) * 1000
                )
            # 分片级失败必须显式冒到表级汇总：只要有一片失败，本轮结果就不可信，
            # 上层（cleaner）据此 ERROR 告警 + 落执行记录表，不再只看日志。
            if file_result.is_failed:
                result.failures.append(
                    f"{file_result.period}: {file_result.error}"
                    + (f"（{file_result.file_path}）" if file_result.file_path else "")
                )
            result.files.append(file_result)
            result.total_rows += file_result.row_count
            result.total_file_size += file_result.file_size
            if file_result.is_deleted:
                result.deleted_rows += file_result.row_count
            if file_result.row_count == 0 and not file_result.file_path:
                result.skipped_periods += 1
        log = self.log.error if result.is_failed else self.log.warning
        log(
            f"[{target.table_name}] 归档完成：文件 {len(result.files)} 个，"
            f"行 {result.total_rows}，压缩后 {result.total_file_size} 字节，"
            f"删除 {result.deleted_rows} 行，跳过 {result.skipped_periods} 个月，"
            f"失败 {len(result.failures)} 项"
        )
        return result

    async def _archive_one_month(
        self, target: BaseColdArchiveTarget, month_start: int, month_end: int
    ) -> ArchiveFileResult:
        month_str = datetime.date.fromtimestamp(month_start).strftime("%Y_%m")
        # 统一转成绝对路径：所有 remove / replace / 校验日志都打绝对路径，
        # 否则「产物消失」时无法判断是落在了容器内还是宿主机挂载点。
        file_path = os.path.abspath(
            build_monthly_file_path(self.conf.root_dir, target.table_name, month_start)
        )
        file_result = ArchiveFileResult(period=month_str)
        is_exists = await asyncio.to_thread(os.path.exists, file_path)

        primary_keys: list[str | int] = []
        pk_index = target.columns.index(target.primary_key_name)
        need_pk = not self.conf.is_dry_run and self.is_delete
        row_count = 0
        # 先写新行到 .new.tmp：只有确认本次真的读到数据，才会去碰正式文件。
        # gzip 压缩/写盘的每一行都是同步 CPU + 文件 IO，因此攒批后整体交给线程池；
        # 事件循环在此期间仍能处理 HTTP / MQ（历史事故：归档读回卡住 loop 238.97s）。
        new_tmp_path = f"{file_path}.new.tmp"
        writer = (
            AsyncCsvGzWriter(new_tmp_path, target.columns)
            if not self.conf.is_dry_run
            else None
        )
        batch: list[tuple[object, ...]] = []
        try:
            async for row in target.iter_row_values(month_start, month_end):
                row_count += 1
                if need_pk:
                    primary_keys.append(row[pk_index])  # type: ignore[arg-type]
                if writer is not None:
                    batch.append(row)
                    if len(batch) >= _WRITE_BATCH_ROWS:
                        await writer.write_rows(batch)
                        batch = []
            if batch and writer is not None:
                await writer.write_rows(batch)
        finally:
            if writer is not None:
                await writer.close()

        if row_count == 0:
            if await asyncio.to_thread(os.path.exists, new_tmp_path):
                self.log.info(
                    f"[{target.table_name}] {month_str} 无本次数据，"
                    f"清理临时文件 {new_tmp_path}"
                )
                await remove_file_async(new_tmp_path)
            if is_exists:
                # 历史上已归档过（数据可能上次已删），保留原文件不覆盖
                self.log.debug(
                    f"[{target.table_name}] {month_str} 无数据，已有归档保留："
                    f"{file_path}"
                )
            return file_result

        if self.conf.is_dry_run:
            file_result.row_count = row_count
            self.log.info(
                f"[{target.table_name}] {month_str} dry_run：待归档 {row_count} 行"
            )
            return file_result

        expected_rows = row_count
        if is_exists:
            # 断点续跑：上次可能「写完归档但删库中断了」，此时库里还剩一部分行。
            # 直接把本次结果覆盖上去会丢掉已删行的归档，所以要把旧归档追加进来。
            # 整个「读旧包 + 按主键去重 + 重压缩」是纯同步 IO，整体放线程池，
            # 方法体一行不改，按主键去重 / 坏包降级重建的语义完全保持。
            expected_rows = await asyncio.to_thread(
                self._merge_into_existing_archive,
                target,
                file_path,
                new_tmp_path,
                pk_index,
            )
        else:
            self.log.info(
                f"[{target.table_name}] {month_str} 原子改名 "
                f"{new_tmp_path} -> {file_path}"
            )
            await replace_file_async(new_tmp_path, file_path)

        file_result.file_path = file_path
        file_result.row_count = row_count
        file_result.file_row_count = expected_rows
        # 改名之后必须立刻确认产物真的在磁盘上：曾经出现过「日志说归档完成、
        # 目录里 0 个文件」的情况，只有显式 os.path.exists 才能把这类问题暴露出来。
        if not await asyncio.to_thread(os.path.exists, file_path):
            file_result.error = f"归档文件缺失：{file_path}（改名后不存在），不删库"
            self.log.error(f"[{target.table_name}] {month_str} {file_result.error}")
            return file_result
        file_result.file_size = await get_file_size_async(file_path)
        # 回读校验要解压整个 gzip 包，必须在线程池做；失败只标记错误、不删库
        is_ok, reason = await verify_csv_gz_async(file_path, expected_rows)
        file_result.is_verified = is_ok
        if not is_ok:
            file_result.error = f"回读校验失败：{reason}（{file_path}），已保留文件但不删库"
            self.log.error(f"[{target.table_name}] {month_str} {file_result.error}")
            return file_result
        self.log.info(
            f"[{target.table_name}] {month_str} 归档 {expected_rows} 行 -> "
            f"{file_path}（{file_result.file_size} 字节）"
        )
        if self.is_delete:
            deleted = await target.delete_by_primary_keys(primary_keys)
            file_result.is_deleted = True
            if deleted is not None and deleted != row_count:
                # 删库数量与导出数量不符：该月的「行数归零」承诺不成立，
                # 不能静默当成功（否则月度校验会以为这里已经清干净）。
                file_result.error = (
                    f"删库行数不符：导出 {row_count} 行，实际删除 {deleted} 行"
                    f"（{file_path}）"
                )
                self.log.error(f"[{target.table_name}] {month_str} {file_result.error}")
                return file_result
            self.log.info(
                f"[{target.table_name}] {month_str} 已删除 {row_count} 行冷数据"
            )
        return file_result

    # endregion

    # region 工具
    def _merge_into_existing_archive(
        self,
        target: BaseColdArchiveTarget,
        file_path: str,
        new_tmp_path: str,
        pk_index: int,
    ) -> int:
        """把本次新增行续写到已有归档包末尾（按主键去重），返回合并后的总行数。

        为什么需要去重：若配置成「只归档不删库」，每次跑都会把同一分片的数据再导出
        一遍，直接追加会让归档包重复膨胀；这里按主键跳过已存在行。

        旧归档不可读时退化为「只用本次数据重建」，并把旧文件备份成 `.broken`。
        """
        existing_primary_keys: set[str] = set()
        try:
            for row in iter_csv_gz_rows(file_path):
                existing_primary_keys.add(row[pk_index])
        except (
            OSError,
            EOFError,
            zlib.error,
            UnicodeDecodeError,
            csv.Error,
            IndexError,
        ) as e:
            broken_path = f"{file_path}.broken"
            self.log.error(
                f"已有归档不可读，改用本次数据重建：{file_path}，{e}；"
                f"旧文件备份为 {broken_path}"
            )
            self.log.warning(f"归档文件替换（备份坏包）：{file_path} -> {broken_path}")
            os.replace(file_path, broken_path)
            self.log.warning(f"归档文件替换（新包转正）：{new_tmp_path} -> {file_path}")
            os.replace(new_tmp_path, file_path)
            return count_csv_gz_rows(file_path)

        existing_rows = len(existing_primary_keys)
        appended = 0

        def _merged_rows() -> Iterator[list[str]]:
            nonlocal appended
            for row in iter_csv_gz_rows(file_path):
                yield row
            for row in iter_csv_gz_rows(new_tmp_path):
                if row[pk_index] in existing_primary_keys:
                    continue
                appended += 1
                yield row

        merge_tmp_path = f"{file_path}.merge.tmp"
        write_csv_gz(merge_tmp_path, target.columns, _merged_rows())
        self.log.info(f"归档文件删除（合并后临时新包）：{new_tmp_path}")
        os.remove(new_tmp_path)
        self.log.info(f"归档文件替换（合并包转正）：{merge_tmp_path} -> {file_path}")
        os.replace(merge_tmp_path, file_path)
        if appended == 0:
            self.log.info(f"{file_path} 已包含本次全部数据（主键重复），未追加新行")
        return existing_rows + appended

    # endregion
