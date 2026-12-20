"""磁盘空间自愈（P1/P2）回归测试。

覆盖：
- watermark 扫描起点：watermark 之后才开始扫描；watermark 之前存在回灌时补清；
- 归档文件超期清理：先校验可读再删除、删除后落 status=pruned、坏包不删并告警；
- 表空间维护判据：最近归档成功晚于上次维护即可（不再要求同一天）；
- 写入侧过期动态守卫：按 dynamic_id 时间跳过，且不创建 DB 会话；
- 小断点重定位的窗口下限钳制由 test_dyn_detail_empty_db.py 覆盖。
"""

import datetime
import os
import time
from unittest import mock

import pytest

from CONFIG import settings
from Models.database_archive.cold_data_archive_models import (
    ColdArchiveConf,
    TableWatermark,
)
from Service.DataArchive import cold_data_archiver, tablespace_maintenance
from Service.DataArchive.cold_data_archiver import ColdDataArchiver
from Service.DataArchive.csv_gz_io import build_monthly_file_path, write_csv_gz_atomic


_TS_MAR = int(datetime.datetime(2025, 3, 10).timestamp())
_TS_APR = int(datetime.datetime(2025, 4, 10).timestamp())
_TS_JAN = int(datetime.datetime(2025, 1, 10).timestamp())
_END_MAY = int(datetime.datetime(2025, 5, 15).timestamp())


class _RangeTarget:
    table_name = "wt_fake_table"
    db_alias = "wt_db"
    columns = ["id", "ts", "payload"]
    primary_key_name = "id"

    def __init__(self, rows: list[tuple[int, int, str]]):
        self.rows = {row[0]: row for row in rows}
        self.ranges: list[tuple[int, int]] = []
        self.deleted_batches: list[list[int]] = []

    def get_default_keep_days(self) -> int:
        return 0

    async def get_earliest_ts(self) -> int | None:
        return min((row[1] for row in self.rows.values()), default=None)

    async def iter_row_values(self, start_ts: int, end_ts: int):
        self.ranges.append((start_ts, end_ts))
        for row in list(self.rows.values()):
            if start_ts <= row[1] <= end_ts:
                yield row

    async def delete_by_primary_keys(self, keys) -> int:
        self.deleted_batches.append(list(keys))
        for key in keys:
            self.rows.pop(key, None)
        return len(keys)


def _build_archiver(
    root_dir: str,
    target: _RangeTarget,
    *,
    watermarks: list[TableWatermark] | None = None,
) -> ColdDataArchiver:
    conf = ColdArchiveConf(
        root_dir=root_dir,
        end_ts=_END_MAY,
        tables=[target.table_name],
        keep_days_override=0,
        watermarks=watermarks or [],
    )
    archiver = ColdDataArchiver(conf)
    archiver.targets = [target]  # type: ignore[assignment]
    return archiver


@pytest.mark.asyncio
async def test_watermark_skips_months_before_it(tmp_path):
    target = _RangeTarget([(1, _TS_MAR, "mar"), (2, _TS_APR, "apr")])
    result = await _build_archiver(
        str(tmp_path),
        target,
        watermarks=[TableWatermark(table=target.table_name, period="2025_02")],
    ).archive_all()

    assert target.ranges, "应实际扫描 watermark 之后的月份"
    first_month = datetime.datetime.fromtimestamp(target.ranges[0][0])
    assert (first_month.year, first_month.month) == (2025, 3)
    assert result[0].deleted_rows == 2
    assert result[0].files[0].is_verified is True


@pytest.mark.asyncio
async def test_backfill_before_watermark_is_cleaned_from_earliest(tmp_path):
    target = _RangeTarget([(1, _TS_JAN, "jan"), (2, _TS_APR, "apr")])
    result = await _build_archiver(
        str(tmp_path),
        target,
        watermarks=[TableWatermark(table=target.table_name, period="2025_03")],
    ).archive_all()

    first_month = datetime.datetime.fromtimestamp(target.ranges[0][0])
    assert (first_month.year, first_month.month) == (2025, 1)
    assert result[0].deleted_rows == 2
    assert not target.rows


class _FakeRecorder:
    captured: list[list[object]] = []

    def __init__(self, sql_helper=None):
        pass

    async def record(self, rows, *, run_id, started_at, finished_at):
        _FakeRecorder.captured = list(rows)
        return len(rows)


@pytest.mark.asyncio
async def test_prune_deletes_verified_old_file_and_records(tmp_path, monkeypatch):
    root = str(tmp_path)
    old_path = build_monthly_file_path(root, "bilidyndetail", _TS_JAN)
    fresh_path = build_monthly_file_path(root, "bilidyndetail", _TS_APR)
    write_csv_gz_atomic(
        old_path, ["id", "v"], [(1, "a"), (2, "b")]
    )
    write_csv_gz_atomic(fresh_path, ["id", "v"], [(3, "c")])
    now = time.time()
    os.utime(old_path, (now - 40 * 86400, now - 40 * 86400))
    os.utime(fresh_path, (now, now))
    monkeypatch.setattr(cold_data_archiver, "ArchiveRunRecorder", _FakeRecorder)
    _FakeRecorder.captured = []

    summary = await cold_data_archiver.prune_expired_archive_files(
        root_dir=root, keep_days=30, now_ts=now
    )

    assert not os.path.exists(old_path)
    assert os.path.exists(fresh_path)
    assert len(summary.pruned_files) == 1
    assert summary.pruned_files[0].row_count == 2
    assert summary.recorded_rows == 1
    assert len(_FakeRecorder.captured) == 1
    record = _FakeRecorder.captured[0]
    assert record.table_name == "bilidyndetail"
    assert record.status == "pruned"
    assert record.row_count == 2


@pytest.mark.asyncio
async def test_prune_keeps_corrupt_file_and_alerts(tmp_path, monkeypatch):
    root = str(tmp_path)
    bad_path = build_monthly_file_path(root, "bilidyndetail", _TS_JAN)
    os.makedirs(os.path.dirname(bad_path), exist_ok=True)
    with open(bad_path, "wb") as f:
        f.write(b"not a gzip package")
    now = time.time()
    os.utime(bad_path, (now - 40 * 86400, now - 40 * 86400))
    push = mock.AsyncMock()
    monkeypatch.setattr("Utils.推送.PushMe.a_push_error", push)
    monkeypatch.setattr(cold_data_archiver, "ArchiveRunRecorder", _FakeRecorder)
    _FakeRecorder.captured = []

    summary = await cold_data_archiver.prune_expired_archive_files(
        root_dir=root, keep_days=30, now_ts=now
    )

    assert os.path.exists(bad_path)
    assert summary.pruned_files == []
    assert len(summary.failed_files) == 1
    assert "删除前校验失败" in summary.failed_files[0].error
    push.assert_awaited_once()


@pytest.mark.asyncio
async def test_archive_finished_predicate_compares_success_and_maintenance(monkeypatch):
    async def _check(attempt: float, exec_at: float, maint: float | None):
        values = {
            "DYN_DETAIL_DATABASE_CLEANER_last_attempt_time.txt": str(attempt),
            "DYN_DETAIL_DATABASE_CLEANER_last_exec_time.txt": str(exec_at),
        }
        if maint is not None:
            values["TABLESPACE_MAINTENANCE_last_exec_time.txt"] = str(maint)
        monkeypatch.setattr(
            tablespace_maintenance.comm_storage_redis_obj,
            "get_val",
            mock.AsyncMock(side_effect=lambda key: values.get(key)),
        )
        return await tablespace_maintenance.is_archive_finished_today()

    ready, _ = await _check(1000, 1100, 1050)
    assert ready is True
    # 归档成功早于上次维护：不重复重建
    ready, _ = await _check(1000, 1100, 1200)
    assert ready is False
    # 最近一次归档尝试尚未成功结束（attempt > last_exec）
    ready, _ = await _check(1300, 1100, 1050)
    assert ready is False
    # 从未维护过：归档成功即可维护
    ready, _ = await _check(1000, 1100, None)
    assert ready is True


@pytest.mark.asyncio
async def test_upsert_dyndetail_write_guard_skips_expired_without_db(monkeypatch):
    from Service.GrpcModule.GrpcSrc.SQLObject import DynDetailSqlHelperMysqlVer as mod
    from Utils.通用.dynamic_id_caculate import ts_2_fake_dynamic_id

    monkeypatch.setattr(settings, "COLD_ARCHIVE_WRITE_GUARD_ENABLED", True)
    monkeypatch.setattr(settings, "COLD_ARCHIVE_WRITE_GUARD_KEEP_DAYS", 0)
    monkeypatch.setattr(settings, "COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL", 180)
    mod._dyn_detail_write_guard_agg.reset()

    helper = object.__new__(mod.SQLHelper)
    helper.log = mock.Mock()
    async_session = mock.Mock(side_effect=AssertionError("不应创建 DB 会话"))
    helper.async_session = async_session

    expired_id = ts_2_fake_dynamic_id(int(time.time()) - 400 * 86400)
    await mod.SQLHelper.upsert_DynDetail(
        helper,
        doc_id="1",
        dynamic_id=expired_id,
        dynData={"modules": []},
        lot_id=None,
        dynamic_created_time=None,
    )

    async_session.assert_not_called()
    helper.log.warning.assert_called_once()
    warning_text = helper.log.warning.call_args.args[0]
    assert "dyn_detail_write_guard_skipped" in warning_text


def test_resolve_dynamic_created_ts_handles_placeholder_ids():
    from Service.GrpcModule.GrpcSrc.SQLObject.DynDetailSqlHelperMysqlVer import (
        _resolve_dynamic_created_ts,
    )

    assert _resolve_dynamic_created_ts("-1", None) is None
    assert _resolve_dynamic_created_ts("0", "2026-12-01 00:00:00") is not None
