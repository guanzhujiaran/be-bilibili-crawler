"""冷数据归档 csv.gz「超大字段」回读校验回归测试。

线上事故（2026-12-05，run_id=20261205213958-f23fcba6）：dyndetail 归档第一个分片
（2025_03）写出 336,770 行 / 281MB 产物正常，但回读校验抛
``field larger than field limit (131072)``——csv 模块默认单字段上限只有 128KB，
而 ``dynData`` / ``rawJsonStr`` / ``spaceRespJson`` 单条就能到几百 KB。校验失败即
不删库，于是「归档成功」的日志后面库里一行没少，清理实际没有发生。

这里锁住三件事：
1. 单字段远大于 128KB 的 csv.gz 能通过 ``verify_csv_gz``，且字段内容不被截断；
2. 上限被外部代码改回 131072 时，读取入口会重新抬回大值（同一入口兜底）；
3. ``_merge_into_existing_archive`` 在大字段下仍能按主键合并去重、字段原样保留。
"""

import asyncio
import csv
import datetime
import gzip
import json

import pytest

from Models.database_archive.cold_data_archive_models import ColdArchiveConf
from Service.DataArchive import csv_gz_io
from Service.DataArchive.cold_data_archiver import ColdDataArchiver
from Service.DataArchive.csv_gz_io import (
    build_monthly_file_path,
    count_csv_gz_rows,
    iter_csv_gz_rows,
    verify_csv_gz,
    write_csv_gz,
)

#: csv 模块默认单字段上限（128KB），线上就是撞在它上面
_CSV_DEFAULT_FIELD_LIMIT = 131072
#: 造一个约 512KB 的字段，量级对齐线上 dynData（默认上限的 4 倍）
_BIG_FIELD_BYTES = 512 * 1024

_JAN_10 = int(datetime.datetime(2025, 1, 10).timestamp())
_APR_15 = int(datetime.datetime(2025, 4, 15).timestamp())


def _big_payload(tag: str) -> str:
    """造一个既超过 128KB、又带引号/逗号（需要 CSV 转义）的大字段。"""
    return json.dumps(
        {"tag": tag, "note": "含逗号, 和引号\" 的原始 JSON", "raw": "x" * _BIG_FIELD_BYTES},
        ensure_ascii=False,
    )


def test_verify_csv_gz_accepts_field_larger_than_csv_default_limit(tmp_path):
    """单字段 > 128KB 的归档包必须能通过回读校验（原线上失败点）。"""
    file_path = str(tmp_path / "big_field.csv.gz")
    payload = _big_payload("dynData")
    assert len(payload) > _CSV_DEFAULT_FIELD_LIMIT

    written = write_csv_gz(
        file_path, ["rid", "dynData"], [(1, payload), (2, "small")]
    )
    assert written == 2

    is_ok, reason = verify_csv_gz(file_path, written)
    assert is_ok is True, reason

    rows = list(iter_csv_gz_rows(file_path))
    assert [row[0] for row in rows] == ["1", "2"]
    assert rows[0][1] == payload, "大字段被截断 / 改写"
    assert count_csv_gz_rows(file_path) == 2


def test_field_size_limit_restored_when_lowered_by_other_code(tmp_path):
    """复现线上报错：上限被改回 131072 后，统一读取入口要自己抬回来。"""
    file_path = str(tmp_path / "big_field.csv.gz")
    write_csv_gz(file_path, ["rid", "rawJsonStr"], [(1, _big_payload("rawJsonStr"))])

    csv.field_size_limit(_CSV_DEFAULT_FIELD_LIMIT)
    try:
        # 裸 csv.reader + 默认上限 = 线上那条 "field larger than field limit"
        with gzip.open(file_path, "rt", encoding="utf-8", newline="") as file:
            with pytest.raises(csv.Error, match="field larger than field limit"):
                list(csv.reader(file))

        is_ok, reason = verify_csv_gz(file_path, 1)
    finally:
        csv_gz_io._ensure_csv_field_size_limit()

    assert is_ok is True, reason
    assert csv.field_size_limit() >= csv_gz_io._CSV_FIELD_SIZE_LIMIT


class BigFieldTarget:
    """假表适配器：只有 id / dynData 两列，dynData 是几百 KB 的大字段。"""

    table_name = "fake_big_field_table"
    db_alias = "fake_db"
    columns = ["id", "dynData"]
    primary_key_name = "id"

    def __init__(self, rows: list[tuple[object, ...]]):
        self.rows = rows
        self.deleted_batches: list[list[object]] = []

    def get_default_keep_days(self) -> int:
        return 0

    async def get_earliest_ts(self) -> int:
        return _JAN_10

    async def iter_row_values(self, start_ts: int, end_ts: int):
        for row in self.rows:
            yield row
            await asyncio.sleep(0)

    async def delete_by_primary_keys(self, keys) -> int:
        self.deleted_batches.append(list(keys))
        return len(self.deleted_batches[-1])


def _build_archiver(root_dir: str, target: BigFieldTarget) -> ColdDataArchiver:
    conf = ColdArchiveConf(
        root_dir=root_dir,
        end_ts=_APR_15,
        tables=[target.table_name],
        keep_days_override=0,
        is_delete_after_archive=True,
        max_months_per_run=1,
    )
    archiver = ColdDataArchiver(conf)
    archiver.targets = [target]  # type: ignore[assignment]
    return archiver


@pytest.mark.asyncio
async def test_merge_into_existing_archive_keeps_large_field_and_dedup(tmp_path):
    """断点续跑合并大字段归档：按主键去重、字段不截断、校验通过后才删库。"""
    root = str(tmp_path)
    archive_path = build_monthly_file_path(root, BigFieldTarget.table_name, _JAN_10)
    first_payload, second_payload, third_payload = (
        _big_payload("first"),
        _big_payload("second"),
        _big_payload("third"),
    )

    first = BigFieldTarget([(1, first_payload), (2, second_payload)])
    result = await _build_archiver(root, first).archive_all()
    assert result[0].files[0].is_verified is True
    assert result[0].files[0].file_row_count == 2
    assert first.deleted_batches == [[1, 2]]

    # 模拟「上次归档写完但删库中断」：库里还有 id=2，另外多了 id=3
    second = BigFieldTarget([(2, second_payload), (3, third_payload)])
    result2 = await _build_archiver(root, second).archive_all()
    file_result = result2[0].files[0]

    assert file_result.is_verified is True, file_result.error
    assert file_result.row_count == 2
    assert file_result.file_row_count == 3, "合并后应保留旧归档里的 id=1"
    assert second.deleted_batches == [[2, 3]]

    rows = list(iter_csv_gz_rows(archive_path))
    assert [row[0] for row in rows] == ["1", "2", "3"], "大字段下按主键去重失效"
    assert [row[1] for row in rows] == [first_payload, second_payload, third_payload]
    assert count_csv_gz_rows(archive_path) == 3
