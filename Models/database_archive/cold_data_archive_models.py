"""冷数据归档（导出 csv.gz + 可选删库）相关的数据模型。

设计要点（消费方：`Service/DataArchive/cold_data_archiver.py`）：

- **统一落盘根目录**：复用 `settings.DYN_BACKUP_DIR`（容器里挂载到宿主机
  `docker_vol/fastapi/dyn_backup`），空值回落到代码根目录下的
  `scripts/database/dyn_backup`。所有表的归档产物都放在这一个目录下，
  方便整体打包上传网盘。
- **统一产物格式**：最里层是标准 CSV 文本，外层 gzip 压缩（`.csv.gz`），
  与历史归档文件完全一致（见 `Service/DataArchive/csv_gz_io.py`）。
- **按「表 + 月份」区分文件**：`{root}/{表名}/{年}/{YYYY_MM}_{表名}.csv.gz`。
  文件名自带表名与月份，脱离目录层级也不会混淆；年目录只用来避免单目录文件过多。
  清理是运维动作，按月分片可以让文件数与网盘对象数比按天少一个量级
  （按天曾因为一个分页 bug 写爆出 14GB 的临时文件）。
- **保留天数按表配置**：三张表虽然是同一批动态的三份存储，但业务查询窗口不同
  （`bilidyndetail` 只服务最近抽奖信息导出，`t_lotdyninfo` 服务第三方抽奖列表的
  历史范围查询，`t_lotuserspaceresp` 只服务本轮断点续爬），因此保留天数不写死，
  由配置项分别给出。
"""

import os
import time
from pydantic import Field

from CONFIG import CONFIG, settings
from Models.base.custom_pydantic import CustomBaseModel

_DEFAULT_ARCHIVE_RELATIVE_DIR = "scripts/database/dyn_backup"


def get_archive_root_dir() -> str:
    """归档根目录：优先配置项，未配置时回落到代码根目录下的默认目录。"""
    return settings.DYN_BACKUP_DIR or os.path.join(
        CONFIG.root_dir, _DEFAULT_ARCHIVE_RELATIVE_DIR
    )


class ColdArchiveTables:
    """可归档的冷数据表（值即真实表名，同时作为归档文件名的一部分）。

    四张表存的是同一批动态原始 JSON 的多份副本（dynData / rawJsonStr /
    t_lotdyninfo_raw.rawJsonStr / spaceRespJson），因此共用同一套归档产物格式、
    落盘根目录，但保留窗口按表分别配置（原始 JSON 分表窗口更短）。
    """

    BILI_DYN_DETAIL = "bilidyndetail"
    OTHER_LOT_DYN_INFO = "t_lotdyninfo"
    OTHER_LOT_DYN_INFO_RAW = "t_lotdyninfo_raw"
    LOT_USER_SPACE_RESP = "t_lotuserspaceresp"
    LIVE_LOTTERY = "t_live_lottery"

    ALL: tuple[str, ...] = (
        BILI_DYN_DETAIL,
        OTHER_LOT_DYN_INFO,
        OTHER_LOT_DYN_INFO_RAW,
        LOT_USER_SPACE_RESP,
        LIVE_LOTTERY,
    )


class ArchiveFileResult(CustomBaseModel):
    """单个月份分片的归档结果。"""

    period: str = Field(description="归档月份，格式 YYYY_MM")
    file_path: str = Field(default="", description="归档文件绝对路径，空表示未生成")
    row_count: int = Field(default=0, description="本次从库里导出（并删除）的行数")
    file_row_count: int = Field(default=0, description="归档包内总行数（含历史续写）")
    file_size: int = Field(default=0, description="压缩包字节数")
    is_verified: bool = Field(default=False, description="回读校验是否通过")
    is_deleted: bool = Field(default=False, description="该分片的数据是否已从库中删除")
    elapsed_ms: int = Field(default=0, description="该分片导出 + 校验 + 删库耗时（毫秒）")
    error: str = Field(
        default="",
        description="失败原因（文件名缺失 / 行数不符 / 校验失败 / 删库失败），空表示成功",
    )

    @property
    def is_failed(self) -> bool:
        return bool(self.error)


class TableArchiveResult(CustomBaseModel):
    """单张表的归档汇总结果。"""

    table: str
    db_alias: str
    keep_days: int = Field(description="保留最近多少天不归档")
    cutoff_ts: int = Field(
        description=(
            "冷热分界时间戳（秒），**月界**（某月 1 日 00:00）：只有整月都早于它的"
            "月份才归档，即实际归档到 cutoff_ts - 1（上一个月最后一秒，含 23:59:59）；"
            "等于「保留 N 天的窗口边界日所在月」的 1 日"
        )
    )
    files: list[ArchiveFileResult] = Field(default_factory=list)
    total_rows: int = 0
    total_file_size: int = 0
    deleted_rows: int = 0
    skipped_periods: int = Field(default=0, description="无数据 / 已有归档而跳过的月份数")
    is_skipped: bool = False
    skip_reason: str = ""
    failures: list[str] = Field(
        default_factory=list,
        description="失败明细（分片级失败原因 / 表级异常），非空即代表本轮不可信",
    )

    @property
    def is_failed(self) -> bool:
        return bool(self.failures)


class TableWatermark(CustomBaseModel):
    """一张表最近一次成功归档的月份水位（YYYY_MM）。"""

    table: str
    period: str


class ArchiveFilePruneResult(CustomBaseModel):
    """单个超期归档文件的清理结果。"""

    table_name: str
    period: str = ""
    file_path: str
    file_size: int = 0
    row_count: int = 0
    is_pruned: bool = False
    error: str = ""


class ArchiveFilePruneSummary(CustomBaseModel):
    """一次归档文件生命周期清理的汇总。"""

    scanned_files: int = 0
    pruned_files: list[ArchiveFilePruneResult] = Field(default_factory=list)
    failed_files: list[ArchiveFilePruneResult] = Field(default_factory=list)
    skipped_reason: str = ""
    freed_bytes: int = 0
    recorded_rows: int = 0

    @property
    def problems(self) -> list[str]:
        return [
            f"[{item.table_name}] {item.period or '-'} {item.file_path}: {item.error}"
            for item in self.failed_files
        ]


class ColdArchiveConf(CustomBaseModel):
    """一次冷数据归档任务的运行参数。"""

    root_dir: str = Field(default_factory=get_archive_root_dir)
    end_ts: int = Field(
        default_factory=lambda: int(time.time()),
        description="归档截止时间（秒），默认当前时间，便于回放历史任务",
    )
    tables: list[str] = Field(
        default_factory=lambda: list(ColdArchiveTables.ALL),
        description="要归档的表名，取值见 ColdArchiveTables",
    )
    keep_days_override: int | None = Field(
        default=None, description="覆盖所有表的保留天数，None 表示各表用各自配置"
    )
    is_dry_run: bool = Field(
        default=False, description="只统计不落盘、不删除，用于上线前核对数据量"
    )
    max_months_per_run: int = Field(
        default=0,
        description="单次运行最多处理多少个月，0 表示不限制；首次处理历史数据时可用来分批推进",
    )
    watermarks: list[TableWatermark] = Field(
        default_factory=list,
        description=(
            "各表最近一次成功归档的月份水位（来自 coldarchiverunrecord）；"
            "非空时只从 watermark 之后的整月开始扫描，避免每天从历史空月重扫"
        ),
    )
