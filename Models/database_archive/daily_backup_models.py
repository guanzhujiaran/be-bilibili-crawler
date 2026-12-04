"""月度 dyn_backup 任务（抽奖信息导出 + 冷数据归档）的汇总结果模型。

调度已改为**每月 1 号 05:00 一次**（见 `Service/BackgroundService/CrawlerScheduler.py`），
产物本身按月分片，所以结果模型按「一轮」汇总：run_id 用于把日志、执行记录表、
归档文件三者对上；`problems` 是**校验失败明细**，非空即代表本轮不可信。
"""

from pydantic import Field

from Models.base.custom_pydantic import CustomBaseModel
from Models.database_archive.cold_data_archive_models import TableArchiveResult
from Models.database_archive.lot_dyn_info_models import LotDynInfoExportResult


class MonthlyBackupResult(CustomBaseModel):
    """一轮月度备份任务的完整结果。"""

    run_id: str = Field(default="", description="本轮唯一标识（与执行记录表 run_id 一致）")
    lot_dyn_info: LotDynInfoExportResult = Field(
        default_factory=LotDynInfoExportResult, description="抽奖信息导出结果"
    )
    archive: list[TableArchiveResult] = Field(
        default_factory=list, description="各表冷数据归档结果"
    )
    problems: list[str] = Field(
        default_factory=list,
        description="校验失败明细（文件缺失 / 行数不符 / 删库行数不符 / 分片失败）",
    )
    recorded_rows: int = Field(
        default=0, description="写入执行记录表（BiliRPADB.coldarchiverunrecord）的行数"
    )
    elapsed_seconds: float = Field(default=0, description="本轮总耗时（秒）")

    @property
    def is_ok(self) -> bool:
        """本轮是否完全成功：没有任何失败明细（落库失败本身也会进 problems）。"""
        return not self.problems


# 兼容旧导入名（调度器 / 脚本 / 历史调用方按日任务命名引用）
DailyBackupResult = MonthlyBackupResult
