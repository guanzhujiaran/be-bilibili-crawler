"""冷数据归档「执行记录表」（BiliRPADB · `coldarchiverunrecord`）。

为什么单独落库而不是只打日志：

- 归档/删库是**不可逆**的运维动作，出了问题必须能回答「上一轮到底导了哪些月、
  写了哪个文件、多少行、删了多少行、为什么失败」；
- 生产 `LOG_LEVEL=WARNING` 时 INFO 不落盘，且日志文件随容器重启被覆盖，
  只靠日志等于没有可追溯证据（2026-12-03 那轮「记为成功、产物 0 个」就是这么查不出）；
- 表放在 RPA 主库 BiliRPADB，和 RPA 侧的运行记录同库，便于一起排查。

写入方：`Service/DataArchive/archive_run_record.py`（crawler 只写这一张表，
不改动 RPA 的其它表；表由模型自带 DDL，首次写入前 `create_all(checkfirst=True)`）。
"""

from sqlalchemy import (
    BigInteger,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    text,
)
from sqlalchemy.orm import declarative_base, mapped_column

#: 执行记录专用 metadata：只包含本表，`create_all(checkfirst=True)` 不会碰 RPA 的库表
ArchiveRecordBase = declarative_base()


class ArchiveRunStatus:
    """单条执行记录的状态取值（落库为字符串，便于直接用 SQL 过滤）。"""

    SUCCESS = "success"
    SKIPPED = "skipped"
    FAILED = "failed"
    # 归档文件超期清理记录（status=pruned），避免「文件消失但无任何记录」
    PRUNED = "pruned"


class ColdArchiveRunRecord(ArchiveRecordBase):
    """一条「某表 / 某月份」的归档执行记录。"""

    __tablename__ = "coldarchiverunrecord"
    __table_args__ = (
        Index("idx_run_id", "run_id"),
        Index("idx_table_period", "table_name", "period"),
        Index("idx_run_started_at", "run_started_at"),
    )

    id = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    #: 一次备份任务（＝一次 run_monthly_backup 调用）的标识，同轮的记录共用
    run_id = mapped_column(String(64), nullable=False, default="")
    run_started_at = mapped_column(DateTime, nullable=False)
    run_finished_at = mapped_column(DateTime, nullable=False)
    #: 表名；抽奖信息导出这类非表任务用任务名（lot_dyn_info）
    table_name = mapped_column(String(64), nullable=False, default="")
    db_alias = mapped_column(String(32), nullable=False, default="")
    #: 归档月份 YYYY_MM；表级跳过 / 失败为空串
    period = mapped_column(String(8), nullable=False, default="")
    #: 归档文件绝对路径（空表示没有产物）
    file_path = mapped_column(String(512), nullable=False, default="")
    #: 本次从库里导出（并删除）的行数
    row_count = mapped_column(Integer, nullable=False, default=0)
    #: 归档包内总行数（含历史续写），即回读校验的期望行数
    expected_rows = mapped_column(Integer, nullable=False, default=0)
    deleted_rows = mapped_column(Integer, nullable=False, default=0)
    file_size = mapped_column(BigInteger, nullable=False, default=0)
    elapsed_ms = mapped_column(Integer, nullable=False, default=0)
    status = mapped_column(
        String(16), nullable=False, default=ArchiveRunStatus.SUCCESS
    )
    is_verified = mapped_column(Integer, nullable=False, default=0)
    is_deleted = mapped_column(Integer, nullable=False, default=0)
    #: 失败原因 / 跳过原因（成功时为空）
    error = mapped_column(Text)
    created_at = mapped_column(
        DateTime, server_default=text("CURRENT_TIMESTAMP"), nullable=False
    )

    def __repr__(self) -> str:  # pragma: no cover - 仅调试用
        return (
            f"<ColdArchiveRunRecord {self.run_id} {self.table_name}"
            f" {self.period} {self.status}>"
        )
