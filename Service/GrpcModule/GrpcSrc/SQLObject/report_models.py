"""数据报告（周报 / 月报）ORM（2.73.0）。

与 `lotdata` / `bili_atari_info` 同在 **dyndetail** 库：报告正文是对这批数据的聚合解读，
放同库便于定时任务一次事务写入，也避免跨库 JOIN。

设计要点：
- **无个人作者**：报告由 crawler 定时任务按数据自动生成，属系统资源；
  用户发布的文章 / 想法仍走动态（TMoment），两者互不混用；
- **幂等**：`(period_type, period_start)` 唯一，任务重跑只覆盖同一期，不会产生重复报告；
- **正文结构化**：`body` 存段落数组（heading + paragraphs），前端按块渲染，
  不是裸 JSON 数据倾倒——这是给读者看的内容，不是接口调试面板。
"""

from sqlalchemy import (
    JSON,
    BigInteger,
    Index,
    TIMESTAMP,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.mysql import VARCHAR
from sqlalchemy.orm import mapped_column

from Service.GrpcModule.GrpcSrc.SQLObject.models import Base

__all__ = ["DataReport"]


class DataReport(Base):
    """数据报告表：一期（周 / 月）一行。"""

    __tablename__ = "data_report"
    __table_args__ = (
        UniqueConstraint(
            "period_type", "period_start", name="uq_data_report_period"
        ),
        Index("idx_data_report_period_type_start", "period_type", "period_start"),
        {
            "extend_existing": True,
            "comment": "数据报告（周报/月报）：系统按抽奖数据自动生成，无个人作者",
        },
    )

    report_id = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    period_type = mapped_column(
        VARCHAR(16), nullable=False, comment="报告粒度：week / month"
    )
    period_start = mapped_column(
        BigInteger, nullable=False, comment="统计窗口开始（Unix 秒，含）"
    )
    period_end = mapped_column(
        BigInteger, nullable=False, comment="统计窗口结束（Unix 秒，不含）"
    )
    title = mapped_column(VARCHAR(255), nullable=False, comment="报告标题")
    summary = mapped_column(
        VARCHAR(1024), nullable=False, default="", comment="一句话摘要（卡片 / SEO 描述）"
    )
    body = mapped_column(
        JSON, nullable=False, comment="正文段落数组：[{heading, paragraphs}]"
    )
    stats = mapped_column(
        JSON, nullable=False, comment="生成时的数据快照（概览 / 分布 / 榜单）"
    )
    created_at = mapped_column(
        TIMESTAMP, server_default=text("CURRENT_TIMESTAMP"), nullable=False
    )
    updated_at = mapped_column(
        TIMESTAMP,
        server_default=text("CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"),
        nullable=False,
    )
