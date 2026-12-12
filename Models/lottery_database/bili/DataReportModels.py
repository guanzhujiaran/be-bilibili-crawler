"""数据报告 API 模型（周报 / 月报，2.73.0）。

对外时间统一为 **秒级 int 时间戳**；金额 / 人数等计数统一走 int，
不把数据库字段形态（datetime / Decimal）透出到契约层。
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field

__all__ = [
    "DataReportBlock",
    "DataReportItem",
    "DataReportDetail",
    "DataReportListResp",
]


class DataReportBlock(BaseModel):
    """正文段落块。"""

    heading: str = Field(description="小标题")
    paragraphs: list[str] = Field(default_factory=list, description="段落正文")


class DataReportItem(BaseModel):
    """报告列表项（卡片用）。"""

    reportId: int = Field(description="报告主键（互动资源 bizId）")
    periodType: str = Field(description="报告粒度：week / month / year")
    periodStart: int = Field(description="统计窗口开始（Unix 秒，含）")
    periodEnd: int = Field(description="统计窗口结束（Unix 秒，不含）")
    title: str = Field(description="报告标题")
    summary: str = Field(default="", description="一句话摘要")
    createdAt: int = Field(description="生成时间（Unix 秒）")


class DataReportDetail(DataReportItem):
    """报告详情。"""

    body: list[DataReportBlock] = Field(default_factory=list, description="正文段落块")
    stats: dict[str, Any] = Field(default_factory=dict, description="数据快照")


class DataReportListResp(BaseModel):
    """报告列表响应。"""

    items: list[DataReportItem] = Field(default_factory=list, description="当前页报告")
    total: int = Field(default=0, description="符合口径的总条数")
    pageNum: int = Field(default=1, description="当前页码（从 1 开始）")
    pageSize: int = Field(default=20, description="每页条数")
