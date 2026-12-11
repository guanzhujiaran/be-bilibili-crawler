"""add_data_report

数据报告（周报 / 月报，2.73.0）：由 crawler 定时任务按抽奖数据自动生成，
无个人作者，bizId = report_id。`(period_type, period_start)` 唯一保证同一期幂等覆盖。

Revision ID: e6f7a8b9c0d1
Revises: d5e6f7a8b9c0
Create Date: 2026-12-11 13:00:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision: str = "e6f7a8b9c0d1"
down_revision: Union[str, None] = "d5e6f7a8b9c0"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "data_report",
        sa.Column(
            "report_id",
            mysql.BIGINT(display_width=20),
            autoincrement=True,
            nullable=False,
            comment="报告主键（对外互动资源 bizId）",
        ),
        sa.Column(
            "period_type",
            mysql.VARCHAR(length=16),
            nullable=False,
            comment="报告粒度：week / month",
        ),
        sa.Column(
            "period_start",
            mysql.BIGINT(display_width=20),
            nullable=False,
            comment="统计窗口开始（Unix 秒，含）",
        ),
        sa.Column(
            "period_end",
            mysql.BIGINT(display_width=20),
            nullable=False,
            comment="统计窗口结束（Unix 秒，不含）",
        ),
        sa.Column(
            "title",
            mysql.VARCHAR(length=255),
            nullable=False,
            comment="报告标题",
        ),
        sa.Column(
            "summary",
            mysql.VARCHAR(length=1024),
            nullable=False,
            comment="一句话摘要（卡片 / SEO 描述）",
        ),
        sa.Column(
            "body",
            mysql.JSON(),
            nullable=False,
            comment="正文段落数组：[{heading, paragraphs}]",
        ),
        sa.Column(
            "stats",
            mysql.JSON(),
            nullable=False,
            comment="生成时的数据快照",
        ),
        sa.Column(
            "created_at",
            mysql.TIMESTAMP(),
            server_default=sa.text("CURRENT_TIMESTAMP"),
            nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            mysql.TIMESTAMP(),
            server_default=sa.text("CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"),
            nullable=False,
            comment="更新时间",
        ),
        sa.PrimaryKeyConstraint("report_id", name="data_report_pkey"),
        sa.UniqueConstraint(
            "period_type", "period_start", name="uq_data_report_period"
        ),
        comment="数据报告（周报/月报）：系统自动生成，无个人作者",
    )
    op.create_index(
        "idx_data_report_period_type_start",
        "data_report",
        ["period_type", "period_start"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("idx_data_report_period_type_start", table_name="data_report")
    op.drop_table("data_report")
