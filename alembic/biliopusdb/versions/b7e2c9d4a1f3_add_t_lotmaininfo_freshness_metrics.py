"""add t_lotmaininfo freshness metrics (newOrigNum / dupRatio / avgLagHours)

``Service/GetOthersLotDyn/Sql/models.py`` 的 ``TLotmaininfo`` 新增了三个
「源池新鲜度指标」字段（每个轮次一行，用于对比基线 / 调优用户池），但缺少对应
revision，表现为启动期 ``alembic upgrade head`` 之后 ``check_schemas()`` 仍判定
schema 不一致并拒绝启动：

    t_lotmaininfo: 模型中存在但DB缺少列 'avgLagHours' (FLOAT)
    t_lotmaininfo: 模型中存在但DB缺少列 'dupRatio' (FLOAT)
    t_lotmaininfo: 模型中存在但DB缺少列 'newOrigNum' (INT)

三列全部 **nullable**：历史轮次没有采集这些指标，回填没有意义，因此只加列、
不回填、不设默认值，对存量行无影响。

Revision ID: b7e2c9d4a1f3
Revises: a1b2c3d4e5f6
Create Date: 2026-11-29 21:50:00.000000

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "b7e2c9d4a1f3"
down_revision: Union[str, None] = "a1b2c3d4e5f6"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


#: 新增列定义（列名 -> (类型, 注释)），与 models.py 的 TLotmaininfo 保持一致
_NEW_COLUMNS: list[tuple[str, sa.types.TypeEngine, str]] = [
    ("newOrigNum", sa.Integer(), "本轮去重后首次入库的原动态数量（new_orig）"),
    ("dupRatio", sa.Float(), "本轮重复率：1 - new_orig / 去重 orig 数（0~1）"),
    (
        "avgLagHours",
        sa.Float(),
        "本轮新入库抽奖动态的「发布→收录」平均滞后（小时）",
    ),
]


def _column_exists(table: str, column: str) -> bool:
    """检查列是否已存在（幂等保护：人工补过列的库再跑不会报错）"""
    conn = op.get_bind()
    insp = sa.inspect(conn)
    return column in [c["name"] for c in insp.get_columns(table)]


def upgrade() -> None:
    for name, col_type, comment in _NEW_COLUMNS:
        if _column_exists("t_lotmaininfo", name):
            continue
        op.add_column(
            "t_lotmaininfo",
            sa.Column(name, col_type, nullable=True, comment=comment),
        )


def downgrade() -> None:
    for name, _col_type, _comment in _NEW_COLUMNS:
        if not _column_exists("t_lotmaininfo", name):
            continue
        op.drop_column("t_lotmaininfo", name)
