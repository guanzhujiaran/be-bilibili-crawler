"""add t_live_lottery (直播抽奖按类型+抽奖id 唯一)

新增 ``Service/GetOthersLotDyn/Sql/models.py::TLiveLottery`` 对应表。
``id`` 为自增主键，供冷归档按主键 keyset 分页；业务唯一性由
``(lottery_type, lottery_id)`` 唯一键保证。

Revision ID: d1e2f3a4b5c6
Revises: b7e2c9d4a1f3
Create Date: 2026-12-12 19:30:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "d1e2f3a4b5c6"
down_revision: Union[str, None] = "b7e2c9d4a1f3"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLE = "t_live_lottery"


def _table_exists(table: str) -> bool:
    """线上表可能是手工建的：先判断再建，保证迁移可重复执行。"""
    conn = op.get_bind()
    return table in sa.inspect(conn).get_table_names()


def _index_exists(table: str, index: str) -> bool:
    conn = op.get_bind()
    return index in [idx["name"] for idx in sa.inspect(conn).get_indexes(table)]


def upgrade() -> None:
    if _table_exists(_TABLE):
        return
    op.create_table(
        _TABLE,
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("lottery_type", sa.String(length=32), nullable=False),
        sa.Column("lottery_id", sa.BigInteger(), nullable=False),
        sa.Column("room_id", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("title", sa.Text(), nullable=True),
        sa.Column("status", sa.Integer(), server_default=sa.text("0"), nullable=True),
        sa.Column("start_time", sa.BigInteger(), server_default=sa.text("0"), nullable=True),
        sa.Column("end_time", sa.BigInteger(), server_default=sa.text("0"), nullable=True),
        sa.Column("gift_id", sa.BigInteger(), server_default=sa.text("0"), nullable=True),
        sa.Column("gift_name", sa.Text(), nullable=True),
        sa.Column("award_name", sa.Text(), nullable=True),
        sa.Column("sender_uid", sa.BigInteger(), server_default=sa.text("0"), nullable=True),
        sa.Column("sender_name", sa.Text(), nullable=True),
        sa.Column("raw_json", sa.JSON(), nullable=True),
        sa.Column(
            "first_seen_at",
            sa.TIMESTAMP(),
            server_default=sa.text("CURRENT_TIMESTAMP"),
            nullable=True,
        ),
        sa.Column(
            "last_seen_at",
            sa.TIMESTAMP(),
            server_default=sa.text("CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"),
            nullable=True,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "lottery_type", "lottery_id", name="uk_live_lottery_type_id"
        ),
    )
    if not _index_exists(_TABLE, "idx_live_lottery_first_seen_at"):
        op.create_index(
            "idx_live_lottery_first_seen_at", _TABLE, ["first_seen_at"]
        )
    if not _index_exists(_TABLE, "idx_live_lottery_room_id"):
        op.create_index("idx_live_lottery_room_id", _TABLE, ["room_id"])


def downgrade() -> None:
    if not _table_exists(_TABLE):
        return
    if _index_exists(_TABLE, "idx_live_lottery_room_id"):
        op.drop_index("idx_live_lottery_room_id", table_name=_TABLE)
    if _index_exists(_TABLE, "idx_live_lottery_first_seen_at"):
        op.drop_index("idx_live_lottery_first_seen_at", table_name=_TABLE)
    op.drop_table(_TABLE)
