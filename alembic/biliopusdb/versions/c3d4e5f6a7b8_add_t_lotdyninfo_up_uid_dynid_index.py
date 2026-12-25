"""add index (up_uid, dynId) on t_lotdyninfo

取关接口 POST /v1/post/RmFollowingList 的批量「每个 uid 最新抽奖动态」查询
（``getLatestLotDynInfoByUidList``）原按 ``up_uid IN (...)`` 过滤取 ``max(dynId)``，
但现有 ``dynLotRound_id(dynLotRound_id, up_uid, dynId)`` 中 up_uid 不是前导列，
优化器退化为 covering index skip scan，单次 51~93s。
新增 ``idx_up_uid_dyn_id(up_uid, dynId)`` 后可按 up_uid 走 ref/range 且覆盖 max(dynId)。

幂等：索引已存在则跳过；可回滚：downgrade 删除该索引。

Revision ID: c3d4e5f6a7b8
Revises: d1e2f3a4b5c6
Create Date: 2026-12-25 00:00:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "c3d4e5f6a7b8"
down_revision: Union[str, None] = "d1e2f3a4b5c6"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLE = "t_lotdyninfo"
_INDEX = "idx_up_uid_dyn_id"


def _index_exists(table: str, index: str) -> bool:
    """检查索引是否已存在（幂等保护）"""
    conn = op.get_bind()
    return index in [idx["name"] for idx in sa.inspect(conn).get_indexes(table)]


def upgrade() -> None:
    if not _index_exists(_TABLE, _INDEX):
        op.create_index(_INDEX, _TABLE, ["up_uid", "dynId"], unique=False)


def downgrade() -> None:
    if _index_exists(_TABLE, _INDEX):
        op.drop_index(_INDEX, table_name=_TABLE)
