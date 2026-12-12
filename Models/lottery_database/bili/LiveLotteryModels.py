"""直播抽奖落库数据（biliopusdb.t_live_lottery）的只读响应模型。

表由 ``Service/LiveLottery/crawler.py`` 采集写入，按
``lottery_type + lottery_id`` 幂等 upsert；本文件只描述对外输出形态：

- 时间统一为秒级 int（``first_seen_at`` / ``last_seen_at`` / ``start_time`` / ``end_time``）；
- 大整数 id 额外提供 ``*_str`` 字符串副本，避免 JS Number 精度丢失。
"""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, computed_field


class LiveLotteryType(StrEnum):
    """对外抽奖类型枚举；取值与 ``t_live_lottery.lottery_type`` 一致。"""

    GOLD_BOX = "gold_box"
    ANCHOR = "anchor"
    RED_POCKET = "red_pocket"
    POPULAR_RED_POCKET = "popular_red_pocket"


class LiveLotteryItem(BaseModel):
    """单条直播抽奖记录（金宝箱 / 天选时刻 / 红包 / 人气红包）。"""

    @computed_field
    @property
    def lottery_id_str(self) -> str:
        return str(self.lottery_id)

    @computed_field
    @property
    def room_id_str(self) -> str:
        return str(self.room_id)

    @computed_field
    @property
    def sender_uid_str(self) -> str:
        return str(self.sender_uid)

    id: int
    lottery_type: str
    lottery_id: int
    room_id: int
    title: str | None = None
    status: int = 0
    start_time: int = 0
    end_time: int = 0
    gift_id: int = 0
    gift_name: str | None = None
    award_name: str | None = None
    sender_uid: int = 0
    sender_name: str | None = None
    first_seen_at: int = 0
    last_seen_at: int = 0


class LiveLotteryTypeStat(BaseModel):
    """按抽奖类型聚合的一行统计。"""

    lottery_type: str
    total: int = 0


class LiveLotteryStatsResp(BaseModel):
    """直播抽奖分类统计响应。"""

    rows: list[LiveLotteryTypeStat] = []
    total: int = 0
    generated_at: int = 0


__all__ = [
    "LiveLotteryType",
    "LiveLotteryItem",
    "LiveLotteryTypeStat",
    "LiveLotteryStatsResp",
]
