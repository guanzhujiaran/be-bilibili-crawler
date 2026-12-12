"""直播抽奖数据爬虫（金宝箱 / 天选时刻 / 红包）。

接口证据见 ``docs/直播抽奖数据爬虫计划书.md``。
"""

from Service.LiveLottery.client import BiliApiError, BiliApiRiskError, LiveLotteryClient
from Service.LiveLottery.models import (
    AnchorLottery,
    GoldBoxStatus,
    LotterySnapshot,
    PopularRedPacketInfo,
    RedPacketLottery,
)

__all__ = [
    "AnchorLottery",
    "BiliApiError",
    "BiliApiRiskError",
    "GoldBoxStatus",
    "LiveLotteryClient",
    "LotterySnapshot",
    "PopularRedPacketInfo",
    "RedPacketLottery",
]
