"""直播抽奖 MySQL 写入（按 `lottery_type + lottery_id` 幂等 upsert）。

库：biliopusdb，与第三方抽奖动态同库；连接池复用 ``SqlHelperBase``。
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import func
from sqlalchemy.dialects.mysql import insert as mysql_insert

from CONFIG import CONFIG
from Service.GetOthersLotDyn.Sql.models import TLiveLottery
from Service.LiveLottery.models import LiveLotteryType, LotterySnapshot
from Utils.通用.Common import log_sql_retry_wrapper
from dao.base.sqlHelperBase import SqlHelperBase


class LiveLotterySqlHelper(SqlHelperBase):
    """直播抽奖表写入器；只在爬虫 worker 内使用，会话不跨协程共享。"""

    def __init__(self) -> None:
        super().__init__(
            mysql_db_url=CONFIG.database.MYSQL.get_other_lot_URI,
            is_crawler=True,
        )

    @log_sql_retry_wrapper()
    async def upsert_snapshot(self, snapshot: LotterySnapshot) -> int:
        """把一次房间快照拆成四类抽奖行，返回写入行数。"""
        rows: list[dict[str, Any]] = []
        room_id = snapshot.room_id

        box = snapshot.gold_box
        if box is not None and box.activity_id > 0:
            current = box.current_round_info()
            rows.append(
                {
                    "lottery_type": LiveLotteryType.GOLD_BOX.value,
                    "lottery_id": box.activity_id,
                    "room_id": room_id,
                    "title": box.title,
                    "status": current.status if current else 0,
                    "start_time": current.start_time if current else 0,
                    "end_time": current.end_time if current else 0,
                    "gift_id": 0,
                    "gift_name": "",
                    "award_name": "",
                    "sender_uid": 0,
                    "sender_name": "",
                    "raw_json": box.model_dump(mode="json"),
                }
            )

        anchor = snapshot.anchor
        if anchor is not None and anchor.id > 0:
            rows.append(
                {
                    "lottery_type": LiveLotteryType.ANCHOR.value,
                    "lottery_id": anchor.id,
                    "room_id": anchor.room_id or room_id,
                    "title": anchor.award_name,
                    "status": anchor.lot_status,
                    "start_time": 0,
                    "end_time": 0,
                    "gift_id": anchor.gift_id,
                    "gift_name": anchor.gift_name,
                    "award_name": anchor.award_name,
                    "sender_uid": 0,
                    "sender_name": "",
                    "raw_json": anchor.model_dump(mode="json"),
                }
            )

        red_packet = snapshot.red_packet
        if red_packet is not None and red_packet.id > 0:
            rows.append(
                {
                    "lottery_type": LiveLotteryType.RED_POCKET.value,
                    "lottery_id": red_packet.id,
                    "room_id": room_id,
                    "title": red_packet.content or "红包",
                    "status": 1 if red_packet.remain_time > 0 else 0,
                    "start_time": 0,
                    "end_time": 0,
                    "gift_id": 0,
                    "gift_name": "",
                    "award_name": "",
                    "sender_uid": red_packet.sender_uid,
                    "sender_name": red_packet.sender_name,
                    "raw_json": red_packet.model_dump(mode="json"),
                }
            )

        for item in snapshot.popular_red_packets:
            if item.lot_id <= 0:
                continue
            rows.append(
                {
                    "lottery_type": LiveLotteryType.POPULAR_RED_POCKET.value,
                    "lottery_id": item.lot_id,
                    "room_id": room_id,
                    "title": "人气红包",
                    "status": item.lot_status,
                    "start_time": item.start_time,
                    "end_time": item.end_time,
                    "gift_id": 0,
                    "gift_name": "",
                    "award_name": "",
                    "sender_uid": item.sender_uid,
                    "sender_name": item.sender_name,
                    "raw_json": item.model_dump(mode="json"),
                }
            )

        if not rows:
            return 0

        stmt = mysql_insert(TLiveLottery).values(rows)
        stmt = stmt.on_duplicate_key_update(
            room_id=stmt.inserted.room_id,
            title=stmt.inserted.title,
            status=stmt.inserted.status,
            start_time=stmt.inserted.start_time,
            end_time=stmt.inserted.end_time,
            gift_id=stmt.inserted.gift_id,
            gift_name=stmt.inserted.gift_name,
            award_name=stmt.inserted.award_name,
            sender_uid=stmt.inserted.sender_uid,
            sender_name=stmt.inserted.sender_name,
            raw_json=stmt.inserted.raw_json,
            last_seen_at=func.now(),
        )
        async with self.async_session() as session:
            await session.execute(stmt)
            await session.commit()
        return len(rows)


live_lottery_sql_helper = LiveLotterySqlHelper()
