"""直播抽奖 MySQL 写入（按 `lottery_type + lottery_id` 幂等 upsert）。

库：biliopusdb，与第三方抽奖动态同库；连接池复用 ``SqlHelperBase``。
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from sqlalchemy import Integer, func, or_, select, update
from sqlalchemy.dialects.mysql import insert as mysql_insert

from CONFIG import CONFIG
from Service.GetOthersLotDyn.Sql.models import TLiveLottery
from Service.LiveLottery.models import LiveLotteryType, LotterySnapshot
from Utils.通用.Common import log_sql_retry_wrapper
from dao.base.sqlHelperBase import SqlHelperBase


@dataclass(frozen=True, slots=True)
class PendingAwardCheck:
    """待复查中奖结果的一条天选时刻记录。"""

    lottery_id: int
    room_id: int
    status: int


@dataclass(frozen=True, slots=True)
class AwardedLevelPending:
    """已开奖但中奖用户还没补 B 站等级的记录。"""

    lottery_id: int
    room_id: int
    status: int
    payload: dict[str, Any]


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

    @log_sql_retry_wrapper()
    async def list_pending_award_checks(
        self, now_ts: int, limit: int = 30
    ) -> list[PendingAwardCheck]:
        """查询已到开奖时间、尚未回写中奖结果的天选时刻。

        anchor 的结束时间不落 ``end_time``，用 ``last_seen_at + raw_json.time`` 推导；
        已回写 ``status=2`` 的记录不再复查。
        """
        anchor_end = func.unix_timestamp(TLiveLottery.last_seen_at) + func.cast(
            func.json_extract(TLiveLottery.raw_json, "$.time"), Integer
        )
        stmt = (
            select(
                TLiveLottery.lottery_id,
                TLiveLottery.room_id,
                TLiveLottery.status,
            )
            .where(
                TLiveLottery.lottery_type == LiveLotteryType.ANCHOR.value,
                TLiveLottery.status == 0,
                anchor_end <= now_ts,
            )
            .order_by(anchor_end.desc())
            .limit(max(1, int(limit)))
        )
        async with self.async_session() as session:
            rows = (await session.execute(stmt)).all()
        return [
            PendingAwardCheck(
                lottery_id=int(row[0]), room_id=int(row[1]), status=int(row[2])
            )
            for row in rows
        ]

    @log_sql_retry_wrapper()
    async def list_awarded_without_levels(
        self, limit: int = 5
    ) -> list[AwardedLevelPending]:
        """已开奖但 award_users 还没有 level 字段的记录（历史数据补等级）。"""
        level_expr = func.json_extract(TLiveLottery.raw_json, "$.award_users[0].level")
        stmt = (
            select(
                TLiveLottery.lottery_id,
                TLiveLottery.room_id,
                TLiveLottery.status,
                TLiveLottery.raw_json,
            )
            .where(
                TLiveLottery.lottery_type == LiveLotteryType.ANCHOR.value,
                TLiveLottery.status == 2,
                or_(level_expr.is_(None), level_expr == 0),
            )
            .limit(max(1, int(limit)))
        )
        async with self.async_session() as session:
            rows = (await session.execute(stmt)).all()
        result: list[AwardedLevelPending] = []
        for lottery_id, room_id, status, raw in rows:
            payload = raw
            if isinstance(raw, str):
                try:
                    payload = json.loads(raw)
                except (TypeError, ValueError):
                    continue
            if not isinstance(payload, dict):
                continue
            result.append(
                AwardedLevelPending(
                    lottery_id=int(lottery_id),
                    room_id=int(room_id),
                    status=int(status or 0),
                    payload=payload,
                )
            )
        return result

    @log_sql_retry_wrapper()
    async def update_anchor_award(
        self, lottery_id: int, status: int, raw_payload: dict[str, Any]
    ) -> int:
        """回写 Anchor/Check 的完整结果（含 award_users）。

        显式把 ``last_seen_at`` 赋回自身，避免 ``ON UPDATE CURRENT_TIMESTAMP``
        触发后 ``last_seen_at + raw.time`` 推导出的结束时间漂移。
        """
        stmt = (
            update(TLiveLottery)
            .where(
                TLiveLottery.lottery_type == LiveLotteryType.ANCHOR.value,
                TLiveLottery.lottery_id == lottery_id,
            )
            .values(
                status=status,
                raw_json=raw_payload,
                last_seen_at=TLiveLottery.last_seen_at,
            )
        )
        async with self.async_session() as session:
            result = await session.execute(stmt)
            await session.commit()
        return int(result.rowcount or 0)


live_lottery_sql_helper = LiveLotterySqlHelper()
