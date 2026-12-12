"""直播抽奖爬虫离线测试：只验证解析、请求链路、风控与任务生成，不访问网络。"""

from __future__ import annotations

import datetime
import json
from unittest.mock import AsyncMock, patch

import pytest

from CONFIG import CONFIG, settings
from Models.database_archive.cold_data_archive_models import ColdArchiveTables
from Service.DataArchive.targets import LiveLotteryArchiveTarget
from Service.GetOthersLotDyn.Sql.models import TLiveLottery
from Service.GrpcModule.Models.CustomRequestErrorModel import Request352Error
from Service.LiveLottery.client import BiliApiRiskError, LiveLotteryClient
from Service.LiveLottery.crawler import LiveLotteryParams, live_lottery_crawler
from Service.LiveLottery.models import (
    BiliEnvelope,
    LiveAreaRef,
    LotteryInfoData,
    LotterySnapshot,
)

LOTTERY_PAYLOAD = """
{
  "code": 0,
  "message": "ok",
  "data": {
    "activity_box": {
      "activity_id": 99001,
      "title": "金宝箱",
      "current_round": 2,
      "typeB": [
        {"round_num": 1, "join_start_time": 1700000000, "join_end_time": 1700000100, "status": 1},
        {"round_num": 2, "join_start_time": 1700000200, "join_end_time": 1700000300, "status": 0}
      ]
    },
    "anchor": {
      "id": 7788,
      "room_id": 12345,
      "lot_status": 0,
      "gift_id": 30001,
      "gift_name": "小电视",
      "gift_num": 10,
      "cur_gift_num": 3,
      "award_num": 5,
      "award_name": "限定周边",
      "time": 600,
      "require_text": "赠送指定礼物"
    },
    "red_pocket": {
      "id": 5566,
      "num": 10,
      "server_hash": 12345,
      "sender_name": "主播",
      "sender_uid": 999,
      "remain_time": 120
    },
    "popularity_red_pocket": [
      {"lot_id": 4455, "lot_status": 0, "rp_type": 1, "wait_num_v2": 7, "start_time": 1700000000}
    ]
  }
}
"""


def test_parse_lottery_info_covers_three_kinds() -> None:
    envelope = BiliEnvelope[LotteryInfoData].model_validate(json.loads(LOTTERY_PAYLOAD))
    assert envelope.ok
    assert envelope.data is not None

    snapshot = LotterySnapshot.from_data(12345, envelope.data, now=1700000010)
    assert snapshot.room_id == 12345
    assert snapshot.kinds == ("gold_box", "anchor", "red_packet", "popular_red_packet")

    assert snapshot.gold_box is not None
    assert snapshot.gold_box.current_round_info() is not None
    assert snapshot.gold_box.current_round_info().round_num == 2  # type: ignore[union-attr]
    assert snapshot.anchor is not None
    assert snapshot.anchor.is_ongoing
    assert snapshot.anchor.gift_name == "小电视"
    assert snapshot.red_packet is not None
    assert snapshot.red_packet.server_hash == 12345
    assert snapshot.popular_red_packets[0].wait_num == 7


@pytest.mark.asyncio
async def test_client_uses_cookie_pool_and_proxy() -> None:
    payload = json.loads(LOTTERY_PAYLOAD)
    request = AsyncMock(return_value=payload)
    with (
        patch(
            "Service.LiveLottery.client.prepare_request_data",
            AsyncMock(return_value=(object(), {"cookie": "test"})),
        ),
        patch(
            "Service.LiveLottery.client.request_with_proxy_internal.request_with_proxy",
            request,
        ),
    ):
        snapshot = await LiveLotteryClient().get_lottery_info(12345)

    kwargs = request.call_args.kwargs
    assert kwargs["request_conf"].is_use_cookie is True
    assert kwargs["params"] == (("roomid", 12345), ("need_guard", 1))
    assert kwargs["headers"]["cookie"] == "test"
    assert snapshot.anchor is not None


@pytest.mark.asyncio
async def test_risk_control_is_error_not_empty_data() -> None:
    request = AsyncMock(return_value={"code": -352, "message": "-352", "ttl": 1})
    with (
        patch(
            "Service.LiveLottery.client.prepare_request_data",
            AsyncMock(return_value=(object(), {})),
        ),
        patch(
            "Service.LiveLottery.client.request_with_proxy_internal.request_with_proxy",
            request,
        ),
        pytest.raises(BiliApiRiskError),
    ):
        await LiveLotteryClient().get_lottery_info(12345)


@pytest.mark.asyncio
async def test_crawler_generates_room_tasks_from_config() -> None:
    original = CONFIG.live_lottery.room_ids
    CONFIG.live_lottery.room_ids = [12345, 67890]
    try:
        params = [item async for item in live_lottery_crawler.key_params_gen()]
    finally:
        CONFIG.live_lottery.room_ids = original
    assert [item.room_id for item in params] == [12345, 67890]
    assert isinstance(params[0], LiveLotteryParams)


@pytest.mark.asyncio
async def test_client_discovers_areas_and_rooms() -> None:
    areas_payload = {
        "code": 0,
        "data": {"list": [{"id": 1, "name": "网游", "area_list": [{"id": 101, "parent_id": 1, "name": "LOL"}]}]},
    }
    rooms_payload = {
        "code": 0,
        "data": {"list": [{"roomid": 12345, "uid": 999, "title": "直播间"}, {"roomid": 0}], "has_more": 0},
    }
    request = AsyncMock(side_effect=[areas_payload, rooms_payload])
    with (
        patch(
            "Service.LiveLottery.client.prepare_request_data",
            AsyncMock(return_value=(object(), {})),
        ),
        patch(
            "Service.LiveLottery.client.request_with_proxy_internal.request_with_proxy",
            request,
        ),
    ):
        client = LiveLotteryClient()
        areas = await client.list_areas()
        rooms = await client.list_area_rooms(
            areas[0].parent_id, areas[0].id, page=1, page_size=30, sort_type="online"
        )
    assert areas == (LiveAreaRef(id=101, parent_id=1, name="LOL"),)
    assert rooms == (12345,)
    assert request.call_args.kwargs["params"] == (
        ("parent_area_id", 1),
        ("cate_id", 0),
        ("area_id", 101),
        ("sort_type", "online"),
        ("page", 1),
        ("page_size", 30),
    )


@pytest.mark.asyncio
async def test_crawler_area_room_source() -> None:
    original = (
        CONFIG.live_lottery.room_source,
        CONFIG.live_lottery.room_ids,
        CONFIG.live_lottery.max_areas,
        CONFIG.live_lottery.max_pages_per_area,
    )
    CONFIG.live_lottery.room_source = "area"
    CONFIG.live_lottery.room_ids = []
    CONFIG.live_lottery.max_areas = 1
    CONFIG.live_lottery.max_pages_per_area = 2
    try:
        with patch.object(live_lottery_crawler, "_client") as client:
            client.list_areas = AsyncMock(
                return_value=(LiveAreaRef(id=101, parent_id=1, name="LOL"),)
            )
            client.list_area_rooms = AsyncMock(side_effect=[(12345, 67890), ()])
            params = [item async for item in live_lottery_crawler.key_params_gen()]
    finally:
        (
            CONFIG.live_lottery.room_source,
            CONFIG.live_lottery.room_ids,
            CONFIG.live_lottery.max_areas,
            CONFIG.live_lottery.max_pages_per_area,
        ) = original
    assert [item.room_id for item in params] == [12345, 67890]


@pytest.mark.asyncio
async def test_crawler_saves_snapshot_to_redis() -> None:
    payload = json.loads(LOTTERY_PAYLOAD)
    envelope = BiliEnvelope[LotteryInfoData].model_validate(payload)
    assert envelope.data is not None
    snapshot = LotterySnapshot.from_data(12345, envelope.data, now=1)

    with (
        patch.object(live_lottery_crawler, "_client") as client,
        patch(
            "Service.LiveLottery.crawler.comm_storage_redis_obj.set_val",
            AsyncMock(),
        ) as save,
        patch(
            "Service.LiveLottery.crawler.live_lottery_sql_helper.upsert_snapshot",
            AsyncMock(return_value=4),
        ) as db,
    ):
        client.get_lottery_info = AsyncMock(return_value=snapshot)
        status = await live_lottery_crawler.handle_fetch(LiveLotteryParams(room_id=12345))

    assert status is not None
    assert save.call_args.args[0] == f"{CONFIG.live_lottery.redis_key_prefix}12345"
    assert db.await_args.args[0].room_id == 12345


@pytest.mark.asyncio
async def test_crawler_maps_risk_error_to_framework_error() -> None:
    failing = AsyncMock(side_effect=BiliApiRiskError(-352, "-352", "/path"))
    with (
        patch.object(live_lottery_crawler, "_client") as client,
        pytest.raises(Request352Error),
    ):
        client.get_lottery_info = failing
        await live_lottery_crawler.handle_fetch(LiveLotteryParams(room_id=12345))


def test_live_lottery_table_has_unique_business_key() -> None:
    table = TLiveLottery.__table__
    assert table.name == "t_live_lottery"
    unique = {
        tuple(sorted(column.name for column in constraint.columns))
        for constraint in table.constraints
        if constraint.__class__.__name__ == "UniqueConstraint"
    }
    assert ("lottery_id", "lottery_type") in unique
    assert "first_seen_at" in {column.name for column in table.columns}


def test_live_lottery_archive_target_registered() -> None:
    target = LiveLotteryArchiveTarget(object())
    assert target.table_name == "t_live_lottery"
    assert target.db_alias == "biliopusdb"
    assert target.key_column_name == "first_seen_at"
    assert target.get_default_keep_days() == settings.COLD_ARCHIVE_KEEP_DAYS_LIVE_LOTTERY
    assert ColdArchiveTables.LIVE_LOTTERY in ColdArchiveTables.ALL

    ts = 1700000000
    key = target.ts_to_key(ts)
    assert isinstance(key, datetime.datetime)
    assert target.key_to_ts(key) == ts
