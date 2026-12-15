# -*- coding: utf-8 -*-
"""直播抽奖列表（GetLiveLotteryList）进行中筛选 / 筛选元数据测试。"""

from contextlib import asynccontextmanager
from unittest import mock

import pytest
from httpx import ASGITransport, AsyncClient

PREFIX = "/api/v1/lottery_database/bili"


@pytest.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


def test_ongoing_condition_covers_all_types_and_expiry():
    """跨类型进行中条件必须覆盖四种类型，并动态排除已过期记录。"""
    from Service.GetOthersLotDyn.Sql.live_lottery_query import (
        live_lottery_ongoing_condition,
    )

    compiled = live_lottery_ongoing_condition(now_ts=1_700_000_000).compile()
    # SQLAlchemy 会把字面量编译成绑定参数，取值在 params 里检查
    values = {str(v) for v in compiled.params.values()}
    assert {"gold_box", "anchor", "red_pocket", "popular_red_pocket"} <= values
    assert "end_time" in str(compiled)


@pytest.mark.asyncio
async def test_ongoing_condition_popular_red_pocket_and_gold_box_semantics():
    """人气红包按 lot_status=1 判定，金宝箱按轮次时间窗口判定（忽略用户参与 status）。"""
    import datetime
    import time

    from sqlalchemy import event
    from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

    from Service.GetOthersLotDyn.Sql.models import TLiveLottery
    from Service.GetOthersLotDyn.Sql.live_lottery_query import LiveLotteryReadHelper

    # list_items 的 status=-1 使用查询时刻；测试数据必须相对真实时间构造。
    now_ts = int(time.time())
    seen = datetime.datetime.fromtimestamp(now_ts - 10)
    engine = create_async_engine("sqlite+aiosqlite://")

    # 生产用 MySQL 的 unix_timestamp 在 SQLite 里注册等价实现，便于真实执行复合 SQL。
    @event.listens_for(engine.sync_engine, "connect")
    def _register_sqlite_func(dbapi_conn, _record):
        dbapi_conn.create_function(
            "unix_timestamp",
            1,
            lambda value: int(datetime.datetime.fromisoformat(value).timestamp())
            if value
            else 0,
        )

    rows = [
        # 人气红包：status=1 进行中；status=2 已开奖；end_time 过期排除；end_time=0 按 raw remain_time
        dict(id=1, lottery_type="popular_red_pocket", lottery_id=1001, room_id=1,
             title="pr-ongoing", status=1, start_time=0, end_time=now_ts + 300,
             raw_json={"lot_status": 1}, first_seen_at=seen, last_seen_at=seen),
        dict(id=2, lottery_type="popular_red_pocket", lottery_id=1002, room_id=1,
             title="pr-awarded", status=2, start_time=0, end_time=now_ts + 300,
             raw_json={"lot_status": 2}, first_seen_at=seen, last_seen_at=seen),
        dict(id=3, lottery_type="popular_red_pocket", lottery_id=1003, room_id=1,
             title="pr-expired", status=1, start_time=0, end_time=now_ts - 100,
             raw_json={"lot_status": 1}, first_seen_at=seen, last_seen_at=seen),
        dict(id=4, lottery_type="popular_red_pocket", lottery_id=1004, room_id=1,
             title="pr-remain", status=1, start_time=0, end_time=0,
             raw_json={"remain_time": 300}, first_seen_at=seen, last_seen_at=seen),
        # 金宝箱：status=1 表示已参与，仍在轮次窗口内就应算进行中；窗口未开始/已结束排除
        dict(id=5, lottery_type="gold_box", lottery_id=1005, room_id=1,
             title="gb-joined-ongoing", status=1, start_time=now_ts - 100,
             end_time=now_ts + 300, raw_json={}, first_seen_at=seen, last_seen_at=seen),
        dict(id=6, lottery_type="gold_box", lottery_id=1006, room_id=1,
             title="gb-unjoined-ongoing", status=0, start_time=now_ts - 100,
             end_time=now_ts + 300, raw_json={}, first_seen_at=seen, last_seen_at=seen),
        dict(id=7, lottery_type="gold_box", lottery_id=1007, room_id=1,
             title="gb-ended", status=1, start_time=now_ts - 500,
             end_time=now_ts - 100, raw_json={}, first_seen_at=seen, last_seen_at=seen),
        dict(id=8, lottery_type="gold_box", lottery_id=1008, room_id=1,
             title="gb-not-started", status=0, start_time=now_ts + 100,
             end_time=now_ts + 300, raw_json={}, first_seen_at=seen, last_seen_at=seen),
    ]

    table = TLiveLottery.__table__
    saved_defaults = {column.name: column.server_default for column in table.columns}
    try:
        # MySQL 专属的 server_default 无法在 SQLite DDL 里编译，建表期间临时移除。
        for column in table.columns:
            column.server_default = None
        async with engine.begin() as conn:
            await conn.run_sync(lambda sync_conn: table.create(sync_conn))
    finally:
        for column in table.columns:
            column.server_default = saved_defaults[column.name]

    async with AsyncSession(engine) as session:
        await session.execute(table.insert(), rows)
        await session.commit()

    @asynccontextmanager
    async def _fake_session():
        async with AsyncSession(engine) as session:
            yield session

    helper = LiveLotteryReadHelper()
    with mock.patch(
        "Service.GetOthersLotDyn.Sql.live_lottery_query.SqlHelper.async_session",
        _fake_session,
    ):
        items, total = await helper.list_items(status=-1, page_size=50)
        stats = await helper.summary_stats(
            yesterday_start=datetime.datetime.fromtimestamp(now_ts - 86400),
            prev_day_start=datetime.datetime.fromtimestamp(now_ts - 2 * 86400),
            today_start=datetime.datetime.fromtimestamp(now_ts),
            week_start=datetime.datetime.fromtimestamp(now_ts - 7 * 86400),
            month_start=datetime.datetime.fromtimestamp(now_ts - 30 * 86400),
            now_ts=now_ts,
        )

    assert {item.title for item in items} == {
        "pr-ongoing", "pr-remain", "gb-joined-ongoing", "gb-unjoined-ongoing"
    }
    assert total == 4
    # 汇总的 not_drawn / drawing_soon_24h 与列表 status=-1 共用同一进行中口径
    assert stats["not_drawn"] == total
    assert stats["drawing_soon_24h"] == total
    await engine.dispose()


def test_ongoing_first_uses_case_order():
    """全部视图把进行中记录置顶：ORDER BY 首个表达式是 CASE WHEN。"""
    from Service.GetOthersLotDyn.Sql.live_lottery_query import (
        LiveLotteryReadHelper,
        live_lottery_ongoing_condition,
    )

    statements: list = []

    class _Result:
        def scalar(self):
            return 0

        def scalars(self):
            return self

        def all(self):
            return []

    class _Session:
        async def execute(self, stmt):
            statements.append(stmt)
            return _Result()

    @asynccontextmanager
    async def _fake_session():
        yield _Session()

    with mock.patch(
        "Service.GetOthersLotDyn.Sql.live_lottery_query.SqlHelper.async_session",
        _fake_session,
    ):
        import asyncio

        asyncio.run(
            LiveLotteryReadHelper().list_items(ongoing_first=True, page_size=5)
        )

    assert len(statements) == 2
    order_sql = str(statements[1])
    assert "CASE WHEN" in order_sql.upper()
    assert "t_live_lottery.end_time" in order_sql


class TestGetLiveLotteryListFilters:
    @pytest.mark.asyncio
    async def test_status_minus_one_passed_through(self, client):
        """status=-1（进行中）必须原样传给查询层，不退化成原始等值匹配。"""
        with mock.patch(
            "controller.v1.lotttery_database.bili.LotteryData.live_lottery_read_helper.list_items",
            new_callable=mock.AsyncMock,
            return_value=([], 0),
        ) as mocked:
            resp = await client.get(
                f"{PREFIX}/GetLiveLotteryList", params={"status": -1}
            )
        assert resp.status_code == 200
        assert resp.json()["code"] == 0
        mocked.assert_awaited_once()
        assert mocked.await_args.kwargs["status"] == -1
        assert mocked.await_args.kwargs["ongoing_first"] is False

    @pytest.mark.asyncio
    async def test_all_view_sets_ongoing_first(self, client):
        """不传 status（全部）时由后端把进行中记录置顶。"""
        with mock.patch(
            "controller.v1.lotttery_database.bili.LotteryData.live_lottery_read_helper.list_items",
            new_callable=mock.AsyncMock,
            return_value=([], 0),
        ) as mocked:
            resp = await client.get(f"{PREFIX}/GetLiveLotteryList")
        assert resp.status_code == 200
        assert resp.json()["code"] == 0
        assert mocked.await_args.kwargs["status"] is None
        assert mocked.await_args.kwargs["ongoing_first"] is True


@pytest.mark.asyncio
async def test_filter_params_include_live_lottery(client):
    """筛选元数据包含直播抽奖端点，且默认状态为进行中。"""
    resp = await client.get(f"{PREFIX}/GetLotteryFilterParams")
    assert resp.status_code == 200
    endpoints = resp.json()["data"]["endpoints"]
    live = next(e for e in endpoints if e["endpoint_path"] == "GetLiveLotteryList")
    params = {p["param_name"]: p for p in live["params"]}
    assert {"lottery_type", "status", "room_id", "keyword", "sort_by", "sort_order"} <= set(params)
    assert str(params["status"]["default_value"]) == "-1"


def test_anchor_item_exposes_prize_and_conditions():
    """anchor 的 raw_json 需透出奖品图 / 数量 / 参与条件，并推导 end_time。"""
    import datetime

    from controller.v1.lotttery_database.bili.LotteryData import _to_live_lottery_item

    class _Row:
        id = 1
        lottery_type = "anchor"
        lottery_id = 16660000
        room_id = 100
        title = "奖品"
        status = 0
        start_time = 0
        end_time = 0
        gift_id = 0
        gift_name = ""
        award_name = "奖品"
        sender_uid = 0
        sender_name = ""
        first_seen_at = datetime.datetime.now()
        last_seen_at = datetime.datetime.now()
        raw_json = {
            "award_num": 5,
            "award_image": "https://s1.hdslb.com/prize.png",
            "require_type": 2,
            "require_value": 10,
            "require_text": "",
            "join_type": 1,
            "gift_name": "小花花",
            "gift_num": 2,
            "danmu": "测试弹幕",
            "ruid": 123456,
            "award_users": [
                {"uid": 1, "uname": "中奖用户", "face": "https://i0.hdslb.com/f.jpg", "level": 6}
            ],
            "time": 569,
        }

    item = _to_live_lottery_item(_Row())
    assert item.award_num == 5
    assert item.award_image == "https://s1.hdslb.com/prize.png"
    assert (item.require_type, item.require_value) == (2, 10)
    assert (item.join_type, item.gift_num) == (1, 2)
    assert item.danmu == "测试弹幕"
    assert item.ruid == 123456
    assert item.award_users[0].level == 6
    assert item.end_time == int(_Row.last_seen_at.timestamp()) + 569


def test_expired_anchor_still_exposes_derived_end_time():
    """已过期的 anchor 也要回传推导 end_time，否则前端会退回 raw status 误标「进行中」。"""
    import datetime
    import time

    from controller.v1.lotttery_database.bili.LotteryData import _to_live_lottery_item

    seen = datetime.datetime.now() - datetime.timedelta(hours=1)

    class _Row:
        id = 2
        lottery_type = "anchor"
        lottery_id = 16660001
        room_id = 100
        title = "奖品"
        status = 0
        start_time = 0
        end_time = 0
        gift_id = 0
        gift_name = ""
        award_name = "奖品"
        sender_uid = 0
        sender_name = ""
        first_seen_at = seen
        last_seen_at = seen
        raw_json = {"time": 60}

    item = _to_live_lottery_item(_Row())
    assert item.end_time == int(seen.timestamp()) + 60
    assert item.end_time <= int(time.time())
