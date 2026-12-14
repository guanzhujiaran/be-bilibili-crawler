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
