"""直播抽奖爬虫离线测试：只验证解析、请求链路、风控与任务生成，不访问网络。"""

from __future__ import annotations

import datetime
import json
import time
from unittest.mock import AsyncMock, patch

import pytest

from CONFIG import CONFIG, settings
from dao.commStorageRedisObj import comm_storage_redis_obj
from Models.database_archive.cold_data_archive_models import ColdArchiveTables
from Service.DataArchive.targets import LiveLotteryArchiveTarget
from Service.GetOthersLotDyn.Sql.models import TLiveLottery
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    Request352Error,
    RequestProxyUnavailableError,
)
from Service.BaseCrawler.model.base import WorkerStatus
from Service.LiveLottery.client import (
    BiliApiError,
    BiliApiRiskError,
    LiveLotteryClient,
    LiveLotteryExitQuarantined,
)
from Service.LiveLottery.crawler import LiveLotteryParams, live_lottery_crawler
from Service.LiveLottery.models import (
    AnchorLottery,
    AnchorLotteryAwardUser,
    BiliEnvelope,
    LiveAreaListData,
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


def test_parse_lottery_info_allows_null_popularity() -> None:
    """Web 端无人气红包时 popularity_red_pocket=null，不能因此解析失败。"""
    payload = {
        "code": 0,
        "data": {
            "activity_box": None,
            "anchor": None,
            "red_pocket": None,
            "popularity_red_pocket": None,
        },
    }
    envelope = BiliEnvelope[LotteryInfoData].model_validate(payload)
    assert envelope.ok
    assert envelope.data is not None
    assert envelope.data.popular_red_packets == []
    assert envelope.data.has_any() is False


def test_parse_lottery_info_allows_null_nested_lists() -> None:
    """Web 端嵌套列表字段也可能为 null（award_users / typeB）。"""
    payload = {
        "code": 0,
        "data": {
            "activity_box": {"activity_id": 1, "typeB": None},
            "anchor": {"id": 2, "award_name": "周边", "award_users": None},
            "popularity_red_pocket": None,
        },
    }
    envelope = BiliEnvelope[LotteryInfoData].model_validate(payload)
    assert envelope.data is not None
    assert envelope.data.gold_box is not None
    assert envelope.data.gold_box.rounds == []
    assert envelope.data.anchor is not None
    assert envelope.data.anchor.award_users == []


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
async def test_web_lottery_uses_browser_params_and_wbi_signature() -> None:
    """真实浏览器抓包确认：getLotteryInfoWeb 需 web_location + WBI w_rid/wts。"""
    payload = json.loads(LOTTERY_PAYLOAD)
    request = AsyncMock(return_value=payload)
    received: dict = {}

    async def _fake_wbi(params: dict) -> dict[str, str]:
        received.update(params)
        return {"w_rid": "rid123", "wts": "1797354921"}

    with (
        patch(
            "Service.LiveLottery.client.prepare_request_data",
            AsyncMock(return_value=(object(), {"cookie": "test"})),
        ),
        patch(
            "Service.LiveLottery.client.request_with_proxy_internal.request_with_proxy",
            request,
        ),
        patch("Service.LiveLottery.client.get_wbi_params", _fake_wbi),
    ):
        snapshot = await LiveLotteryClient().get_lottery_info_web(12345)

    assert received == {
        "roomid": 12345,
        "need_guard": "true",
        "web_location": "444.8",
    }
    assert request.call_args.kwargs["params"] == (
        ("roomid", 12345),
        ("need_guard", "true"),
        ("web_location", "444.8"),
        ("w_rid", "rid123"),
        ("wts", "1797354921"),
    )
    assert snapshot.room_id == 12345


@pytest.mark.asyncio
async def test_web_lottery_request_level_352_is_not_retried_or_quarantined() -> None:
    """请求级 -352（签名/参数）：不重试、不换 slow 池、不隔离出口、不触发熔断。"""
    client = LiveLotteryClient(egress_mode="auto")
    slow = AsyncMock()
    direct = AsyncMock()
    err = Request352Error("code=-352", -352)
    err.request_level = True
    self_built = AsyncMock(side_effect=err)

    async def _fake_wbi(_params: dict) -> dict[str, str]:
        return {"w_rid": "rid", "wts": "wts"}

    with (
        patch.object(client, "_request_by_self_built_exit", self_built),
        patch.object(client, "_request_by_pool_slow", slow),
        patch.object(client, "_request_direct", direct),
        patch("Service.LiveLottery.client.get_wbi_params", _fake_wbi),
        pytest.raises(BiliApiRiskError),
    ):
        await client.get_lottery_info_web(12345)
    assert self_built.await_count == 1
    slow.assert_not_awaited()
    direct.assert_not_awaited()


@pytest.mark.asyncio
async def test_web_lottery_exit_level_352_retries_then_succeeds() -> None:
    """出口/Cookie 级 -352：有限退避重试（换 Cookie）可恢复 code=0。"""
    client = LiveLotteryClient(egress_mode="auto")
    payload = json.loads(LOTTERY_PAYLOAD)
    self_built = AsyncMock(
        side_effect=[Request352Error("code=-352", -352), payload]
    )

    async def _fake_wbi(_params: dict) -> dict[str, str]:
        return {"w_rid": "rid", "wts": "wts"}

    with (
        patch.object(client, "_request_by_self_built_exit", self_built),
        patch("Service.LiveLottery.client.get_wbi_params", _fake_wbi),
    ):
        snapshot = await client.get_lottery_info_web(12345)
    assert self_built.await_count == 2
    assert snapshot.room_id == 12345


@pytest.mark.asyncio
async def test_web_lottery_412_then_slow_352_is_not_quarantine() -> None:
    client = LiveLotteryClient(egress_mode="auto")
    direct = AsyncMock()

    async def _fake_wbi(_params: dict) -> dict[str, str]:
        return {"w_rid": "rid", "wts": "wts"}

    with (
        patch.object(
            client,
            "_request_by_self_built_exit",
            AsyncMock(return_value={"code": 412, "message": "too frequent"}),
        ),
        patch.object(
            client,
            "_request_by_pool_slow",
            AsyncMock(side_effect=Request352Error("slow -352", -352)),
        ),
        patch.object(client, "_request_direct", direct),
        patch("Service.LiveLottery.client.get_wbi_params", _fake_wbi),
        pytest.raises(BiliApiRiskError),
    ):
        await client.get_lottery_info_web(12345)
    direct.assert_not_awaited()


def test_request_level_352_header_classification() -> None:
    from Utils.代理.redisProxyRequest.RedisRequestProxy import _is_request_level_352

    class _Resp:
        def __init__(self, headers):
            self.headers = headers

    assert _is_request_level_352(_Resp({"x-rid-result": "1"})) is True
    assert _is_request_level_352(_Resp({"x-rid-result": "2"})) is True
    assert _is_request_level_352(_Resp({"x-rid-result": "0"})) is False
    assert _is_request_level_352(_Resp({})) is False


@pytest.mark.asyncio
async def test_request_level_352_does_not_cool_proxy_prefix(monkeypatch) -> None:
    """请求级 -352 不调 handle_proxy_352 / note_352，避免把所有代理前缀冷却 7200s。"""
    from Utils.代理.数据库操作.SqlAlcheyObj.ProxyModel import ProxyTab
    from Utils.代理.mdoel.RequestConf import RequestConf
    from Utils.代理.redisProxyRequest import RedisRequestProxy as proxy_mod

    class _Resp:
        status_code = 200
        text = '{"code":-352,"message":"-352","ttl":1}'
        headers = {
            "x-rid-result": "1",
            "x-bili-gaia-vvoucher": "voucher-test",
        }
        url = type("U", (), {"host": "api.live.bilibili.com"})()
        request = type("R", (), {"headers": {"user-agent": "test-ua"}})()

        def json(self):
            return json.loads(self.text)

    class _FakeHttpx:
        async def request(self, **kwargs):
            return _Resp()

    calls: list[str] = []

    class _FakeCookie:
        def note_352(self, prefix):
            calls.append("note_352")
            return 1

    async def _hp352(*args, **kwargs):
        calls.append("handle_proxy_352")

    async def _hp_fail(*args, **kwargs):
        calls.append("handle_proxy_request_fail")

    monkeypatch.setattr(proxy_mod, "my_async_httpx", _FakeHttpx())
    monkeypatch.setattr(proxy_mod, "handle_proxy_352", _hp352)
    monkeypatch.setattr(proxy_mod, "handle_proxy_request_fail", _hp_fail)
    monkeypatch.setattr(
        proxy_mod, "note_failed_proxy", lambda key: calls.append("note_failed")
    )

    proxy = ProxyTab(
        proxy_id=2,
        proxy={"http": "http://1.2.3.4:8080", "https": "http://1.2.3.4:8080"},
        status=0,
        update_ts=0,
        score=0,
        add_ts=0,
        success_times=0,
        zhihu_status=0,
        computed_proxy_str="http://1.2.3.4:8080",
    )
    rwp = proxy_mod.RequestWithProxy()
    with pytest.raises(Request352Error) as exc_info:
        await rwp._dispatch_request(
            proxy=proxy,
            proxy_key="http://1.2.3.4:8080",
            request_conf=RequestConf(),
            cookie_data=_FakeCookie(),
            method="GET",
            url="https://api.live.bilibili.com/xlive/lottery-interface/v1/lottery/getLotteryInfoWeb",
            headers={"referer": "https://live.bilibili.com/1"},
        )
    assert calls == []
    assert getattr(exc_info.value, "request_level", False) is True


@pytest.mark.asyncio
async def test_crawler_generates_room_tasks_from_config() -> None:
    original_source = CONFIG.live_lottery.room_source
    original = CONFIG.live_lottery.room_ids
    CONFIG.live_lottery.room_source = "manual"
    CONFIG.live_lottery.room_ids = [12345, 67890]
    try:
        params = [item async for item in live_lottery_crawler.key_params_gen()]
    finally:
        CONFIG.live_lottery.room_ids = original
        CONFIG.live_lottery.room_source = original_source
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
        "data": [{"roomid": 12345, "uid": 999, "title": "直播间"}, {"roomid": 0}],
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
    assert areas == (LiveAreaRef(id=0, parent_id=1, name="网游"),)
    assert rooms == (12345,)
    assert request.call_args.kwargs["params"] == (
        ("parent_area_id", 1),
        ("cate_id", 0),
        ("area_id", 0),
        ("sort_type", "online"),
        ("page", 1),
        ("page_size", 30),
    )


@pytest.mark.asyncio
async def test_client_area_rooms_parses_real_bare_array_response() -> None:
    """回归（2026-12-13 生产）：``getRoomList`` 的 ``data`` 是裸数组，没有 list/has_more。

    生产现场报错 ``BiliEnvelope[LiveRoomListData]`` ValidationError：模型按
    ``{"list": [...], "has_more": 0}`` 建模，真实响应却是 ``data: [{roomid, ...}]``，
    导致 area 模式的任务生成器直接异常。这里用真实响应字段做回归。
    """
    rooms_payload = {
        "code": 0,
        "msg": "success",
        "data": [
            {
                "roomid": 1963694675,
                "uid": 32831913,
                "title": "硕士毕业回北大-改答辩PPT",
                "uname": "某UP主",
                "online": 27154,
                "area_id": 371,
                "parent_area_id": 9,
                "area_name": "虚拟日常",
                "parent_area_name": "虚拟主播",
                "live_status": 1,
                "link": "https://live.bilibili.com/1963694675",
                "cover": "https://i0.hdslb.com/bfs/xxx.jpg",
                "pendant_info": None,
            },
            {
                "roomid": 1234,
                "uid": 0,
                "title": "无uid房间",
                "online": 3,
            },
        ],
    }
    request = AsyncMock(return_value=rooms_payload)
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
        rooms = await LiveLotteryClient().list_area_rooms(
            9, 371, page=1, page_size=30, sort_type="online"
        )
    assert rooms == (1963694675, 1234)
    assert request.call_args.kwargs["params"] == (
        ("parent_area_id", 9),
        ("cate_id", 0),
        ("area_id", 371),
        ("sort_type", "online"),
        ("page", 1),
        ("page_size", 30),
    )


def test_list_areas_flatten_returns_main_areas_only() -> None:
    """``getAreaList`` 只取一级主分区：跳过「推荐」聚合组，子分区不再逐页遍历。

    2026-12-16 实测：13 个一级主分区（id>0）各带一个 ``id=0「全部XX」`` 子分区；
    ``getRoomList(parent_area_id=主分区, area_id=0)`` 返回该主分区下全部子分区房间。
    「推荐」组 ``id=0`` 的 area_list 只是其它主分区热门子集的跨组重复。
    """
    payload = {
        "code": 0,
        "data": {
            "list": [
                {
                    "id": 0,
                    "name": "推荐",
                    "area_list": [
                        {"id": 145, "parent_id": 1, "name": "颜值"},
                        {"id": 86, "parent_id": 2, "name": "英雄联盟"},
                    ],
                },
                {
                    "id": 2,
                    "name": "网游",
                    "area_list": [
                        {"id": 0, "parent_id": 2, "name": "全部网游"},
                        {"id": 86, "parent_id": 2, "name": "英雄联盟"},
                    ],
                },
                {
                    "id": 3,
                    "name": "手游",
                    "area_list": [
                        {"id": 0, "parent_id": 3, "name": "全部手游"},
                        {"id": 35, "parent_id": 3, "name": "王者荣耀"},
                    ],
                },
            ]
        },
    }
    envelope = BiliEnvelope[LiveAreaListData].model_validate(payload)
    assert envelope.data is not None
    assert envelope.data.flatten() == (
        LiveAreaRef(id=0, parent_id=2, name="网游"),
        LiveAreaRef(id=0, parent_id=3, name="手游"),
    )


@pytest.mark.asyncio
async def test_client_site_rooms_uses_full_site_query() -> None:
    rooms_payload = {
        "code": 0,
        "data": [{"roomid": 12345, "uid": 999, "title": "直播间"}, {"roomid": 0}],
    }
    request = AsyncMock(return_value=rooms_payload)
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
        rooms = await LiveLotteryClient().list_site_rooms(page=2, page_size=99)
    assert rooms == (12345,)
    assert request.call_args.kwargs["params"] == (
        ("parent_area_id", 0),
        ("cate_id", 0),
        ("area_id", 0),
        ("sort_type", "online"),
        ("page", 2),
        ("page_size", 99),
    )


@pytest.mark.asyncio
async def test_collect_snapshot_keeps_anchor_when_web_is_risk_controlled() -> None:
    client = LiveLotteryClient()
    anchor = AnchorLottery(id=16658957, room_id=12345, award_name="粉丝团灯牌")
    with (
        patch.object(
            client, "check_anchor_lottery", AsyncMock(return_value=anchor)
        ),
        patch.object(
            client,
            "get_lottery_info_web",
            AsyncMock(side_effect=BiliApiRiskError(-352, "-352", "/web")),
        ),
    ):
        snapshot = await client.collect_snapshot(12345)
    assert snapshot.room_id == 12345
    assert snapshot.anchor is anchor
    assert snapshot.gold_box is None
    assert snapshot.red_packet is None


@pytest.mark.asyncio
async def test_crawler_site_room_source_respects_max_rooms() -> None:
    original = (
        CONFIG.live_lottery.room_source,
        CONFIG.live_lottery.room_ids,
        CONFIG.live_lottery.max_rooms,
        CONFIG.live_lottery.site_room_page_size,
    )
    CONFIG.live_lottery.room_source = "site"
    CONFIG.live_lottery.room_ids = []
    CONFIG.live_lottery.max_rooms = 2
    CONFIG.live_lottery.site_room_page_size = 99
    try:
        with patch.object(live_lottery_crawler, "_client") as client:
            client.list_site_rooms = AsyncMock(side_effect=[(12345, 67890, 111), ()])
            params = [item async for item in live_lottery_crawler.key_params_gen()]
    finally:
        (
            CONFIG.live_lottery.room_source,
            CONFIG.live_lottery.room_ids,
            CONFIG.live_lottery.max_rooms,
            CONFIG.live_lottery.site_room_page_size,
        ) = original
    assert [item.room_id for item in params] == [12345, 67890]


@pytest.mark.asyncio
async def test_client_auto_uses_slow_pool_when_ipv6_unavailable() -> None:
    """专线不可用：改走 slow 代理池换 IP，不再降级直连（服务器 IP 必 412）。"""
    client = LiveLotteryClient(egress_mode="auto")
    direct = AsyncMock()
    slow = AsyncMock(return_value={"code": 0, "data": [{"roomid": 12345}]})
    with (
        patch.object(
            client,
            "_request_by_self_built_exit",
            AsyncMock(side_effect=RequestProxyUnavailableError("ipv6 down")),
        ),
        patch.object(client, "_request_by_pool_slow", slow),
        patch.object(client, "_request_direct", direct),
    ):
        rooms = await client.list_site_rooms(page=1, page_size=99)
    assert rooms == (12345,)
    slow.assert_awaited_once()
    direct.assert_not_awaited()


@pytest.mark.asyncio
async def test_client_ipv6_mode_does_not_fall_back_to_direct() -> None:
    client = LiveLotteryClient(egress_mode="ipv6")
    direct = AsyncMock()
    with (
        patch.object(
            client,
            "_request_by_self_built_exit",
            AsyncMock(side_effect=RequestProxyUnavailableError("ipv6 down")),
        ),
        patch.object(client, "_request_direct", direct),
        pytest.raises(RequestProxyUnavailableError),
    ):
        await client.list_site_rooms(page=1, page_size=99)
    direct.assert_not_awaited()


@pytest.mark.asyncio
async def test_client_auto_retries_on_slow_pool_when_exit_quarantined() -> None:
    """专线在风控冷却中：换 slow 代理池重试成功，不降级直连、也不硬穿冷却。"""
    client = LiveLotteryClient(egress_mode="auto")
    direct = AsyncMock()
    slow = AsyncMock(return_value={"code": 0, "data": [{"roomid": 12345}]})
    cooling_error = RequestProxyUnavailableError(
        "自建出口前缀在风控域 web:live_lottery 处于风控冷却中（剩余 3600s）",
        reason=RequestProxyUnavailableError.REASON_LOCAL_EXIT_ONLY,
        retry_after_ts=int(time.time()) + 3600,
    )
    with (
        patch.object(
            client,
            "_request_by_self_built_exit",
            AsyncMock(side_effect=cooling_error),
        ),
        patch.object(client, "_request_by_pool_slow", slow),
        patch.object(client, "_request_direct", direct),
    ):
        rooms = await client.list_site_rooms(page=1)
    assert rooms == (12345,)
    slow.assert_awaited_once()
    direct.assert_not_awaited()


@pytest.mark.asyncio
async def test_client_auto_retries_412_on_slow_pool() -> None:
    """专线返回 code=412（请求太频繁）：换 slow 代理池重试，不降级直连。"""
    client = LiveLotteryClient(egress_mode="auto")
    direct = AsyncMock()
    slow = AsyncMock(return_value={"code": 0, "data": [{"roomid": 12345}]})
    with (
        patch.object(
            client,
            "_request_by_self_built_exit",
            AsyncMock(return_value={"code": 412, "message": "too frequent"}),
        ),
        patch.object(client, "_request_by_pool_slow", slow),
        patch.object(client, "_request_direct", direct),
    ):
        rooms = await client.list_site_rooms(page=1)
    assert rooms == (12345,)
    slow.assert_awaited_once()
    direct.assert_not_awaited()


@pytest.mark.asyncio
async def test_client_skips_room_when_slow_pool_also_returns_412() -> None:
    """换 IP 后 slow 仍 412：交回爬虫快速跳过，不继续给接口加压。"""
    client = LiveLotteryClient(egress_mode="auto")
    direct = AsyncMock()
    with (
        patch.object(
            client,
            "_request_by_self_built_exit",
            AsyncMock(return_value={"code": 412, "message": "too frequent"}),
        ),
        patch.object(
            client,
            "_request_by_pool_slow",
            AsyncMock(return_value={"code": 412, "message": "still frequent"}),
        ),
        patch.object(client, "_request_direct", direct),
        pytest.raises(LiveLotteryExitQuarantined),
    ):
        await client.list_site_rooms(page=1)
    direct.assert_not_awaited()


@pytest.mark.asyncio
async def test_anchor_check_throttled_per_room(monkeypatch) -> None:
    """同一房间 Anchor/Check 在 600s 窗口内只打一次；开奖回查可绕过。"""
    client = LiveLotteryClient()
    anchor = AnchorLottery(id=16658957, room_id=12345, award_name="粉丝团灯牌")
    store: dict[str, str] = {}

    async def _get(key):
        return store.get(str(key))

    async def _setex(key, value, ttl):
        assert ttl == CONFIG.live_lottery.anchor_check_interval_seconds
        store[str(key)] = str(value)
        return True

    monkeypatch.setattr(comm_storage_redis_obj, "get_val", _get)
    monkeypatch.setattr(comm_storage_redis_obj, "set_val_with_ttl", _setex)
    fetch = AsyncMock(return_value=anchor)
    with patch.object(client, "_fetch_optional", fetch):
        assert await client.check_anchor_lottery(12345) is anchor
        assert await client.check_anchor_lottery(12345) is None
        # 开奖回查显式绕过节流
        assert await client.check_anchor_lottery(12345, throttled=False) is anchor
    assert fetch.await_count == 2


@pytest.mark.asyncio
async def test_collect_snapshot_keeps_web_when_anchor_fails() -> None:
    """Anchor/Check 是可选来源：412 失败不得中断 Web 数据的采集与落库。"""
    client = LiveLotteryClient()
    envelope = BiliEnvelope[LotteryInfoData].model_validate(json.loads(LOTTERY_PAYLOAD))
    assert envelope.data is not None
    web = LotterySnapshot.from_data(12345, envelope.data, now=1)
    with (
        patch.object(
            client,
            "check_anchor_lottery",
            AsyncMock(
                side_effect=BiliApiError(
                    412, "Anchor/Check: code=412", "/Anchor/Check"
                )
            ),
        ),
        patch.object(client, "get_lottery_info_web", AsyncMock(return_value=web)),
    ):
        snapshot = await client.collect_snapshot(12345)
    assert snapshot.room_id == 12345
    assert snapshot.gold_box is not None
    assert snapshot.anchor is not None  # Web 响应里也带 anchor，仍应保留


@pytest.mark.asyncio
async def test_handle_fetch_skips_quarantined_room_and_breaks_round() -> None:
    """专线被隔离时快速跳过房间（不重试），连续多次后熔断本轮。"""
    original_threshold = CONFIG.live_lottery.risk_cooldown_round_break_threshold
    CONFIG.live_lottery.risk_cooldown_round_break_threshold = 2
    live_lottery_crawler._quarantine_skip_streak = 0
    live_lottery_crawler._round_quarantine_open = False
    try:
        with (
            patch.object(live_lottery_crawler, "_client") as client,
            patch.object(live_lottery_crawler, "_save_snapshot", AsyncMock()) as save,
        ):
            client.collect_snapshot = AsyncMock(
                side_effect=LiveLotteryExitQuarantined(
                    "专线隔离中", retry_after_ts=123
                )
            )
            first = await live_lottery_crawler.handle_fetch(
                LiveLotteryParams(room_id=1)
            )
            second = await live_lottery_crawler.handle_fetch(
                LiveLotteryParams(room_id=2)
            )
        assert first is WorkerStatus.nullData
        assert second is WorkerStatus.nullData
        assert live_lottery_crawler._round_quarantine_open is True
        save.assert_not_awaited()
    finally:
        CONFIG.live_lottery.risk_cooldown_round_break_threshold = original_threshold
        live_lottery_crawler._quarantine_skip_streak = 0
        live_lottery_crawler._round_quarantine_open = False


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
            "Service.LiveLottery.crawler.comm_storage_redis_obj.set_val_with_ttl",
            AsyncMock(),
        ) as save,
        patch(
            "Service.LiveLottery.crawler.live_lottery_sql_helper.upsert_snapshot",
            AsyncMock(return_value=4),
        ) as db,
    ):
        client.collect_snapshot = AsyncMock(return_value=snapshot)
        status = await live_lottery_crawler.handle_fetch(LiveLotteryParams(room_id=12345))

    assert status is not None
    assert save.call_args.args[0] == f"{CONFIG.live_lottery.redis_key_prefix}12345"
    assert save.call_args.args[2] == CONFIG.live_lottery.snapshot_ttl_seconds
    assert CONFIG.live_lottery.snapshot_ttl_seconds > 0
    assert db.await_args.args[0].room_id == 12345


@pytest.mark.asyncio
async def test_crawler_maps_risk_error_to_framework_error() -> None:
    failing = AsyncMock(side_effect=BiliApiRiskError(-352, "-352", "/path"))
    with (
        patch.object(live_lottery_crawler, "_client") as client,
        pytest.raises(Request352Error),
    ):
        client.collect_snapshot = failing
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


# ---------------------------------------------------------------------------
# area 模式：在播房间快照的定期刷新（下播房间不再爬）
# ---------------------------------------------------------------------------


def _reset_live_room_snapshot() -> None:
    """清掉常驻爬虫实例上的房间快照与内存游标（用例之间互不影响）。"""
    live_lottery_crawler._live_rooms = ()
    live_lottery_crawler._live_rooms_at = 0.0
    live_lottery_crawler._live_rooms_source = ""
    live_lottery_crawler._cursor_rooms = set()
    live_lottery_crawler._cursor_loaded = False
    live_lottery_crawler._cursor_source = ""


@pytest.fixture(autouse=True)
def _fake_live_cursor_redis(monkeypatch):
    """把游标用到的 Redis 集合方法替换为内存实现，测试不访问真实 Redis。"""
    from Service.LiveLottery import crawler as crawler_module

    store: dict[str, set[str]] = {}

    async def _smembers(key):
        return set(store.get(key, set()))

    async def _sadd(key, *values):
        bucket = store.setdefault(key, set())
        added = 0
        for value in values:
            text = str(value)
            if text not in bucket:
                bucket.add(text)
                added += 1
        return added

    async def _expire(key, seconds):
        return True

    async def _del(key):
        store.pop(key, None)

    async def _get(key):
        return store.get(f"str:{key}")

    async def _set_ttl(key, value, ttl_seconds):
        store[f"str:{key}"] = value
        return True

    monkeypatch.setattr(crawler_module.comm_storage_redis_obj, "smembers", _smembers)
    monkeypatch.setattr(crawler_module.comm_storage_redis_obj, "sadd", _sadd)
    monkeypatch.setattr(crawler_module.comm_storage_redis_obj, "expire", _expire)
    monkeypatch.setattr(crawler_module.comm_storage_redis_obj, "del_val", _del)
    monkeypatch.setattr(crawler_module.comm_storage_redis_obj, "get_val", _get)
    monkeypatch.setattr(
        crawler_module.comm_storage_redis_obj, "set_val_with_ttl", _set_ttl
    )
    _reset_live_room_snapshot()
    yield store


@pytest.mark.asyncio
async def test_cursor_resumes_after_round_cancelled(_fake_live_cursor_redis):
    """cron 杀旧开新后，下一轮从游标位置继续，而不是从快照头部重来。"""
    original = (
        CONFIG.live_lottery.room_source,
        CONFIG.live_lottery.room_ids,
        CONFIG.live_lottery.cursor_enabled,
    )
    CONFIG.live_lottery.room_source = "site"
    CONFIG.live_lottery.room_ids = []
    CONFIG.live_lottery.cursor_enabled = True
    try:
        with (
            patch.object(
                live_lottery_crawler,
                "_live_room_snapshot",
                AsyncMock(return_value=(1, 2, 3, 4)),
            ),
            patch.object(live_lottery_crawler, "_snapshot_expired", return_value=False),
        ):
            first: list[int] = []
            generator = live_lottery_crawler.key_params_gen()
            async for item in generator:
                first.append(item.room_id)
                if len(first) == 2:
                    await generator.aclose()
                    break
            second = [
                item.room_id async for item in live_lottery_crawler.key_params_gen()
            ]
    finally:
        (
            CONFIG.live_lottery.room_source,
            CONFIG.live_lottery.room_ids,
            CONFIG.live_lottery.cursor_enabled,
        ) = original
        _reset_live_room_snapshot()

    assert first == [1, 2]
    assert second == [3, 4], "被取消后下一轮应从游标位置继续"


@pytest.mark.asyncio
async def test_cursor_resets_when_coverage_reaches_threshold(_fake_live_cursor_redis):
    """游标覆盖当前快照 >= 阈值时重置，开启新一轮。"""
    original = (
        CONFIG.live_lottery.room_source,
        CONFIG.live_lottery.room_ids,
        CONFIG.live_lottery.cursor_enabled,
        CONFIG.live_lottery.cursor_reset_ratio,
    )
    CONFIG.live_lottery.room_source = "site"
    CONFIG.live_lottery.room_ids = []
    CONFIG.live_lottery.cursor_enabled = True
    CONFIG.live_lottery.cursor_reset_ratio = 0.95
    try:
        with (
            patch.object(
                live_lottery_crawler,
                "_live_room_snapshot",
                AsyncMock(return_value=(1, 2, 3, 4)),
            ),
            patch.object(live_lottery_crawler, "_snapshot_expired", return_value=False),
        ):
            await comm_storage_redis_obj.sadd(live_lottery_crawler._cursor_key(), 1, 2, 3, 4)
            rooms = [
                item.room_id async for item in live_lottery_crawler.key_params_gen()
            ]
    finally:
        (
            CONFIG.live_lottery.room_source,
            CONFIG.live_lottery.room_ids,
            CONFIG.live_lottery.cursor_enabled,
            CONFIG.live_lottery.cursor_reset_ratio,
        ) = original
        _reset_live_room_snapshot()

    assert rooms == [1, 2, 3, 4], "覆盖率达阈值后应重置并重新开始一轮"


@pytest.mark.asyncio
async def test_cursor_cleared_after_round_complete(_fake_live_cursor_redis):
    """一轮 pending 耗尽后游标清空，下一轮从最新快照头部开始。"""
    original = (
        CONFIG.live_lottery.room_source,
        CONFIG.live_lottery.room_ids,
        CONFIG.live_lottery.cursor_enabled,
    )
    CONFIG.live_lottery.room_source = "site"
    CONFIG.live_lottery.room_ids = []
    CONFIG.live_lottery.cursor_enabled = True
    try:
        with (
            patch.object(
                live_lottery_crawler,
                "_live_room_snapshot",
                AsyncMock(return_value=(1, 2)),
            ),
            patch.object(live_lottery_crawler, "_snapshot_expired", return_value=False),
        ):
            rooms = [
                item.room_id async for item in live_lottery_crawler.key_params_gen()
            ]
            remaining = _fake_live_cursor_redis.get(live_lottery_crawler._cursor_key(), set())
    finally:
        (
            CONFIG.live_lottery.room_source,
            CONFIG.live_lottery.room_ids,
            CONFIG.live_lottery.cursor_enabled,
        ) = original
        _reset_live_room_snapshot()

    assert rooms == [1, 2]
    assert remaining == set(), "一轮跑完后应清空游标"


@pytest.mark.asyncio
async def test_area_room_source_prunes_offline_rooms_on_refresh() -> None:
    """刷新后已下播的房间要从待爬队列里剔除，新开播的房间要补进来。"""
    original = (
        CONFIG.live_lottery.room_source,
        CONFIG.live_lottery.room_ids,
        CONFIG.live_lottery.max_areas,
        CONFIG.live_lottery.max_pages_per_area,
        CONFIG.live_lottery.room_refresh_seconds,
    )
    CONFIG.live_lottery.room_source = "area"
    CONFIG.live_lottery.room_ids = []
    CONFIG.live_lottery.max_areas = 1
    CONFIG.live_lottery.max_pages_per_area = 2
    CONFIG.live_lottery.room_refresh_seconds = 1
    _reset_live_room_snapshot()
    try:
        with patch.object(live_lottery_crawler, "_client") as client:
            client.list_areas = AsyncMock(
                return_value=(LiveAreaRef(id=101, parent_id=1, name="LOL"),)
            )
            # 第 1 次枚举 1/2/3 在播；刷新时 2 已下播、4 新开播
            client.list_area_rooms = AsyncMock(
                side_effect=[(1, 2, 3), (), (3, 4), ()]
            )
            # 调用序列：1=首次枚举（空快照必须发现）、2=产出房间1前、3=房间2前（触发刷新）
            expired_calls = {"n": 0}

            def _expired() -> bool:
                expired_calls["n"] += 1
                return expired_calls["n"] in (1, 3)

            live_lottery_crawler._snapshot_expired = _expired
            params = [
                item.room_id async for item in live_lottery_crawler.key_params_gen()
            ]
            refreshes = client.list_area_rooms.await_count
    finally:
        (
            CONFIG.live_lottery.room_source,
            CONFIG.live_lottery.room_ids,
            CONFIG.live_lottery.max_areas,
            CONFIG.live_lottery.max_pages_per_area,
            CONFIG.live_lottery.room_refresh_seconds,
        ) = original
        del live_lottery_crawler._snapshot_expired
        _reset_live_room_snapshot()

    assert params == [1, 3, 4], "下播的 2 不应再被爬，新开播的 4 应补进来"
    assert refreshes == 4, "两次枚举各两次分页请求（第 2 页为空，用于终止翻页）"


@pytest.mark.asyncio
async def test_area_discovery_skips_missing_area() -> None:
    """单个分区 404（「这个分区不存在啦」）只跳过该分区，不能中断整轮枚举。"""
    original = (
        CONFIG.live_lottery.room_source,
        CONFIG.live_lottery.room_ids,
        CONFIG.live_lottery.max_areas,
        CONFIG.live_lottery.max_pages_per_area,
        CONFIG.live_lottery.room_refresh_seconds,
    )
    CONFIG.live_lottery.room_source = "area"
    CONFIG.live_lottery.room_ids = []
    CONFIG.live_lottery.max_areas = 0
    CONFIG.live_lottery.max_pages_per_area = 2
    CONFIG.live_lottery.room_refresh_seconds = 0
    _reset_live_room_snapshot()
    try:
        with patch.object(live_lottery_crawler, "_client") as client:
            client.list_areas = AsyncMock(
                return_value=(
                    LiveAreaRef(id=301000, parent_id=301, name="已下线分区"),
                    LiveAreaRef(id=101, parent_id=1, name="LOL"),
                )
            )

            async def _rooms(parent_area_id, area_id, **kwargs):
                if area_id == 301000:
                    raise BiliApiError(404, "这个分区不存在啦", "/room/v1/Area/getRoomList")
                return (5, 6) if kwargs["page"] == 1 else ()

            client.list_area_rooms = _rooms
            params = [
                item.room_id async for item in live_lottery_crawler.key_params_gen()
            ]
    finally:
        (
            CONFIG.live_lottery.room_source,
            CONFIG.live_lottery.room_ids,
            CONFIG.live_lottery.max_areas,
            CONFIG.live_lottery.max_pages_per_area,
            CONFIG.live_lottery.room_refresh_seconds,
        ) = original
        _reset_live_room_snapshot()

    assert params == [5, 6], "失效分区不能把整轮枚举打断"


@pytest.mark.asyncio
async def test_live_room_snapshot_reused_within_ttl() -> None:
    """TTL 内的下一轮直接复用快照，不再重复枚举（area 全量枚举约 100 秒）。"""
    original = (
        CONFIG.live_lottery.room_source,
        CONFIG.live_lottery.room_ids,
        CONFIG.live_lottery.max_areas,
        CONFIG.live_lottery.max_pages_per_area,
        CONFIG.live_lottery.room_refresh_seconds,
    )
    CONFIG.live_lottery.room_source = "area"
    CONFIG.live_lottery.room_ids = []
    CONFIG.live_lottery.max_areas = 1
    CONFIG.live_lottery.max_pages_per_area = 1
    CONFIG.live_lottery.room_refresh_seconds = 900
    _reset_live_room_snapshot()
    try:
        with patch.object(live_lottery_crawler, "_client") as client:
            client.list_areas = AsyncMock(
                return_value=(LiveAreaRef(id=101, parent_id=1, name="LOL"),)
            )
            client.list_area_rooms = AsyncMock(side_effect=[(7, 8), ()])
            first = [
                item.room_id async for item in live_lottery_crawler.key_params_gen()
            ]
            calls_after_first = client.list_area_rooms.await_count
            second = [
                item.room_id async for item in live_lottery_crawler.key_params_gen()
            ]
            calls_after_second = client.list_area_rooms.await_count
    finally:
        (
            CONFIG.live_lottery.room_source,
            CONFIG.live_lottery.room_ids,
            CONFIG.live_lottery.max_areas,
            CONFIG.live_lottery.max_pages_per_area,
            CONFIG.live_lottery.room_refresh_seconds,
        ) = original
        _reset_live_room_snapshot()

    assert first == [7, 8] and second == [7, 8]
    assert calls_after_second == calls_after_first, "TTL 内不应重复枚举"


@pytest.mark.asyncio
async def test_award_check_records_winners_and_throttles(_fake_live_cursor_redis):
    """到点复查 Anchor/Check，中奖时回写 award_users；同一 lottery 在 TTL 内不重复请求。"""
    from Service.LiveLottery.repository import PendingAwardCheck

    pending = PendingAwardCheck(lottery_id=11, room_id=22, status=0)
    anchor = AnchorLottery(
        id=11,
        lot_status=2,
        award_users=[AnchorLotteryAwardUser(uid=3, uname="winner", face="")],
    )
    with (
        patch(
            "Service.LiveLottery.crawler.live_lottery_sql_helper.list_pending_award_checks",
            AsyncMock(return_value=[pending]),
        ),
        patch(
            "Service.LiveLottery.crawler.live_lottery_sql_helper.update_anchor_award",
            AsyncMock(return_value=1),
        ) as update_award,
        patch(
            "Service.LiveLottery.crawler.live_lottery_sql_helper.list_awarded_without_levels",
            AsyncMock(return_value=[]),
        ),
        patch.object(live_lottery_crawler, "_client") as client,
    ):
        client.check_anchor_lottery = AsyncMock(return_value=anchor)
        client.get_user_level = AsyncMock(return_value=6)
        await live_lottery_crawler._refresh_finished_awards()
        await live_lottery_crawler._refresh_finished_awards()

    assert update_award.await_count == 1, "同一 lottery 在节流 TTL 内不应重复回写"
    assert client.check_anchor_lottery.await_count == 1, "节流后不应重复请求 Check"


@pytest.mark.asyncio
async def test_award_check_skips_not_awarded(_fake_live_cursor_redis):
    """Check 仍未开奖（status=0 且无 award_users）时不回写、保留待复查。"""
    from Service.LiveLottery.repository import PendingAwardCheck

    pending = PendingAwardCheck(lottery_id=12, room_id=23, status=0)
    anchor = AnchorLottery(id=12, lot_status=0, award_users=[])
    with (
        patch(
            "Service.LiveLottery.crawler.live_lottery_sql_helper.list_pending_award_checks",
            AsyncMock(return_value=[pending]),
        ),
        patch(
            "Service.LiveLottery.crawler.live_lottery_sql_helper.update_anchor_award",
            AsyncMock(return_value=1),
        ) as update_award,
        patch(
            "Service.LiveLottery.crawler.live_lottery_sql_helper.list_awarded_without_levels",
            AsyncMock(return_value=[]),
        ),
        patch.object(live_lottery_crawler, "_client") as client,
    ):
        client.check_anchor_lottery = AsyncMock(return_value=anchor)
        client.get_user_level = AsyncMock(return_value=6)
        await live_lottery_crawler._refresh_finished_awards()

    assert update_award.await_count == 0
