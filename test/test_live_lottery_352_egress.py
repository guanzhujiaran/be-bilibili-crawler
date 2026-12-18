"""直播 getLotteryInfoWeb 的 -352 出口级换出口单测（内存桩，不联网）。

2026-12-17 事故：自建出口对 Web 接口返回 ``code=-352, message=-352报错,换个ip``，
client 却在同一出口重试 3 次（25h 内 4583 次），且响应体 -352 不降级 slow 池，
导致 gold_box 长期为 0。这里锁定新契约：

1. 出口级 -352 → 换 slow 池出口（一次），不再同出口重试；
2. 请求级 -352（x-rid-result 非 0）→ 不换出口、不重试；
3. 响应体 -352 同样换出口；slow 也失败时保留 Anchor、不中断整轮。
"""

from unittest import mock

import pytest

from Service.GrpcModule.Models.CustomRequestErrorModel import Request352Error
from Service.LiveLottery.client import (
    PATH_LOTTERY_INFO_WEB,
    BiliApiRiskError,
    LiveLotteryClient,
)
from Service.LiveLottery.models import AnchorLottery
from Utils.代理.mdoel.ProxyTier import ProxyTier


def _exit_352(*, request_level: bool, rid_result: str = "0") -> Request352Error:
    err = Request352Error("-352报错,换个ip", -352)
    err.request_level = request_level
    err.rid_result = rid_result
    return err


def _make_client() -> LiveLotteryClient:
    return LiveLotteryClient(egress_mode="auto")


@pytest.mark.asyncio
async def test_exit_level_352_switches_to_slow_pool_once():
    """出口级 -352 换 slow 池一次即返回，不再同出口重试 3 次。"""
    client = _make_client()
    self_built = mock.AsyncMock(side_effect=_exit_352(request_level=False))
    slow = mock.AsyncMock(return_value={"code": 0, "data": {"gold_box": {"id": 7}}})

    with (
        mock.patch.object(client, "_request_by_self_built_exit", self_built),
        mock.patch.object(client, "_request_by_pool_slow", slow),
    ):
        data = await client._request_json(PATH_LOTTERY_INFO_WEB, (("roomid", 1),))

    assert data["code"] == 0
    assert self_built.await_count == 1
    assert slow.await_count == 1


@pytest.mark.asyncio
async def test_request_level_352_never_switches_or_retries():
    """请求级 -352（x-rid-result 非 0）不换出口、不重试，直接抛风控错误。"""
    client = _make_client()
    self_built = mock.AsyncMock(
        side_effect=_exit_352(request_level=True, rid_result="2")
    )
    slow = mock.AsyncMock(return_value={"code": 0, "data": {}})

    with (
        mock.patch.object(client, "_request_by_self_built_exit", self_built),
        mock.patch.object(client, "_request_by_pool_slow", slow),
        pytest.raises(BiliApiRiskError) as exc,
    ):
        await client._request_json(PATH_LOTTERY_INFO_WEB, (("roomid", 1),))

    assert exc.value.request_level is True
    assert exc.value.rid_result == "2"
    assert self_built.await_count == 1
    slow.assert_not_awaited()


@pytest.mark.asyncio
async def test_response_body_352_switches_to_slow_pool():
    """响应体里的 -352 也换出口，而不是直接抛错。"""
    client = _make_client()
    self_built = mock.AsyncMock(
        return_value={"code": -352, "message": "-352报错,换个ip"}
    )
    slow = mock.AsyncMock(return_value={"code": 0, "data": {"gold_box": {"id": 9}}})

    with (
        mock.patch.object(client, "_request_by_self_built_exit", self_built),
        mock.patch.object(client, "_request_by_pool_slow", slow),
    ):
        data = await client._request_json(PATH_LOTTERY_INFO_WEB, (("roomid", 1),))

    assert data["code"] == 0
    assert self_built.await_count == 1
    assert slow.await_count == 1


@pytest.mark.asyncio
async def test_ipv6_mode_does_not_downgrade_on_352():
    """egress_mode=ipv6 时 -352 不降级到 slow 池。"""
    client = LiveLotteryClient(egress_mode="ipv6")
    self_built = mock.AsyncMock(side_effect=_exit_352(request_level=False))
    slow = mock.AsyncMock(return_value={"code": 0, "data": {}})

    with (
        mock.patch.object(client, "_request_by_self_built_exit", self_built),
        mock.patch.object(client, "_request_by_pool_slow", slow),
        pytest.raises(BiliApiRiskError),
    ):
        await client._request_json(PATH_LOTTERY_INFO_WEB, (("roomid", 1),))

    assert self_built.await_count == 1
    slow.assert_not_awaited()


@pytest.mark.asyncio
async def test_collect_snapshot_keeps_anchor_when_web_352_fails():
    """Web 两个出口都 -352 时，Anchor 数据仍保留，单房间失败不中断。"""
    client = _make_client()
    anchor = AnchorLottery(id=123, room_id=42, award_name="天选时刻")
    with (
        mock.patch.object(
            client,
            "check_anchor_lottery",
            mock.AsyncMock(return_value=anchor),
        ),
        mock.patch.object(
            client,
            "get_lottery_info_web",
            mock.AsyncMock(side_effect=BiliApiRiskError(-352, "换个ip", "web")),
        ),
    ):
        snapshot = await client.collect_snapshot(room_id=42)

    assert snapshot.room_id == 42
    assert snapshot.anchor is anchor
    assert snapshot.gold_box is None


@pytest.mark.asyncio
async def test_pool_tier_is_slow_and_no_direct_downgrade():
    """slow 池用 SLOW 档 + pool_only，且未关闭风控冷却。"""
    client = _make_client()
    captured = {}

    async def _fake_request(**kwargs):
        captured.update(kwargs)
        return {"code": 0, "data": {}}

    with (
        mock.patch(
            "Service.LiveLottery.client.prepare_request_data",
            mock.AsyncMock(return_value=(None, {})),
        ),
        mock.patch(
            "Service.LiveLottery.client.request_with_proxy_internal.request_with_proxy",
            _fake_request,
        ),
    ):
        await client._request_by_pool_slow(PATH_LOTTERY_INFO_WEB, (("roomid", 1),))

    conf = captured["request_conf"]
    assert conf.tier is ProxyTier.SLOW
    assert conf.pool_only is True
    assert conf.ignore_risk_cooldown is False
