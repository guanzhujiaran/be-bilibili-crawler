"""空间动态发布时间戳为空时的回归用例。

``__add_space_card_to_db`` 改为返回 ``(ret_list, time_list)`` 后，
空 items / 全置顶 / 解析异常都会返回空 ``time_list``；
此前循环结束后的 ``time_list[-1]`` 会抛 ``IndexError``。
这里覆盖上述三条路径：不抛异常、正常收尾、不误报「动态数量过少」。
"""

import datetime
from unittest.mock import AsyncMock

import pytest

import Service.GetOthersLotDyn.fetcher.space_dynamic_fetcher as fetcher_module
from Service.GetOthersLotDyn.Sql.models import TLotuserinfo
from Service.GetOthersLotDyn.Sql.sql_helper import SqlHelper
from Service.GetOthersLotDyn.fetcher.space_dynamic_fetcher import BiliSpaceUserItem
from log.base_log import get_others_lot_logger

_UID = 123456


@pytest.fixture
def log_messages():
    """收集 get_others_lot_logger 的日志文本"""
    messages: list[str] = []
    sink_id = get_others_lot_logger.add(
        lambda message: messages.append(message.record["message"]),
        level="DEBUG",
    )
    yield messages
    get_others_lot_logger.remove(sink_id)


def _make_item(
    dynamic_id: int,
    *,
    pub_ts: int = 1700000000,
    pinned: bool = False,
    dynamic_type: str = "DYNAMIC_TYPE_FORWARD",
) -> dict:
    modules: dict = {"module_author": {"name": "tester", "pub_ts": pub_ts}}
    if pinned:
        modules["module_tag"] = {"text": "置顶"}
    item: dict = {
        "id_str": str(dynamic_id),
        "type": dynamic_type,
        "modules": modules,
    }
    if dynamic_type == "DYNAMIC_TYPE_FORWARD":
        item["orig"] = {"id_str": str(dynamic_id + 1), "type": "DYNAMIC_TYPE_DRAW"}
    return item


def _make_response(items: list[dict]) -> dict:
    return {
        "code": 0,
        "data": {"items": items, "has_more": False, "offset": "100"},
        "message": "0",
        "ttl": 1,
    }


async def _run_fetch(
    monkeypatch,
    response: dict,
    *,
    batch_side_effect=None,
    early_stop_known: int = 0,
    max_pages: int = 0,
    cold_start_hours: int = 0,
):
    """带 mock 执行一轮空间动态获取，返回 (user, addLotUserInfo mock)"""
    user = BiliSpaceUserItem(lot_round_id=7, uid=_UID)

    async def _get_lot_user_info(_uid):
        return TLotuserinfo(
            uid=_UID,
            uname="tester",
            updateNum=0,
            updatetime=datetime.datetime.now(),
            isUserSpaceFinished=0,
            offset=0,
            latestFinishedOffset=0,
            isPubLotUser=0,
        )

    add_lot_user_info = AsyncMock()
    monkeypatch.setattr(SqlHelper, "getLotUserInfoByUid", _get_lot_user_info)
    monkeypatch.setattr(SqlHelper, "addLotUserInfo", add_lot_user_info)
    monkeypatch.setattr(
        SqlHelper,
        "addSpaceRespBatch",
        AsyncMock(side_effect=batch_side_effect),
    )
    monkeypatch.setattr(
        fetcher_module,
        "get_space_dynamic_req_with_proxy",
        AsyncMock(return_value=response),
    )
    # 内部会 await create_task 触发第二轮获取，这里用 AsyncMock 顶掉，
    # 避免单测真的进入第二轮逻辑（仍然保留 create_task + await 的调用链）。
    user.get_user_space_dynamic_id = AsyncMock(return_value=None)

    await BiliSpaceUserItem.get_user_space_dynamic_id(
        user,
        SpareTime=5 * 86400,
        early_stop_known=early_stop_known,
        max_pages=max_pages,
        cold_start_hours=cold_start_hours,
    )
    return user, add_lot_user_info


def _assert_finished_normally(
    user, add_lot_user_info, expected_count: int, expected_info_calls: int = 2
) -> None:
    """收尾状态仍按正常流程更新，且本轮动态计数语义不变"""
    assert user.fetched_dyn_count == expected_count
    assert add_lot_user_info.await_count == expected_info_calls
    final_info = add_lot_user_info.await_args_list[-1].args[0]
    assert final_info.isUserSpaceFinished == 1


@pytest.mark.asyncio
async def test_empty_items_does_not_crash(monkeypatch, log_messages) -> None:
    """items 为空：time_list=[]，不抛 IndexError 且正常结束"""
    user, add_lot_user_info = await _run_fetch(monkeypatch, _make_response([]))

    _assert_finished_normally(user, add_lot_user_info, expected_count=0)
    assert any(
        "空间动态响应中未提取到任何发布时间戳" in message for message in log_messages
    )


@pytest.mark.asyncio
async def test_all_items_pinned_does_not_crash(monkeypatch, log_messages) -> None:
    """items 全为置顶：置顶被剔除后 time_list=[]，不抛 IndexError"""
    user, add_lot_user_info = await _run_fetch(
        monkeypatch, _make_response([_make_item(3001, pinned=True)])
    )

    _assert_finished_normally(user, add_lot_user_info, expected_count=0)
    assert any(
        "空间动态响应中未提取到任何发布时间戳" in message for message in log_messages
    )


@pytest.mark.asyncio
async def test_batch_insert_exception_skips_warning(monkeypatch, log_messages) -> None:
    """批量入库解析异常返回 []：跳过「动态过少」告警，n 仍按解析结果计数"""
    user, add_lot_user_info = await _run_fetch(
        monkeypatch,
        _make_response([_make_item(4001)]),
        batch_side_effect=RuntimeError("db down"),
    )

    # 发布时间戳缺失，但 _solve_space_dynamic 仍解析出 1 条动态；
    # 该路径会走到循环内的 lot_user_info 更新，因此共 3 次入库。
    _assert_finished_normally(
        user, add_lot_user_info, expected_count=1, expected_info_calls=3
    )
    assert any(
        "空间动态响应中未提取到任何发布时间戳" in message for message in log_messages
    )
    assert not any(
        "本轮获取到的动态数量过少" in message for message in log_messages
    )


@pytest.mark.asyncio
async def test_early_stop_when_consecutive_orig_known(monkeypatch, log_messages) -> None:
    """连续 K 条 orig 已入库 → 停止翻页（而不是翻到时间窗口才停）。"""
    now_ts = int(datetime.datetime.now().timestamp())
    # pub_ts 取当前时间，避免「超过 SpareTime」这条退出条件先命中，
    # 让用例只验证 early_stop 本身；max_pages=2 作为兜底，失败时用例仍能结束。
    items = [
        _make_item(5101, pub_ts=now_ts),
        _make_item(5102, pub_ts=now_ts),
        _make_item(5103, pub_ts=now_ts),
    ]
    response = _make_response(items)
    response["data"]["has_more"] = True

    monkeypatch.setattr(
        SqlHelper,
        "get_existing_dyn_ids",
        # _make_item 的 orig id = id_str + 1
        AsyncMock(return_value={5102, 5103, 5104}),
    )
    user, _add_lot_user_info = await _run_fetch(
        monkeypatch,
        response,
        early_stop_known=2,
        max_pages=2,
    )
    # _run_fetch 内部已经把 api mock 掉了，这里用日志断言提前停止生效
    assert any(
        "连续2条原动态已入库，提前停止翻页" in message for message in log_messages
    )
    assert user.fetched_dyn_count == len(items)


@pytest.mark.asyncio
async def test_early_stop_disabled_keeps_paging(monkeypatch, log_messages) -> None:
    """early_stop_known=0 时不查库、不提前停止（历史行为）。"""
    now_ts = int(datetime.datetime.now().timestamp())
    response = _make_response([_make_item(5201, pub_ts=now_ts)])
    response["data"]["has_more"] = True
    existing = AsyncMock(return_value={5202})
    monkeypatch.setattr(SqlHelper, "get_existing_dyn_ids", existing)

    await _run_fetch(monkeypatch, response, early_stop_known=0, max_pages=2)

    existing.assert_not_awaited()
    assert not any("提前停止翻页" in message for message in log_messages)
