# -*- coding: utf-8 -*-
"""GetOthersLotDyn 轮次收尾释放动态对象的单测。

背景：2026-12-03 生产实测 ``BiliDynamicItem`` / ``DynamicDetailParsed`` 各有 613 个
实例常驻 —— 每个都持有整条动态的 gRPC 响应与解析结果。故障态下轮次会异常终止，
这些对象一直挂在机器人单例的集合上，是 RSS 上涨的一部分。

覆盖：
1. ``BiliDynamicItem.release_heavy_payload`` 只清大字段、保留标识；
2. ``_release_round_items`` 清空待判定集合 / 阶段集合，并且**异常终止时也会执行**
   （``_run_round`` 的 finally）。
"""

import pytest

from Service.GetOthersLotDyn.core.bili_dynamic_item import (
    BiliDynamicItem,
    BiliDynamicItemJudgeLotteryResult,
)
from Service.GetOthersLotDyn.core.robot import GetOthersLotDynRobot
from Service.GetOthersLotDyn.parser.dynamic_detail_parsed import DynamicDetailParsed


def _make_item(dynamic_id: int) -> BiliDynamicItem:
    item = BiliDynamicItem(dynamic_id=dynamic_id)
    item.dynamic_raw_resp = {"code": 0, "data": {"item": {"id_str": str(dynamic_id)}}}
    item.dynamic_raw_detail = DynamicDetailParsed(
        rawJSON={"id_str": str(dynamic_id)},
        dynamic_item={"id_str": str(dynamic_id)},
        dynamic_content="正文" * 1000,
        module_dynamic={"module_dynamic": {"desc": {}}},
    )
    item.bili_judge_lottery_result = BiliDynamicItemJudgeLotteryResult(
        cur_dynamic=object()
    )
    return item


def test_release_heavy_payload_clears_big_fields_only():
    item = _make_item(1051926104575574053)
    assert item.release_heavy_payload() is True
    # 大字段全部释放
    assert item.dynamic_raw_resp == {}
    assert item.dynamic_raw_detail.rawJSON is None
    assert item.dynamic_raw_detail.dynamic_content is None
    assert item.bili_judge_lottery_result.cur_dynamic is None
    # 标识仍在（集合去重 / 日志还用它）
    assert item.dynamic_id == 1051926104575574053
    # 已释放过的再调一次不应报告「有释放」
    assert item.release_heavy_payload() is False


def test_release_round_items_clears_sets_and_payloads():
    robot = GetOthersLotDynRobot()
    items = [_make_item(1001), _make_item(1002)]
    robot.goto_check_dynamic_item_set = set(items)
    robot._current_phase_objs = [items[0]]

    robot._release_round_items()

    assert robot.goto_check_dynamic_item_set == set()
    assert robot._current_phase_objs == []
    for item in items:
        assert item.dynamic_raw_resp == {}
        assert item.dynamic_raw_detail.rawJSON is None


@pytest.mark.asyncio
async def test_run_round_releases_items_even_on_exception(monkeypatch):
    """轮次异常终止（故障 / 取消）也必须释放：否则整轮对象常驻到下一轮。"""
    robot = GetOthersLotDynRobot()
    item = _make_item(2001)

    async def _boom(incremental: bool) -> None:
        raise RuntimeError("故障注入：轮次中断")

    monkeypatch.setattr(robot, "_run_round_inner", _boom)
    robot.goto_check_dynamic_item_set = {item}

    with pytest.raises(RuntimeError):
        await robot._run_round(incremental=True)

    assert robot.goto_check_dynamic_item_set == set()
    assert item.dynamic_raw_resp == {}
