"""第三方抽奖轮次收尾 / 轮次 id 复用回归用例。

覆盖：
- ``_after_scrapy`` 只等本次 run 产生/更新的 dynId，不再按整轮查库；
- ``_after_scrapy`` 异常时轮次仍一定被关闭；
- 陈旧的未完成轮次强制收尾并新开一轮，新鲜的未完成轮次仍可复用；
- 增量轮只跑阶段一 + 只判定近期动态，且不做用户池剔除 / 补充；
- 轮次新鲜度指标（new_orig / dup_ratio / avg_lag）写入 t_lotmaininfo。
"""

import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

import pytest

from Models.get_other_lot_dyn.dyn_robot_model import RobotScrapyInfo
from Service.GetOthersLotDyn.Sql.models import TLotmaininfo, TLotdyninfo
from Service.GetOthersLotDyn.Sql.sql_helper import (
    RoundNoveltyStat,
    SqlHelper,
    get_other_lot_redis_manager,
)
from Service.GetOthersLotDyn.core import robot as robot_module
from Service.GetOthersLotDyn.core.bili_dynamic_item import (
    BiliDynamicItem,
    BiliDynamicItemJudgeLotteryResult,
)
from Service.GetOthersLotDyn.core.robot import GetOthersLotDynRobot
from Service.GetOthersLotDyn.fetcher.space_dynamic_fetcher import BiliSpaceUserItem
from Utils.通用.dynamic_id_caculate import ts_2_fake_dynamic_id


@dataclass
class _ExtraInfo:
    """测试用 t_lot_extra_info 最小投影"""

    is_lot: int


def _dyn(dyn_id: int, content: str = "关注+转发抽3人送耳机") -> TLotdyninfo:
    return TLotdyninfo(dynId=dyn_id, dynContent=content, officialLotType=None)


@pytest.mark.asyncio
async def test_after_scrapy_only_waits_for_run_dyn_ids(monkeypatch) -> None:
    robot = GetOthersLotDynRobot()
    robot.nowRound = TLotmaininfo(lotRound_id=370, isRoundFinished=0)
    robot.scrapy_info = RobotScrapyInfo()
    # 模拟「本轮 3 条」与「整轮 2913 条」共存：整轮查询一旦被调用就失败
    robot._run_dyn_ids = {101, 102, 103}

    get_by_ids = AsyncMock(return_value=[_dyn(101), _dyn(102), _dyn(103)])
    get_by_round = AsyncMock(
        side_effect=AssertionError("收尾不应再按整轮查询 getAllLotDynInfoByRoundNum")
    )
    get_extra = AsyncMock(
        return_value={101: _ExtraInfo(1), 102: _ExtraInfo(0), 103: _ExtraInfo(1)}
    )
    set_pending = AsyncMock()

    monkeypatch.setattr(robot, "_retry_pending_extra_refs", AsyncMock())
    monkeypatch.setattr(SqlHelper, "getDynInfoByIds", get_by_ids)
    monkeypatch.setattr(SqlHelper, "getAllLotDynInfoByRoundNum", get_by_round)
    monkeypatch.setattr(SqlHelper, "get_extra_info_map_by_ref_ids", get_extra)
    monkeypatch.setattr(
        get_other_lot_redis_manager, "set_pending_extra_refs", set_pending
    )

    await robot._after_scrapy()

    get_by_round.assert_not_called()
    get_by_ids.assert_awaited_once_with([101, 102, 103])
    get_extra.assert_awaited_once_with([101, 102, 103], lot_type="common")
    assert robot.nowRound.allNum == 3
    assert robot.nowRound.lotNum == 2
    assert robot.nowRound.uselessNum == 1
    # 全部等到 extra_info → 待补偿列表被清空，不产生「本轮有 N 条未等到」
    set_pending.assert_awaited_once_with([])


@pytest.mark.asyncio
async def test_collect_run_dyn_ids_skips_empty_content(monkeypatch) -> None:
    robot = GetOthersLotDynRobot()
    result = BiliDynamicItemJudgeLotteryResult(
        cur_dynamic=_dyn(201),
        orig_dynamic=_dyn(202, content="源动态"),
        attached_card=_dyn(203, content=""),  # 失效/空内容不会发 MQ
    )
    robot._collect_run_dyn_ids(result)
    assert robot._run_dyn_ids == {201, 202}


@pytest.mark.asyncio
async def test_round_is_closed_even_if_after_scrapy_fails(monkeypatch) -> None:
    robot = GetOthersLotDynRobot()
    robot.nowRound = TLotmaininfo(lotRound_id=370, isRoundFinished=0)
    add_round = AsyncMock()

    monkeypatch.setattr(robot, "_GetOthersLotDynRobot__init", AsyncMock())
    monkeypatch.setattr(robot, "run", AsyncMock())
    monkeypatch.setattr(
        robot, "_after_scrapy", AsyncMock(side_effect=RuntimeError("收尾超时"))
    )
    monkeypatch.setattr(
        robot,
        "_fill_round_novelty_stat",
        AsyncMock(return_value=RoundNoveltyStat(lot_round_id=370)),
    )
    monkeypatch.setattr(SqlHelper, "addLotMainInfo", add_round)

    with pytest.raises(RuntimeError, match="收尾超时"):
        await robot.main()

    assert robot.nowRound.isRoundFinished == 1
    add_round.assert_awaited_once()


@pytest.mark.asyncio
async def test_stale_unfinished_round_is_force_closed(monkeypatch) -> None:
    robot = GetOthersLotDynRobot()
    stale_round = TLotmaininfo(
        lotRound_id=370,
        isRoundFinished=0,
        created_at=datetime.now() - timedelta(hours=7),
    )
    get_latest = AsyncMock(return_value=stale_round)
    add_round = AsyncMock()
    monkeypatch.setattr(SqlHelper, "getLatestRound", get_latest)
    monkeypatch.setattr(SqlHelper, "addLotMainInfo", add_round)
    monkeypatch.setattr(
        get_other_lot_redis_manager, "get_target_uid_list", AsyncMock(return_value=[])
    )

    await robot._GetOthersLotDynRobot__init()

    assert robot.nowRound.lotRound_id == 371
    assert robot.nowRound.isRoundFinished == 0 or robot.nowRound.isRoundFinished is False
    assert add_round.await_count == 2, "一次强制收尾旧轮 + 一次新建轮次"
    assert add_round.await_args_list[0].args[0].isRoundFinished == 1


@pytest.mark.asyncio
async def test_fresh_unfinished_round_is_reused(monkeypatch) -> None:
    robot = GetOthersLotDynRobot()
    fresh_round = TLotmaininfo(
        lotRound_id=370,
        isRoundFinished=0,
        created_at=datetime.now() - timedelta(minutes=5),
    )
    monkeypatch.setattr(
        SqlHelper, "getLatestRound", AsyncMock(return_value=fresh_round)
    )
    add_round = AsyncMock()
    monkeypatch.setattr(SqlHelper, "addLotMainInfo", add_round)
    monkeypatch.setattr(
        get_other_lot_redis_manager, "get_target_uid_list", AsyncMock(return_value=[])
    )

    await robot._GetOthersLotDynRobot__init()

    assert robot.nowRound.lotRound_id == 370
    add_round.assert_awaited_once()


# ============================================================================
# 增量轮 / 新鲜度指标
# ============================================================================


def _make_space_user(uid: int, dyn_ids: list[int]) -> BiliSpaceUserItem:
    """构造一个带待判定动态的空间用户。"""
    user = BiliSpaceUserItem(uid=uid, lot_round_id=390)
    user.dynamic_infos = {
        BiliDynamicItem(
            dynamic_id=dyn_id,
            dynamic_raw_resp={"code": 0, "data": {"item": {}}},
        )
        for dyn_id in dyn_ids
    }
    return user


def _patch_round_env(monkeypatch, robot, users, judged_by_phase):
    """把 __init__ / run / 收尾 / 池管理都替换成内存实现，只观察阶段编排。"""

    async def _fake_init():
        robot.nowRound = TLotmaininfo(
            lotRound_id=390,
            allNum=0,
            lotNum=0,
            uselessNum=0,
            isRoundFinished=False,
            newOrigNum=0,
            dupRatio=0.0,
            avgLagHours=0.0,
        )
        robot.bili_space_user_items_set = set(users)

    async def _fake_run(init_params=None):
        phase = robot._phase
        if phase == 3:
            judged_by_phase.setdefault(3, []).extend(
                int(obj.dynamic_id) for obj in robot._current_phase_objs
            )
        else:
            judged_by_phase.setdefault(phase, []).extend(
                int(obj.uid) for obj in robot._current_phase_objs
            )

    manage = AsyncMock()
    monkeypatch.setattr(robot, "_GetOthersLotDynRobot__init", _fake_init)
    monkeypatch.setattr(robot, "run", _fake_run)
    monkeypatch.setattr(robot, "_after_scrapy", AsyncMock())
    # 走真实的 _fill_round_novelty_stat：验证指标确实写进了 nowRound
    monkeypatch.setattr(
        SqlHelper,
        "getRoundNoveltyStats",
        AsyncMock(
            return_value=RoundNoveltyStat(
                lot_round_id=390,
                total_orig=1143,
                new_orig=196,
                distinct_up=88,
                avg_lag_hours=12.5,
            )
        ),
    )
    monkeypatch.setattr(SqlHelper, "addLotMainInfo", AsyncMock())
    monkeypatch.setattr(robot_module.lot_user_pool_service, "manage_user_list", manage)
    monkeypatch.setattr(
        robot_module.lot_user_pool_service, "push_round_summary", AsyncMock()
    )
    return manage


@pytest.mark.asyncio
async def test_incremental_round_only_phase1_and_recent_dyns(monkeypatch) -> None:
    """增量轮：不跑阶段二、只判定最近 N 小时发布的动态、不做用户池管理。"""
    now = int(time.time())
    recent_id = ts_2_fake_dynamic_id(now - 3600)
    old_id = ts_2_fake_dynamic_id(now - 3 * 86400)
    user = _make_space_user(390001, [recent_id, old_id])
    # 阶段一发现了一个发起抽奖用户：全量轮会进阶段二，增量轮必须跳过
    user.pub_lot_users.add(BiliSpaceUserItem(uid=390002, lot_round_id=390))

    robot = GetOthersLotDynRobot()
    judged: dict[int, list[int]] = {}
    manage = _patch_round_env(monkeypatch, robot, [user], judged)

    await robot.main(incremental=True)

    assert 2 not in judged, "增量轮不应进入阶段二"
    assert judged.get(3) == [recent_id], "只判定最近 24h 发布的动态"
    manage.assert_not_awaited()
    assert robot.nowRound.newOrigNum == 196
    assert robot.nowRound.dupRatio == pytest.approx(1 - 196 / 1143, rel=1e-3)
    assert robot.nowRound.avgLagHours == 12.5
    assert robot.nowRound.isRoundFinished == 1


@pytest.mark.asyncio
async def test_full_round_runs_phase2_and_manages_pool(monkeypatch) -> None:
    """全量轮：三个阶段都跑，且做用户池剔除 / 探索补充。"""
    now = int(time.time())
    recent_id = ts_2_fake_dynamic_id(now - 3600)
    old_id = ts_2_fake_dynamic_id(now - 3 * 86400)
    user = _make_space_user(390001, [recent_id, old_id])
    user.pub_lot_users.add(BiliSpaceUserItem(uid=390002, lot_round_id=390))

    robot = GetOthersLotDynRobot()
    judged: dict[int, list[int]] = {}
    manage = _patch_round_env(monkeypatch, robot, [user], judged)

    await robot.main()

    assert judged.get(2) == [390002]
    assert set(judged.get(3) or []) == {recent_id, old_id}, "全量轮不做发布时长过滤"
    manage.assert_awaited_once()
    assert manage.await_args.kwargs["round_new_orig"] == 196
    assert robot.nowRound.isRoundFinished == 1


@pytest.mark.asyncio
async def test_incremental_round_uses_smaller_window_and_page_limit(
    monkeypatch,
) -> None:
    """增量轮把回溯窗口压到 incremental_pub_hours，并限制单用户页数。"""
    robot = GetOthersLotDynRobot()
    _patch_round_env(monkeypatch, robot, [], {})
    cfg = robot_module.settings.get_others_lot

    await robot.main(incremental=True)

    assert robot.SpareTime <= cfg.incremental_pub_hours * 3600
    assert robot._max_pages == cfg.incremental_max_pages
    assert robot._early_stop_known == cfg.incremental_early_stop_known

    # 全量轮恢复完整回溯窗口与「连续 K 条已入库」阈值
    await robot.main()
    assert robot.SpareTime == cfg.spare_time
    assert robot._max_pages == 0
    assert robot._early_stop_known == cfg.early_stop_known


@pytest.mark.asyncio
async def test_fill_round_novelty_stat_writes_main_info(monkeypatch) -> None:
    """轮次指标写入 t_lotmaininfo 的新字段。"""
    robot = GetOthersLotDynRobot()
    robot.nowRound = TLotmaininfo(lotRound_id=390)
    monkeypatch.setattr(
        SqlHelper,
        "getRoundNoveltyStats",
        AsyncMock(
            return_value=RoundNoveltyStat(
                lot_round_id=390,
                total_orig=1143,
                new_orig=196,
                distinct_up=88,
                avg_lag_hours=95.8,
            )
        ),
    )

    novelty = await robot._fill_round_novelty_stat()

    assert novelty.new_orig == 196
    assert robot.nowRound.newOrigNum == 196
    assert robot.nowRound.dupRatio == pytest.approx(0.8285, abs=1e-3)
    assert robot.nowRound.avgLagHours == 95.8


@pytest.mark.asyncio
async def test_fill_round_novelty_stat_failure_does_not_block_close(
    monkeypatch,
) -> None:
    """统计失败只留空指标，不能让轮次收尾失败。"""
    robot = GetOthersLotDynRobot()
    robot.nowRound = TLotmaininfo(lotRound_id=390)
    monkeypatch.setattr(
        SqlHelper,
        "getRoundNoveltyStats",
        AsyncMock(side_effect=RuntimeError("db down")),
    )

    novelty = await robot._fill_round_novelty_stat()

    assert novelty.new_orig == 0
    assert robot.nowRound.newOrigNum is None
