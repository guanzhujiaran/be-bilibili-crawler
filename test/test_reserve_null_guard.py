# -*- coding: utf-8 -*-
"""预约抽奖 null 数据护栏与「连续 0 有效」告警的单测（不连 MySQL / Redis / MQ）。

覆盖生产中反馈的三个问题：

1. ``data=None`` 的响应仍会 merge 入库（历史累计 195.8 万 null 行）；
2. ``null_time_quit=10000`` 硬编码，无法按环境调整；
3. 没有「连续 N 轮 0 有效」告警，接口整体失效时本轮静默跑完。
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from Service.opus新版官方抽奖.预约抽奖.db.sqlHelper import (
    _SqlHelper as ReserveSqlHelper,
)
from Service.opus新版官方抽奖.预约抽奖.db.sqlHelper import bili_reserve_sqlhelper
from Service.opus新版官方抽奖.预约抽奖.etc import scrapyReserveJsonData as reserve_mod
from Utils.推送 import PushMe


@pytest.mark.asyncio
async def test_add_reserve_info_skips_merge_when_data_is_none(monkeypatch) -> None:
    """``data=None`` 一律不入库：不能只靠 ``ids`` merge 出一条 null 行。"""
    merge = AsyncMock()
    monkeypatch.setattr(
        ReserveSqlHelper, "_add_reserve_info_by_resp_dict", merge, raising=True
    )

    result = await bili_reserve_sqlhelper.add_reserve_info_by_resp_dict(
        {"ids": 5861909, "code": 0, "msg": "0", "data": None}, round_id=628
    )

    assert result is None
    merge.assert_not_awaited()


@pytest.mark.asyncio
async def test_add_reserve_info_skips_merge_when_data_is_empty(monkeypatch) -> None:
    """空 dict 的 ``data`` 同样没有可入库字段，按空数据丢弃。"""
    merge = AsyncMock()
    monkeypatch.setattr(
        ReserveSqlHelper, "_add_reserve_info_by_resp_dict", merge, raising=True
    )

    result = await bili_reserve_sqlhelper.add_reserve_info_by_resp_dict(
        {"ids": 5861910, "code": 0, "data": {}}, round_id=628
    )

    assert result is None
    merge.assert_not_awaited()


@pytest.mark.asyncio
async def test_zero_valid_rounds_alert_after_threshold(monkeypatch) -> None:
    """连续 2 轮 0 有效推送一次告警，出现有效数据后计数清零。"""
    robot = reserve_mod.ReserveScrapyRobot()
    robot.zero_valid_alert_rounds = 2
    robot.stats_plugin._processed_items_count = 10

    store: dict[str, str] = {}
    pushes: list[dict] = []

    async def _get(key):
        return store.get(key)

    async def _set(key, val):
        store[key] = val

    async def _del(key):
        store.pop(key, None)

    async def _push_error(**kwargs):
        pushes.append(kwargs)
        return "msg-id"

    monkeypatch.setattr(
        reserve_mod.comm_storage_redis_obj, "get_val", _get, raising=False
    )
    monkeypatch.setattr(
        reserve_mod.comm_storage_redis_obj, "set_val", _set, raising=False
    )
    monkeypatch.setattr(
        reserve_mod.comm_storage_redis_obj, "del_val", _del, raising=False
    )
    monkeypatch.setattr(PushMe, "a_push_error", _push_error)
    monkeypatch.setattr(reserve_mod, "a_push_error", _push_error)

    await robot._track_zero_valid_rounds(0)
    assert pushes == [], "第 1 轮 0 有效不该立刻告警"
    assert store[reserve_mod.ZERO_VALID_ROUNDS_REDIS_KEY] == "1"

    await robot._track_zero_valid_rounds(0)
    assert len(pushes) == 1, "连续 2 轮 0 有效应告警"
    assert "连续" in pushes[0]["subject"]

    # 第 3 轮仍是 0 有效：不重复刷屏（阈值 2，只在 2 的整数倍轮提醒）
    await robot._track_zero_valid_rounds(0)
    assert len(pushes) == 1

    # 出现有效数据：计数清零
    await robot._track_zero_valid_rounds(37)
    assert reserve_mod.ZERO_VALID_ROUNDS_REDIS_KEY not in store


@pytest.mark.asyncio
async def test_zero_valid_tracking_skipped_when_nothing_processed(monkeypatch) -> None:
    """本轮一条都没处理（没有待跑 sid）不算「0 有效」，不推进计数。"""
    robot = reserve_mod.ReserveScrapyRobot()
    robot.zero_valid_alert_rounds = 2
    robot.stats_plugin._processed_items_count = 0

    store: dict[str, str] = {}

    async def _get(key):
        return store.get(key)

    async def _set(key, val):
        store[key] = val

    monkeypatch.setattr(
        reserve_mod.comm_storage_redis_obj, "get_val", _get, raising=False
    )
    monkeypatch.setattr(
        reserve_mod.comm_storage_redis_obj, "set_val", _set, raising=False
    )

    await robot._track_zero_valid_rounds(0)
    assert store == {}


def test_null_stop_threshold_reads_env(monkeypatch) -> None:
    """``RESERVE_NULL_STOP_MAX`` 可覆盖连续空 id 窗口（默认 5 万，按 id 计）。"""
    monkeypatch.setenv("RESERVE_NULL_STOP_MAX", "50")
    monkeypatch.setenv("RESERVE_NULL_STOP_MAX_CAP", "400")
    robot = reserve_mod.ReserveScrapyRobot()
    assert robot.null_time_quit == 50
    assert robot._current_null_window() == 50
    robot._gap_streak = 3
    assert robot._current_null_window() == 400, "窗口翻倍受 cap 限制"

    monkeypatch.setenv("RESERVE_NULL_STOP_MAX", "not-a-number")
    assert (
        reserve_mod._env_positive_int("RESERVE_NULL_STOP_MAX", 50000) == 50000
    )


# ---------------------------------------------------------------------------
# 停止逻辑 / 批量扫描（2026-12-13：B 站跳号几万个 id 时不再卡死、不漏数据）
# ---------------------------------------------------------------------------


def _stub_redis(monkeypatch, store: dict) -> None:
    async def _get(key):
        return store.get(key)

    async def _set(key, val):
        store[key] = val

    async def _del(key):
        store.pop(key, None)

    monkeypatch.setattr(
        reserve_mod.comm_storage_redis_obj, "get_val", _get, raising=False
    )
    monkeypatch.setattr(
        reserve_mod.comm_storage_redis_obj, "set_val", _set, raising=False
    )
    monkeypatch.setattr(
        reserve_mod.comm_storage_redis_obj, "del_val", _del, raising=False
    )


def _new_robot(window: int = 9, batch: int = 3) -> reserve_mod.ReserveScrapyRobot:
    robot = reserve_mod.ReserveScrapyRobot()
    robot.null_time_quit = window
    robot.scan_batch_size = batch
    robot.max_scan_ids_per_round = 0  # 测试里关掉硬预算
    robot.max_round_seconds = 0
    robot.recheck_span = 0  # 既有用例只测前进扫描；回扫由专门用例覆盖
    robot._gap_streak = 0
    return robot


@pytest.mark.asyncio
async def test_generator_walks_empty_windows_and_stops_at_window(monkeypatch) -> None:
    """整段 id 空洞：不产出任务、游标照样推进，只在窗口到点后停（不是 30 个 null）。"""
    robot = _new_robot(window=9, batch=3)
    _stub_redis(monkeypatch, {})
    calls: list[list[int]] = []

    async def _multi(ids):
        calls.append(list(ids))
        return {}

    monkeypatch.setattr(reserve_mod, "reserve_relation_info_multi", _multi)

    params = [
        item
        async for item in robot.key_params_gen(
            reserve_mod.ReserveParams(reserve_id=1000)
        )
    ]

    assert params == [], "空窗口不应产出任务"
    assert calls[0] == [1001, 1002, 1003], "必须按批量 id 查询，而不是逐个 id"
    assert robot._scanned_ids == 9
    assert robot._committed_pos == 1009, "整段空窗也要推进游标（否则永远原地踏步）"


@pytest.mark.asyncio
async def test_generator_does_not_stop_shortly_after_recent_hit(monkeypatch) -> None:
    """回归：命中一条**近期**预约后，不能因为「最近预约时间在 3h 内」就提前结束。

    旧逻辑在第一条有效预约之后 30 来条 null 就把整轮结束（再减 100 回滚 = 游标不动）。
    现在必须继续扫满空洞窗口，把跳号后面的预约也带上。
    """
    robot = _new_robot(window=9, batch=3)
    _stub_redis(monkeypatch, {})
    now = int(__import__("time").time())

    async def _multi(ids):
        if ids[0] == 1001:
            return {1001: {"sid": 1001, "stime": now - 60}}
        return {}

    monkeypatch.setattr(reserve_mod, "reserve_relation_info_multi", _multi)

    params = [
        item
        async for item in robot.key_params_gen(
            reserve_mod.ReserveParams(reserve_id=1000)
        )
    ]

    assert [p.reserve_id for p in params] == [1001]
    # 命中那条窗口不计入空窗：窗口 9 个 id + 批量 3 → 命中窗口之后还要扫满 3 个空窗
    # （1004-1006 / 1007-1009 / 1010-1012 各 3 个 id），第 4 个窗口后才会停
    assert robot._scanned_ids == 12
    assert robot._committed_pos == 1012
    assert robot._ids_since_hit == 9
    assert robot.dynamic_timestamp.dynamic_timestamp == now - 60


@pytest.mark.asyncio
async def test_generator_yields_hits_and_caches_responses(monkeypatch) -> None:
    """命中的 id 才产出任务，且完整响应进缓存（worker 取数时不再请求第二次）。"""
    robot = _new_robot(window=6, batch=3)
    _stub_redis(monkeypatch, {})

    async def _multi(ids):
        keep = {1002, 1004, 1006}
        return {sid: {"sid": sid, "stime": 1700000000} for sid in ids if sid in keep}

    monkeypatch.setattr(reserve_mod, "reserve_relation_info_multi", _multi)

    params = [
        item
        async for item in robot.key_params_gen(
            reserve_mod.ReserveParams(reserve_id=1000)
        )
    ]

    assert [p.reserve_id for p in params] == [1002, 1004, 1006]
    cached = robot._batch_resp_cache[1002]
    assert cached["data"]["list"]["1002"]["sid"] == 1002
    assert cached["ids"] == 1002


@pytest.mark.asyncio
async def test_gap_streak_doubles_window_and_resets_on_hit(monkeypatch) -> None:
    """整轮 0 命中 → 下一轮空窗翻倍；有命中 → 清零（百万级跳号靠少数几轮跨过去）。"""
    store: dict = {}
    _stub_redis(monkeypatch, store)
    robot = _new_robot(window=100, batch=3)
    robot.null_stop_window_cap = 1000

    robot._scanned_ids = 300
    robot._hit_ids = 0
    await robot._update_gap_streak()
    assert store[reserve_mod.GAP_STREAK_REDIS_KEY] == "1"
    robot._gap_streak = 1
    assert robot._current_null_window() == 200

    robot._gap_streak = 4
    assert robot._current_null_window() == 1000, "翻倍不能超过上限"

    robot._gap_streak = 2
    robot._scanned_ids = 300
    robot._hit_ids = 7
    await robot._update_gap_streak()
    assert store[reserve_mod.GAP_STREAK_REDIS_KEY] == "0"


def test_resolve_next_cursor_never_jumps_to_pending_ahead() -> None:
    """pending 在扫描位之后（人工回滚游标后的旧 pending）不能把游标推过去。"""
    # pending=6000000 远在本轮扫描位（5862050）之后：游标只按扫描位推进
    cursor, note = reserve_mod.resolve_next_cursor(
        seed_id=5861909, scanned_to=5862050, pending_min=6000000, rollback=100
    )
    assert note == "ahead"
    assert cursor == 5862050 - 100
    assert cursor < 6000000, "绝不能跳到 pending-1（会漏掉整段 id）"

    # pending 落在扫描区间内：压制到 pending-1（不越过失败 sid）
    cursor, note = reserve_mod.resolve_next_cursor(
        seed_id=1000, scanned_to=2000, pending_min=1500, rollback=100
    )
    assert note == "blocked"
    assert cursor == 1499

    # 整段空洞、无 pending：按扫描位推进（留重叠），不会倒退到种子之前
    cursor, note = reserve_mod.resolve_next_cursor(
        seed_id=1000, scanned_to=1010, pending_min=None, rollback=100
    )
    assert (cursor, note) == (1000, "")


@pytest.mark.asyncio
async def test_pending_blocks_cursor_only_below_attempt_threshold(monkeypatch) -> None:
    """一个重试多次仍失败的 sid 不再压制游标（仍留在 pending 由后续轮次补跑）。"""
    robot = reserve_mod.ReserveScrapyRobot()
    robot.pending_block_max_attempts = 3
    calls: list[int | None] = []

    class _Dao:
        async def min_pending_business_id(self, task_type, max_attempts=None):
            calls.append(max_attempts)
            return 7000 if max_attempts is None else 9000

    monkeypatch.setattr(
        reserve_mod.ReserveScrapyRobot, "_retry_dao", property(lambda self: _Dao())
    )

    assert await robot.pending_min_business_id() == 9000
    assert calls == [None, 3]


@pytest.mark.asyncio
async def test_generator_ends_round_without_advancing_when_batch_fails(monkeypatch) -> None:
    """批量查询连续失败：结束本轮、游标不前进（下一轮从同一位置续扫，不丢 id）。"""
    robot = _new_robot(window=9, batch=3)
    _stub_redis(monkeypatch, {})
    calls: list[list[int]] = []

    async def _boom(ids):
        calls.append(list(ids))
        raise ConnectionError("proxy down")

    monkeypatch.setattr(reserve_mod, "reserve_relation_info_multi", _boom)
    monkeypatch.setattr(reserve_mod, "SCAN_BATCH_RETRY", 1)
    monkeypatch.setattr("asyncio.sleep", AsyncMock())

    params = [
        item
        async for item in robot.key_params_gen(
            reserve_mod.ReserveParams(reserve_id=1000)
        )
    ]

    assert params == []
    assert robot._committed_pos == 1000, "失败轮次不能推进游标"
    assert robot._scanned_ids == 0
    assert calls == [[1001, 1002, 1003]]


# ---------------------------------------------------------------------------
# 历史最大命中水位（2026-12-14 后 0 产出：游标被空扫推过真实头部）
# ---------------------------------------------------------------------------


def test_resolve_next_cursor_clamps_to_watermark() -> None:
    """游标写回不得越过历史最大命中水位；正常密集区仍能照常推进。"""
    # seed 已越过头部、窗口全空：游标必须封顶到水位，而不是停在扫描位
    cursor, note = reserve_mod.resolve_next_cursor(
        seed_id=11239689,
        scanned_to=11244689,
        pending_min=None,
        rollback=100,
        watermark=5968029,
    )
    assert (cursor, note) == (5968029, "clamped")
    assert cursor <= 5968029, "整轮 0 命中时游标不得越过历史最大命中 id"

    # 正常密集区：扫描位刚超过水位，封顶后仍保留 rollback 语义（不倒退）
    cursor, note = reserve_mod.resolve_next_cursor(
        seed_id=5966000,
        scanned_to=5966100,
        pending_min=None,
        rollback=100,
        watermark=5968029,
    )
    assert cursor == 5966000
    assert note == ""

    # 正常推进（未超过水位）：cursor = scanned_to - rollback 不变
    cursor, note = reserve_mod.resolve_next_cursor(
        seed_id=1000,
        scanned_to=3000,
        pending_min=None,
        rollback=100,
        watermark=5000,
    )
    assert (cursor, note) == (2900, "")


@pytest.mark.asyncio
async def test_generator_stops_at_base_window_when_seed_beyond_head(
    monkeypatch,
) -> None:
    """seed 已越过头部且批量窗口全空：按基础窗口判停，不按翻倍窗口硬扫。"""
    store: dict = {}
    _stub_redis(monkeypatch, store)
    robot = _new_robot(window=6, batch=3)
    robot._gap_streak = 4  # 空洞窗口已被翻倍到 96，但追平后只认基础窗口 6
    store[reserve_mod.comm_storage_redis_obj.RedisMap.reserve_last_hit_id] = "5968029"

    async def _multi(ids):
        return {}

    monkeypatch.setattr(reserve_mod, "reserve_relation_info_multi", _multi)

    params = [
        item
        async for item in robot.key_params_gen(
            reserve_mod.ReserveParams(reserve_id=5970000)
        )
    ]

    assert params == []
    assert robot._scanned_ids == 6, "追平后按基础窗口 6 结束，而不是 96"
    assert robot._caught_up is True
    assert "追平" in robot._stop_reason

    cursor, note = reserve_mod.resolve_next_cursor(
        seed_id=5970000,
        scanned_to=robot._committed_pos,
        pending_min=None,
        rollback=100,
        watermark=robot._watermark,
    )
    assert cursor == 5968029
    assert note == "clamped"

    # 整轮 0 命中且已在水位之上：gap_streak 不再翻倍（清零）
    robot._hit_ids = 0
    await robot._update_gap_streak()
    assert store[reserve_mod.GAP_STREAK_REDIS_KEY] == "0"


@pytest.mark.asyncio
async def test_gap_streak_still_doubles_before_reaching_watermark(
    monkeypatch,
) -> None:
    """未追平水位（离头部还很远）时整轮 0 命中仍可翻倍空洞窗口。"""
    store: dict = {}
    _stub_redis(monkeypatch, store)
    robot = _new_robot(window=100, batch=3)
    robot._watermark = 9000000
    robot._seed_id = 1000
    robot._gap_streak = 1
    robot._scanned_ids = 300
    robot._hit_ids = 0

    await robot._update_gap_streak()
    assert store[reserve_mod.GAP_STREAK_REDIS_KEY] == "2"


@pytest.mark.asyncio
async def test_generator_empty_window_updates_cursor_clamp_flow(monkeypatch) -> None:
    """seed 越过头部 + 批量窗口全空：写回游标不大于历史最大命中 id。"""
    store: dict = {}
    _stub_redis(monkeypatch, store)
    robot = _new_robot(window=6, batch=3)
    store[reserve_mod.comm_storage_redis_obj.RedisMap.reserve_last_hit_id] = "5968029"

    async def _multi(ids):
        return {}

    monkeypatch.setattr(reserve_mod, "reserve_relation_info_multi", _multi)

    _ = [
        item
        async for item in robot.key_params_gen(
            reserve_mod.ReserveParams(reserve_id=11239689)
        )
    ]

    cursor, _note = reserve_mod.resolve_next_cursor(
        seed_id=11239689,
        scanned_to=robot._committed_pos,
        pending_min=None,
        rollback=100,
        watermark=robot._watermark,
    )
    assert cursor <= 5968029
    assert cursor == 5968029


@pytest.mark.asyncio
async def test_generator_touches_stats_heartbeat_per_window(monkeypatch) -> None:
    """空窗扫描期间每个窗口都刷新 StatsPlugin 心跳，避免 health_status 误判 stuck。"""
    _stub_redis(monkeypatch, {})
    robot = _new_robot(window=6, batch=3)

    class _Stats:
        def __init__(self) -> None:
            self.touches = 0

        def touch_progress(self) -> None:
            self.touches += 1

    robot.stats_plugin = _Stats()

    async def _multi(ids):
        return {}

    monkeypatch.setattr(reserve_mod, "reserve_relation_info_multi", _multi)

    _ = [
        item
        async for item in robot.key_params_gen(
            reserve_mod.ReserveParams(reserve_id=1000)
        )
    ]

    assert robot._scanned_ids == 6
    assert robot.stats_plugin.touches == 2, "两个空窗窗口各刷新一次心跳"


# ---------------------------------------------------------------------------
# 尾部空洞回扫（2026-12-28：B 站新预约补号到已扫过的低号段）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_recheck_rediscovers_lower_holes_and_skips_existing(monkeypatch) -> None:
    """水位下方去年空洞里的新预约会被回扫出来；库内已有 id 不再重复请求。"""
    store: dict = {}
    _stub_redis(monkeypatch, store)
    robot = _new_robot(window=3, batch=3)
    robot.recheck_span = 10
    store[reserve_mod.comm_storage_redis_obj.RedisMap.reserve_last_hit_id] = "1000"

    existing = {995, 1000}
    queried_existing: list[int] = []

    async def _existing_range(start_id: int, end_id: int) -> set[int]:
        assert (start_id, end_id) == (991, 1000)
        return existing

    monkeypatch.setattr(
        robot.sqlHelper, "get_valid_reserve_sids_in_range", _existing_range
    )

    calls: list[list[int]] = []

    async def _multi(ids):
        calls.append(list(ids))
        queried_existing.extend(i for i in ids if i in existing)
        hits: dict[int, dict] = {}
        if 992 in ids:
            hits[992] = {"sid": 992, "stime": 1700000100}
        if 1002 in ids:
            hits[1002] = {"sid": 1002, "stime": 1700000101}
        return hits

    monkeypatch.setattr(reserve_mod, "reserve_relation_info_multi", _multi)

    params = [
        item.reserve_id
        async for item in robot.key_params_gen(
            reserve_mod.ReserveParams(reserve_id=1000)
        )
    ]

    assert params[0] == 992, "回扫阶段应先产出低号段空洞命中"
    assert params == [992, 1002], "回扫命中 + 前进阶段命中都产出，库内已有不重复产出"
    assert queried_existing == [], "库内已有有效 sid 不应出现在批量探测里"
    assert [991, 992, 993] in calls, "回扫按批量探测缺失 id"
    assert 992 in robot._batch_resp_cache
    assert robot._recheck_hit_ids == 1
    assert robot._hit_ids == 1, "前进阶段命中计数不被回扫混入"
    assert robot._committed_pos == 1006, "回扫命中不改变前进游标"


@pytest.mark.asyncio
async def test_recheck_span_zero_disables_phase(monkeypatch) -> None:
    """RESERVE_RECHECK_SPAN=0 时完全跳过回扫，保持旧行为。"""
    store: dict = {}
    _stub_redis(monkeypatch, store)
    robot = _new_robot(window=3, batch=3)
    robot.recheck_span = 0
    store[reserve_mod.comm_storage_redis_obj.RedisMap.reserve_last_hit_id] = "1000"

    async def _not_called(*_args, **_kwargs):
        raise AssertionError("关闭回扫时不应查询回扫区间")

    monkeypatch.setattr(
        robot.sqlHelper, "get_valid_reserve_sids_in_range", _not_called
    )

    calls: list[list[int]] = []

    async def _multi(ids):
        calls.append(list(ids))
        return {}

    monkeypatch.setattr(reserve_mod, "reserve_relation_info_multi", _multi)

    _ = [
        item
        async for item in robot.key_params_gen(
            reserve_mod.ReserveParams(reserve_id=1000)
        )
    ]
    assert calls == [[1001, 1002, 1003]]
    assert robot._recheck_scanned_ids == 0


def test_recheck_span_reads_env(monkeypatch) -> None:
    """RESERVE_RECHECK_SPAN 可配置，0 表示关闭。"""
    monkeypatch.setenv("RESERVE_RECHECK_SPAN", "0")
    assert reserve_mod.ReserveScrapyRobot().recheck_span == 0
    monkeypatch.setenv("RESERVE_RECHECK_SPAN", "12345")
    assert reserve_mod.ReserveScrapyRobot().recheck_span == 12345
    monkeypatch.setenv("RESERVE_RECHECK_SPAN", "-1")
    assert (
        reserve_mod.ReserveScrapyRobot().recheck_span
        == reserve_mod.DEFAULT_RECHECK_SPAN
    )
