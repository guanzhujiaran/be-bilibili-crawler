# -*- coding: utf-8 -*-
"""长稳治理单测：GC 冻结基线 / dump 诊断 / GMFLV2 状态复位 / GET_DYN 轮次截止 / BAPI 限流。"""

import asyncio
import contextlib
import gc
import time
from types import SimpleNamespace

import pytest
from httpx import ASGITransport, AsyncClient

from CONFIG import CONFIG
from Models.base.custom_pydantic import CustomBaseModelHashable
from Models.v1.background_service.background_service_model import (
    BapiLotteryGuardStatus,
)
from Service.BaseCrawler.CrawlerType import IncrementalIdCrawler
from Service.BaseCrawler.config import CrawlerConfig, PluginConfig
from Service.BaseCrawler.model.base import WorkerModel, WorkerStatus
from Service.BaseCrawler.plugin.statusPlugin import StatsPlugin
from Service.GrpcModule.GrpcSrc.获取取关对象 import GetRmFollowingListV2 as gmflv2_module
from Service.opus新版官方抽奖.bili_lottery_api import scrapyLotteryDataFromBapi as bapi_module
from Utils.FastAPI import FastapiLifespan

# ============================================================================
# 1. GC 冻结策略
# ============================================================================


def test_gc_maintenance_does_not_freeze_by_default():
    before = gc.get_freeze_count()
    stats = FastapiLifespan._gc_maintenance_once(collect_generation=2)
    assert stats.freezed is False
    assert gc.get_freeze_count() == before
    assert stats.total_frozen == before


def test_gc_maintenance_freeze_respects_scan_set_limit():
    before = gc.get_freeze_count()
    # 扫描集远大于 1，应跳过 freeze
    stats = FastapiLifespan._gc_maintenance_once(
        collect_generation=-1, do_freeze=True, freeze_max_objects=1
    )
    assert stats.freezed is False
    assert gc.get_freeze_count() == before


@pytest.mark.asyncio
async def test_gc_maintenance_loop_alerts_frozen_growth(monkeypatch):
    warnings: list[str] = []
    monkeypatch.setattr(
        FastapiLifespan.myfastapi_logger,
        "warning",
        lambda line: warnings.append(line),
    )
    monkeypatch.setattr(
        FastapiLifespan, "_GC_FREEZE_BASELINE", gc.get_freeze_count()
    )
    cfg = CONFIG.loop_monitor

    def _fake_once(*, collect_generation, do_freeze, freeze_max_objects):
        return FastapiLifespan._GcMaintenanceStats(
            collect_generation=collect_generation,
            collect_elapsed=0.01,
            freeze_elapsed=0.0,
            frozen_objects=0,
            total_frozen=cfg.gc_frozen_growth_alert_threshold + 10,
            threshold=gc.get_threshold(),
            gen2_collections=1,
            freezed=False,
        )

    monkeypatch.setattr(FastapiLifespan, "_gc_maintenance_once", _fake_once)
    real_sleep = asyncio.sleep
    monkeypatch.setattr(FastapiLifespan.asyncio, "sleep", lambda _sec: real_sleep(0.01))

    task = asyncio.create_task(FastapiLifespan._gc_maintenance_loop())
    await real_sleep(0.05)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert any("event=gc_maintenance" in line for line in warnings)
    assert any("event=gc_frozen_growth_alert" in line for line in warnings)
    assert any("gc_pause_threshold" in line and "collect_elapsed" in line for line in warnings)


# ============================================================================
# 2. /debug/memory?dump=1
# ============================================================================


@pytest.mark.asyncio
async def test_debug_memory_dump_reports_types_and_traces(app):
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/debug/memory?dump=1")
    assert resp.status_code == 200
    data = resp.json()
    dump = data["dump"]
    assert dump["gc_top_types"]
    assert isinstance(dump["gc_freeze_count"], int)
    assert isinstance(dump["frozen_growth"], int)
    assert isinstance(dump["tracemalloc"]["top"], list)
    assert dump["tracemalloc_started_for_dump"] is True
    # 临时 tracemalloc 取完快照即关闭，不残留常驻开销
    assert data["trace_enabled"] is False
    assert "total_frozen" in data["gc"]


# ============================================================================
# 3. GMFLV2 假运行 / 空队列
# ============================================================================


@pytest.mark.asyncio
async def test_gmflv2_main_respects_real_round_task_and_resets_status(monkeypatch):
    crawler = gmflv2_module.GetRmFollowingListV2()
    monkeypatch.setattr(crawler, "_get_round_id", lambda: asyncio.sleep(0, result=1))

    # 另一个轮次真实存活 → main 立即返回
    other = asyncio.create_task(asyncio.sleep(30))
    crawler._round_task = other
    try:
        await crawler.main([])
        assert crawler.status.is_running is False
    finally:
        other.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await other

    # 空队列：让 key_params_gen 立刻退出，main 正常结束并复位状态
    monkeypatch.setattr(gmflv2_module, "_EMPTY_QUEUE_WAIT_SECONDS", 0.01)
    monkeypatch.setattr(gmflv2_module, "_IDLE_ROUND_EXIT_SECONDS", 0.0)
    await crawler.main([])
    assert crawler.status.is_running is False


@pytest.mark.asyncio
async def test_gmflv2_key_params_gen_exits_on_idle_empty_queue(monkeypatch):
    crawler = gmflv2_module.GetRmFollowingListV2()
    monkeypatch.setattr(gmflv2_module, "_EMPTY_QUEUE_WAIT_SECONDS", 0.01)
    monkeypatch.setattr(gmflv2_module, "_IDLE_ROUND_EXIT_SECONDS", 0.0)
    gmflv2_module.running_uids.clear()
    crawler._last_queue_activity = time.monotonic() - 100
    gen = crawler.key_params_gen()
    with pytest.raises(StopAsyncIteration):
        await anext(gen)


def test_gmflv2_idle_exit_respects_waiters(monkeypatch):
    """有等待者 / 在途 uid 时，空队列空闲退出不能结束本轮。"""
    crawler = gmflv2_module.GetRmFollowingListV2()
    monkeypatch.setattr(gmflv2_module, "_IDLE_ROUND_EXIT_SECONDS", 0.0)
    gmflv2_module.running_uids.clear()
    try:
        crawler._last_queue_activity = time.monotonic() - 100
        assert crawler._should_exit_idle_round() is True
        crawler._pending_requests = 1
        assert crawler._should_exit_idle_round() is False
        crawler._pending_requests = 0
        gmflv2_module.running_uids.add(1)
        assert crawler._should_exit_idle_round() is False
    finally:
        gmflv2_module.running_uids.clear()


async def _stop_gmflv2_round(crawler):
    task = getattr(crawler, "_round_task", None)
    if task is not None and not task.done():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_gmflv2_get_rm_following_list_starts_round_and_recovers_after_idle(monkeypatch):
    """空闲 600s 退出后只入队不启轮次会导致接口永久挂住；调用接口必须自行启轮次。"""
    from unittest.mock import AsyncMock

    gmflv2_module.running_uids.clear()
    crawler = gmflv2_module.GetRmFollowingListV2()
    monkeypatch.setattr(crawler, "_get_round_id", lambda: asyncio.sleep(0, result=1))
    monkeypatch.setattr(
        crawler, "fetch_uid_space_dyn", AsyncMock(return_value=WorkerStatus.complete)
    )
    monkeypatch.setattr(
        crawler,
        "check_lot_up_from_database_bulk",
        lambda uid_list: asyncio.sleep(
            0,
            result=[
                gmflv2_module.LotUpInfo(uid=uid, isLotUp=False) for uid in uid_list
            ],
        ),
    )
    try:
        # 无活跃轮次直接调用
        crawler._round_task = None
        first = await asyncio.wait_for(crawler.get_rm_following_list([1]), timeout=5)
        assert first == [1]

        # 模拟 600s 空闲退出之后再次调用（间隔 > 600s 的连续调用）
        await _stop_gmflv2_round(crawler)
        crawler._round_task = None
        crawler._round_exiting = True
        gmflv2_module.running_uids.clear()
        second = await asyncio.wait_for(crawler.get_rm_following_list([2]), timeout=5)
        assert second == [2]
    finally:
        await _stop_gmflv2_round(crawler)
        gmflv2_module.running_uids.clear()


@pytest.mark.asyncio
async def test_rm_following_list_endpoint_without_active_round(monkeypatch, app):
    """POST /v1/post/RmFollowingList 在无活跃轮次时也要在有限时间内返回 JSON list。"""
    from unittest.mock import AsyncMock

    from controller.common import CommonRouter

    gmflv2_module.running_uids.clear()
    gm = CommonRouter.gmflv2
    monkeypatch.setattr(gm, "_get_round_id", lambda: asyncio.sleep(0, result=1))
    monkeypatch.setattr(
        gm, "fetch_uid_space_dyn", AsyncMock(return_value=WorkerStatus.complete)
    )
    monkeypatch.setattr(
        gm,
        "check_lot_up_from_database_bulk",
        lambda uid_list: asyncio.sleep(
            0,
            result=[gmflv2_module.LotUpInfo(uid=uid, isLotUp=True) for uid in uid_list],
        ),
    )
    try:
        gm._round_task = None
        gm._round_exiting = False
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            resp = await asyncio.wait_for(
                client.post("/v1/post/RmFollowingList", json=[1]), timeout=5
            )
        assert resp.status_code == 200
        assert resp.json() == []
    finally:
        await _stop_gmflv2_round(gm)
        gmflv2_module.running_uids.clear()


# ============================================================================
# 4. GET_DYN 轮次截止 / 防叠跑
# ============================================================================


class _Params(CustomBaseModelHashable):
    id: int

    def __hash__(self) -> int:
        return hash(self.id)


def _make_crawler(*, deadline_enabled: bool = True):
    """构造测试爬虫；默认显式开启截止（用于旧语义回归），关闭时走新默认语义。"""

    class _WithStatusConfig(CrawlerConfig):
        plugins: list[PluginConfig] = [PluginConfig("status", StatsPlugin)]

    class _SlowCrawler(IncrementalIdCrawler[_Params]):
        Config = _WithStatusConfig
        id_field = "id"
        # >1 才是真实轮次窗口（<=1 是「不设截止」哨兵）
        round_interval_seconds = 1.5
        round_deadline_ratio = 0.1

        def __init__(self):
            super().__init__()
            self.handled: list[int] = []

        def make_params(self, business_id: int) -> _Params:
            return _Params(id=business_id)

        async def is_stop(self) -> bool:
            return False

        async def handle_fetch(self, params: _Params) -> WorkerStatus:
            await asyncio.sleep(0.01)
            self.handled.append(params.id)
            return WorkerStatus.complete

        async def key_params_gen(self, params):
            i = 1
            while True:
                yield _Params(id=i)
                i += 1

        async def main(self):
            await self.run()

    crawler = _SlowCrawler()
    # __init__ 将 round_interval_seconds 置 0，测试里显式回填（模拟调度器行为）
    crawler.round_interval_seconds = 1.5
    crawler.round_deadline_enabled = deadline_enabled
    return crawler


@pytest.mark.asyncio
async def test_round_deadline_winds_down_and_persists_queue(monkeypatch):
    from Service.BaseCrawler import retry_queue

    persisted: list[int] = []
    async def _mark_pending(task_type, business_id, **_kwargs):
        persisted.append(business_id)

    monkeypatch.setattr(retry_queue.crawl_failed_task_dao, "mark_pending", _mark_pending)

    crawler = _make_crawler()
    await crawler.run(init_params=_Params(id=1))

    assert crawler.round_no == 1
    assert isinstance(crawler.round_start, int) and crawler.round_start > 0
    assert isinstance(crawler.round_deadline, int) and crawler.round_deadline >= crawler.round_start
    assert crawler.status.round_start == crawler.round_start
    assert crawler.status.round_deadline == crawler.round_deadline
    assert crawler.status.round_no == 1
    assert crawler.status.is_running is False
    await asyncio.sleep(0)  # 等 done_callback 清掉 _round_task
    assert crawler._round_task is None
    # 到达截止前确实在生成，且没有无限跑下去
    assert len(crawler.handled) > 0
    assert len(crawler.handled) < 10000


@pytest.mark.asyncio
async def test_wind_down_round_persists_leftover_queue(monkeypatch):
    from Service.BaseCrawler import retry_queue

    persisted: list[int] = []

    async def _mark_pending(task_type, business_id, **_kwargs):
        persisted.append(business_id)

    monkeypatch.setattr(retry_queue.crawl_failed_task_dao, "mark_pending", _mark_pending)
    crawler = _make_crawler()
    crawler.retry_task_type = "get_dyn"
    crawler._round_task = asyncio.current_task()
    for bid in (10, 11, 12):
        await crawler.task_queue.put(WorkerModel(params=_Params(id=bid), seqId=bid))
    persisted_count = await crawler._wind_down_round(crawler.task_queue)
    assert persisted_count == 3
    assert sorted(persisted) == [10, 11, 12]
    assert crawler.task_queue.empty()


@pytest.mark.asyncio
async def test_run_refuses_overlapping_round():
    crawler = _make_crawler()
    other = asyncio.create_task(asyncio.sleep(30))
    crawler._round_task = other
    try:
        await crawler.run(init_params=_Params(id=1))
        assert crawler.handled == []
    finally:
        other.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await other


@pytest.mark.asyncio
async def test_should_requeue_stops_after_deadline():
    crawler = _make_crawler()
    crawler.round_interval_seconds = 1.5
    crawler.round_deadline_ratio = 0.1
    crawler._start_round_deadline()
    await asyncio.sleep(0.2)
    wm = WorkerModel(params=_Params(id=1), seqId=1)
    wm.fetchStatus = WorkerStatus.fail
    assert crawler._should_requeue(wm) is False
    assert crawler._round_winding_down is True


def test_round_has_no_time_deadline_by_default():
    """新默认语义：回填 interval 也不再生成 0.9*interval 的硬截止。"""
    crawler = _make_crawler(deadline_enabled=False)
    crawler.round_interval_seconds = 15 * 3600
    crawler._start_round_deadline()
    assert crawler.round_deadline == 0
    assert crawler._round_deadline_mono == 0.0
    assert crawler._round_deadline_reached() is False
    assert crawler._round_winding_down is False
    # 状态字段兼容：无截止时 round_deadline=0 / is_winding_down=false
    assert crawler.status.round_deadline == 0
    assert crawler.status.is_winding_down is False


def test_round_can_wind_down_blocks_deadline_until_caught_up(monkeypatch):
    """业务声明未追平时，即使显式开启截止也不收尾；追平后才允许收尾。"""
    crawler = _make_crawler(deadline_enabled=True)
    crawler.round_interval_seconds = 1.5
    crawler.round_deadline_ratio = 0.1
    crawler.caught_up = False
    crawler._round_can_wind_down = lambda: crawler.caught_up
    crawler._start_round_deadline()
    monkeypatch.setattr(
        "Service.BaseCrawler.CrawlerType.time.monotonic",
        lambda: 10**9,
    )
    assert crawler._round_deadline_reached() is False
    assert crawler._round_winding_down is False
    crawler.caught_up = True
    assert crawler._round_deadline_reached() is True
    assert crawler._round_winding_down is True


def test_round_soft_alert_is_warning_only(monkeypatch):
    """超长轮次软告警只记录 WARNING，不设置 winding_down / 不截断轮次。"""
    crawler = _make_crawler(deadline_enabled=False)
    crawler.round_interval_seconds = 1.5
    crawler.round_soft_alert_seconds = 1.0
    crawler._start_round_deadline()
    warnings: list[str] = []
    monkeypatch.setattr(
        crawler.log,
        "warning",
        lambda msg, *a, **kw: warnings.append(str(msg)),
    )
    now = [crawler._round_start_mono + 5.0]
    monkeypatch.setattr(
        "Service.BaseCrawler.CrawlerType.time.monotonic", lambda: now[0]
    )
    crawler._maybe_log_round_soft_alert()
    assert any("event=round_soft_alert" in msg for msg in warnings)
    assert crawler._round_deadline_reached() is False
    assert crawler._round_winding_down is False


@pytest.mark.asyncio
async def test_get_dyn_key_params_gen_exits_when_caught_up(tmp_path, monkeypatch):
    """GET_DYN 扫描到最新水位后正常结束生成器，并把最终游标落盘。"""
    from Service.GrpcModule.GrpcSrc import getDynDetail as dyn_module

    monkeypatch.setattr(dyn_module.settings, "RUNTIME_DIR", str(tmp_path))
    crawler = object.__new__(dyn_module.DynDetailScrapy)
    crawler.log = SimpleNamespace(
        info=lambda *a, **k: None,
        warning=lambda *a, **k: None,
        debug=lambda *a, **k: None,
    )
    crawler.format_log = lambda msg: str(msg)
    crawler.OtherLotSqlhelper = None
    crawler._latest_watermark_rid = 5
    crawler._latest_watermark_pub_time = 1_700_000_000
    crawler._latest_watermark_dynamic_id = 999
    crawler._cursor_source = "cursor"
    crawler._cursor_last_persisted_rid = 2
    crawler._cursor_pending_rid = 2
    crawler._cursor_pending_count = 0
    crawler._cursor_last_persist_monotonic = time.monotonic()
    crawler._scan_cursor_rid = 2
    crawler._watermark_scan_since_refresh = 0
    crawler._watermark_last_refresh_mono = time.monotonic()

    got = [p.rid async for p in crawler.key_params_gen(dyn_module.DynDetailParams(rid=2))]
    assert got == [2, 3, 4, 5]
    assert crawler.is_caught_up is True
    assert crawler.scan_cursor_rid == 6
    cursor_file = tmp_path / dyn_module._CURSOR_FILE_NAME
    assert cursor_file.exists()
    assert '"rid": 6' in cursor_file.read_text(encoding="utf-8")


@pytest.mark.asyncio
async def test_get_dyn_watermark_resolves_latest_candidate(monkeypatch):
    """水位解析优先用 t_lotdyninfo 候选 + t_riddynid 映射的 rid，不触发 gRPC。"""
    from types import SimpleNamespace as NS

    from Service.GrpcModule.GrpcSrc import getDynDetail as dyn_module

    crawler = object.__new__(dyn_module.DynDetailScrapy)
    crawler.log = SimpleNamespace(
        info=lambda *a, **k: None,
        warning=lambda *a, **k: None,
        debug=lambda *a, **k: None,
    )
    crawler.format_log = lambda msg: str(msg)
    crawler._latest_watermark_rid = 0
    crawler._latest_watermark_pub_time = 0
    crawler._latest_watermark_dynamic_id = 0
    crawler._watermark_last_refresh_mono = 0.0
    crawler.OtherLotSqlhelper = SimpleNamespace(
        get_latest_lot_dyn_candidates=lambda: asyncio.sleep(
            0, result=(NS(dynamic_id=123, pub_time=1_700_000_000, rid=456),)
        )
    )
    crawler.BiliGrpc = SimpleNamespace(
        grpc_get_dynamic_detail_by_dynamic_id=lambda **_k: (_ for _ in ()).throw(
            AssertionError("有 rid 映射时不应调用 gRPC 反查")
        )
    )

    wm = await crawler._resolve_latest_watermark()
    assert wm is not None
    assert wm.rid == 456
    assert wm.pub_time == 1_700_000_000
    assert crawler.latest_watermark_rid == 456
    assert crawler.latest_watermark_pub_time == 1_700_000_000


@pytest.mark.asyncio
async def test_get_dyn_watermark_failure_does_not_stop_scan_with_stale_target(
    tmp_path, monkeypatch
):
    """水位解析失败时不能用旧水位提前退出本轮扫描。"""
    from types import SimpleNamespace as NS

    from Service.GrpcModule.GrpcSrc import getDynDetail as dyn_module

    monkeypatch.setattr(dyn_module.settings, "RUNTIME_DIR", str(tmp_path))
    crawler = object.__new__(dyn_module.DynDetailScrapy)
    crawler.log = NS(info=lambda *a, **k: None, warning=lambda *a, **k: None, debug=lambda *a, **k: None)
    crawler.format_log = lambda msg: str(msg)
    crawler.OtherLotSqlhelper = NS(
        get_latest_lot_dyn_candidates=lambda: asyncio.sleep(0, result=())
    )
    crawler.BiliGrpc = NS()
    crawler._latest_watermark_rid = 5  # 上次成功水位（旧水位）
    crawler._latest_watermark_pub_time = 1_700_000_000
    crawler._latest_watermark_dynamic_id = 999
    crawler._watermark_round_valid = False
    crawler._watermark_last_refresh_mono = 0.0
    crawler._watermark_scan_since_refresh = 0
    crawler._scan_cursor_rid = 6
    crawler._cursor_source = "cursor"
    crawler._cursor_last_persisted_rid = 6
    crawler._cursor_pending_rid = 6
    crawler._cursor_pending_count = 0
    crawler._cursor_last_persist_monotonic = time.monotonic()

    wm = await crawler._resolve_latest_watermark()
    assert wm is None
    # 旧水位仍在状态字段，但本轮不视为已追平
    assert crawler.latest_watermark_rid == 5
    assert crawler.is_caught_up is False

    gen = crawler.key_params_gen(dyn_module.DynDetailParams(rid=6))
    got = [(await anext(gen)).rid for _ in range(3)]
    await gen.aclose()
    assert got == [6, 7, 8]


@pytest.mark.asyncio
async def test_scheduler_bypasses_throttle_when_crawler_not_caught_up():
    """未追平的爬虫在调度层跳过短间隔/间隔节流，已追平走原逻辑。"""
    from Service.BaseCrawler.launcher.scheduler_launcher import BaseScheduler

    calls = 0

    async def func() -> None:
        nonlocal calls
        calls += 1

    class _CatchupCrawler:
        crawler_name = "test_catchup"
        log = SimpleNamespace(info=lambda *a, **k: None, warning=lambda *a, **k: None)
        need = True

        async def needs_catchup_round(self) -> bool:
            return self.need

        async def main(self) -> None:
            await func()

    class _ExecInfo:
        info = SimpleNamespace(
            crawler_name="test_catchup",
            default_interval_seconds=15 * 3600,
            last_attempt_time=None,
        )

        async def is_need_to_execute(self) -> bool:
            return False

        async def last_exec_gap_seconds(self) -> float:
            return 3 * 3600

        async def save_last_exec_time(self) -> None:
            return None

    scheduler = BaseScheduler(
        func=_noop,
        cron_expr="0 2 * * *",
        default_interval_seconds=15 * 3600,
        crawler_name="test_catchup",
        run_on_startup=True,
        min_round_gap_seconds=6 * 3600,
    )
    scheduler.crawler = _CatchupCrawler()
    scheduler.func = scheduler.crawler.main
    scheduler._first_fire = False
    scheduler.exec_info = _ExecInfo()
    try:
        assert scheduler.crawler_needs_catchup is not None
        assert await scheduler.crawler_needs_catchup() is True
        assert await scheduler._skip_due_to_short_gap() is False
        await scheduler.run()
        assert scheduler.crawler_asyncio_task is not None
        await scheduler.crawler_asyncio_task
        assert calls == 1
    finally:
        from Utils.通用.Common import GLOBAL_SCHEDULER

        if GLOBAL_SCHEDULER.get_job(scheduler.job_id):
            GLOBAL_SCHEDULER.remove_job(scheduler.job_id)


async def _noop() -> None:
    return None


class _SpawnRunCrawler(IncrementalIdCrawler[_Params]):
    """复刻 GET_DYN 的 main() → load_retry_params() → create_task(run()) 结构。"""

    class _Config(CrawlerConfig):
        plugins: list[PluginConfig] = [PluginConfig("status", StatsPlugin)]

    Config = _Config
    id_field = "id"

    def __init__(self):
        super().__init__()
        self.handled: list[int] = []
        self.retry_task_type = "get_dyn"
        self.fetch_delay: float = 0.0

    def make_params(self, business_id: int) -> _Params:
        return _Params(id=business_id)

    async def is_stop(self) -> bool:
        return False

    async def handle_fetch(self, params: _Params) -> WorkerStatus:
        if self.fetch_delay:
            await asyncio.sleep(self.fetch_delay)
        self.handled.append(params.id)
        return WorkerStatus.complete

    async def key_params_gen(self, params):
        for i in range(1, 4):
            yield _Params(id=i)

    async def main(self):
        retry_params = await self.load_retry_params()
        task = asyncio.create_task(self.run(_Params(id=1), pre_params=retry_params))
        await task


def _make_spawn_run_crawler(monkeypatch):
    from unittest.mock import AsyncMock

    from Service.BaseCrawler import retry_queue

    monkeypatch.setattr(
        retry_queue.crawl_failed_task_dao, "fetch_pending", AsyncMock(return_value=[])
    )
    monkeypatch.setattr(
        retry_queue.crawl_failed_task_dao,
        "get_stats",
        AsyncMock(return_value=retry_queue.RetryTaskStats()),
    )
    return _SpawnRunCrawler()


def _capture_warnings(monkeypatch, crawler) -> list[str]:
    messages: list[str] = []
    real_warning = crawler.log.warning

    def _warning(msg, *args, **kwargs):
        messages.append(str(msg))
        return real_warning(msg, *args, **kwargs)

    monkeypatch.setattr(crawler.log, "warning", _warning)
    return messages


@pytest.mark.asyncio
async def test_main_create_task_run_claims_same_round_without_false_overlap(monkeypatch):
    """main 的入口占位不能让自己的 create_task(run) 误判为「另一轮次仍在运行」。"""
    crawler = _make_spawn_run_crawler(monkeypatch)
    warnings = _capture_warnings(monkeypatch, crawler)
    await crawler.main()
    assert crawler.handled == [1, 2, 3]
    assert crawler.round_no == 1
    assert isinstance(crawler.round_start, int) and crawler.round_start > 0
    assert crawler._round_task is None
    assert crawler._round_entry_task is None
    assert not any("round_overlap_skipped" in msg for msg in warnings)


@pytest.mark.asyncio
async def test_main_create_task_run_still_blocks_real_overlap(monkeypatch):
    """上一轮 main 派生出的 run 还活着时，新的 main 必须被拦截（防叠跑语义不变）。"""
    crawler = _make_spawn_run_crawler(monkeypatch)
    crawler.fetch_delay = 0.05
    warnings = _capture_warnings(monkeypatch, crawler)
    first = asyncio.create_task(crawler.main())
    for _ in range(200):
        if crawler._round_task is not None:
            break
        await asyncio.sleep(0.01)
    assert crawler._round_task is not None

    await asyncio.wait_for(crawler.main(), timeout=5)
    assert any("round_overlap_skipped" in msg for msg in warnings)
    assert crawler.round_no == 1

    await asyncio.wait_for(first, timeout=5)
    assert crawler._round_task is None
    assert crawler._round_entry_task is None


@pytest.mark.asyncio
async def test_retry_sweep_skips_while_main_entry_placeholder_alive(monkeypatch):
    """main 领取入口占位但尚未进入 run 时，sweep 也必须让路。"""
    from unittest.mock import AsyncMock

    crawler = _make_spawn_run_crawler(monkeypatch)
    entered = asyncio.Event()
    release = asyncio.Event()
    real_load = crawler.load_retry_params
    calls = 0

    async def _paused_load(*args, **kwargs):
        nonlocal calls
        calls += 1
        result = await real_load(*args, **kwargs)
        if calls == 1:
            entered.set()
            await release.wait()
        return result

    monkeypatch.setattr(crawler, "load_retry_params", _paused_load)

    first = asyncio.create_task(crawler.main())
    await asyncio.wait_for(entered.wait(), timeout=5)
    assert crawler._round_entry_task is not None
    assert crawler._round_task is None
    assert await crawler.run_pending_retry_batch() == 0
    assert crawler.round_no == 0  # sweep 没有偷偷开跑新轮

    release.set()
    await first
    assert crawler.round_no == 1
    assert crawler._round_entry_task is None


@pytest.mark.asyncio
async def test_round_deadline_sentinel_disables_deadline():
    """default_interval_seconds=1 是「不做节流」哨兵，不是 1 秒轮次窗口。"""
    crawler = _make_crawler()
    crawler.round_interval_seconds = 1
    crawler._start_round_deadline()
    assert crawler.round_start > 0
    assert crawler.round_deadline == 0
    assert crawler._round_deadline_mono == 0.0
    assert crawler._round_deadline_reached() is False
    assert crawler._round_winding_down is False


def test_gmflv2_scheduler_uses_real_day_interval():
    """GMFLV2 日级 cron 用真实轮次时长做基准，但默认不生成时间硬截止。"""
    from Service.BackgroundService.CrawlerScheduler import background_service
    from Service.BaseCrawler.launcher.scheduler_launcher import GenericCrawlerScheduler

    scheduler = background_service.GMFLV2_SCHEDULER
    assert isinstance(scheduler, GenericCrawlerScheduler)
    interval = scheduler.exec_info.info.default_interval_seconds
    assert interval == 24 * 3600
    assert scheduler.crawler.round_interval_seconds == interval

    crawler = gmflv2_module.GetRmFollowingListV2()
    crawler.round_interval_seconds = interval
    crawler._start_round_deadline()
    assert crawler.round_deadline == 0
    assert crawler._round_deadline_reached() is False
    assert crawler._round_winding_down is False

    # 显式开启兜底：仍按 interval * ratio 计算（可配置能力保留）
    crawler.round_deadline_enabled = True
    crawler._start_round_deadline()
    assert crawler.round_deadline - crawler.round_start == int(
        interval * crawler.round_deadline_ratio
    )


# ============================================================================
# 5. BAPI 预筛 / QPS / 连续 null 退避
# ============================================================================


def test_dyn_detail_has_lottery_feature():
    assert bapi_module.dyn_detail_has_lottery_feature(
        {
            "extend": {"origDesc": [{"type": "desc_type_lottery"}]},
            "modules": [],
        }
    )
    assert bapi_module.dyn_detail_has_lottery_feature(
        {
            "extend": {},
            "modules": [
                {"moduleAdditional": {"up": {"lotteryType": 1}}},
            ],
        }
    )
    assert bapi_module.dyn_detail_has_lottery_feature(
        {
            "extend": {},
            "modules": [
                {"moduleDesc": {"desc": [{"type": "desc_type_lottery"}]}},
            ],
        }
    )
    assert not bapi_module.dyn_detail_has_lottery_feature(
        {"extend": {}, "modules": [{"moduleDesc": {"desc": [{"type": "desc_type_text"}]}}]}
    )


@pytest.mark.asyncio
async def test_bapi_guard_qps_and_consecutive_null_backoff():
    cfg = SimpleNamespace(
        enabled=True,
        max_qps=20.0,
        consecutive_null_threshold=3,
        backoff_seconds=30.0,
        max_backoff_seconds=60.0,
    )
    guard = bapi_module.BapiLotteryGuard(cfg)
    for _ in range(3):
        assert await guard.acquire() is True
        guard.record_null()
    assert guard.backoff_active is True
    assert guard.backoff_count == 1
    assert await guard.acquire() is False
    snap = guard.snapshot()
    assert isinstance(snap, BapiLotteryGuardStatus)
    assert snap.null_rate == 1.0
    assert snap.backoff_until_ts >= int(time.time())
    assert snap.backoff_active is True


@pytest.mark.asyncio
async def test_bapi_pipeline_prefilter_skips_bapi(monkeypatch):
    guard = bapi_module.BapiLotteryGuard(
        SimpleNamespace(
            enabled=True,
            max_qps=100.0,
            consecutive_null_threshold=30,
            backoff_seconds=60.0,
            max_backoff_seconds=900.0,
        )
    )
    monkeypatch.setattr(bapi_module, "bapi_lottery_guard", guard)
    monkeypatch.setattr(
        bapi_module, "_has_lottery_feature", lambda *args: asyncio.sleep(0, result=False)
    )

    async def _should_not_call(*args, **kwargs):
        raise AssertionError("预筛未命中时不应调用 BAPI")

    monkeypatch.setattr(bapi_module, "get_lot_notice", _should_not_call)
    from log.base_log import myfastapi_logger

    robot = bapi_module.LotteryApiRobot(log=myfastapi_logger, business_type=2)
    assert await robot.pipeline(2, 12345) == WorkerStatus.nullData
    assert guard.prefilter_skipped == 1
    assert guard.calls == 0  # 未发出 BAPI 请求，不计入 null 率分母


# ============================================================================
# 6. 调度进度评估点 / 卡死优雅收尾（不再杀旧开新）
# ============================================================================


def _progress_crawler(snapshot):
    """构造带进度快照的最小假爬虫（只测调度决策，不触发真实抓取）。"""
    class _Crawler:
        crawler_name = "test_progress"
        log = SimpleNamespace(
            info=lambda *a, **k: None,
            warning=lambda *a, **k: None,
            debug=lambda *a, **k: None,
        )

        def __init__(self):
            self.plugins: list = []
            self.decisions: list[tuple[str, str]] = []
            self.stop_reasons: list[str] = []
            self.persist_reasons: list[str] = []
            self.round_task = None
            self.cleared = 0

        def round_progress_snapshot(self):
            return snapshot

        def record_round_decision(self, decision: str, reason: str = "") -> None:
            self.decisions.append((decision, reason))

        def request_round_stop(self, reason: str) -> None:
            self.stop_reasons.append(reason)

        def clear_round_stop_request(self) -> None:
            self.cleared += 1

        async def force_persist_round_leftovers(self, reason: str = "") -> int:
            self.persist_reasons.append(reason)
            return 0

        async def main(self) -> None:
            return None

    return _Crawler()


def _make_progress_scheduler(crawler, *, name: str):
    from Service.BaseCrawler.launcher.scheduler_launcher import BaseScheduler

    scheduler = BaseScheduler(
        func=crawler.main,
        cron_expr="0 2 * * *",
        default_interval_seconds=15 * 3600,
        crawler_name=name,
        run_on_startup=True,
    )
    scheduler.crawler = crawler
    scheduler._first_fire = False
    return scheduler


def _remove_scheduler_job(scheduler):
    from Utils.通用.Common import GLOBAL_SCHEDULER

    if GLOBAL_SCHEDULER.get_job(scheduler.job_id):
        GLOBAL_SCHEDULER.remove_job(scheduler.job_id)


def test_evaluate_running_round_decisions():
    """阈值参数化纯函数：健康/追平继续，零进展/泄漏/持续失败/无出口才重开。"""
    from Service.BaseCrawler.round_lifecycle import (
        CrawlerRoundProgress,
        RoundDecisionAction,
        RoundStuckPolicy,
        evaluate_running_round,
    )

    now = 1_700_000_000
    policy = RoundStuckPolicy(
        no_progress_seconds=100,
        grace_seconds=10,
        content_stale_seconds=500,
        consecutive_failure_threshold=5,
        proxy_blocked_seconds=200,
        worker_leak_ratio=2.0,
        worker_leak_margin=1,
        graceful_stop_timeout_seconds=1,
    )
    base = dict(
        round_no=1,
        round_start_ts=now - 1000,
        progress_seq=3,
        content_seq=1,
        last_progress_ts=now - 5,
        last_content_ts=now - 5,
        consecutive_failure_count=0,
        active_worker_count=2,
        worker_capacity=2,
        supports_progress=True,
    )
    d = evaluate_running_round(
        CrawlerRoundProgress(**base), now=now, policy=policy
    )
    assert d.action is RoundDecisionAction.CONTINUE_RUNNING
    assert d.reason == "healthy_progress"

    d = evaluate_running_round(
        CrawlerRoundProgress(**{**base, "is_caught_up": True}),
        now=now,
        policy=policy,
    )
    assert d.action is RoundDecisionAction.CONTINUE_RUNNING
    assert d.reason == "caught_up_normal_exit"

    d = evaluate_running_round(
        CrawlerRoundProgress(**{**base, "last_progress_ts": now - 200}),
        now=now,
        policy=policy,
    )
    assert d.action is RoundDecisionAction.GRACEFUL_RESTART
    assert d.reason == "no_progress"

    d = evaluate_running_round(
        CrawlerRoundProgress(**{**base, "active_worker_count": 5}),
        now=now,
        policy=policy,
    )
    assert d.action is RoundDecisionAction.GRACEFUL_RESTART
    assert d.reason == "worker_leak"

    d = evaluate_running_round(
        CrawlerRoundProgress(
            **{
                **base,
                "last_content_ts": now - 1000,
                "consecutive_failure_count": 5,
            }
        ),
        now=now,
        policy=policy,
    )
    assert d.action is RoundDecisionAction.GRACEFUL_RESTART
    assert d.reason == "persistent_failures"

    d = evaluate_running_round(
        CrawlerRoundProgress(
            **{
                **base,
                "last_content_ts": now - 1000,
                "proxy_blocked": True,
                "proxy_blocked_seconds": 200,
            }
        ),
        now=now,
        policy=policy,
    )
    assert d.action is RoundDecisionAction.GRACEFUL_RESTART
    assert d.reason == "proxy_blocked_no_recovery"

    d = evaluate_running_round(
        CrawlerRoundProgress(
            **{
                **base,
                "round_start_ts": now - 1,
                "last_progress_ts": now - 1,
            }
        ),
        now=now,
        policy=policy,
    )
    assert d.action is RoundDecisionAction.CONTINUE_RUNNING
    assert d.reason == "round_grace_period"

    d = evaluate_running_round(
        CrawlerRoundProgress(**{**base, "supports_progress": False}),
        now=now,
        policy=policy,
    )
    assert d.action is RoundDecisionAction.CONTINUE_RUNNING
    assert d.reason == "progress_hook_unavailable"


@pytest.mark.asyncio
async def test_trigger_keeps_healthy_round_running_without_cancel():
    """旧轮健康推进时新触发只合并留痕：不 cancel、不开新轮、touch_progress。"""
    from Service.BaseCrawler.round_lifecycle import CrawlerRoundProgress
    from log.base_log import myfastapi_logger
    from Utils.通用.Common import GLOBAL_SCHEDULER

    now = int(time.time())
    snapshot = CrawlerRoundProgress(
        round_no=3,
        round_start_ts=now - 3600,
        progress_seq=10,
        content_seq=2,
        last_progress_ts=now - 10,
        last_content_ts=now - 20,
        active_worker_count=2,
        worker_capacity=2,
        is_caught_up=False,
        supports_progress=True,
        progress_desc="cursor_rid=123",
    )
    crawler = _progress_crawler(snapshot)
    touched: list[int] = []
    crawler.plugins.append(
        SimpleNamespace(touch_progress=lambda: touched.append(1))
    )
    scheduler = _make_progress_scheduler(crawler, name="test_healthy_trigger")
    old_task = asyncio.create_task(asyncio.sleep(30))
    scheduler.crawler_asyncio_task = old_task
    lines: list[str] = []
    sink_id = myfastapi_logger.add(
        lambda message: lines.append(str(message)),
        level="WARNING",
        filter=lambda record: "event=round_continue_running" in record["message"],
    )
    runs = 0

    async def fake_run() -> None:
        nonlocal runs
        runs += 1

    scheduler._run_and_save_exec_time = fake_run
    try:
        await scheduler.run()
        assert scheduler.crawler_asyncio_task is old_task
        assert not old_task.done() and not old_task.cancelled()
        assert crawler.stop_reasons == []
        assert touched == [1]
        assert scheduler.last_round_decision == "continue_running"
        assert scheduler.last_round_decision_reason == "healthy_progress"
        assert crawler.decisions == [("continue_running", "healthy_progress")]
        assert any("event=round_continue_running" in line for line in lines)
        assert runs == 0
        assert GLOBAL_SCHEDULER.get_job(scheduler.job_id) is not None
    finally:
        myfastapi_logger.remove(sink_id)
        if not old_task.done():
            old_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await old_task
        _remove_scheduler_job(scheduler)


@pytest.mark.asyncio
async def test_trigger_keeps_caught_up_round_for_normal_exit():
    """已追平最新水位的旧轮按业务正常退出，不终止也不开新轮。"""
    from Service.BaseCrawler.round_lifecycle import CrawlerRoundProgress

    now = int(time.time())
    snapshot = CrawlerRoundProgress(
        round_no=4,
        round_start_ts=now - 3600,
        progress_seq=20,
        last_progress_ts=now - 5,
        active_worker_count=2,
        worker_capacity=2,
        is_caught_up=True,
        supports_progress=True,
    )
    crawler = _progress_crawler(snapshot)
    scheduler = _make_progress_scheduler(crawler, name="test_caught_up_trigger")
    old_task = asyncio.create_task(asyncio.sleep(30))
    scheduler.crawler_asyncio_task = old_task

    async def fake_run() -> None:
        raise AssertionError("已追平的旧轮不应开新轮")

    scheduler._run_and_save_exec_time = fake_run
    try:
        await scheduler.run()
        assert scheduler.crawler_asyncio_task is old_task
        assert crawler.stop_reasons == []
        assert scheduler.last_round_decision == "continue_running"
        assert scheduler.last_round_decision_reason == "caught_up_normal_exit"
    finally:
        old_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await old_task
        _remove_scheduler_job(scheduler)


@pytest.mark.asyncio
async def test_stuck_round_gracefully_stops_then_starts_new():
    """真正卡死才终止：先请求协作式优雅收尾，旧轮自行退出后开新轮。"""
    from Service.BaseCrawler.round_lifecycle import CrawlerRoundProgress
    from log.base_log import myfastapi_logger

    now = int(time.time())
    snapshot = CrawlerRoundProgress(
        round_no=5,
        round_start_ts=now - 6000,
        progress_seq=1,
        content_seq=0,
        last_progress_ts=now - 6000,
        last_content_ts=0,
        active_worker_count=2,
        worker_capacity=2,
        supports_progress=True,
    )
    crawler = _progress_crawler(snapshot)
    stop_event = asyncio.Event()

    def request_stop(reason: str) -> None:
        crawler.stop_reasons.append(reason)
        stop_event.set()

    crawler.request_round_stop = request_stop  # type: ignore[method-assign]
    scheduler = _make_progress_scheduler(crawler, name="test_stuck_restart")

    async def old_round() -> None:
        await stop_event.wait()

    old_task = asyncio.create_task(old_round())
    scheduler.crawler_asyncio_task = old_task
    runs = 0

    async def fake_run() -> None:
        nonlocal runs
        runs += 1

    scheduler._run_and_save_exec_time = fake_run
    lines: list[str] = []
    sink_id = myfastapi_logger.add(
        lambda message: lines.append(str(message)),
        level="WARNING",
        filter=lambda record: "round_stuck_graceful_restart" in record["message"],
    )
    try:
        await scheduler.run()
        new_task = scheduler.crawler_asyncio_task
        assert new_task is not None and new_task is not old_task
        await new_task
        assert old_task.done() and not old_task.cancelled()
        assert crawler.stop_reasons == ["no_progress"]
        assert crawler.cleared == 1
        assert runs == 1
        assert scheduler.last_round_decision == "graceful_restart"
        assert scheduler.last_round_decision_reason == "no_progress"
        assert any("event=round_stuck_graceful_restart" in line for line in lines)
    finally:
        myfastapi_logger.remove(sink_id)
        _remove_scheduler_job(scheduler)


@pytest.mark.asyncio
async def test_stuck_round_timeout_persists_leftovers_before_cancel(monkeypatch):
    """旧轮不响应优雅停止时：超时兜底先落盘 pending 再取消，不丢任务。"""
    from CONFIG import CONFIG
    from Service.BaseCrawler.round_lifecycle import CrawlerRoundProgress

    now = int(time.time())
    snapshot = CrawlerRoundProgress(
        round_no=6,
        round_start_ts=now - 6000,
        progress_seq=1,
        last_progress_ts=now - 6000,
        active_worker_count=2,
        worker_capacity=2,
        supports_progress=True,
    )
    crawler = _progress_crawler(snapshot)
    scheduler = _make_progress_scheduler(crawler, name="test_stuck_timeout")
    monkeypatch.setattr(
        CONFIG.crawler_runtime, "round_graceful_stop_timeout_seconds", 0.01
    )
    old_task = asyncio.create_task(asyncio.sleep(30))
    scheduler.crawler_asyncio_task = old_task
    runs = 0

    async def fake_run() -> None:
        nonlocal runs
        runs += 1

    scheduler._run_and_save_exec_time = fake_run
    try:
        await scheduler.run()
        new_task = scheduler.crawler_asyncio_task
        assert new_task is not None and new_task is not old_task
        await new_task
        assert old_task.cancelled()
        assert crawler.persist_reasons == ["no_progress"]
        assert crawler.stop_reasons == ["no_progress"]
        assert runs == 1
        assert scheduler.last_round_decision_reason == "no_progress"
    finally:
        if old_task and not old_task.done():
            old_task.cancel()
        _remove_scheduler_job(scheduler)


@pytest.mark.asyncio
async def test_run_cooperative_stop_winds_down_without_cancellation(monkeypatch):
    """run() 响应 request_round_stop：优雅收尾并持久化队列任务，正常返回。"""
    from Service.BaseCrawler import retry_queue

    persisted: list[int] = []

    async def _mark_pending(task_type, business_id, **_kwargs):
        persisted.append(business_id)

    monkeypatch.setattr(retry_queue.crawl_failed_task_dao, "mark_pending", _mark_pending)
    crawler = _make_crawler(deadline_enabled=False)
    crawler.retry_task_type = "get_dyn"
    warnings = _capture_warnings(monkeypatch, crawler)

    async def stop_soon() -> None:
        await asyncio.sleep(0.05)
        crawler.request_round_stop("cooperative_test")

    stopper = asyncio.create_task(stop_soon())
    try:
        await asyncio.wait_for(
            crawler.run(init_params=_Params(id=1)), timeout=5
        )
    finally:
        if not stopper.done():
            stopper.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await stopper
    assert crawler.round_no == 1
    assert crawler.status.is_running is False
    assert crawler._round_task is None
    assert crawler._round_stop_requested is True
    assert len(crawler.handled) > 0
    assert any("event=round_wind_down" in msg for msg in warnings)
    assert len(persisted) > 0


@pytest.mark.asyncio
async def test_force_persist_round_leftovers_writes_queue_to_pending(monkeypatch):
    """超时兜底落盘：不依赖当前轮归属，直接把队列与延迟重入队任务写回 pending。"""
    from Service.BaseCrawler import retry_queue

    persisted: list[int] = []

    async def _mark_pending(task_type, business_id, **_kwargs):
        persisted.append(business_id)

    monkeypatch.setattr(
        retry_queue.crawl_failed_task_dao, "mark_pending", _mark_pending
    )
    crawler = _make_crawler(deadline_enabled=False)
    crawler.retry_task_type = "get_dyn"
    await crawler.task_queue.put(WorkerModel(params=_Params(id=21), seqId=21))
    await crawler.task_queue.put(WorkerModel(params=_Params(id=22), seqId=22))
    # 本轮实际仍在运行（_other_round_alive 会拦截常规回收），兜底方法仍须落盘
    other = asyncio.create_task(asyncio.sleep(30))
    crawler._round_task = other
    try:
        count = await crawler.force_persist_round_leftovers("no_progress")
    finally:
        other.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await other
    assert count == 2
    assert sorted(persisted) == [21, 22]
    assert crawler.task_queue.empty()


def test_status_exposes_round_decision_and_progress_fields():
    """状态插件暴露调度决策 / 决策原因 / 决策时间（秒级 int）与进展序号。"""
    crawler = _make_crawler(deadline_enabled=False)
    crawler.record_round_decision("continue_running", "healthy_progress")
    crawler.note_round_progress(content=True, desc="cursor_rid=100")
    dump = crawler.status.model_dump()
    assert dump["round_decision"] == "continue_running"
    assert dump["round_decision_reason"] == "healthy_progress"
    assert isinstance(dump["round_decision_ts"], int) and dump["round_decision_ts"] > 0
    assert dump["round_progress_seq"] >= 1
    assert isinstance(dump["round_last_progress_ts"], int)
    assert isinstance(dump["round_last_content_ts"], int)
