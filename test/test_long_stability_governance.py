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


# ============================================================================
# 4. GET_DYN 轮次截止 / 防叠跑
# ============================================================================


class _Params(CustomBaseModelHashable):
    id: int

    def __hash__(self) -> int:
        return hash(self.id)


def _make_crawler():
    class _WithStatusConfig(CrawlerConfig):
        plugins: list[PluginConfig] = [PluginConfig("status", StatsPlugin)]

    class _SlowCrawler(IncrementalIdCrawler[_Params]):
        Config = _WithStatusConfig
        id_field = "id"
        round_interval_seconds = 0.3
        round_deadline_ratio = 0.5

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
    crawler.round_interval_seconds = 0.3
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
    assert len(crawler.handled) < 2000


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
    crawler.round_interval_seconds = 0.001
    crawler.round_deadline_ratio = 0.5
    crawler._start_round_deadline()
    await asyncio.sleep(0.01)
    wm = WorkerModel(params=_Params(id=1), seqId=1)
    wm.fetchStatus = WorkerStatus.fail
    assert crawler._should_requeue(wm) is False
    assert crawler._round_winding_down is True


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
