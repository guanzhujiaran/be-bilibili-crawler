# -*- coding: utf-8 -*-
"""爬虫「故障收敛」单测：重入队上限 / 代理池熔断 / 失败告警聚合 / 专线出口观测。

对应线上事故（2026-11-15）：专线被风控冷却后业务请求静默落到免费池，池子整体
不可用时同一批任务被无限打回队列，ERROR 稳定 26 条/分钟、有效数据为 0。

这里全部用内存桩 / 假时钟，不连 Redis / MySQL / RabbitMQ。
"""

import asyncio
import gc
import time
import warnings
from datetime import datetime, timedelta
from typing import AsyncGenerator

import pytest

from CONFIG import CrawlerAlertConfig, CrawlerBreakerConfig
from Models.base.custom_pydantic import CustomBaseModelHashable
from Service.BaseCrawler.config import CrawlerConfig, PluginConfig
from Service.BaseCrawler.CrawlerType import UnlimitedCrawler
import Service.BaseCrawler.CrawlerType as crawler_type_module
from Service.BaseCrawler.model.base import WorkerModel, WorkerStatus
from Service.BaseCrawler.plugin.statusPlugin import StatsPlugin
from Service.BaseCrawler.resilience import (
    BreakerSnapshot,
    FailureAlertThrottle,
    ProxyCircuitBreaker,
    ProxyCircuitState,
)
from Utils.通用.Common import ConcurrencyLimit
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.redisProxyRequest.RedisRequestProxy import RequestWithProxy
import Utils.代理.数据库操作.ProxyHealth as proxy_health_module
from Utils.代理.数据库操作.ProxyHealth import ProxyHealthStore


class _Params(CustomBaseModelHashable):
    rid: int

    def __hash__(self) -> int:
        return hash(self.rid)


class _FakeLog:
    """收集 WARNING / INFO 的假日志器（loguru 之外的鸭子类型）。"""

    def __init__(self) -> None:
        self.warnings: list[str] = []
        self.infos: list[str] = []

    def warning(self, msg: str, *args, **kwargs) -> None:
        self.warnings.append(str(msg))

    def info(self, msg: str, *args, **kwargs) -> None:
        self.infos.append(str(msg))

    def debug(self, msg: str, *args, **kwargs) -> None:
        pass

    def exception(self, msg: str, *args, **kwargs) -> None:
        self.warnings.append(str(msg))


class _FakeClock:
    """可控的单调时钟，避免测试真的 sleep。"""

    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


# ---------------------------------------------------------------------------
# 重入队上限
# ---------------------------------------------------------------------------


class _RequeueCapConfig(CrawlerConfig):
    crawler_name: str = "requeue-cap-test"
    concurrency_key: str = "reserve"
    requeue_on_fetch_fail: bool = True
    requeue_on_timeout: bool = True
    max_retries: int = -1
    max_requeue_per_task: int = 3
    requeue_max_task_seconds: float = 0
    requeue_delay_base: int | None = 0
    worker_error_delay: int = 0
    log_error: bool = False
    proxy_tier: ProxyTier = ProxyTier.FAST
    plugins: list[PluginConfig] = [PluginConfig("stats_plugin", StatsPlugin)]


class _DurationCapConfig(_RequeueCapConfig):
    max_requeue_per_task: int = 100
    requeue_max_task_seconds: float = 60.0


class _FailingCrawler(UnlimitedCrawler[_Params]):
    Config = _RequeueCapConfig

    def __init__(self) -> None:
        self.calls = 0
        super().__init__()

    async def is_stop(self) -> bool:
        return False

    async def key_params_gen(
        self, params: _Params | None = None
    ) -> AsyncGenerator[_Params, None]:
        if params is None:
            return
        yield params

    async def handle_fetch(self, params: _Params) -> WorkerStatus:
        self.calls += 1
        return WorkerStatus.fail

    async def main(self, *args, **kwargs) -> None:
        return None


class _DurationCrawler(_FailingCrawler):
    Config = _DurationCapConfig


def test_requeue_limit_reason_prefers_strictest_cap():
    """max_retries / 重入队次数 / 累计时长三道限取最先到的一条。"""
    crawler = _FailingCrawler()
    worker_model = WorkerModel(params=_Params(rid=1), seqId=0)
    worker_model.fetchStatus = WorkerStatus.fail

    assert crawler._requeue_limit_reason(worker_model) is None
    worker_model.retry_count = 3
    limit = crawler._requeue_limit_reason(worker_model)
    assert limit is not None and limit[0] == "requeue_cap"
    assert crawler._should_requeue(worker_model) is False
    assert crawler._final_fail_tally.requeue_cap == 1

    slow = _DurationCrawler()
    stale = WorkerModel(
        params=_Params(rid=2),
        seqId=0,
        created_at=datetime.now() - timedelta(seconds=120),
    )
    stale.fetchStatus = WorkerStatus.fail
    limit = slow._requeue_limit_reason(stale)
    assert limit is not None and limit[0] == "duration_cap"
    assert slow._should_requeue(stale) is False
    assert slow._final_fail_tally.duration_cap == 1


async def test_requeue_cap_terminates_task_and_keeps_stats():
    """达到重入队上限后任务终止：不再打回队列，且统计口径不变。"""
    crawler = _FailingCrawler()
    gate = ConcurrencyLimit(1)
    queue: asyncio.Queue[WorkerModel | None] = asyncio.Queue()
    worker_model = WorkerModel(params=_Params(rid=1), seqId=0)
    await queue.put(worker_model)
    workers = [asyncio.create_task(crawler.worker(queue, gate))]
    try:
        for _ in range(300):
            if crawler.stats_plugin.processed_items_count >= 4:
                break
            await asyncio.sleep(0.02)
    finally:
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)

    assert crawler.calls == 4, "首次 + 3 次重入队后必须停止"
    assert worker_model.retry_count == 3
    assert worker_model.fetchStatus is WorkerStatus.fail
    # 统计口径保持：重排 3 次 + 最终失败 1 次（不再线性增长）
    assert crawler.stats_plugin.requeued_count == 3
    assert crawler.stats_plugin.fail_count == 1
    assert crawler.stats_plugin.attempt_count == 4


# ---------------------------------------------------------------------------
# 代理池熔断
# ---------------------------------------------------------------------------


def _breaker(clock: _FakeClock, **overrides) -> tuple[ProxyCircuitBreaker, _FakeLog]:
    config = CrawlerBreakerConfig(
        enabled=True,
        consecutive_proxy_failures=3,
        window_seconds=1000.0,
        min_samples=1000,
        min_success_rate=0.0,
        open_seconds_min=10.0,
        open_seconds_max=20.0,
        probe_limit=1,
        probe_successes=2,
        log_interval=1.0,
        **overrides,
    )
    log = _FakeLog()
    return ProxyCircuitBreaker("breaker-test", config, log, clock=clock), log


async def test_breaker_opens_after_consecutive_pool_failures():
    clock = _FakeClock(100.0)
    breaker, log = _breaker(clock)
    for _ in range(3):
        await breaker.record_failure("重试预算耗尽", pool_level=True)

    assert breaker.state is ProxyCircuitState.OPEN
    assert (await breaker.snapshot()).retry_after_seconds == pytest.approx(10.0, abs=0.1)
    assert sum("熔断开启" in msg for msg in log.warnings) == 1
    # 非池级失败不累计连续计数
    breaker2, _ = _breaker(_FakeClock())
    for _ in range(10):
        await breaker2.record_failure("单条代理网络错误", pool_level=False)
    assert breaker2.state is ProxyCircuitState.CLOSED


async def test_breaker_half_open_recovers_after_probe_successes():
    clock = _FakeClock(0.0)
    breaker, log = _breaker(clock)
    for _ in range(3):
        await breaker.record_failure("没有可用代理", pool_level=True)
    assert breaker.state is ProxyCircuitState.OPEN

    clock.now += 10.5
    await breaker.wait_until_ready()
    assert breaker.state is ProxyCircuitState.HALF_OPEN
    assert sum("进入半开探测：" in msg for msg in log.warnings) == 1

    await breaker.record_success()
    assert breaker.state is ProxyCircuitState.HALF_OPEN
    await breaker.record_success()
    assert breaker.state is ProxyCircuitState.CLOSED
    assert sum("熔断解除" in msg for msg in log.warnings) == 1


async def test_half_open_probe_lease_releases_leaked_slot():
    """探测协程被取消时不回记账分支：名额必须靠租约强制归还，否则永久卡半开。"""
    clock = _FakeClock(0.0)
    breaker, _ = _breaker(clock, probe_lease_seconds=30.0)
    for _ in range(3):
        await breaker.record_failure("没有可用代理", pool_level=True)

    clock.now += 10.5
    await breaker.wait_until_ready()  # 占用唯一探测名额
    assert (await breaker.snapshot()).probes_in_flight == 1

    # 租约未到期：第二个请求拿不到名额（会持续等待）
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(breaker.wait_until_ready(), timeout=0.2)

    # 租约到期：按「协程被取消」处理，强制归还后可以继续探测
    clock.now += 31
    await asyncio.wait_for(breaker.wait_until_ready(), timeout=1.0)
    assert (await breaker.snapshot()).probes_in_flight == 1


async def test_breaker_opens_on_window_pool_failures_despite_successes():
    """连续计数被「夹在中间的成功」清零时，窗口内池级失败达标仍必须熔断。

    2026-12-02 事故：913 次池级失败、零次熔断 —— 多 worker 并发下任何一次成功
    都会把 ``consecutive_pool_failures`` 清零，连续计数永远到不了阈值。
    """
    clock = _FakeClock(0.0)
    config = CrawlerBreakerConfig(
        enabled=True,
        consecutive_proxy_failures=3,
        pool_failure_window_seconds=300.0,
        window_seconds=1000.0,
        min_samples=1000,
        min_success_rate=0.0,
        open_seconds_min=10.0,
        open_seconds_max=20.0,
        log_interval=1.0,
    )
    log = _FakeLog()
    breaker = ProxyCircuitBreaker("window", config, log, clock=clock)

    for _ in range(2):
        await breaker.record_failure("重试预算耗尽", pool_level=True)
        await breaker.record_success()  # 并发成功：连续计数被清零
    assert breaker.state is ProxyCircuitState.CLOSED

    await breaker.record_failure("重试预算耗尽", pool_level=True)
    assert breaker.state is ProxyCircuitState.OPEN
    assert (await breaker.snapshot()).pool_failures_in_window == 3
    assert sum("熔断开启" in msg for msg in log.warnings) == 1


async def test_breaker_open_warning_only_once_per_episode():
    """一次事故只应出现一次「熔断开启」WARNING：半开探测失败重新熔断降级为 INFO。"""
    clock = _FakeClock(0.0)
    breaker, log = _breaker(clock)
    for _ in range(3):
        await breaker.record_failure("重试预算耗尽", pool_level=True)
    assert sum("熔断开启" in msg for msg in log.warnings) == 1

    clock.now += 10.5
    await breaker.wait_until_ready()  # 占用探测名额 → 半开
    await breaker.record_failure("探测失败", pool_level=True)  # 再次熔断
    assert breaker.state is ProxyCircuitState.OPEN
    assert sum("熔断开启" in msg for msg in log.warnings) == 1, log.warnings
    assert sum("熔断开启" in msg for msg in log.infos) == 1, log.infos


async def test_breaker_opens_on_low_success_rate():
    config = CrawlerBreakerConfig(
        enabled=True,
        consecutive_proxy_failures=0,
        window_seconds=1000.0,
        min_samples=3,
        min_success_rate=0.6,
        open_seconds_min=5.0,
        open_seconds_max=5.0,
        probe_successes=1,
        log_interval=1.0,
    )
    clock = _FakeClock()
    breaker = ProxyCircuitBreaker("rate", config, _FakeLog(), clock=clock)
    await breaker.record_success()
    await breaker.record_success()
    await breaker.record_failure("超时", pool_level=False)
    assert breaker.state is ProxyCircuitState.CLOSED
    await breaker.record_failure("超时", pool_level=False)
    assert breaker.state is ProxyCircuitState.OPEN


async def test_breaker_disabled_never_opens():
    config = CrawlerBreakerConfig(enabled=False, consecutive_proxy_failures=1)
    breaker = ProxyCircuitBreaker("disabled", config, _FakeLog(), clock=_FakeClock())
    for _ in range(5):
        await breaker.record_failure("重试预算耗尽", pool_level=True)
    assert breaker.state is ProxyCircuitState.CLOSED


async def test_snapshot_now_matches_async_snapshot():
    """同步快照与 await snapshot() 完全一致，不改变计数与状态机口径。"""
    clock = _FakeClock(100.0)
    breaker, _ = _breaker(clock)
    await breaker.record_success()
    await breaker.record_failure("重试预算耗尽", pool_level=True)
    await breaker.record_failure("重试预算耗尽", pool_level=True)
    await breaker.record_failure("重试预算耗尽", pool_level=True)

    sync_snap = breaker.snapshot_now()
    async_snap = await breaker.snapshot()
    assert sync_snap.model_dump(mode="json") == async_snap.model_dump(mode="json")
    assert sync_snap.state is ProxyCircuitState.OPEN
    assert sync_snap.retry_after_seconds > 0


def test_stats_plugin_breaker_sync_returns_snapshot_without_warning():
    """同步 computed_field 必须返回真实熔断快照，且不能泄漏未 await 的协程。"""
    crawler = _FailingCrawler()
    breaker, _ = _breaker(_FakeClock(100.0))
    crawler._breaker = breaker
    stats = crawler.stats_plugin

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        snapshot = stats.breaker
        serialized = stats.model_dump(mode="json")["breaker"]
        gc.collect()

    assert not any("was never awaited" in str(w.message) for w in caught), caught
    assert isinstance(snapshot, dict)
    assert {"state", "success_rate", "retry_after_seconds"} <= snapshot.keys()
    assert serialized == snapshot


def test_stats_plugin_breaker_closes_legacy_async_coroutine():
    """兼容只有 async snapshot() 的旧对象：显式关闭协程，不能产生 RuntimeWarning。"""
    crawler = _FailingCrawler()

    class _LegacyBreaker:
        async def snapshot(self) -> BreakerSnapshot:
            return BreakerSnapshot()

    crawler._breaker = _LegacyBreaker()
    stats = crawler.stats_plugin

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert stats.breaker is None
        gc.collect()

    assert not any("was never awaited" in str(w.message) for w in caught), caught


# ---------------------------------------------------------------------------
# 失败告警聚合
# ---------------------------------------------------------------------------


class _AlertConfig(_RequeueCapConfig):
    log_error: bool = True
    requeue_on_fetch_fail: bool = False
    max_requeue_per_task: int = 0


class _RaisingCrawler(UnlimitedCrawler[_Params]):
    Config = _AlertConfig

    def __init__(self, exc: BaseException) -> None:
        self.exc = exc
        super().__init__()

    async def is_stop(self) -> bool:
        return False

    async def key_params_gen(
        self, params: _Params | None = None
    ) -> AsyncGenerator[_Params, None]:
        if params is None:
            return
        yield params

    async def handle_fetch(self, params: _Params) -> WorkerStatus:
        raise self.exc

    async def main(self, *args, **kwargs) -> None:
        return None


def test_alert_throttle_pushes_first_then_aggregates():
    clock = _FakeClock(1000.0)
    config = CrawlerAlertConfig(
        enabled=True,
        window_seconds=100.0,
        min_interval_seconds=10.0,
        max_push_per_window=1,
    )
    throttle = FailureAlertThrottle(config, clock=clock)

    first = throttle.hit()
    assert first.push is True and first.aggregated is False and first.count == 1

    for _ in range(5):
        clock.now += 1
        decision = throttle.hit()
        assert decision.push is False
    assert decision.suppressed == 5
    assert decision.count == 6

    # 窗口滚动：把上一窗口积压合并成一条汇总
    clock.now = 1000.0 + 101
    summary = throttle.hit()
    assert summary.push is True and summary.aggregated is True
    assert summary.suppressed == 5
    assert summary.count == 7
    assert throttle.flush() is None


def test_alert_throttle_flush_pushes_pending():
    clock = _FakeClock()
    config = CrawlerAlertConfig(
        enabled=True,
        window_seconds=300.0,
        min_interval_seconds=60.0,
        max_push_per_window=1,
    )
    throttle = FailureAlertThrottle(config, clock=clock)
    throttle.hit()
    for _ in range(3):
        clock.now += 1
        throttle.hit()
    decision = throttle.flush()
    assert decision is not None and decision.push is True
    assert decision.suppressed == 3


def test_alert_throttle_disabled_pushes_every_time():
    config = CrawlerAlertConfig(enabled=False)
    throttle = FailureAlertThrottle(config, clock=_FakeClock())
    decisions = [throttle.hit() for _ in range(3)]
    assert all(item.push for item in decisions)


async def test_execute_fetch_aggregates_failure_alerts(monkeypatch):
    """_execute_fetch 的失败推送必须按窗口聚合，不能每个任务一条。"""
    pushed: list[tuple[str, str, str]] = []

    async def _fake_push(
        *, subject: str, content: str, topic: str = "[f]"
    ) -> None:
        pushed.append((subject, content, topic))

    monkeypatch.setattr(crawler_type_module, "a_push_error", _fake_push)
    crawler = _RaisingCrawler(RuntimeError("boom"))
    worker_model = WorkerModel(params=_Params(rid=1), seqId=0)

    for _ in range(5):
        status = await crawler._execute_fetch(worker_model)
        assert status is WorkerStatus.fail

    assert len(pushed) == 1, f"失败风暴必须聚合成一条，实际 {len(pushed)} 条"
    subject, content, topic = pushed[0]
    assert "失败首次告警" in content
    assert "RuntimeError" in content
    # 未知异常属真报错：仍用失败主题 [f]
    assert topic == "[f]"
    assert subject == "运行异常"
    # 窗口内其余 4 次只累加，不产生新的推送
    assert crawler._alert_throttle.snapshot().suppressed == 4


class _RecordLog:
    """按等级分别收集日志，用于验证接口报错分级。"""

    def __init__(self) -> None:
        self.warnings: list[str] = []
        self.errors: list[str] = []
        self.exceptions: list[str] = []
        self.debugs: list[str] = []

    def warning(self, msg: str, *args, **kwargs) -> None:
        self.warnings.append(str(msg))

    def error(self, msg: str, *args, **kwargs) -> None:
        self.errors.append(str(msg))

    def exception(self, msg: str, *args, **kwargs) -> None:
        self.exceptions.append(str(msg))

    def debug(self, msg: str, *args, **kwargs) -> None:
        self.debugs.append(str(msg))

    def info(self, msg: str, *args, **kwargs) -> None:
        pass


async def test_execute_fetch_classifies_failure_log_levels(monkeypatch):
    """接口报错分级：外部/通道失败 WARNING 聚合，未知异常才 ERROR + 堆栈。"""
    from Service.GrpcModule.Models.CustomRequestErrorModel import (
        RequestProxyUnavailableError,
    )

    pushed: list[tuple[str, str, str]] = []

    async def _fake_push(
        *, subject: str, content: str, topic: str = "[f]"
    ) -> None:
        pushed.append((subject, content, topic))

    monkeypatch.setattr(crawler_type_module, "a_push_error", _fake_push)

    # 1) 代理池不可用（no_proxy）：WARNING 日志 + 警告主题 [w] 推送
    recoverable = _RaisingCrawler(
        RequestProxyUnavailableError("no exit", reason="pool_empty")
    )
    rec = _RecordLog()
    recoverable.log = rec
    worker_model = WorkerModel(params=_Params(rid=1), seqId=0)
    for _ in range(3):
        assert await recoverable._execute_fetch(worker_model) is WorkerStatus.fail
    assert len(rec.warnings) == 1, rec.warnings
    assert "level=WARNING" in rec.warnings[0]
    assert "reason=no_proxy" in rec.warnings[0]
    assert "suppressed=0" in rec.warnings[0]
    assert rec.errors == [] and rec.exceptions == []
    assert rec.debugs, "窗口内重复日志应降为 debug"
    assert len(pushed) == 1
    subject, content, topic = pushed[0]
    assert topic == "[w]"
    assert subject == "接口告警"
    assert "等级=WARNING" in content

    # 2) 未知异常（unknown）：仍按 ERROR + 堆栈日志 + 失败主题 [f] 推送
    unknown = _RaisingCrawler(RuntimeError("boom"))
    rec2 = _RecordLog()
    unknown.log = rec2
    assert await unknown._execute_fetch(worker_model) is WorkerStatus.fail
    assert len(rec2.exceptions) == 1, rec2.exceptions
    assert "level=ERROR" in rec2.exceptions[0]
    assert "reason=unknown" in rec2.exceptions[0]
    assert rec2.warnings == [] and rec2.errors == []
    assert len(pushed) == 2
    subject2, content2, topic2 = pushed[1]
    assert topic2 == "[f]"
    assert subject2 == "运行异常"
    assert "等级=ERROR" in content2


# ---------------------------------------------------------------------------
# 专线出口可观测性
# ---------------------------------------------------------------------------


def test_local_exit_gate_logs_cooldown_start_and_recovery():
    rwp = RequestWithProxy()
    log = _FakeLog()
    rwp.log = log

    rwp._note_local_exit_gate(True, "前缀 2001:db8::/64")
    rwp._note_local_exit_gate(True, "前缀 2001:db8::/64")  # 重复调用不刷屏
    assert rwp._local_exit_cooling is True
    rwp._note_local_exit_gate(False)
    assert rwp._local_exit_cooling is False

    assert sum("进入风控冷却" in msg for msg in log.warnings) == 1
    assert sum("风控冷却结束" in msg for msg in log.warnings) == 1
    # 冷却开始那条必须写清降级策略与出口占比
    start = next(msg for msg in log.warnings if "进入风控冷却" in msg)
    assert "降级策略" in start
    assert "出口占比" in start


class _FakeCooldownRedis:
    """只实现 HGET 的最小 Redis 桩。"""

    def __init__(self) -> None:
        self.cooldown_until = 0

    async def hget(self, key: str, field: str) -> str:
        return str(self.cooldown_until)


async def test_prefix_cooldown_transition_warns_once(monkeypatch):
    store = ProxyHealthStore()
    fake = _FakeCooldownRedis()
    monkeypatch.setattr(store, "_get_client", lambda: fake)
    log = _FakeLog()
    monkeypatch.setattr(proxy_health_module, "sql_log", log)

    fake.cooldown_until = int(time.time()) + 3600
    assert await store.is_prefix_cooling("2001:db8::") is True
    assert await store.is_prefix_cooling("2001:db8::") is True

    fake.cooldown_until = 0
    assert await store.is_prefix_cooling("2001:db8::") is False

    assert sum("处于风控冷却中" in msg for msg in log.warnings) == 1
    assert sum("风控冷却结束" in msg for msg in log.warnings) == 1
