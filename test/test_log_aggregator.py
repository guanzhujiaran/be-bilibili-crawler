# -*- coding: utf-8 -*-
"""日志聚合（``Utils/通用/LogAggregator.py``）与周期内存采样（memory_sampler）的单测。

背景：2026-12-03 故障期 docker 日志 41 分钟 27,567 条 WARNING（≈700 行/分钟），
已知不可用时每条请求都会重放同一批日志。聚合的目标是「同类事件 1 条/分钟」，
并且把被抑制的条数带在日志里（不能丢计数）。
"""

import time

import pytest

from Utils.FastAPI import memory_sampler
from Utils.通用.LogAggregator import LogAggregator


class _Clock:
    """可手动推进的时钟（避免单测真 sleep）。"""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_same_key_is_aggregated_within_window():
    clock = _Clock()
    agg = LogAggregator(interval=60.0, clock=clock)

    first = agg.hit("grpc_risk", "DynDetail")
    assert first.allowed is True
    assert first.suppressed == 0

    # 窗口内重复事件只计数，不再放行
    for _ in range(99):
        decision = agg.hit("grpc_risk", "DynDetail")
        assert decision.allowed is False

    # 窗口过后放行一次，并带上「被抑制了多少条」
    clock.advance(60.0)
    decision = agg.hit("grpc_risk", "DynDetail")
    assert decision.allowed is True
    assert decision.suppressed == 99


def test_different_keys_are_independent():
    clock = _Clock()
    agg = LogAggregator(interval=60.0, clock=clock)

    assert agg.hit("grpc_risk", "-352").allowed is True
    # 换一个原因（另一个 key）应立刻放行
    assert agg.hit("grpc_risk", "-412").allowed is True
    assert agg.hit("grpc_captcha", "no_token").allowed is True
    # 回到第一个 key：仍在窗口内
    assert agg.hit("grpc_risk", "-352").allowed is False


def test_high_cardinality_keys_do_not_grow_unbounded():
    clock = _Clock()
    agg = LogAggregator(interval=60.0, clock=clock, max_keys=8)
    for index in range(100):
        agg.hit("proxy", str(index))
    # 超过 max_keys 后整体重置，字典不会无限增长
    assert len(agg._buckets) <= 8


# ---------------------------------------------------------------------------
# 周期内存采样
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_memory_sampler_emits_debug_and_hourly_warning(monkeypatch):
    """每次采样落 debug，WARNING 摘要按 summary_interval 聚合（默认每小时 1 条）。"""
    warnings: list[str] = []
    debugs: list[str] = []

    monkeypatch.setattr(
        memory_sampler.myfastapi_logger,
        "warning",
        lambda message, *args, **kwargs: warnings.append(str(message)),
    )
    monkeypatch.setattr(
        memory_sampler.myfastapi_logger,
        "debug",
        lambda message, *args, **kwargs: debugs.append(str(message)),
    )

    sampler = memory_sampler.MemorySampler()
    sampler.summary_interval = 3600.0
    sampler._last_summary_at = time.monotonic()

    snapshot = await sampler.sample_once()
    assert snapshot.vm_rss_kb >= 0  # 容器 / 宿主都能读到（读不到时为 0）
    sampler._emit(snapshot)

    # 第一次 emit：debug 全量 + 摘要（_last_summary_at 是刚刚，不会重复打 WARNING）
    assert any("event=memory_sample " in item for item in debugs)
    assert warnings == []

    # 第二次 emit：仍在摘要窗口内，只有 debug
    sampler._emit(await sampler.sample_once())
    assert len(warnings) == 0

    # 把摘要窗口推到过去：下一条必须是 WARNING
    sampler._last_summary_at = 0.0
    sampler._emit(await sampler.sample_once())
    assert len(warnings) == 1
    assert "event=memory_sample_summary" in warnings[0]
    assert "top_type_delta" in warnings[0]


def test_snapshot_type_deltas_only_reports_growth():
    previous = memory_sampler.MemorySnapshot(type_counts=memory_sampler.Counter({"dict": 10, "list": 5}))
    current = memory_sampler.MemorySnapshot(
        type_counts=memory_sampler.Counter({"dict": 30, "list": 1, "BiliDynamicItem": 613})
    )
    deltas = current.type_deltas(previous, top=10)
    assert ("dict", 20) in deltas
    assert ("BiliDynamicItem", 613) in deltas
    # 减少的类型不报告
    assert all(delta > 0 for _, delta in deltas)
