# -*- coding: utf-8 -*-
"""周期内存采样（复用 ``/debug/memory`` 的口径，把「涨的那一刻」留在日志里）。

2026-12-03 生产事故复盘：故障期 RSS 从 663MB 涨到 3.x GB（容器限额 5GiB），
重启才恢复；``/debug/memory`` 只能事后手工 curl，抓不到增长过程。重启后 7 小时
RSS 稳定 663MB / 峰值 672MB，说明是**故障态累积**而不是慢泄漏 —— 这类问题必须
有「按时间轴的内存曲线 + GC 类型增量」才能定位。

本模块只做观测，不改变任何业务行为：

- 每 ``interval_seconds``（默认 60s）采一次：``VmRSS`` / ``VmHWM`` / cgroup ``anon`` /
  活对象总数 / ``asyncio.all_tasks()`` 数量 / GC 类型计数的**增量**；
- 每次采样写一条 ``debug``（全量，默认日志级别下不输出，需要时调级别即可）；
- 每 ``summary_interval_seconds``（默认 3600s）写一条 ``WARNING`` 摘要
  （固定成本：每小时 1 条，故障期也不会刷屏）；
- 文件 I/O 与 ``gc.get_objects()`` 遍历都放到线程里，不阻塞事件循环。

``MEMORY_SAMPLER__ENABLED=false`` 可整体关闭。
"""

from __future__ import annotations

import asyncio
import gc
import time
from collections import Counter
from dataclasses import dataclass, field

from CONFIG import CONFIG, MemorySamplerConfig
from log.base_log import myfastapi_logger
from Utils.FastAPI import memory_probe


@dataclass
class MemorySnapshot:
    """一次采样的原始数据（/proc 是 KB，cgroup memory.stat 是 **字节**，各存原单位）。"""

    vm_rss_kb: int = 0
    vm_hwm_kb: int = 0
    vm_data_kb: int = 0
    threads: int = 0
    cgroup_anon_bytes: int = 0
    cgroup_file_bytes: int = 0
    gc_objects: int = 0
    total_frozen: int = 0
    tasks: int = 0
    type_counts: Counter = field(default_factory=Counter)

    @property
    def vm_rss_mb(self) -> float:
        return round(self.vm_rss_kb / 1024, 1)

    @property
    def vm_hwm_mb(self) -> float:
        return round(self.vm_hwm_kb / 1024, 1)

    @property
    def cgroup_anon_mb(self) -> float:
        # memory.stat 的 anon 是字节（cgroup v1/v2 都如此），不是 KB
        return round(self.cgroup_anon_bytes / 1024 / 1024, 1)

    def type_deltas(self, previous: "MemorySnapshot | None", top: int) -> list[tuple[str, int]]:
        """与上一次采样相比的「活对象增量」topN（只看增长的类型）。"""
        if previous is None:
            return []
        deltas = [
            (name, count - previous.type_counts.get(name, 0))
            for name, count in self.type_counts.items()
        ]
        deltas = [(name, delta) for name, delta in deltas if delta > 0]
        deltas.sort(key=lambda item: item[1], reverse=True)
        return deltas[:top]

    def to_log_fields(self) -> str:
        """一行可 grep 的最小字段集合（不含类型明细）。"""
        return (
            f"vm_rss_mb={self.vm_rss_mb} vm_hwm_mb={self.vm_hwm_mb} "
            f"vm_data_mb={round(self.vm_data_kb / 1024, 1)} "
            f"cgroup_anon_mb={self.cgroup_anon_mb} "
            f"cgroup_file_mb={round(self.cgroup_file_bytes / 1024 / 1024, 1)} "
            f"gc_objects={self.gc_objects} total_frozen={self.total_frozen} "
            f"tasks={self.tasks} threads={self.threads}"
        )


def collect_snapshot(tasks: int) -> MemorySnapshot:
    """读一次内存 / GC 快照（纯阻塞调用，调用方负责放到线程里）。"""
    status = memory_probe.read_proc_status()
    cgroup = memory_probe.read_cgroup_memory()
    type_counts = memory_probe.gc_type_count_map()
    return MemorySnapshot(
        vm_rss_kb=memory_probe.status_kb(status, "VmRSS"),
        vm_hwm_kb=memory_probe.status_kb(status, "VmHWM"),
        vm_data_kb=memory_probe.status_kb(status, "VmData"),
        threads=memory_probe.status_kb(status, "Threads"),
        cgroup_anon_bytes=int(cgroup.get("anon", 0) or 0),
        cgroup_file_bytes=int(cgroup.get("file", 0) or 0),
        gc_objects=sum(type_counts.values()),
        total_frozen=gc.get_freeze_count(),
        tasks=tasks,
        type_counts=type_counts,
    )


class MemorySampler:
    """周期采样协程（``run`` 由 lifespan 以 Task 持有，shutdown 时 cancel）。"""

    def __init__(self, config: MemorySamplerConfig | None = None) -> None:
        self.config = config or CONFIG.memory_sampler
        self.interval = max(5.0, float(self.config.interval_seconds))
        self.summary_interval = max(self.interval, float(self.config.summary_interval_seconds))
        self.top_types = max(1, int(self.config.top_types))
        self._previous: MemorySnapshot | None = None
        self._last_summary_at = 0.0
        #: 进程内累计采样次数（供单测 / 观测）
        self.sample_count = 0
        #: 最近一次采样（供接口或单测读取，不参与业务）
        self.last_snapshot: MemorySnapshot | None = None

    async def run(self) -> None:
        """采样主循环：读 /proc 与 gc 都放到线程里，绝不阻塞事件循环。"""
        myfastapi_logger.warning(
            f"周期内存采样已启动：间隔 {self.interval:.0f}s，"
            f"WARNING 摘要间隔 {self.summary_interval:.0f}s"
            f"（MEMORY_SAMPLER__ENABLED=false 可关闭）"
        )
        while True:
            await asyncio.sleep(self.interval)
            try:
                snapshot = await self.sample_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 —— 采样失败不能影响业务
                myfastapi_logger.warning(f"内存采样失败（已忽略）：{type(e).__name__}: {e}")
                continue
            self._emit(snapshot)

    async def sample_once(self) -> MemorySnapshot:
        """采一次样并更新内部状态（单测直接调它，不必等 sleep）。"""
        tasks = len(asyncio.all_tasks())
        snapshot = await asyncio.to_thread(collect_snapshot, tasks)
        self.sample_count += 1
        self.last_snapshot = snapshot
        return snapshot

    def _emit(self, snapshot: MemorySnapshot) -> None:
        """落日志：每次采样 debug 全量，每小时一条 WARNING 摘要。"""
        deltas = snapshot.type_deltas(self._previous, self.top_types)
        delta_text = (
            " ".join(f"{name}:+{delta}" for name, delta in deltas) or "-"
        )
        myfastapi_logger.debug(
            f"event=memory_sample {snapshot.to_log_fields()} "
            f"top_type_delta=[{delta_text}]"
        )
        now = time.monotonic()
        self._previous = snapshot
        if now - self._last_summary_at < self.summary_interval:
            return
        self._last_summary_at = now
        # 摘要必须够用但不啰嗦：总量 + 峰值 + 活对象 + task 数 + 涨得最多的类型
        myfastapi_logger.warning(
            f"event=memory_sample_summary {snapshot.to_log_fields()} "
            f"samples={self.sample_count} top_type_delta=[{delta_text}] "
            f"（若 VmRSS 持续上涨，看 top_type_delta 里哪个类型在长；"
            f"明细调日志级别到 DEBUG 可见 event=memory_sample）"
        )


def start_memory_sampler() -> asyncio.Task:
    """在当前事件循环启动周期采样，返回 Task（shutdown 时由调用方 cancel）。"""
    sampler = MemorySampler()
    task = asyncio.get_running_loop().create_task(sampler.run())
    task.set_name("memory-sampler")
    return task


__all__ = ["MemorySampler", "MemorySnapshot", "collect_snapshot", "start_memory_sampler"]
