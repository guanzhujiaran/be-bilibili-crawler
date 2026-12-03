# -*- coding: utf-8 -*-
"""进程内存 / GC 的最小读取层（``/debug/memory`` 与周期采样共用）。

刻意不引入 psutil：只读 ``/proc/self/status`` 与 cgroup ``memory.stat`` 两个文件，
在容器里也能用，且读一次是纯文件 I/O（调用方负责放到线程里，别阻塞事件循环）。

三个口径（缺一不可，否则「内存涨了」这件事没法归因）：

- ``VmRSS`` / ``VmHWM``：进程视角的当前 / 峰值常驻集。
- cgroup ``anon``：**活对象**占用的匿名页（对照 ``inactive_anon`` 可区分「分配器
  空闲页」与「真的还有对象活着」）。
- ``gc type counts``：按类型名的活对象数量，故障态下能直接看出是
  ``BiliDynamicItem`` 这类业务对象堆住了，还是 ``logging`` / ``dict`` 这类框架对象。
"""

from __future__ import annotations

import gc
from collections import Counter

#: 从 /proc/self/status 取的字段
MEMORY_STATUS_FIELDS = ("VmRSS", "VmHWM", "VmData", "Threads")
#: 从 cgroup memory.stat 取的字段（v1 的 total_* 名字做别名映射）
CGROUP_STAT_FIELDS = ("anon", "active_anon", "inactive_anon", "file")
_CGROUP_ALIASES = {
    "total_rss": "anon",
    "total_cache": "file",
    "total_active_anon": "active_anon",
    "total_inactive_anon": "inactive_anon",
}


def read_proc_status() -> dict[str, str]:
    """只读 ``/proc/self/status`` 的指定字段（不引入 psutil）。"""
    values: dict[str, str] = {}
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for line in fh:
                key, _, value = line.partition(":")
                if key in MEMORY_STATUS_FIELDS:
                    values[key] = value.strip()
    except OSError as e:
        values["error"] = f"{type(e).__name__}: {e}"
    return values


def status_kb(status: dict[str, str], key: str) -> int:
    """把 ``VmRSS:   663000 kB`` 解析成整数 KB（取不到返回 0）。"""
    raw = status.get(key, "")
    if not raw:
        return 0
    try:
        return int(str(raw).split()[0])
    except (ValueError, IndexError):
        return 0


def read_cgroup_memory() -> dict:
    """只读 cgroup memory.stat：区分 anon（活对象）与 inactive_anon（分配器空闲页）。"""
    for path in (
        "/sys/fs/cgroup/memory.stat",  # cgroup v2
        "/sys/fs/cgroup/memory/memory.stat",  # cgroup v1
    ):
        try:
            raw: dict[str, int] = {}
            with open(path, "r", encoding="utf-8") as fh:
                for line in fh:
                    key, _, value = line.partition(" ")
                    if key in CGROUP_STAT_FIELDS or key in _CGROUP_ALIASES:
                        raw[_CGROUP_ALIASES.get(key, key)] = int(value.strip() or 0)
            return {
                "path": path,
                **{k: raw.get(k, 0) for k in CGROUP_STAT_FIELDS},
            }
        except (OSError, ValueError):
            continue
    return {"error": "无法读取 cgroup memory.stat"}


def gc_type_counts(limit: int = 20) -> list[dict]:
    """按类型名统计 ``gc.get_objects()``（只返回数量，禁止序列化对象本身）。"""
    counter = Counter(type(obj).__name__ for obj in gc.get_objects())
    return [{"type": name, "count": count} for name, count in counter.most_common(limit)]


def gc_type_count_map() -> dict[str, int]:
    """类型名 → 活对象数（采样差值用；与 ``gc_type_counts`` 同一口径）。"""
    return Counter(type(obj).__name__ for obj in gc.get_objects())


__all__ = [
    "CGROUP_STAT_FIELDS",
    "MEMORY_STATUS_FIELDS",
    "gc_type_count_map",
    "gc_type_counts",
    "read_cgroup_memory",
    "read_proc_status",
    "status_kb",
]
