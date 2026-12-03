# -*- coding: utf-8 -*-
"""按 ``(scope, reason)`` 聚合的日志节流器（进程级、与站点 / 业务无关）。

为什么需要：故障态下同一条 WARNING 会被每个请求各打一遍（2026-12-03 极验不可用，
41 分钟 27,567 条 WARNING ≈ 700 行/分钟）。日志既有 I/O 成本，也会把 loguru 的
``enqueue=True`` 队列撑起来 —— 内存上涨的一部分就来自这里。

本模块只做一件事：**同一 key 在 ``interval`` 内只放行 1 条**，期间的事件只累加计数，
下一次放行时把「被抑制了多少条」一起带出去。判重口径由调用方决定（``key`` 由
``scope`` + ``reason`` 拼成），不做任何业务判断。

用法::

    agg = LogAggregator(60.0)
    decision = agg.hit("grpc-352", "local_exit")
    if decision.allowed:
        log.warning(f"... suppressed={decision.suppressed}")
    else:
        log.debug("...")   # 明细降到 debug，保留排障能力
"""

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field


@dataclass
class LogDecision:
    """一次 ``hit`` 的判定结果。"""

    #: 本次是否应输出日志（True = 放行，False = 已在窗口内被抑制）
    allowed: bool
    #: 自上次放行以来被抑制的条数（本次放行时给出，便于日志里带「同类事件 N 次」）
    suppressed: int = 0


@dataclass
class _Bucket:
    last_at: float
    suppressed: int = 0


@dataclass
class LogAggregator:
    """「同一 key 每个 interval 只放行 1 条」的进程级节流器。

    线程安全（内部一把锁）：同一实例会被事件循环协程与少数工作线程共用。
    ``clock`` 可注入，便于单测不 sleep。
    """

    interval: float = 60.0
    clock: Callable[[], float] = time.monotonic
    #: 最多保留多少个 key（防止「动态 id / 代理串」这类高基数的 key 把字典撑大）
    max_keys: int = 2048
    _buckets: dict[str, _Bucket] = field(default_factory=dict, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def hit(self, *parts: str) -> LogDecision:
        """记一次事件；``parts`` 组成 key（如 ``("grpc-352", proxy_key)``）。"""
        key = "|".join(str(part) for part in parts if part is not None)
        now = self.clock()
        with self._lock:
            bucket = self._buckets.get(key)
            if bucket is None:
                if len(self._buckets) >= self.max_keys:
                    # 高基数 key 保护：超限时整体重置（只丢节流记忆，不影响业务）
                    self._buckets.clear()
                self._buckets[key] = _Bucket(last_at=now)
                return LogDecision(allowed=True, suppressed=0)
            bucket.suppressed += 1
            if now - bucket.last_at < self.interval:
                return LogDecision(allowed=False, suppressed=bucket.suppressed)
            suppressed = bucket.suppressed - 1  # 本次放行的那条不算「被抑制」
            bucket.last_at = now
            bucket.suppressed = 0
            return LogDecision(allowed=True, suppressed=max(0, suppressed))

    def reset(self) -> None:
        """清空节流记忆（单测 / 配置热更新时用）。"""
        with self._lock:
            self._buckets.clear()


__all__ = ["LogAggregator", "LogDecision"]
