# -*- coding: utf-8 -*-
"""爬虫轮次进度快照与调度决策值对象 / 纯函数。

调度触发是一个**评估点**而不是强制重启点：旧轮健康推进时继续运行（新触发合并），
真正卡死时才优雅收尾后重开。所有判定阈值由 ``CONFIG.crawler_runtime`` 参数化，
这里只放与业务无关的机制与纯函数，方便单测与观测。
"""

from dataclasses import dataclass
from enum import Enum
import time


class RoundDecisionAction(str, Enum):
    """调度触发对运行中旧轮的决策。"""

    CONTINUE_RUNNING = "continue_running"
    GRACEFUL_RESTART = "graceful_restart"


@dataclass(frozen=True, slots=True)
class CrawlerRoundProgress:
    """轮次内容 / 活动进展快照（通用值对象，不含任何站点或业务判断）。

    Attributes:
        round_no: 当前轮次编号。
        round_start_ts: 本轮开始时间（秒级 int 时间戳）。
        progress_seq: 任意可观测推进序号（成功任务、失败重试落 pending、游标推进等）。
        content_seq: 内容成功推进序号（complete / nullData 或业务内容推进）。
        last_progress_ts: 最近任意推进时间（秒级 int 时间戳，0 = 未知）。
        last_content_ts: 最近内容成功推进时间（秒级 int 时间戳，0 = 本轮无成功）。
        consecutive_failure_count: 连续失败次数（成功后清零）。
        active_worker_count: 当前存活的 worker 协程数（泄漏观测）。
        worker_capacity: 本轮应有 worker 容量（0 = 未知 / 不做泄漏判定）。
        pending_requeue_count: 本内存挂起的延迟重入队任务数。
        queue_size: 当前队列积压任务数。
        proxy_blocked: 代理池是否处于熔断（无出口）。
        proxy_blocked_seconds: 本轮代理池持续熔断秒数（0 = 未熔断）。
        is_caught_up: 追平型爬虫是否已追平最新水位（无此概念的爬虫为 False）。
        progress_desc: 最近进展的可读描述（如游标 rid），仅用于日志 / 状态观测。
        supports_progress: 爬虫是否提供进度度量（False 时调度层保守选择继续运行）。
    """

    round_no: int = 0
    round_start_ts: int = 0
    progress_seq: int = 0
    content_seq: int = 0
    last_progress_ts: int = 0
    last_content_ts: int = 0
    consecutive_failure_count: int = 0
    active_worker_count: int = 0
    worker_capacity: int = 0
    pending_requeue_count: int = 0
    queue_size: int = 0
    proxy_blocked: bool = False
    proxy_blocked_seconds: int = 0
    is_caught_up: bool = False
    progress_desc: str = ""
    supports_progress: bool = True

    def with_caught_up(self, caught_up: bool) -> "CrawlerRoundProgress":
        """返回改写 ``is_caught_up`` 的新快照（不可变值对象）。"""
        if self.is_caught_up == caught_up:
            return self
        return CrawlerRoundProgress(
            round_no=self.round_no,
            round_start_ts=self.round_start_ts,
            progress_seq=self.progress_seq,
            content_seq=self.content_seq,
            last_progress_ts=self.last_progress_ts,
            last_content_ts=self.last_content_ts,
            consecutive_failure_count=self.consecutive_failure_count,
            active_worker_count=self.active_worker_count,
            worker_capacity=self.worker_capacity,
            pending_requeue_count=self.pending_requeue_count,
            queue_size=self.queue_size,
            proxy_blocked=self.proxy_blocked,
            proxy_blocked_seconds=self.proxy_blocked_seconds,
            is_caught_up=caught_up,
            progress_desc=self.progress_desc,
            supports_progress=self.supports_progress,
        )


@dataclass(frozen=True, slots=True)
class RoundStuckPolicy:
    """卡死判定阈值（全部来自配置，不在逻辑里写死）。"""

    no_progress_seconds: float = 1800.0
    grace_seconds: float = 300.0
    content_stale_seconds: float = 7200.0
    consecutive_failure_threshold: int = 200
    proxy_blocked_seconds: float = 7200.0
    worker_leak_ratio: float = 2.0
    worker_leak_margin: int = 10
    graceful_stop_timeout_seconds: float = 60.0

    @classmethod
    def from_runtime(cls, runtime) -> "RoundStuckPolicy":
        """从 ``CONFIG.crawler_runtime`` 读取阈值。"""
        return cls(
            no_progress_seconds=max(
                0.0, float(getattr(runtime, "round_stuck_no_progress_seconds", 1800.0))
            ),
            grace_seconds=max(
                0.0, float(getattr(runtime, "round_stuck_grace_seconds", 300.0))
            ),
            content_stale_seconds=max(
                0.0, float(getattr(runtime, "round_stuck_content_stale_seconds", 7200.0))
            ),
            consecutive_failure_threshold=max(
                0,
                int(getattr(runtime, "round_stuck_consecutive_failures", 200)),
            ),
            proxy_blocked_seconds=max(
                0.0, float(getattr(runtime, "round_stuck_proxy_blocked_seconds", 7200.0))
            ),
            worker_leak_ratio=max(
                1.0, float(getattr(runtime, "round_worker_leak_ratio", 2.0))
            ),
            worker_leak_margin=max(
                0, int(getattr(runtime, "round_worker_leak_margin", 10))
            ),
            graceful_stop_timeout_seconds=max(
                0.0,
                float(getattr(runtime, "round_graceful_stop_timeout_seconds", 60.0)),
            ),
        )


@dataclass(frozen=True, slots=True)
class RoundDecision:
    """调度触发对运行中旧轮的评估结果。"""

    action: RoundDecisionAction
    reason: str
    detail: str = ""

    @property
    def should_restart(self) -> bool:
        return self.action is RoundDecisionAction.GRACEFUL_RESTART


def evaluate_running_round(
    progress: CrawlerRoundProgress,
    *,
    now: int | None = None,
    policy: RoundStuckPolicy | None = None,
) -> RoundDecision:
    """评估运行中旧轮：继续运行 / 优雅收尾重开。

    判定顺序（先保护正常推进，再判卡死）：
    1. 无进度钩子的老爬虫 → 保守继续运行；
    2. 已追平最新水位 → 按业务正常退出，不终止不重开；
    3. 内部 task 泄漏超过容量上限 → 允许优雅收尾重开；
    4. 未过轮龄宽限期 → 继续运行；
    5. 任意进展停滞 >= ``no_progress_seconds`` → 卡死；
    6. 连续失败达到阈值且内容停滞 >= ``content_stale_seconds`` → 持续异常卡死；
    7. 代理池持续熔断 >= ``proxy_blocked_seconds`` 且内容停滞 → 无出口卡死；
    8. 其余（有进展、未追平）→ 继续旧轮。
    """
    policy = policy or RoundStuckPolicy()
    now_ts = int(time.time()) if now is None else int(now)
    if not progress.supports_progress:
        return RoundDecision(
            RoundDecisionAction.CONTINUE_RUNNING,
            "progress_hook_unavailable",
            "爬虫未提供进度钩子，保守继续旧轮不重启",
        )
    if progress.is_caught_up:
        return RoundDecision(
            RoundDecisionAction.CONTINUE_RUNNING,
            "caught_up_normal_exit",
            f"round_no={progress.round_no} 已追平最新水位，等待当前轮正常退出",
        )
    if progress.worker_capacity > 0:
        leak_limit = max(
            int(progress.worker_capacity * policy.worker_leak_ratio),
            progress.worker_capacity + policy.worker_leak_margin,
        )
        if progress.active_worker_count > leak_limit:
            return RoundDecision(
                RoundDecisionAction.GRACEFUL_RESTART,
                "worker_leak",
                f"active_workers={progress.active_worker_count} "
                f"limit={leak_limit} capacity={progress.worker_capacity}",
            )
    round_start = progress.round_start_ts or progress.last_progress_ts or now_ts
    round_age = max(0, now_ts - round_start)
    last_progress = progress.last_progress_ts or round_start
    idle = max(0, now_ts - last_progress)
    content_ref = progress.last_content_ts if progress.last_content_ts > 0 else round_start
    content_idle = max(0, now_ts - content_ref)
    summary = (
        f"round_no={progress.round_no} progress_seq={progress.progress_seq} "
        f"content_seq={progress.content_seq} idle={idle}s content_idle={content_idle}s "
        f"round_age={round_age}s active_workers={progress.active_worker_count} "
        f"pending_requeues={progress.pending_requeue_count} queue={progress.queue_size} "
        f"proxy_blocked={progress.proxy_blocked}/{progress.proxy_blocked_seconds}s "
        f"desc={progress.progress_desc or '-'}"
    )
    if round_age < policy.grace_seconds:
        return RoundDecision(
            RoundDecisionAction.CONTINUE_RUNNING,
            "round_grace_period",
            summary,
        )
    if policy.no_progress_seconds > 0 and idle >= policy.no_progress_seconds:
        return RoundDecision(
            RoundDecisionAction.GRACEFUL_RESTART,
            "no_progress",
            f"{summary} threshold={policy.no_progress_seconds:.0f}s",
        )
    if (
        policy.consecutive_failure_threshold > 0
        and progress.consecutive_failure_count >= policy.consecutive_failure_threshold
        and content_idle >= policy.content_stale_seconds
    ):
        return RoundDecision(
            RoundDecisionAction.GRACEFUL_RESTART,
            "persistent_failures",
            f"{summary} consecutive_failures={progress.consecutive_failure_count} "
            f"threshold={policy.consecutive_failure_threshold}",
        )
    if (
        policy.proxy_blocked_seconds > 0
        and progress.proxy_blocked
        and progress.proxy_blocked_seconds >= policy.proxy_blocked_seconds
        and content_idle >= policy.content_stale_seconds
    ):
        return RoundDecision(
            RoundDecisionAction.GRACEFUL_RESTART,
            "proxy_blocked_no_recovery",
            f"{summary} threshold={policy.proxy_blocked_seconds:.0f}s",
        )
    return RoundDecision(
        RoundDecisionAction.CONTINUE_RUNNING,
        "healthy_progress",
        summary,
    )
