"""请求级上下文：代理档位、失败代理规避、重试让出并发额度。

这三件事都必须「跟着当前 worker 任务走」，而不是放在全局变量里：

- ``tier``：同一个进程里 fast / slow 两种爬虫同时在跑，请求内部要按自己所属的档位取代理；
- ``attempt``：一次请求重试时应换一个代理，需要记住本任务已经失败的代理串；
- ``retry_yield``：重试的 sleep 必须发生在 worker 并发额度**之外**（历史 bug：
  sleep 在 sem 内，20 个 worker 被坏代理长期占住）。

用 ``ContextVar`` 而非模块级单例，是因为 ``asyncio.create_task`` 会复制上下文，
既不会串任务，也不需要显式清理。本模块刻意不 import 任何业务模块，避免与 CONFIG /
爬虫基类形成循环依赖。
"""

import asyncio
import time
from collections import deque
from contextvars import ContextVar, Token
from dataclasses import dataclass
from typing import Awaitable, Callable, Protocol

from log.base_log import request_with_proxy_logger
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.RequestConf import RequestConf

#: 重试等待期间的「让出并发额度」钩子：参数是等待秒数
RetryYieldHook = Callable[[float], Awaitable[None]]

#: 单个任务内最多记住多少个失败代理（只用于规避，不做去重统计）
_PROXY_EXCLUDE_HISTORY = 16


class ProxyAttemptState:
    """单个 worker 任务内的代理尝试状态。

    仅记录「本任务最近失败过的代理串」，供下一次选代理时排除，
    这样 fast 档「换 2 轮代理」才是真的换，而不是反复命中同一个坏代理。

    另外记录「本任务是否已经直接取用过一条 cold（未验证）代理」：cold 探活
    失败率极高，单次请求最多换一次 cold，避免重试预算被同一批坏代理连续吃光。
    """

    __slots__ = ("_excluded", "_cold_used")

    def __init__(self, history: int = _PROXY_EXCLUDE_HISTORY) -> None:
        self._excluded: deque[str] = deque(maxlen=max(1, history))
        self._cold_used = False

    @property
    def excluded(self) -> frozenset[str]:
        return frozenset(self._excluded)

    @property
    def cold_used(self) -> bool:
        """本任务是否已经取用过一条 cold 代理（用过后不再掺 cold）。"""
        return self._cold_used

    def note_failed(self, proxy_key: str | None) -> None:
        if proxy_key:
            self._excluded.append(proxy_key)

    def note_cold_used(self) -> None:
        self._cold_used = True

    def begin_round(self) -> None:
        """进入新一轮代理：清空排除名单（新一轮允许重试之前的代理）。

        **不清** ``cold_used``：cold 探活按任务计，一次任务只赌一条 cold，
        跨轮次（含 fast→slow 降档）都不再重复取用 cold。
        """
        self._excluded.clear()


# 默认档位 = slow（2026-11-16 起）：爬虫由 ``CrawlerConfig.proxy_tier`` 显式设置，
# 这里影响的是**没有爬虫上下文**的调用（HTTP 路由 / RPC / 脚本直接调 Bapi）。
# 这些路径以前落到 fast，池子一抖就是「6 次重试 → ProxyRetryBudgetExhausted(-5)」，
# 与爬虫侧「随机取一条 status 可用的就用」的口径不一致；统一成 slow 后，
# 拿不到代理会退避等池子恢复，而不是把整条请求打成失败。
# 需要快速失败的调用方显式传 ``RequestConf(tier=ProxyTier.FAST)`` 或 ``local_exit_only``。
_tier_ctx: ContextVar[ProxyTier] = ContextVar("proxy_tier_ctx", default=ProxyTier.SLOW)
_attempt_ctx: ContextVar[ProxyAttemptState | None] = ContextVar(
    "proxy_attempt_ctx", default=None
)
_retry_yield_ctx: ContextVar[RetryYieldHook | None] = ContextVar(
    "proxy_retry_yield_ctx", default=None
)


class PoolEventSink(Protocol):
    """「代理池级失败」事件接收方（爬虫侧 ``ProxyCircuitBreaker``）。

    为什么用 ``Protocol`` 而不是直接 import 熔断器：本模块同时被请求层
    （``RedisRequestProxy`` / ``BapiUtils``）与爬虫层（``CrawlerType``）依赖，
    反向 import ``Service.BaseCrawler`` 会形成循环依赖。

    背景（2026-12-02）：熔断器原先只在 ``_execute_fetch`` 的异常分支里记账，
    而很多爬虫会把请求层异常**吞掉**（``handle_fetch`` 返回 ``fail``），
    于是 933 次池级失败一次都没进熔断计数器 —— 必须在**请求层**抛出
    ``ProxyRetryBudgetExhausted`` 时就把事件送到熔断器。
    """

    async def record_failure(self, reason: str, *, pool_level: bool = False) -> None: ...

    async def record_success(self) -> None: ...


_pool_event_sink_ctx: ContextVar[PoolEventSink | None] = ContextVar(
    "proxy_pool_event_sink", default=None
)


# region 代理池级事件上报
def bind_pool_event_sink(sink: PoolEventSink) -> Token[PoolEventSink | None]:
    """绑定本任务的熔断器（由爬虫 worker 在任务开始前调用）。"""
    return _pool_event_sink_ctx.set(sink)


def reset_pool_event_sink(token: Token[PoolEventSink | None]) -> None:
    _pool_event_sink_ctx.reset(token)


def current_pool_event_sink() -> PoolEventSink | None:
    return _pool_event_sink_ctx.get()


async def report_pool_failure(
    reason: str, err: BaseException | None = None
) -> bool:
    """把一次「代理池级失败」上报给当前任务的熔断器。

    :param err: 触发该失败的异常。同一个异常对象只会被上报一次
        （请求层已上报 → 爬虫层 ``_execute_fetch`` 不再重复计数），
        避免「换代理失败 + 任务失败」把同一次故障算成两次。
    :return: True = 已上报给熔断器；False = 当前上下文没有熔断器
        （HTTP 路由 / RPC / 脚本直接调用），调用方按原有逻辑自行处理。
    """
    sink = _pool_event_sink_ctx.get()
    if sink is None:
        return False
    if err is not None:
        if getattr(err, "_pool_event_reported", False):
            return True
        try:
            setattr(err, "_pool_event_reported", True)
        except (AttributeError, TypeError):  # 少数内建异常不支持设置属性
            pass
    await sink.record_failure(reason, pool_level=True)
    return True
# endregion


# region tier
def current_proxy_tier() -> ProxyTier:
    return _tier_ctx.get()


def set_proxy_tier(tier: ProxyTier) -> Token[ProxyTier]:
    return _tier_ctx.set(tier)


def reset_proxy_tier(token: Token[ProxyTier]) -> None:
    _tier_ctx.reset(token)


def resolve_tier(request_conf: RequestConf | None = None) -> ProxyTier:
    """解析本次请求的代理档位。

    优先级：``RequestConf.tier`` > 旧参数 ``is_use_available_proxy``（探测档）
    > 当前爬虫上下文 > slow（无上下文时的默认，与爬虫侧口径一致）。
    """
    if request_conf is not None:
        if request_conf.tier is not None:
            return request_conf.tier
        if request_conf.is_use_available_proxy:
            return ProxyTier.SLOW
    return _tier_ctx.get()


# endregion


# region 失败代理规避
def current_attempt_state() -> ProxyAttemptState | None:
    return _attempt_ctx.get()


def bind_attempt_state(state: ProxyAttemptState) -> Token[ProxyAttemptState | None]:
    return _attempt_ctx.set(state)


def reset_attempt_state(token: Token[ProxyAttemptState | None]) -> None:
    _attempt_ctx.reset(token)


def note_failed_proxy(proxy_key: str | None) -> None:
    state = _attempt_ctx.get()
    if state is not None:
        state.note_failed(proxy_key)


def excluded_proxy_keys() -> frozenset[str]:
    state = _attempt_ctx.get()
    return state.excluded if state is not None else frozenset()


def begin_retry_round() -> None:
    state = _attempt_ctx.get()
    if state is not None:
        state.begin_round()


# endregion


# region 重试让出并发额度
def bind_retry_yield(hook: RetryYieldHook | None) -> Token[RetryYieldHook | None]:
    return _retry_yield_ctx.set(hook)


def reset_retry_yield(token: Token[RetryYieldHook | None]) -> None:
    _retry_yield_ctx.reset(token)


def has_retry_yield() -> bool:
    return _retry_yield_ctx.get() is not None


async def retry_sleep(delay: float) -> None:
    """重试等待：优先走「让出并发额度」的钩子，没有钩子时退化为普通 sleep。

    钩子由爬虫 worker 注入（释放本次任务的并发额度 → sleep → 重新取回），
    这样坏代理重试期间不会继续占着 worker 名额。
    """
    hook = _retry_yield_ctx.get()
    if hook is None:
        if delay > 0:
            request_with_proxy_logger.debug(
                f"重试等待 {delay:.2f}s（未绑定让出钩子，直接 sleep）"
            )
            await asyncio.sleep(delay)
        return
    await hook(delay)


# endregion


# region 请求墙钟预算（单次尝试可读取剩余秒数，用于封顶请求超时）
@dataclass(frozen=True, slots=True)
class RequestBudgetDeadline:
    """一次尝试的墙钟截止时间（``time.monotonic()`` 口径）。"""

    deadline: float | None = None


_request_budget_ctx: ContextVar[RequestBudgetDeadline | None] = ContextVar(
    "request_wallclock_budget", default=None
)


def bind_request_budget(
    seconds: float | None,
) -> Token[RequestBudgetDeadline | None]:
    """绑定本次尝试的剩余预算；``None`` = 不限。"""
    deadline = time.monotonic() + float(seconds) if seconds is not None else None
    return _request_budget_ctx.set(RequestBudgetDeadline(deadline=deadline))


def reset_request_budget(token: Token[RequestBudgetDeadline | None]) -> None:
    _request_budget_ctx.reset(token)


def remaining_request_seconds() -> float | None:
    """本次尝试还剩多少墙钟秒数；``None`` = 未绑定 / 不限预算。"""
    budget = _request_budget_ctx.get()
    if budget is None or budget.deadline is None:
        return None
    return max(0.0, budget.deadline - time.monotonic())


# endregion
