from typing import Any, AsyncGenerator, Generic, List, ClassVar, TypeVar
from abc import abstractmethod
from collections import Counter, deque
from datetime import datetime
import asyncio
import random
import time
from contextvars import ContextVar
from types import EllipsisType
from CONFIG import CONFIG
from log.base_log import myfastapi_logger
from Service.BaseCrawler.base.core import BaseCrawler
from Service.BaseCrawler.config import CrawlerConfig
from Service.BaseCrawler.model.base import WorkerModel, WorkerStatus, ParamsType
from Service.BaseCrawler.plugin.base import CrawlerPlugin
from Service.BaseCrawler.resilience import (
    AlertDecision,
    FailureAlertThrottle,
    FinalFailTally,
    ProxyCircuitBreaker,
    ProxyCircuitState,
    is_pool_level_error,
)
from Service.BaseCrawler.retry_queue import (
    RETRY_BATCH_LIMIT,
    CrawlFailedTaskDao,
    crawl_failed_task_dao,
)
from Service.BaseCrawler.round_lifecycle import CrawlerRoundProgress
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    GrpcRequestBudgetExhausted,
    MetadataUnavailableError,
    ProxyRetryBudgetExhausted,
    Request352Error,
    Request412Error,
    RequestProxyNetworkError,
    RequestProxyUnavailableError,
)
from Utils.通用.Common import ConcurrencyLimit, asyncio_gather
from Utils.通用.LogAggregator import LogAggregator
from Utils.推送.PushMe import PushSubject, a_push_error
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.request_context import (
    ProxyAttemptState,
    bind_attempt_state,
    bind_pool_event_sink,
    bind_retry_yield,
    report_pool_failure,
    reset_attempt_state,
    reset_pool_event_sink,
    reset_retry_yield,
    set_proxy_tier,
    reset_proxy_tier,
)


P = TypeVar("P", bound=CrawlerPlugin)

#: 当前任务所属的「轮次谱系」令牌。asyncio.create_task 会复制当前 Context，
#: 因此 main() 在 load_retry_params() 领取的令牌会被它派生的 run() 任务继承，
#: 用来区分「同一轮 main → run」与「真正的并发另一轮」。
_round_lineage: ContextVar[str | None] = ContextVar("crawler_round_lineage", default=None)


def _resolve(value, fallback, sentinel=None):
    """Config 里的值优先；等于哨兵值（默认 None）时回退统一配置。

    ``worker_max_timeout`` 的哨兵是 ``-1``：它的合法值里 ``None`` 表示「不限制」，
    不能跟「跟随统一配置」混用。
    """
    return fallback if value is sentinel or value == sentinel else value


#: 失败原因分类（推送 / 日志统一口径，便于 message-service 聚合）
FAILURE_NO_PROXY = "no_proxy"
FAILURE_BUDGET_EXHAUSTED = "budget_exhausted"
FAILURE_RISK_CONTROL = "risk_control"
FAILURE_NETWORK = "network"
FAILURE_TIMEOUT = "timeout"
FAILURE_UNKNOWN = "unknown"


def classify_failure_reason(
    err: BaseException | None, status: WorkerStatus | None = None
) -> str:
    """把一次失败归类成 ``no_proxy / budget_exhausted / risk_control / network / timeout``。

    只依赖异常类型与任务状态，不识别任何业务文案；未知异常归为 ``unknown``。
    """
    if isinstance(err, RequestProxyUnavailableError):
        return FAILURE_NO_PROXY
    if isinstance(err, ProxyRetryBudgetExhausted):
        return FAILURE_BUDGET_EXHAUSTED
    if isinstance(err, GrpcRequestBudgetExhausted):
        # 单次 gRPC 请求的次数 / 时长预算耗尽（快速失败，不再 while 1 重试）
        return FAILURE_BUDGET_EXHAUSTED
    if isinstance(err, MetadataUnavailableError):
        # 取不到 metadata（设备 / buvid / ticket）：属于通道环境不可用
        return FAILURE_NO_PROXY
    if isinstance(err, (Request412Error, Request352Error)):
        return FAILURE_RISK_CONTROL
    if isinstance(err, (asyncio.TimeoutError, TimeoutError)):
        return FAILURE_TIMEOUT
    if status == WorkerStatus.timeoutError:
        return FAILURE_TIMEOUT
    if isinstance(err, (RequestProxyNetworkError, ConnectionError, OSError)):
        return FAILURE_NETWORK
    return FAILURE_UNKNOWN


class UnlimitedCrawler(BaseCrawler[ParamsType], Generic[ParamsType]):
    """
    无限爬虫基类，支持动态生成任务并执行

    特性：
    - 支持插件扩展（统计、监控、限制等）
    - 支持任务失败重入队
    - 支持并发控制（通过信号量）
    - 自动管理任务队列和 worker 线程池

    使用示例：
        from Service.BaseCrawler.config import CrawlerConfig, PluginConfig
        from Service.BaseCrawler.plugin.statusPlugin import StatsPlugin

        class MyCrawlerConfig(CrawlerConfig):
            max_sem: int = 20
            logger: Any = myfastapi_logger
            # plugin_name 即注册到 self 上的属性名（反射自动赋值，无需手写 self.xxx = ...）
            plugins: List[PluginConfig] = [PluginConfig("stats_plugin", StatsPlugin)]

        class MyCrawler(UnlimitedCrawler[MyParams]):
            Config = MyCrawlerConfig

            async def is_stop(self) -> bool:
                # 判断是否应该停止生成新任务
                return False

            async def key_params_gen(self, params=None) -> AsyncGenerator[MyParams, None]:
                # 动态生成任务参数
                for i in range(100):
                    yield MyParams(id=i)

            async def handle_fetch(self, params: MyParams) -> WorkerStatus:
                # 处理单个任务
                await self.fetch_data(params)
                return WorkerStatus.complete

    配置说明：
        max_sem / logger / plugins 及各类业务开关统一由 ``Config``（CrawlerConfig 子类）
        管理，运行时由 CONFIG.get_crawler_config 集中注入（注册表在 Service.BaseCrawler.config 中），
        实现「每个爬虫一份独立配置」。``__init__`` 不再接受任何外部传参。

        插件声明为 ``PluginConfig(plugin_name, plugin_cls)``，爬虫初始化时会通过反射
        执行 ``setattr(self, plugin_name, plugin_cls(self))``，子类直接用
        ``self.<plugin_name>``（如 ``self.stats_plugin``）即可访问，无需手动绑定。
    """

    _plugins: List[CrawlerPlugin[ParamsType]]
    # 每个爬虫通过覆盖此属性为自己的 CrawlerConfig 子类，
    # 运行时由 CONFIG 集中注入对应配置（见 CONFIG.get_crawler_config）
    Config: ClassVar[type[CrawlerConfig]] = CrawlerConfig
    # 需要「至少一次」语义的爬虫声明自己的重试任务类型（见 Service/BaseCrawler/retry_queue.py）。
    # 空串 = 不参与：任务最终失败即丢弃（老行为），不做任何持久化。
    retry_task_type: ClassVar[str] = ""
    # 类级默认值：兼容测试中经 object.__new__ 构造的爬虫实例（不跑 __init__）
    _round_entry_task: asyncio.Task | None = None
    _round_lineage_token: str | None = None
    _round_stop_requested: bool = False
    _round_stop_reason: str = ""
    _round_progress_seq: int = 0
    _round_content_seq: int = 0
    _round_last_progress_ts: float = 0.0
    _round_last_content_ts: float = 0.0
    _round_consecutive_failures: int = 0
    _round_proxy_blocked_since_mono: float = 0.0
    _round_progress_desc: str = ""
    round_decision: str = ""
    round_decision_reason: str = ""
    round_decision_ts: int = 0

    def _load_config(self) -> CrawlerConfig:
        """
        加载爬虫配置。

        默认直接返回 ``self.Config`` 对应的集中配置实例。
        若需要在运行时注入动态值（如根据业务类型选择 logger），
        子类可重写本方法，返回 ``CONFIG.get_crawler_config(self.Config).model_copy(update=...)``。
        """
        return CONFIG.get_crawler_config(self.Config)

    def __init__(self):
        """
        初始化无限爬虫。

        并发来自 ``CONFIG.concurrency``（按 Config 的 concurrency_key 取），
        其余运行参数（logger / plugins / 超时 / 重试）来自 ``self.Config`` 对应的配置实例，
        不再接受任何外部传参。各插件会按 Config 中声明的 ``plugin_name`` 自动绑定到
        ``self.<plugin_name>``，子类直接用该属性即可（也可通过 ``self.get_plugin(PluginType)`` 查找）。
        """
        # 直接使用 self.Config 对应的集中配置实例（由 CONFIG 注入）
        self.config = self._load_config()

        # 运行行为：Config 里留哨兵值（None / -1）表示「跟随 CONFIG.crawler_runtime」，
        # 这样各爬虫 Config 只声明与统一值不同的项，不重复抄默认值。
        runtime = CONFIG.crawler_runtime
        self.requeue_on_fetch_fail = _resolve(
            self.config.requeue_on_fetch_fail, runtime.requeue_on_fetch_fail
        )
        self.requeue_on_timeout = _resolve(
            self.config.requeue_on_timeout, runtime.requeue_on_timeout
        )
        self.max_retries = _resolve(self.config.max_retries, runtime.max_retries)
        self.worker_max_timeout = _resolve(
            self.config.worker_max_timeout, runtime.worker_max_timeout, sentinel=-1
        )
        self.log_timeout_error = _resolve(
            self.config.log_timeout_error, runtime.log_timeout_error
        )
        self.log_error = _resolve(self.config.log_error, runtime.log_error)
        self.worker_error_delay = _resolve(
            self.config.worker_error_delay, runtime.worker_error_delay
        )
        # 失败任务的延迟重入队（避免坏代理期间「取出→失败→立刻放回」的忙循环）
        self.requeue_delay_base = _resolve(
            self.config.requeue_delay_base, runtime.requeue_delay_base
        )
        self.requeue_delay_max = _resolve(
            self.config.requeue_delay_max, runtime.requeue_delay_max
        )
        # 重入队上限：重试预算耗尽后「预算之外」的处置上限，
        # 没有它时代理池整体不可用会让同一批任务无限打回队列（26 条/分钟 ERROR）。
        self.max_requeue_per_task = _resolve(
            self.config.max_requeue_per_task, runtime.max_requeue_per_task
        )
        self.requeue_max_task_seconds = _resolve(
            self.config.requeue_max_task_seconds, runtime.requeue_max_task_seconds
        )
        # 池级失败（代理池整体不可用）语义：强制本轮重入队 + 轮次级等待上限
        self.requeue_on_pool_unavailable = bool(
            self.config.requeue_on_pool_unavailable
        )
        self.pool_unavailable_max_waits = int(self.config.pool_unavailable_max_waits)
        self.pool_unavailable_wait_seconds = float(
            self.config.pool_unavailable_wait_seconds
        )
        # 重入队策略：按爬虫 Config 声明；默认 immediate_front（保持历史行为）
        self.requeue_strategy: str = self.config.requeue_strategy

        # 并发：统一从 CONFIG.concurrency 取，各爬虫只声明 concurrency_key。
        concurrency = CONFIG.concurrency
        key = self.config.concurrency_key
        if key and key not in type(concurrency).model_fields:
            myfastapi_logger.warning(
                f"[{type(self).__name__}] concurrency_key={key!r} 在 ConcurrencyConfig "
                f"里不存在，回退 crawler_workers={concurrency.crawler_workers}"
            )
            key = ""
        crawler_sem = getattr(concurrency, key or "crawler_workers")
        super().__init__(
            max_sem=crawler_sem,
            _logger=self.config.logger,
        )

        # 代理档位由各爬虫 Config 声明：只影响「走哪条车道 / 取哪一档代理」，
        # 不在这里写死任何业务判断。
        self.proxy_tier: ProxyTier = self.config.proxy_tier
        self.slow_lane_ratio: float = self.config.slow_lane_ratio
        if self.requeue_strategy == "next_round" and not self.retry_task_type:
            self.log.warning(
                self.format_log(
                    "requeue_strategy=next_round 但未声明 retry_task_type："
                    "失败任务无法持久化到下一轮补跑，将被丢弃"
                )
            )

        # 实例名优先取 Config 声明的 crawler_name（支持同类多实例各自命名），
        # 留空则保持基类的类名；调度器创建时还会进一步回填为 BackgroundServiceName 的值。
        if self.config.crawler_name:
            self.crawler_name = self.config.crawler_name

        # 本轮在跑的 worker task 集合：用于「杀旧开新」时回收残留 worker
        self._worker_tasks: set[asyncio.Task] = set()
        # 当前「轮次」所属 task（只由 run() 登记与清理）。
        # 用途：定时补跑 sweep 在另一轮仍在跑时必须跳过，否则回收/建队列会抢任务；
        # 用 task 存活（``done()``）做轮次存活判据，被取消的轮次天然不再占用。
        self._round_task: asyncio.Task | None = None
        # 轮次入口的临时占位（main() 在 load_retry_params() 领取，run() 接手后清空）。
        # 只覆盖「load_retry_params() → create_task(run())」这段窗口，防止两次 main()
        # 或 sweep 同时回收残留；它不是「另一轮」，见 _other_round_alive()。
        self._round_entry_task: asyncio.Task | None = None
        # 本轮谱系令牌：由 load_retry_params() 签发，随 Context 继承到 run() 任务。
        self._round_lineage_token: str | None = None
        # 轮次护栏（由调度器回填 round_interval_seconds，0 或 <=1 哨兵 = 不限制）：
        # 默认**不**按时间硬收尾（round_deadline_enabled=False），轮次由各爬虫的业务
        # 退出条件结束（如 GET_DYN 追平最新动态水位）；只有显式开启时才按
        # interval * ratio 设置 round_deadline。round_deadline / round_start 均为
        # 秒级 int 时间戳，供状态接口直接输出（不设截止时 round_deadline=0）。
        self.round_interval_seconds: float = 0.0
        self.round_deadline_enabled: bool = bool(
            getattr(self.config, "round_deadline_enabled", False)
        )
        self.round_deadline_ratio: float = 0.9
        self.round_soft_alert_seconds: float = float(
            getattr(self.config, "round_soft_alert_seconds", 0.0) or 0.0
        )
        self.round_no: int = 0
        self.round_start: int = 0
        self.round_deadline: int = 0
        self._round_deadline_mono: float = 0.0
        self._round_winding_down: bool = False
        self._round_start_mono: float = 0.0
        self._round_soft_alert_last_mono: float = 0.0
        # 轮次进度 / 协作式停止 / 决策观测（见 round_lifecycle.py）
        self._round_stop_requested: bool = False
        self._round_stop_reason: str = ""
        self._round_progress_seq: int = 0
        self._round_content_seq: int = 0
        self._round_last_progress_ts: float = 0.0
        self._round_last_content_ts: float = 0.0
        self._round_consecutive_failures: int = 0
        self._round_proxy_blocked_since_mono: float = 0.0
        self._round_progress_desc: str = ""
        self.round_decision: str = ""
        self.round_decision_reason: str = ""
        self.round_decision_ts: int = 0
        # 延迟重入队的挂起任务：run() 收尾时要等它们把任务放回队列，否则会漏任务
        self._pending_requeues: set[asyncio.Task] = set()
        # 挂起任务 → 它携带的 WorkerModel：「杀旧开新」取消它们时要写回重试队列，
        # 否则这些「已取出、还没执行」的任务会随旧队列一起消失（丢数据）
        self._pending_requeue_models: dict[asyncio.Task, WorkerModel] = {}

        # ===== 故障收敛：代理池熔断 + 失败告警聚合 =====
        # 实例级（不是进程级）：每个爬虫各自熔断，互不牵连；
        # 跨轮次保留（调度器「杀旧开新」不复位），否则几秒一次的重启会让熔断形同虚设。
        self._breaker = ProxyCircuitBreaker(
            name=lambda: self.crawler_name,
            config=CONFIG.crawler_breaker,
            log=self.log,
        )
        self._alert_throttle = FailureAlertThrottle(config=CONFIG.crawler_alert)
        # 接口报错日志分级 / 聚合：ERROR 只留给 failure_log_error_reasons（默认 unknown），
        # 其余外部/通道失败按 WARNING 单行并限频，避免失败风暴刷屏。
        self._failure_log_agg = LogAggregator()
        self._failure_error_reasons = frozenset(
            str(reason)
            for reason in (CONFIG.crawler_runtime.failure_log_error_reasons or ())
        )
        # 本轮「达到重入队上限」的最终失败计数（run 开始时重置）
        self._final_fail_tally = FinalFailTally()
        # 失败推送辅助：按原因计数 + 最近 N 个业务 id（run 开始时重置）
        self._failure_kind_counts: Counter[str] = Counter()
        self._recent_fail_ids: deque[str] = deque(
            maxlen=max(0, int(self.config.failure_push_id_limit))
        )
        # ===== 池级失败（代理池整体不可用）统计：供子类轮末判定「真跑完 / 被挡住」=====
        # 注意：**不在 run() 里复位** —— 一个业务轮次可能分多次 run（如
        # GetOthersLotDyn 的三个阶段），复位由轮次入口显式调用
        # ``reset_pool_level_stats()``，否则最后一阶段的统计会覆盖前几阶段。
        self._pool_level_fail_count: int = 0
        self._fetch_attempt_count: int = 0
        self._pool_level_error_kinds: Counter[str] = Counter()
        # 池级失败重入队的日志节流计数（避免代理故障期间每条任务刷一行 INFO）
        self._pool_requeue_logs: int = 0
        # 熔断期间「跳过取数」的日志节流（熔断期内每个任务都会走到这条分支）
        self._breaker_skip_logs: int = 0
        self._breaker_skip_log_ts: float = 0.0

        self._plugins = []
        for plugin_cfg in self.config.plugins:
            plugin = plugin_cfg.plugin_cls(crawler=self, **plugin_cfg.plugin_kwargs)
            # 通过反射自动把插件绑定到 self.<plugin_name>，子类无需再手动写 self.xxx = SomePlugin(self)
            setattr(self, plugin_cfg.plugin_name, plugin)
            self.__register_plugin(plugin)

    def get_plugin(self, plugin_cls: type[P]) -> P:
        """
        从已注册插件中按类型获取插件实例。

        用于按类型查找已注册插件。插件通常已在 ``__init__`` 中按 Config 声明的
        ``plugin_name`` 自动绑定到 ``self.<plugin_name>``，本方法作为补充检索手段。

        Args:
            plugin_cls: 插件类型，如 StatsPlugin、SequentialNullStopPlugin

        Returns:
            匹配到的插件实例
        """
        for plugin in self._plugins:
            if isinstance(plugin, plugin_cls):
                return plugin  # type: ignore[return-value]
        raise ValueError(
            f"插件 {plugin_cls.__name__} 未在 {self.__class__.__name__} 中注册，"
            f"请检查其 Config.plugins 是否包含对应工厂。"
        )

    # ===== 池级失败（代理池整体不可用）观测 / 轮末判定 =====
    def reset_pool_level_stats(self) -> None:
        """复位池级失败统计（由**业务轮次入口**调用，如 ``main()`` 开头）。

        基类 ``run()`` 不复位：同一业务轮次可能分多个阶段各跑一次 ``run()``，
        在 ``run()`` 里复位会让轮末只剩最后一个阶段的统计。
        """
        self._pool_level_fail_count = 0
        self._fetch_attempt_count = 0
        self._pool_level_error_kinds = Counter()
        self._pool_requeue_logs = 0

    @property
    def pool_level_fail_count(self) -> int:
        """自上次 ``reset_pool_level_stats()`` 起，代理池级取数失败次数。"""
        return self._pool_level_fail_count

    @property
    def pool_level_fail_ratio(self) -> float:
        """池级失败占全部取数尝试的比例（0~1）。

        注意这是**按尝试次数**的口径：同一任务被重入队重试会重复计入，
        代理故障期间会明显放大。业务侧做「本轮是否被挡住」判定时，
        应结合自己的「任务/用户维度」口径（如按 uid 去重）一起看。
        """
        if self._fetch_attempt_count <= 0:
            return 0.0
        return self._pool_level_fail_count / self._fetch_attempt_count

    @property
    def pool_level_error_kinds_text(self) -> str:
        """池级失败按异常类型分类的摘要（日志 / 推送用）。"""
        if not self._pool_level_error_kinds:
            return "无"
        return "、".join(
            f"{name}={count}"
            for name, count in self._pool_level_error_kinds.most_common()
        )

    @property
    def proxy_blocked(self) -> bool:
        """当前是否被代理池挡住（熔断开启）：供状态接口显示「等待代理恢复」。"""
        return self._breaker.is_open

    def _note_pool_level_failure(
        self, worker_model: WorkerModel, reason: str
    ) -> None:
        """登记一次池级失败：打标到任务 + 计入本轮统计。"""
        worker_model.pool_level_fail = True
        self._pool_level_fail_count += 1
        self._pool_level_error_kinds[reason] += 1

    def _log_breaker_open_skip(self, worker_model: WorkerModel) -> None:
        """熔断期间「跳过取数」的日志节流（默认每个 ``log_interval`` 一条 WARNING）。

        熔断开启后每个任务都会走到这条分支，逐条打日志会把「熔断」这个信号淹没；
        第一条说明原因 + 恢复条件，其余降到 DEBUG（保留可追溯性，不占 ERROR 额度）。
        """
        self._breaker_skip_logs += 1
        now = time.monotonic()
        interval = max(30.0, float(CONFIG.crawler_breaker.log_interval))
        snapshot = (
            f"连续池级失败 {self._breaker.consecutive_pool_failures} 次，"
            f"窗口内 {self._breaker.pool_failures_in_window} 次，"
            f"还需等待 {self._breaker.remaining_seconds():.0f}s 进入半开探测"
        )
        if now - self._breaker_skip_log_ts >= interval:
            self._breaker_skip_log_ts = now
            self.log.warning(
                self.format_log(
                    f"代理池熔断中，跳过取数（已跳过 {self._breaker_skip_logs} 个任务，"
                    f"{snapshot}）：{worker_model.params}"
                )
            )
            return
        self.log.debug(
            self.format_log(
                f"代理池熔断中，跳过一个任务（{snapshot}）：{worker_model.params}"
            )
        )

    def _round_can_wind_down(self) -> bool:
        """是否允许按截止时间优雅收尾（子类可覆盖）。

        默认允许；业务需要「未追平不截止」时返回 ``False``（例如 GET_DYN 未追平最新
        动态水位时，即使误开 ``round_deadline_enabled`` 也不收尾）。
        """
        return True

    def _start_round_deadline(self) -> None:
        """本轮开跑时记录轮次编号与开始时间；默认不设时间截止。

        ``round_interval_seconds <= 1`` 是「日级 cron 不做间隔节流」的哨兵，不是
        1 秒轮次窗口。**默认不按时间硬收尾**：只有爬虫 Config/实例显式开启
        ``round_deadline_enabled`` 且 interval > 1 时，才按
        ``interval * round_deadline_ratio`` 设置 ``round_deadline``；否则
        ``round_deadline = 0``，轮次由业务自身退出条件结束。
        """
        self.round_no += 1
        self.round_start = int(time.time())
        self._round_start_mono = time.monotonic()
        self._round_soft_alert_last_mono = 0.0
        # 进度记账按 run 重置（不清 stop 标志：调度层要求停止时跨阶段也生效，
        # 由调度层在开新轮前 clear_round_stop_request()）。
        self._round_progress_seq = 0
        self._round_content_seq = 0
        self._round_last_progress_ts = float(self.round_start)
        self._round_last_content_ts = 0.0
        self._round_consecutive_failures = 0
        self._round_proxy_blocked_since_mono = 0.0
        self._round_progress_desc = ""
        interval = max(0.0, float(self.round_interval_seconds))
        if bool(getattr(self, "round_deadline_enabled", False)) and interval > 1:
            ratio = max(0.1, min(1.0, float(self.round_deadline_ratio)))
            window = interval * ratio
            self._round_deadline_mono = time.monotonic() + window
            self.round_deadline = int(time.time() + window)
        else:
            self._round_deadline_mono = 0.0
            self.round_deadline = 0
        self._round_winding_down = False

    def _round_deadline_reached(self) -> bool:
        """本轮是否到达优雅收尾截止点（默认未启用 / 哨兵时恒为 False）。

        到达截止但 ``_round_can_wind_down()`` 为 False（如未追平最新水位）时也返回
        False，不进入收尾。
        """
        if self._round_deadline_mono <= 0:
            return False
        if time.monotonic() < self._round_deadline_mono:
            return False
        if not self._round_can_wind_down():
            return False
        self._round_winding_down = True
        return True

    def _round_soft_alert_threshold_seconds(self) -> float:
        """软告警阈值：显式配置优先，否则跟随 2 * round_interval_seconds。"""
        configured = float(getattr(self, "round_soft_alert_seconds", 0.0) or 0.0)
        if configured > 0:
            return configured
        interval = float(getattr(self, "round_interval_seconds", 0.0) or 0.0)
        if interval > 1:
            return interval * 2.0
        return 0.0

    def _maybe_log_round_soft_alert(self) -> None:
        """超长轮次软告警：只打 WARNING 便于观测，不停止也不收尾。"""
        threshold = self._round_soft_alert_threshold_seconds()
        if threshold <= 0 or self._round_start_mono <= 0:
            return
        now = time.monotonic()
        elapsed = now - self._round_start_mono
        if elapsed < threshold:
            return
        min_gap = max(threshold / 2.0, 3600.0)
        if now - self._round_soft_alert_last_mono < min_gap:
            return
        self._round_soft_alert_last_mono = now
        self.log.warning(
            self.format_log(
                f"event=round_soft_alert 轮次已运行 {elapsed:.0f}s，超过软告警阈值 "
                f"{threshold:.0f}s，继续运行不强制收尾（round_no={self.round_no}）"
            )
        )

    def _refresh_proxy_blocked_since(self) -> int:
        """维护本轮代理熔断连续时长（返回秒）；熔断恢复时清零。"""
        if self._breaker.is_open:
            if self._round_proxy_blocked_since_mono <= 0:
                self._round_proxy_blocked_since_mono = time.monotonic()
            return int(max(0.0, time.monotonic() - self._round_proxy_blocked_since_mono))
        self._round_proxy_blocked_since_mono = 0.0
        return 0

    def note_round_progress(
        self, *, content: bool = False, desc: str | None = None
    ) -> None:
        """登记一次轮次进展（同步、无 IO；供业务 / worker 回调刷新进度心跳）。

        Args:
            content: 是否为「内容成功进展」（complete / nullData 等）；会重置连续失败。
            desc: 可选进展描述（如游标 rid），仅用于日志 / 状态观测。
        """
        now = time.time()
        self._round_progress_seq += 1
        self._round_last_progress_ts = now
        if desc is not None:
            self._round_progress_desc = str(desc)[:200]
        if content:
            self._round_content_seq += 1
            self._round_last_content_ts = now
            self._round_consecutive_failures = 0

    def request_round_stop(self, reason: str) -> None:
        """请求当前轮优雅收尾（协作式，不直接 cancel 任务）。"""
        self._round_stop_requested = True
        self._round_stop_reason = str(reason or "")
        self.log.warning(
            self.format_log(
                f"event=round_stop_requested 收到优雅收尾请求：{self._round_stop_reason}"
            )
        )

    def clear_round_stop_request(self) -> None:
        """清除停止请求（调度层在开新轮前调用）。"""
        self._round_stop_requested = False
        self._round_stop_reason = ""

    def _round_stop_is_requested(self) -> bool:
        return bool(getattr(self, "_round_stop_requested", False))

    def record_round_decision(self, decision: str, reason: str = "") -> None:
        """记录调度层对旧轮的最新决策（供状态接口观测）。"""
        self.round_decision = str(decision or "")
        self.round_decision_reason = str(reason or "")
        self.round_decision_ts = int(time.time())

    def round_progress_snapshot(self) -> CrawlerRoundProgress:
        """采集本轮通用进度快照（调度评估点使用；子类可覆盖补充业务指标）。"""
        now = time.time()
        active_worker_count = sum(1 for t in self._worker_tasks if not t.done())
        pending_requeue_count = sum(
            1 for t in self._pending_requeues if not t.done()
        )
        queue = getattr(self, "task_queue", None)
        try:
            queue_size = int(queue.qsize()) if queue is not None else 0
        except Exception:  # noqa: BLE001 队列异常不影响评估
            queue_size = 0
        proxy_blocked_seconds = self._refresh_proxy_blocked_since()
        last_progress_ts = int(self._round_last_progress_ts or self.round_start)
        return CrawlerRoundProgress(
            round_no=int(self.round_no),
            round_start_ts=int(self.round_start),
            progress_seq=int(self._round_progress_seq),
            content_seq=int(self._round_content_seq),
            last_progress_ts=last_progress_ts,
            last_content_ts=int(self._round_last_content_ts),
            consecutive_failure_count=int(self._round_consecutive_failures),
            active_worker_count=active_worker_count,
            worker_capacity=int(getattr(self, "max_sem", 0) or 0),
            pending_requeue_count=pending_requeue_count,
            queue_size=queue_size,
            proxy_blocked=bool(self._breaker.is_open),
            proxy_blocked_seconds=proxy_blocked_seconds,
            is_caught_up=bool(getattr(self, "is_caught_up", False)),
            progress_desc=str(self._round_progress_desc or ""),
            supports_progress=True,
        )

    async def force_persist_round_leftovers(self, reason: str = "") -> int:
        """超时兜底：把延迟重入队 + 队列里的未执行任务写回 pending（不依赖当前轮归属）。

        正常协作式收尾由 ``run()`` 内的 ``_wind_down_round`` 完成；本方法仅在调度器
        等待优雅停止超时、准备强制取消旧轮前调用，保证「至少一次」不丢任务。
        """
        persisted = 0
        pending = [t for t in self._pending_requeues if not t.done()]
        models = [self._pending_requeue_models.get(task) for task in pending]
        if pending:
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        self._pending_requeues.clear()
        self._pending_requeue_models.clear()
        queue = getattr(self, "task_queue", None)
        if queue is not None:
            while not queue.empty():
                try:
                    item = queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                try:
                    queue.task_done()
                except ValueError:
                    pass
                if item is not None:
                    models.append(item)
        for model in models:
            if await self._persist_leftover_worker(model):
                persisted += 1
        self.log.warning(
            self.format_log(
                f"event=round_force_persist_leftovers 强制收尾落盘：reason={reason or '-'} "
                f"candidates={len(models)} persisted={persisted}"
            )
        )
        return persisted

    async def _wind_down_round(
        self, queue: asyncio.Queue[WorkerModel | None]
    ) -> int:
        """截止后优雅收尾：取消延迟重入队 + 持久化队列剩余任务（至少一次语义）。

        返回写回重试队列的任务条数。幂等：队列与延迟重入队清空后再次调用返回 0。
        """
        pending = [t for t in self._pending_requeues if not t.done()]
        leftover_models = [
            self._pending_requeue_models.get(task) for task in pending
        ]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._pending_requeues.clear()
        self._pending_requeue_models.clear()
        persisted = 0
        for model in leftover_models:
            if await self._persist_leftover_worker(model):
                persisted += 1
        # _persist_leftover_queue_tasks 会读 self.task_queue（即本轮 queue），
        # 并在 _round_task 为当前任务时执行，不会误判为「另一轮次仍在运行」。
        persisted += await self._persist_leftover_queue_tasks()
        return persisted

    async def _wait_for_pool(self, worker_model: WorkerModel) -> bool:
        """熔断退避等待（``await asyncio.sleep``，绝不阻塞事件循环）。

        Returns:
            True = 可以继续取数（熔断已恢复 / 等待到切片上限，仍需尝试）；
            False = 本任务本轮等待次数已用尽，调用方应直接按池级失败处理。

        轮次级等待上限：单个任务一轮最多等待 ``pool_unavailable_max_waits`` 次、
        每次最长 ``pool_unavailable_wait_seconds`` 秒，防止代理长期不可用时
        整轮无限期挂住（用尽后任务按池级失败重入队，由重入队上限决定何时收尾）。
        """
        # 轮次截止 / 协作式收尾：不再为熔断等待，任务按池级失败落 pending，交给下一轮补跑
        if bool(getattr(self, "_round_stop_requested", False)) or self._round_deadline_reached():
            return False
        refresh_proxy = getattr(self, "_refresh_proxy_blocked_since", None)
        if callable(refresh_proxy):
            refresh_proxy()
        # CLOSED 不等待；HALF_OPEN 仍需走 wait_until_ready 抢探测名额，但不计入等待次数
        if self._breaker.state is ProxyCircuitState.CLOSED:
            return True
        is_open = self._breaker.state is ProxyCircuitState.OPEN
        if is_open:
            max_waits = int(self.pool_unavailable_max_waits)
            if max_waits >= 0 and worker_model.pool_wait_count >= max_waits:
                if self._pool_requeue_logs < 20:
                    self._pool_requeue_logs += 1
                    self.log.warning(
                        self.format_log(
                            f"代理池不可用等待次数已达上限({max_waits})，不再等待，"
                            f"任务按池级失败重入队：{worker_model.params}"
                        )
                    )
                else:
                    self.log.debug(
                        self.format_log(
                            f"代理池等待次数已达上限，任务按池级失败重入队"
                            f"（日志已节流）：{worker_model.params}"
                        )
                    )
                return False
            worker_model.pool_wait_count += 1
        wait_seconds = max(0.0, float(self.pool_unavailable_wait_seconds))
        try:
            if wait_seconds > 0:
                # 切片等待：避免一次熔断退避把整个任务挂死在这里
                await asyncio.wait_for(
                    self._breaker.wait_until_ready(), timeout=wait_seconds
                )
            else:
                await self._breaker.wait_until_ready()
        except asyncio.TimeoutError:
            self.log.info(
                self.format_log(
                    f"等待代理池恢复已达单次上限({wait_seconds:.0f}s)，先尝试取数："
                    f"{worker_model.params}"
                )
            )
        return True

    @property
    def plugins(self) -> List[CrawlerPlugin[ParamsType]]:
        """
        获取已注册的插件列表

        Returns:
            List[CrawlerPlugin[ParamsType]]: 插件列表
                常见插件：StatsPlugin（统计）、SequentialNullStopPlugin（限制连续空结果）等
        """
        return self._plugins

    def __register_plugin(self, plugin: CrawlerPlugin[ParamsType]):
        """
        注册插件到爬虫实例

        Args:
            plugin: 要注册的插件对象

        功能：
        - 检查插件是否已注册（避免重复注册）
        - 添加插件到内部列表
        - 调用插件的 on_plugin_register 方法进行初始化

        注意：
        - 插件的注册顺序影响回调执行顺序
        - 如果插件已存在，不会重复注册
        """
        if plugin not in self._plugins:
            self._plugins.append(plugin)
            plugin.on_plugin_register()
            # self.log.debug(
            #     self.format_log(
            #         f"Plugin {plugin.__class__.__name__} registered to {self.__class__.__name__}."
            #     )
            # )

    @abstractmethod
    async def is_stop(self) -> bool:
        """
        判断是否应该停止生成新任务

        Returns:
            bool: True 表示应该停止，False 表示继续生成任务

        实现示例：
            async def is_stop(self) -> bool:
                # 连续失败次数超过阈值时停止
                return self._fail_count >= 10
        """
        ...

    @abstractmethod
    async def key_params_gen(
        self, params: ParamsType | Any | None
    ) -> AsyncGenerator[EllipsisType, None]:
        """
        生成任务参数的异步生成器

        Args:
            params: 初始参数，用于确定从哪里开始生成

        Yields:
            EllipsisType: 生成的任务参数，实际类型由子类定义

        实现示例：
            async def key_params_gen(self, params: MyParams) -> AsyncGenerator[MyParams, None]:
                if params is None:
                    start_id = 1
                else:
                    start_id = params.id + 1

                for i in range(start_id, 1000):
                    yield MyParams(id=i)
                    await asyncio.sleep(0.1)  # 控制生成速度
        """
        yield ...

    @abstractmethod
    async def handle_fetch(self, params: ParamsType | None) -> WorkerStatus:
        """
        处理单个任务，获取数据

        Args:
            params: 任务参数，由 key_params_gen 生成

        Returns:
            WorkerStatus | Any: 任务状态或返回值
                - WorkerStatus.complete: 任务成功完成
                - WorkerStatus.fail: 任务失败
                - 其他值: 表示任务成功完成，并返回具体数据

        实现示例：
            async def handle_fetch(self, params: MyParams) -> WorkerStatus:
                try:
                    data = await self.api.fetch(params.id)
                    await self.save_to_db(data)
                    return WorkerStatus.complete
                except Exception as e:
                    self.log.error(f"获取数据失败: {e}")
                    return WorkerStatus.fail
        """
        ...

    @abstractmethod
    async def main(self, *args, **kwargs):
        """
        爬虫的主入口方法，包含完整的业务逻辑流程

        可以包含以下内容：
        - 数据预处理
        - 调用 self.run() 执行爬取
        - 数据后处理
        - 结果统计和上报

        实现示例：
            async def main(self, *args, **kwargs):
                # 准备工作
                await self.init_database()

                # 执行爬取
                await self.run(init_params=MyParams(id=0))

                # 清理工作
                await self.close_connections()

                # 上报结果
                await self.send_report()
        """

    async def on_task_requeue(self, worker_model: WorkerModel):
        """
        任务重新入队前的回调，允许子类修改任务参数

        Args:
            worker_model: 包含任务参数、序列号、状态等信息的模型对象

        用途：
        - 修改任务参数（如更新重试时的参数）
        - 记录重试信息
        - 重置任务状态相关数据

        注意：
        - 此回调在任务重新入队前调用
        - 此时任务状态已设置为 pending，retry_count 已在 _handle_requeue 中 +1
        - 修改 worker_model.params 会影响重试时的任务参数
        - retry_count 的自增不放在这里：子类覆盖时若忘记调用 super 会导致重试计数失效
        """
        await asyncio_gather(
            *[x.on_task_requeue(worker_model) for x in self._plugins], log=self.log
        )

    # ===== 「至少一次」重试队列（机制，不含任何业务判断） =====
    # 参与条件：子类声明 retry_task_type 并实现 retry_business_id / retry_params /
    # on_task_final_fail。未声明（空串）的爬虫完全走老行为，不产生任何额外 IO。

    @property
    def _retry_dao(self) -> CrawlFailedTaskDao:
        return crawl_failed_task_dao

    def retry_business_id(self, params: ParamsType | Any | None) -> int | None:
        """从任务参数里取「业务 id」（重试队列的主键之一）。默认不参与。"""
        return None

    def retry_params(self, business_id: int) -> ParamsType | None:
        """把重试队列里的业务 id 还原成本爬虫的任务参数。默认不参与。"""
        return None

    async def on_task_final_fail(self, worker_model: WorkerModel):
        """任务**最终失败**（判定为不重新入队）时的附加钩子。

        默认空实现。注意：**落库已在基类 ``_settle_retry_task`` 统一完成**
        （每次失败即 upsert pending），所以这里不需要再写库；
        需要「最终失败时额外做点什么」（比如单独告警）的爬虫才覆盖它。
        """
        return None

    def _retry_error_text(self, worker_model: WorkerModel) -> str:
        """写进 ``crawl_failed_task.last_error`` 的失败摘要（不带任何业务判断）。"""
        return (
            f"{self.crawler_name} 失败：status={worker_model.fetchStatus.name} "
            f"retry_count={worker_model.retry_count}"
        )

    async def _upsert_retry_task(self, worker_model: WorkerModel) -> bool:
        """把任务写回重试队列（status=pending，立即到期）。返回是否真的写入了。"""
        if not self.retry_task_type:
            return False
        business_id = self.retry_business_id(worker_model.params)
        if business_id is None:
            return False
        await self._retry_dao.mark_pending(
            self.retry_task_type,
            business_id,
            last_error=self._retry_error_text(worker_model),
        )
        return True

    async def _settle_retry_task(
        self, worker_model: WorkerModel, should_requeue: bool
    ) -> None:
        """任务结束后同步重试队列状态（成功 done / **失败立即落 pending**）。

        口径（用户明确要求）：**重试发生在本轮**，不是等下一轮。
        - 成功（complete / nullData）→ ``done``：清掉历史 pending，游标才能推进；
        - 失败（fail / timeout）→ **先落 pending 再做本轮重入队**：
          写库只是「进程重启 / 杀旧开新」的持久化兜底，不是重试通道；
          本轮由 ``_handle_requeue`` 立刻延迟重入队继续试，
          直到重入队上限（``max_requeue_per_task``）或累计时长上限才真正留给下一轮。
        - 达上限后库里保持 pending，下一轮 ``load_retry_params`` 接着跑（永不丢弃）。

        补跑任务（``worker_model.from_retry``，来自 ``crawl_failed_task`` 的 pending）
        再次失败时走 ``record_retry_failure``：``attempts+1`` 且 ``next_run_at`` 按
        ``min(300 × 2^attempts, 3600)`` 推后；普通新任务首次失败仍用 ``mark_pending``
        （立刻到期，不改 attempts）。

        先落库再重入队：即使进程在重入队前被杀，库里也有记录。
        任何 DB 异常只记日志，不影响 worker 本轮重试。
        """
        if not self.retry_task_type:
            return
        business_id = self.retry_business_id(worker_model.params)
        if business_id is None:
            return
        status = worker_model.fetchStatus
        try:
            if status in (WorkerStatus.complete, WorkerStatus.nullData):
                # 成功写入：清掉历史 pending（补数 / 上一轮遗留），游标才能推进
                if await self._retry_dao.mark_done(self.retry_task_type, business_id):
                    self.log.debug(
                        self.format_log(f"重试任务已完成并从队列摘除：{business_id}")
                    )
                return
            if status in (WorkerStatus.fail, WorkerStatus.timeoutError):
                # 失败即落库：本轮会继续重试，库里的记录保证「杀旧开新 / 重启」不丢。
                # 补跑任务不是「首次失败」：必须递增 attempts 并退避，否则
                # crawl_failed_task.attempts 永远是 0、退避永远不生效。
                if worker_model.from_retry:
                    await self._retry_dao.record_retry_failure(
                        self.retry_task_type,
                        business_id,
                        last_error=self._retry_error_text(worker_model),
                    )
                else:
                    await self._upsert_retry_task(worker_model)
                # pending 队列变化也是进展信号（调度评估点据此判断旧轮仍活跃）
                note_progress = getattr(self, "note_round_progress", None)
                if callable(note_progress):
                    note_progress(
                        content=False,
                        desc=f"retry_pending business_id={business_id}",
                    )
                if not should_requeue:
                    if (
                        getattr(self, "requeue_strategy", "immediate_front")
                        == "next_round"
                    ):
                        # next_round：本轮不重排、不计 max_retries，也不算「最终失败」
                        self.log.info(
                            self.format_log(
                                f"任务按 requeue_strategy=next_round 留待下一轮补跑："
                                f"{business_id}"
                            )
                        )
                    else:
                        self.log.warning(
                            self.format_log(
                                f"任务本轮重试用尽（{business_id}），已留在重试队列 pending，"
                                "下一轮开头继续补跑"
                            )
                        )
                        await self.on_task_final_fail(worker_model)
        except Exception as e:  # noqa: BLE001 记账失败不能拖垮爬虫主循环
            self.log.exception(
                self.format_log(f"同步重试队列失败（不影响本任务）：{e!r}")
            )

    async def load_retry_params(
        self, limit: int = RETRY_BATCH_LIMIT
    ) -> List[ParamsType]:
        """取**本轮开头**要补跑的任务参数（pending 且到了重试时间，按 task_type 过滤）。

        由各爬虫 ``main()`` 在 ``run()`` 之前调用，并通过 ``run(pre_params=...)``
        入队执行。语义说明：**本轮内的重试不靠它**（失败后 ``_settle_retry_task``
        先落库、``_handle_requeue`` 立刻重入队）；这里只负责接上
        「上一轮用尽 / 进程重启 / 杀旧开新」遗留的 pending。

        **轮次入口**：本方法会先把上一轮的残留（worker / 队列 / 延迟重入队任务）
        写回 ``crawl_failed_task.pending``，**再**读取 pending。顺序很关键——
        2026-12-09 02:00 的「杀旧开新」里，``load_retry_params`` 先跑、残留任务
        后写回，写回的 31 条 pending 要等到次日 02:00 才被取到（时效性延迟约 24h）。
        同时领取一份临时入口占位 + 谱系令牌：run() 通过继承的令牌认领同一轮，
        真正的轮次归属（``_round_task``）仍只由 run() 登记。
        """
        if not self.retry_task_type:
            return []
        current = asyncio.current_task()
        same_lineage = self._is_same_round_lineage()
        owner = self._round_task or self._round_entry_task
        if (
            owner is not None
            and owner is not current
            and not owner.done()
            and not (same_lineage and owner is self._round_entry_task)
        ):
            # 另一轮（如定时补跑 sweep 或重复触发的 main）仍在跑：
            # 不能回收它的 worker / 抢它的队列，否则会把对方正在执行的任务取消掉。
            self.log.warning(
                self.format_log(
                    "检测到另一轮次仍在运行，本次跳过轮次入口的残留回收"
                    f"（运行中的轮次：{owner.get_name()}）"
                )
            )
        else:
            if not same_lineage:
                token = f"{id(self)}:{time.monotonic_ns()}"
                self._round_lineage_token = token
                _round_lineage.set(token)
            self._round_entry_task = current

            def _on_entry_task_done(task: asyncio.Task) -> None:
                if self._round_entry_task is task:
                    self._round_entry_task = None

            current.add_done_callback(_on_entry_task_done)
            await self._reap_leftover_workers()
            await self._persist_leftover_queue_tasks()
        try:
            tasks = await self._retry_dao.fetch_pending(self.retry_task_type, limit=limit)
            stats = await self._retry_dao.get_stats(self.retry_task_type)
        except Exception as e:  # noqa: BLE001 读不到队列时按「没有待补任务」处理
            self.log.exception(
                self.format_log(f"读取重试队列失败，本轮跳过补跑：{e!r}")
            )
            return []
        params: List[ParamsType] = []
        for task in tasks:
            param = self.retry_params(task.business_id)
            if param is not None:
                params.append(param)
        if tasks:
            self.log.warning(
                self.format_log(
                    f"重试队列[{self.retry_task_type}]：本轮补跑 {len(params)} 条"
                    f"（上限 {limit}）；{stats.to_log_str()}"
                )
            )
            if stats.pending > len(params):
                self.log.warning(
                    self.format_log(
                        f"重试队列仍有 {stats.pending - len(params)} 条待补任务未进本轮，"
                        "下一轮继续（不会丢弃）"
                    )
                )
        return params

    async def run_pending_retry_batch(self, limit: int = RETRY_BATCH_LIMIT) -> int:
        """**定时补跑轮**：只跑到期的 pending 任务，不发散新一轮抓取。

        调用方是每 10~30 分钟一次的 sweep 调度器（见 ``CrawlerScheduler``）。
        解决的问题：任务在本轮用尽 ``max_requeue_per_task`` / ``requeue_max_task_seconds``
        后，库里虽然留着 pending，但要等下一次日级 cron 才被取到（时效性最坏 ~24h）。

        保护（不能和主轮并发跑同一 ``business_id``）：
        - ``self._round_task`` 仍存活（主轮 / 另一次 sweep 在跑）时直接跳过；
        - ``run()`` 里也会再校验一次轮次归属，避免回收对方正在执行的 worker。

        Returns:
            本次实际补跑的任务条数（0 = 没有到期任务或被并发轮次挡住）。
        """
        if not self.retry_task_type:
            return 0
        owner = self._round_task or self._round_entry_task
        current = asyncio.current_task()
        if owner is not None and owner is not current and not owner.done():
            self.log.info(
                self.format_log(f"定时补跑跳过：另一轮次仍在运行（{owner.get_name()}）")
            )
            return 0
        params = await self.load_retry_params(limit=limit)
        if not params:
            return 0
        self.log.warning(
            self.format_log(
                f"重试队列[{self.retry_task_type}]：定时补跑 {len(params)} 条"
            )
        )
        await self.run(init_params=None, pre_params=params, only_pre_params=True)
        return len(params)

    async def pending_min_business_id(self) -> int | None:
        """该爬虫最小的待重试业务 id；``None`` = 没有 pending（或未参与 / 读库失败）。

        游标推进必须用它做闸门：只有「最小 pending 也大于当前 id」时才能推进水位，
        否则失败 id 会被后续成功越过，形成永久缺口（这就是 2026-11-16 丢 8 条 rid
        的原因：断点只记「最后成功的 id」）。
        """
        if not self.retry_task_type:
            return None
        try:
            return await self._retry_dao.min_pending_business_id(self.retry_task_type)
        except Exception as e:  # noqa: BLE001 读不到时按「无 pending」处理（保守但不阻塞抓取）
            self.log.exception(
                self.format_log(f"读取重试队列最小 pending 失败：{e!r}")
            )
            return None

    async def can_advance_cursor(self, business_id: int) -> bool:
        """游标能否推进到 ``business_id``：该 id 及之前没有 pending 才允许。"""
        pending_min = await self.pending_min_business_id()
        if pending_min is not None and pending_min <= business_id:
            self.log.debug(
                self.format_log(
                    f"游标暂不推进到 {business_id}：重试队列还有更早的 "
                    f"pending {pending_min} 未写入成功"
                )
            )
            return False
        return True

    async def _persist_leftover_worker(self, worker_model: WorkerModel | None) -> bool:
        """把「已从队列取出但没执行完」的任务写回重试队列（杀旧开新 / 进程重启兜底）。"""
        if worker_model is None or worker_model.params is None:
            return False
        try:
            return await self._upsert_retry_task(worker_model)
        except Exception as e:  # noqa: BLE001 兜底失败只记日志
            self.log.exception(
                self.format_log(f"残留任务写回重试队列失败：{e!r}")
            )
            return False

    async def on_worker_start(self, worker_model: WorkerModel):
        """
        Worker 开始处理任务时的回调，触发所有插件的 on_worker_start 方法

        Args:
            worker_model: 包含任务参数、序列号、状态等信息的模型对象

        用途：
        - 记录任务开始时间
        - 更新任务状态统计
        - 初始化任务上下文
        """
        await asyncio_gather(
            *[x.on_worker_start(worker_model) for x in self._plugins], log=self.log
        )

    async def on_worker_end(self, worker_model: WorkerModel):
        """
        Worker 完成任务处理时的回调，触发所有插件的 on_worker_end 方法

        Args:
            worker_model: 包含任务参数、序列号、状态等信息的模型对象

        用途：
        - 更新任务统计信息（成功/失败计数）
        - 记录任务执行时长
        - 更新进度信息
        """
        # self.log.debug(
        #     self.format_log(
        #         f"开始执行 on_worker_end。任务参数：{worker_model.params}，状态：{worker_model.fetchStatus}"
        #     )
        # )
        # self.log.debug(
        #     self.format_log(
        #         f"即将调用插件回调，插件数量：{len(self._plugins)}"
        #     )
        # )
        result = await asyncio_gather(
            *[x.on_worker_end(worker_model) for x in self._plugins], log=self.log
        )
        # self.log.debug(
        #     self.format_log(
        #         f"插件回调完成，返回结果：{result}"
        #     )
        # )
        # self.log.debug(
        #     self.format_log(
        #         f"完成执行 on_worker_end。任务参数：{worker_model.params}，状态：{worker_model.fetchStatus}"
        #     )
        # )

    async def on_run_end(self, end_param: WorkerModel):
        """
        爬虫运行结束时的回调，触发所有插件的 on_run_end 方法

        Args:
            end_param: 最后一个任务参数（可能为 None）

        用途：
        - 生成统计报告
        - 清理资源
        - 保存最终状态
        - 发送通知
        """
        await asyncio_gather(
            *[x.on_run_end(end_param) for x in self._plugins], log=self.log
        )

    async def worker(
        self,
        queue: asyncio.Queue[WorkerModel | None] | None = None,
        gate: ConcurrencyLimit | None = None,
    ):
        """
        Worker 协程，固定池模式，持续从队列中获取任务并处理

        Args:
            queue: 本轮车道的任务队列。必须由 run() 显式传入并全程使用该实例，
                不能用 self.task_queue —— 爬虫实例会被「杀旧开新」复用，
                旧 worker 若回头读 self.task_queue 会拿到新一轮的队列对象，
                导致 task_done() 打到新队列上（ValueError: task_done() called
                too many times）并抢走本轮任务。默认为 self.task_queue 仅为兼容。
            gate: 本轮车道的并发闸（fast / slow 各一套）。默认为 fast 车道。

        工作流程：
        1. 从任务队列获取一个任务（如果收到 None 则退出）
        2. 获取并发额度（控制并发数）
        3. 绑定本次任务的上下文（代理档位 / 失败代理名单 / 重试让出钩子）
        4. 触发 on_worker_start 回调
        5. 调用 handle_fetch 处理任务
        6. 处理异常情况、更新任务状态
        7. 触发 on_worker_end 回调
        8. 释放并发额度
        9. 如果任务失败且需要重试，在**并发额度之外**延迟重新入队（避免死锁与忙循环）
        10. 循环回到步骤 1

        重要：重新入队的操作必须在并发额度之外执行，否则当 max_sem=1 时可能导致死锁。
        """
        if queue is None:
            queue = self.task_queue
        if gate is None:
            gate = self.fast_gate
        # 重试等待期间「让出并发额度」的钩子：注入到上下文后，request_wrapper
        # 的所有 sleep 都会先释放额度、睡完再取回，坏代理不会长期占满 worker。
        retry_yield = self._make_retry_yield(gate)
        while True:
            worker_model: WorkerModel | None = await queue.get()
            if worker_model is None:
                self.log.debug(self.format_log("收到退出信号，退出任务处理。"))
                queue.task_done()
                return

            should_requeue = False
            tier_token = set_proxy_tier(self.proxy_tier)
            attempt_token = bind_attempt_state(ProxyAttemptState())
            yield_token = bind_retry_yield(retry_yield)
            # 把本爬虫的熔断器绑进请求上下文：请求层（request_wrapper）在抛出
            # 「预算耗尽 / 连续死代理」时可直接上报，即使 handle_fetch 把异常吞掉，
            # 池级失败也不会漏计（2026-12-02：913 次池级失败、零次熔断）。
            sink_token = bind_pool_event_sink(self._breaker)

            try:
                async with gate:
                    try:
                        self.log.debug(
                            self.format_log(f"开始处理任务: {worker_model.params}")
                        )
                        await self.on_worker_start(worker_model)
                        worker_model.fetchStatus = await self._execute_fetch(
                            worker_model
                        )
                        self.log.debug(
                            self.format_log(f"完成任务状态: {worker_model.fetchStatus}")
                        )
                        should_requeue = self._should_requeue(worker_model)
                    finally:
                        queue.task_done()

                # 至少一次语义：**先落库，再决定本轮重入队**。
                # 失败 → 立刻 upsert pending（进程被杀也不丢），然后本轮继续重试；
                # 成功 → done。都放在并发额度之外做 IO，不占 worker 槽位。
                await self._settle_retry_task(worker_model, should_requeue)

                if should_requeue:
                    self.log.info(
                        self.format_log(
                            f"任务本轮重试（第 {worker_model.retry_count + 1} 次）："
                            f"{worker_model.params}"
                        )
                    )
                    await self._handle_requeue(worker_model, queue)
            except asyncio.CancelledError:
                # 杀旧开新：当前任务已取出但没执行完，写回重试队列（不能静默丢弃）。
                # shield 保证取消风暴中落库协程仍能跑完；失败只记日志，不阻断取消传播。
                await asyncio.shield(self._persist_leftover_worker(worker_model))
                # 取消（如调度器"杀旧开新"）必须向上传播，此时不再触发统计回调，
                # 否则 await 会立即被二次取消；task_done 已在内层 finally 中保证执行。
                self.log.debug(self.format_log("worker 被取消，退出任务处理。"))
                raise
            except Exception as e:
                # 兜底：任何未捕获异常都不能让 worker 协程静默退出（否则并发度永久 -1、
                # 该任务也完全不进入统计）。标记失败后继续走统计回调。
                self.log.exception(
                    self.format_log(
                        f"worker 处理任务异常: {worker_model.params}, {e!r}"
                    )
                )
                if worker_model.fetchStatus == WorkerStatus.pending:
                    worker_model.fetchStatus = WorkerStatus.fail
                await self._settle_retry_task(worker_model, should_requeue=False)
            finally:
                reset_retry_yield(yield_token)
                reset_attempt_state(attempt_token)
                reset_proxy_tier(tier_token)
                reset_pool_event_sink(sink_token)

            await self.on_worker_end(worker_model)
            status = worker_model.fetchStatus
            note_progress = getattr(self, "note_round_progress", None)
            if callable(note_progress):
                if status in (WorkerStatus.complete, WorkerStatus.nullData):
                    note_progress(
                        content=True,
                        desc=f"worker_ok seqId={worker_model.seqId}",
                    )
                else:
                    self._round_consecutive_failures = (
                        int(getattr(self, "_round_consecutive_failures", 0) or 0) + 1
                    )
                    note_progress(
                        content=False,
                        desc=f"worker_fail seqId={worker_model.seqId} status={status.name}",
                    )

    def _make_retry_yield(self, gate: ConcurrencyLimit):
        """构造「让出并发额度」钩子：release → sleep → acquire。

        取消时不重新取回额度：本轮 run 即将结束，gate 随本轮丢弃，
        不会把偏差带进下一轮（这也是本类不用裸 Semaphore 的原因）。
        """

        async def _yield(delay: float) -> None:
            await gate.release()
            try:
                if delay > 0:
                    await asyncio.sleep(delay)
            except asyncio.CancelledError:
                raise
            await gate.acquire()

        return _yield

    def _log_fetch_failure(
        self,
        worker_model: WorkerModel,
        err: BaseException,
        reason_key: str,
    ) -> None:
        """按失败原因分级记录接口/抓取报错，并对重复同类日志做窗口聚合。

        - ``unknown``（默认）→ ERROR + 堆栈，保留排查代码/未知异常的完整现场；
        - ``no_proxy`` / ``budget_exhausted`` / ``risk_control`` / ``network`` /
          ``timeout`` → 外部/通道可恢复失败，只记 WARNING 单行（不带堆栈）；
        - 同一 ``(reason, 异常类型)`` 在窗口内重复出现只保留首条，其余降 debug，
          放行时会带 ``suppressed`` 计数（不丢累计次数）。
        """
        interval = max(
            0.0,
            float(CONFIG.crawler_runtime.failure_log_aggregate_interval_seconds),
        )
        self._failure_log_agg.interval = interval
        decision = self._failure_log_agg.hit(
            "fetch_failure", reason_key, type(err).__name__
        )
        is_error = reason_key in self._failure_error_reasons
        level = "ERROR" if is_error else "WARNING"
        line = self.format_log(
            f"接口报错 level={level} reason={reason_key} "
            f"type={type(err).__name__}：{err}"
        )
        if decision.allowed:
            text = f"{line} suppressed={decision.suppressed}"
            if is_error:
                self.log.exception(text)
            else:
                self.log.warning(text)
        else:
            self.log.debug(f"{line}（窗口内已聚合）")

    async def _execute_fetch(self, worker_model: WorkerModel) -> WorkerStatus:
        """执行 fetch 操作，处理超时和异常，返回任务状态。

        代理池整体不可用时（熔断开启）先 ``await`` 退避等待，**绝不继续取数**：
        等待结束仍未恢复就直接按池级失败返回（跳过 ``handle_fetch``、不打 exception），
        否则每个任务失败一次就刷一条 ERROR（历史 26 条/分钟）。

        池级失败（``is_pool_level_error``）与业务失败严格区分：
        - 打标 ``worker_model.pool_level_fail``，供 ``_should_requeue`` 走
          「强制本轮重入队等代理恢复」分支；
        - 不走 ``worker_error_delay``（0 或 300 都没有意义），退避交给熔断器；
        - 计入实例级池级失败统计，供业务轮末判断「真跑完 / 被代理挡住」。
        """
        self._fetch_attempt_count += 1
        worker_model.pool_level_fail = False
        # 熔断退避：必须 await（禁止 time.sleep），期间不产生任何上游请求；
        # 等待次数受轮次级上限约束，用尽后直接按池级失败交回队列。
        if not await self._wait_for_pool(worker_model):
            self._note_pool_level_failure(worker_model, "wait_budget_exhausted")
            return WorkerStatus.fail
        # 等待结束仍未恢复（单次等待超时 / 退避中途被判定再次熔断）：
        # 直接按池级失败返回，**不再发任何一个请求**，也不打 exception ——
        # 熔断期每个任务都失败一次会把日志刷成 26 条/分钟 ERROR。
        if self._breaker.state is ProxyCircuitState.OPEN:
            # 半开阶段抢到的探测名额要归还，否则会占着 probe_limit 直到租约过期
            self._breaker.release_probe()
            self._note_pool_level_failure(worker_model, "breaker_open")
            self._log_breaker_open_skip(worker_model)
            return WorkerStatus.fail
        try:
            async with asyncio.timeout(self.worker_max_timeout):
                fetch_result = await self.handle_fetch(worker_model.params)
        except asyncio.TimeoutError:
            await self._breaker.record_failure("爬取超时", pool_level=False)
            if self.log_timeout_error:
                self.log.exception(
                    self.format_log(f"爬取超时：{self.worker_max_timeout}s")
                )
            return WorkerStatus.timeoutError
        except Exception as e:
            pool_level = is_pool_level_error(e)
            reason = f"{type(e).__name__}: {e}"
            reason_key = classify_failure_reason(e)
            if pool_level:
                # 请求层（request_wrapper）已经上报过的异常不会重复计数
                # （report_pool_failure 用 ``_pool_event_reported`` 去重）；
                # 没有绑定熔断器（非 worker 上下文）时退回本地记账。
                reported = await report_pool_failure(reason, e)
                if not reported:
                    await self._breaker.record_failure(reason, pool_level=True)
                self._note_pool_level_failure(worker_model, type(e).__name__)
            else:
                await self._breaker.record_failure(reason, pool_level=False)
            if self.log_error:
                self._log_fetch_failure(worker_model, e, reason_key)
                await self._push_failure_alert(worker_model, e)
            # 熔断已开启 / 池级失败时不再叠加 worker_error_delay：
            # 退避等待本身就是冷却，双重等待会让任务时长无谓翻倍。
            if not self._breaker.is_open and not pool_level:
                await asyncio.sleep(self.worker_error_delay)
            return WorkerStatus.fail

        if fetch_result is None:
            # handle_fetch 未显式返回状态：按约定视为成功，但记录告警提醒补全返回值，
            # 否则该任务永远不可能被判定为 nullData / fail，统计与停止条件都会失真。
            self.log.warning(
                self.format_log(
                    f"handle_fetch 返回 None，已按成功处理，建议显式返回 WorkerStatus："
                    f"{worker_model.params}"
                )
            )
            await self._breaker.record_success()
            return WorkerStatus.complete
        if not isinstance(fetch_result, WorkerStatus):
            await self._breaker.record_success()
            return WorkerStatus.complete
        if fetch_result in (WorkerStatus.complete, WorkerStatus.nullData):
            await self._breaker.record_success()
        elif fetch_result in (WorkerStatus.fail, WorkerStatus.timeoutError):
            # handle_fetch 内部吞掉异常、直接返回失败状态：同样计入熔断口径
            await self._breaker.record_failure(
                f"fetch_status={fetch_result.name}", pool_level=False
            )
        return fetch_result

    def _business_id_of(self, worker_model: WorkerModel) -> str:
        """从任务参数里取业务 id（用于推送与日志归因，不含任何业务名硬编码）。

        取值顺序：``Config.business_id_fields`` 声明 → 第一个以 ``_id`` 结尾的字段。
        """
        params = worker_model.params
        try:
            data = params.model_dump() if hasattr(params, "model_dump") else dict(params or {})
        except Exception:  # noqa: BLE001 参数不可序列化时不阻断推送
            return ""
        for field_name in getattr(self.config, "business_id_fields", ()) or ():
            value = data.get(field_name)
            if value not in (None, ""):
                return f"{field_name}={value}"
        for key, value in data.items():
            if key.endswith("_id") and value not in (None, ""):
                return f"{key}={value}"
        return ""

    def _remember_failure(self, worker_model: WorkerModel, reason: str) -> str:
        """记录本轮失败原因与业务 id，返回本次 business_id 文案。"""
        self._failure_kind_counts[reason] += 1
        business_id = self._business_id_of(worker_model)
        if business_id and self._recent_fail_ids.maxlen:
            self._recent_fail_ids.append(business_id)
        return business_id

    async def _push_failure_alert(
        self, worker_model: WorkerModel, err: BaseException
    ) -> None:
        """失败告警：按「爬虫 + 时间窗口」聚合，避免失败风暴打爆推送通道。

        content 里只放**稳定可去重**的信息（爬虫名 / 计数 / 异常类型 / 代理档位 /
        重入队策略 / 失败原因分类 / 业务 id），具体 params 与堆栈已写本地日志 ——
        message-service 才能聚合成一条摘要；最近 N 个失败 id 放到 ``_flush_failure_alert``
        的另一条 subject 里，避免污染现有聚合内容。
        """
        reason = classify_failure_reason(err, worker_model.fetchStatus)
        business_id = self._remember_failure(worker_model, reason)
        decision: AlertDecision = self._alert_throttle.hit()
        if not decision.push:
            self.log.debug(
                self.format_log(
                    f"失败告警已聚合（窗口 {decision.window_seconds:.0f}s 内 "
                    f"{decision.count} 次，暂不推送）：{type(err).__name__}"
                )
            )
            return
        aggregated = (
            f"，其中 {decision.suppressed} 次已聚合省略" if decision.suppressed else ""
        )
        tag = "窗口汇总" if decision.aggregated else "首次告警"
        is_error = reason in self._failure_error_reasons
        topic = PushSubject.FAILURE if is_error else PushSubject.WARNING
        subject = "运行异常" if is_error else "接口告警"
        await a_push_error(
            subject=subject,
            content=(
                f"爬虫[{self.crawler_name}] 失败{tag}（等级="
                f"{'ERROR' if is_error else 'WARNING'}）：窗口 "
                f"{decision.window_seconds:.0f}s 内 "
                f"{decision.count} 次失败{aggregated}；最近一次异常类型 "
                f"{type(err).__name__}；失败原因 {reason}；"
                f"proxy_tier={self.proxy_tier.value}；requeue_strategy={self.requeue_strategy}；"
                f"business_id={business_id or '<无>'}；熔断状态 {self._breaker.state.value}"
                f"（明细见本地日志）"
            ),
            topic=topic,
        )

    def _requeue_limit_reason(
        self, worker_model: WorkerModel, *, include_max_retries: bool = True
    ) -> tuple[str, str] | None:
        """重入队上限判定：返回 ``(原因代码, 人话说明)``，未到上限返回 ``None``。

        三道上限取**最先到的一条**：

        - ``max_retries``：历史语义，-1 表示不限；
        - ``max_requeue_per_task``：预算耗尽后「预算之外」的处置上限（新增）；
        - ``requeue_max_task_seconds``：单个任务的累计时长上限（新增）。

        ``include_max_retries=False`` 用于**池级失败**分支：任务本身没有问题，
        ``max_retries=0``（如 GetOthersLotDyn 的「业务失败不重试」）不应该
        把「等代理恢复」也一起拦掉，但仍保留后两道防死循环的兜底。

        注意：``retry_count`` 只在 ``_handle_requeue`` 中自增一次，这里读到的是
        「已经重入队过多少次」，因此 ``>=`` 判定刚好允许 cap 次重入队。
        """
        retries = max(0, int(worker_model.retry_count))
        if (
            include_max_retries
            and self.max_retries >= 0
            and retries >= self.max_retries
        ):
            return "max_retries", f"已达到最大重试次数({self.max_retries})"
        requeue_cap = int(self.max_requeue_per_task)
        if requeue_cap >= 0 and retries >= requeue_cap:
            return "requeue_cap", f"重入队次数已达上限({requeue_cap})"
        duration_cap = float(self.requeue_max_task_seconds or 0)
        if duration_cap > 0:
            elapsed = max(
                0.0, (datetime.now() - worker_model.created_at).total_seconds()
            )
            if elapsed >= duration_cap:
                return (
                    "duration_cap",
                    f"任务累计时长 {elapsed:.0f}s 达上限({duration_cap:.0f}s)",
                )
        return None

    def _should_requeue(self, worker_model: WorkerModel) -> bool:
        """判断任务是否需要**本轮**重试，检查状态和重入队上限。

        ``next_round`` 策略直接返回 False：本轮不重排、不计 max_retries，
        失败任务由 ``_settle_retry_task`` 留在 pending，下一轮 ``main()`` 补跑。

        **池级失败优先于一切业务重试配置**：代理池整体不可用不是任务失败，
        只要 ``requeue_on_pool_unavailable`` 为真就必须留在本轮队列等代理恢复，
        跳过 ``requeue_on_fetch_fail`` / ``requeue_on_timeout`` / ``max_retries``
        与 ``requeue_strategy``（``next_round`` 也不例外：那样会让整轮提前结束）；
        仅保留重入队次数与累计时长两道兜底，防止代理长期不可用时无限挂住。
        """
        status = worker_model.fetchStatus
        if status not in (WorkerStatus.fail, WorkerStatus.timeoutError):
            return False
        # 轮次已进入收尾 / 收到停止请求：本轮不再重试，失败任务已由 _settle_retry_task 落 pending
        if bool(getattr(self, "_round_stop_requested", False)) or self._round_deadline_reached():
            return False
        if self.requeue_on_pool_unavailable and worker_model.pool_level_fail:
            limit = self._requeue_limit_reason(
                worker_model, include_max_retries=False
            )
            if limit is None:
                # 日志节流：代理故障期间每条任务都打 INFO 会刷屏
                if self._pool_requeue_logs < 20:
                    self._pool_requeue_logs += 1
                    self.log.warning(
                        self.format_log(
                            f"池级失败，任务重入队等待代理恢复"
                            f"（第 {worker_model.retry_count + 1} 次）："
                            f"{worker_model.params}"
                        )
                    )
                else:
                    self.log.debug(
                        self.format_log(
                            f"池级失败，任务重入队等待代理恢复（日志已节流）："
                            f"{worker_model.params}"
                        )
                    )
                return True
            code, text = limit
            total = self._final_fail_tally.add(code)
            self.log.warning(
                self.format_log(
                    f"池级失败任务本轮重试用尽（{text}），已留在重试队列待下一轮补跑："
                    f"{worker_model.params}；本轮累计 {self._final_fail_tally.to_log_str()}"
                )
            )
            if total % 20 == 0:
                self.log.warning(
                    self.format_log(
                        f"池级失败任务重试用尽的数量持续增长："
                        f"{self._final_fail_tally.to_log_str()}"
                    )
                )
            return False
        if status == WorkerStatus.fail and not self.requeue_on_fetch_fail:
            return False
        if status == WorkerStatus.timeoutError and not self.requeue_on_timeout:
            return False
        if getattr(self, "requeue_strategy", "immediate_front") == "next_round":
            return False

        limit = self._requeue_limit_reason(worker_model)
        if limit is None:
            return True

        code, text = limit
        total = self._final_fail_tally.add(code)
        # 每个达标任务只落一条汇总 WARNING（不再无限打回队列 → 不再无限刷屏）。
        # 注意：这里的「用尽」只针对**本轮**——任务已先落 crawl_failed_task pending，
        # 下一轮开头 load_retry_params 会继续补跑，不会丢。
        self.log.warning(
            self.format_log(
                f"任务本轮重试用尽（{text}），已留在重试队列待下一轮补跑："
                f"{worker_model.params}；本轮累计 {self._final_fail_tally.to_log_str()}"
            )
        )
        if total % 20 == 0:
            self.log.warning(
                self.format_log(
                    f"本轮重试用尽的任务持续增长：{self._final_fail_tally.to_log_str()}"
                )
            )
        return False

    async def _flush_failure_alert(self) -> None:
        """运行结束时把失败告警窗口里积压的数量补一条汇总推送。"""
        decision = self._alert_throttle.flush()
        if decision is None:
            return
        kinds = "、".join(
            f"{name}={count}" for name, count in self._failure_kind_counts.most_common()
        ) or "无"
        # 汇总里只要包含 unknown 等 ERROR 级原因就按 FAILURE 推送；否则整轮是
        # 可恢复外部/通道失败，按 WARNING 推送。
        has_error_reason = (
            any(reason in self._failure_error_reasons for reason in self._failure_kind_counts)
            or not self._failure_kind_counts
        )
        topic = PushSubject.FAILURE if has_error_reason else PushSubject.WARNING
        subject = "运行异常" if has_error_reason else "接口告警"
        await a_push_error(
            subject=subject,
            content=(
                f"爬虫[{self.crawler_name}] 失败窗口汇总（等级="
                f"{'ERROR' if has_error_reason else 'WARNING'}）：窗口 "
                f"{decision.window_seconds:.0f}s 内共 {decision.count} 次失败"
                f"（{decision.suppressed} 次已聚合省略）；本轮最终失败 "
                f"{self._final_fail_tally.total} 个；失败原因分类 {kinds}；"
                f"proxy_tier={self.proxy_tier.value}；requeue_strategy={self.requeue_strategy}；"
                f"熔断状态 {self._breaker.state.value}（明细见本地日志）"
            ),
            topic=topic,
        )
        # 最近失败 id 单独一条 subject：不塞进上面的聚合 content，避免破坏 message-service
        # 的「稳定可去重」口径（CrawlerType.py:810-811 的约束）。
        if self._recent_fail_ids:
            await a_push_error(
                subject="失败明细" if has_error_reason else "接口告警明细",
                content=(
                    f"爬虫[{self.crawler_name}] 最近 {len(self._recent_fail_ids)} 个失败业务 id"
                    f"（proxy_tier={self.proxy_tier.value}，"
                    f"requeue_strategy={self.requeue_strategy}）："
                    + "、".join(self._recent_fail_ids)
                ),
                topic=topic,
            )

    async def _log_final_fail_summary(self) -> None:
        """运行结束时落一条汇总（有最终失败才打，正常跑完不产生噪音）。"""
        if self._final_fail_tally.total <= 0:
            return
        snapshot = await self._breaker.snapshot()
        self.log.warning(
            self.format_log(
                f"本轮最终失败汇总：{self._final_fail_tally.to_log_str()}；"
                f"熔断快照 {snapshot.model_dump(mode='json')}"
            )
        )

    def _requeue_delay(self, retry_count: int) -> float:
        """失败任务的延迟重入队时长：``base × 2^(retry-1)``，封顶 ``requeue_delay_max``。

        ``base`` 默认为 0（立即插回队首）：请求层已有 fast / slow 重试预算承担退避
        （slow 最长 180s、单次封顶 60s），队列层不再叠加等待，避免「等待 5~300s」
        把代理池恢复后的可用代理白白错过。需要队列层退避的爬虫显式覆盖即可。
        """
        base = max(0.0, float(self.requeue_delay_base or 0))
        if base <= 0:
            return 0.0
        cap = max(base, float(self.requeue_delay_max or 0))
        exponent = min(max(retry_count - 1, 0), 16)
        delay = min(base * (2**exponent), cap)
        # 抖动：避免同一批失败任务在同一时刻一起回到队列；抖动后仍要夹在 cap 内
        return min(cap, delay * random.uniform(0.85, 1.15))

    async def _handle_requeue(
        self,
        worker_model: WorkerModel,
        queue: asyncio.Queue[WorkerModel | None] | None = None,
    ):
        """任务失败后重新入队（在并发额度之外执行，避免死锁）。

        queue 必须与 worker 处理该任务时使用的是同一个队列实例，
        否则「杀旧开新」后重排的任务会落进新一轮的队列。

        按 ``Config.requeue_strategy`` 分支（默认 ``immediate_front`` 保持历史行为）：

        - ``immediate_front``：声明了 ``retry_task_type`` 的爬虫**立即插到队首**，
          不走退避；未声明的爬虫按 ``requeue_delay_*`` 延迟后插入（默认 0 = 立即）；
        - ``delayed``：所有爬虫都按 ``_requeue_delay`` 指数退避后再插队首；
        - ``next_round``：本轮不重排（由 ``_should_requeue`` 拦截），失败任务已由
          ``_settle_retry_task`` 落 pending，下一轮 ``main()`` 补跑。
        """
        if queue is None:
            queue = self.task_queue
        worker_model.fetchStatus = WorkerStatus.pending
        worker_model.retry_count += 1
        await self.on_task_requeue(worker_model)
        strategy = getattr(self, "requeue_strategy", "immediate_front")
        if strategy == "next_round":
            # next_round 不应走到这里（_should_requeue 已拦截）；防御性返回，
            # 任务已由 _settle_retry_task 落 pending，下一轮会补跑。
            self.log.info(
                self.format_log(
                    f"requeue_strategy=next_round：任务留待下一轮，不在本轮重排："
                    f"{worker_model.params}"
                )
            )
            return
        if strategy == "immediate_front" and self.retry_task_type:
            # 历史行为：至少一次语义的爬虫失败后立刻插队首，下一个空闲 worker 立刻取到它
            self._put_front(queue, worker_model)
            return
        # delayed（所有爬虫）或 immediate_front（未声明 retry_task_type 的老行为）：
        # 指数退避后插队首，避免「取出→失败→立刻放回」的忙循环。
        delay = self._requeue_delay(worker_model.retry_count)
        if delay <= 0:
            self._put_front(queue, worker_model)
            return
        task = asyncio.create_task(
            self._delayed_requeue(queue, worker_model, delay)
        )
        self._pending_requeues.add(task)
        # 记下它携带的任务：「杀旧开新」取消这些挂起任务时要把 WorkerModel 写回重试队列
        self._pending_requeue_models[task] = worker_model
        task.add_done_callback(self._pending_requeues.discard)
        task.add_done_callback(self._pending_requeue_models.pop)

    @staticmethod
    def _put_front(
        queue: "asyncio.Queue[WorkerModel | None]", worker_model: WorkerModel
    ) -> None:
        """把任务插到队首（``asyncio.Queue`` 没有公开 API，这里直接维护内部状态）。

        与 ``queue.put()`` 等价的部分：入队元素、``_unfinished_tasks += 1``、
        清掉 ``join()`` 的完成标记、唤醒一个正在 ``get()`` 的 worker。
        之所以不用「自己实现 deque 队列」：``join()`` / ``task_done()`` /
        ``_unfinished_tasks`` 的语义在 ``run()`` 收尾逻辑里已经被依赖（见那里的竞态注释），
        换队列实现的风险远大于用这三个私有字段。
        """
        queue._queue.appendleft(worker_model)  # noqa: SLF001 asyncio.Queue 无 put_front
        queue._unfinished_tasks += 1  # noqa: SLF001
        queue._finished.clear()  # noqa: SLF001
        queue._wakeup_next(queue._getters)  # noqa: SLF001

    async def _delayed_requeue(
        self,
        queue: asyncio.Queue[WorkerModel | None],
        worker_model: WorkerModel,
        delay: float,
    ):
        await asyncio.sleep(delay)
        # 延迟重试同样优先于「还没执行的新任务」
        self._put_front(queue, worker_model)

    def _is_same_round_lineage(self) -> bool:
        """当前 task 是否属于本轮已登记的谱系（main → create_task(run) 同源）。

        入口 ``load_retry_params()`` 签发的令牌随 Context 继承给 ``create_task``
        派生的 ``run()``；因此 ``run()`` 能把「同一 main 的入口占位」认作自己，
        而另一次触发的 main / sweep 没有该令牌，会被判为真正的另一轮。
        """
        token = _round_lineage.get()
        return bool(token and token == self._round_lineage_token)

    def _other_round_alive(self) -> asyncio.Task | None:
        """是否有「另一个仍在运行」的轮次；有则返回它的 task，本轮必须让路。

        回收残留 worker / 清空队列都只对「已经结束（或被取消）的上一轮」成立；
        如果还有另一轮活着（例如定时补跑 sweep 与主轮撞上），抢先回收会把对方正在
        执行的任务打回 pending，造成同一 ``business_id`` 重复执行。此时一律跳过。

        同一谱系内的入口占位（main 尚未进入 run）不算另一轮，否则 GET_DYN 的
        ``main() → create_task(run())`` 会被自己误判为叠跑；但真正执行的 run 任务
        只要不是当前任务，哪怕谱系令牌相同也仍按「另一轮」拦截。
        """
        same_lineage = self._is_same_round_lineage()
        current = asyncio.current_task()
        for owner in (self._round_task, self._round_entry_task):
            if owner is None or owner.done() or owner is current:
                continue
            if same_lineage and owner is self._round_entry_task:
                continue
            return owner
        return None

    async def _reap_leftover_workers(self):
        """回收上一轮残留的 worker 协程与「延迟重入队」任务。

        「杀旧开新」只 cancel 了 run()/main() 所在的协程，worker 是独立 task，
        不会随之结束：它们会阻塞在旧队列的 get() 上，并继续占用并发额度。
        新一轮 run() 开始时统一 cancel 掉，避免协程与额度泄漏。
        """
        other = self._other_round_alive()
        if other is not None:
            self.log.warning(
                self.format_log(
                    f"另一轮次仍在运行（{other.get_name()}），跳过残留 worker 回收"
                )
            )
            return
        leftover = [t for t in self._worker_tasks if not t.done()]
        pending = [t for t in self._pending_requeues if not t.done()]
        if not leftover and not pending:
            return
        if leftover:
            self.log.warning(
                self.format_log(f"发现上一轮残留 worker {len(leftover)} 个，已回收。")
            )
        if pending:
            self.log.warning(
                self.format_log(
                    f"发现上一轮残留的延迟重入队任务 {len(pending)} 个，"
                    "已取消并写回重试队列。"
                )
            )
        # 取消前先取走它们携带的任务：「延迟重入队」里 sleep 的任务还没进队列，
        # 直接 cancel 就等于丢任务（代理故障期间这里每天都在丢）。
        leftover_models = [
            self._pending_requeue_models.get(task) for task in pending
        ]
        for task in leftover + pending:
            task.cancel()
        await asyncio.gather(*leftover, *pending, return_exceptions=True)
        for model in leftover_models:
            await self._persist_leftover_worker(model)
        self._worker_tasks.clear()
        self._pending_requeues.clear()
        self._pending_requeue_models.clear()

    def _slow_lane_base_limit(self) -> int:
        """slow 车道基准并发 = ``max_sem × slow_lane_ratio``（至少 1）。"""
        ratio = self.slow_lane_ratio if self.slow_lane_ratio > 0 else 1.0
        return max(1, int(round(self.max_sem * ratio)))

    async def _persist_leftover_queue_tasks(self) -> int:
        """把上一轮队列里**没执行完**的任务写回重试队列，而不是静默丢弃。

        背景：调度器「杀旧开新」直接 cancel 上一轮 run()，队列里的任务随旧队列
        一起消失（2026-11-16 丢数据的直接原因之一）。这里把它们按业务 id
        upsert 成 pending，下一轮 ``load_retry_params`` 会重新取到并重跑。
        未声明 ``retry_task_type`` 的爬虫保持老行为（丢弃 + WARNING）。
        """
        other = self._other_round_alive()
        if other is not None:
            self.log.warning(
                self.format_log(
                    f"另一轮次仍在运行（{other.get_name()}），跳过残留队列任务写回"
                )
            )
            return 0
        old_queue = self.task_queue
        models: list[WorkerModel] = []
        while not old_queue.empty():
            item = old_queue.get_nowait()
            old_queue.task_done()
            if item is None:
                continue
            models.append(item)
        if not models:
            return 0
        if not self.retry_task_type:
            self.log.warning(
                self.format_log(
                    f"发现上一轮残留任务 {len(models)} 条，已丢弃并重建队列"
                    f"（未声明 retry_task_type，无持久化兜底）。"
                )
            )
            return 0
        persisted = 0
        for model in models:
            if await self._persist_leftover_worker(model):
                persisted += 1
        self.log.warning(
            self.format_log(
                f"发现上一轮残留任务 {len(models)} 条，已写回重试队列 "
                f"{persisted} 条并重建队列。"
            )
        )
        return persisted

    async def run(
        self,
        init_params: ParamsType | None = None,
        pre_params: List[ParamsType] | None = None,
        only_pre_params: bool = False,
    ):
        """
        爬虫的主运行方法，负责任务的生成和调度

        工作流程：
        1. 创建固定数量的 worker（等于 max_sem）
        2. 通过 key_params_gen 动态生成任务参数并放入队列
        3. Worker 持续从队列获取任务并处理
        4. 检查停止条件（is_stop 和插件的 should_stop_check）
        5. 支持暂停功能
        6. 发送哨兵值通知 worker 退出
        7. 等待所有 worker 完成任务
        8. 清理队列并触发 on_run_end

        Args:
            init_params: 初始任务参数，用于确定从哪里开始生成后续任务
            pre_params: 本轮要**优先补跑**的任务参数（来自 ``crawl_failed_task`` 的
                pending 任务，见 ``load_retry_params``）。它们在任务生成器之前入队，
                失败会继续留在重试队列里，不依赖游标。
            only_pre_params: 只跑 ``pre_params``、不启动 ``key_params_gen`` 任务生成器。
                定时补跑 sweep 用它跑「一批到期 pending」而不发散全量轮次；
                同一 ``business_id`` 不会既在 pre_params 又被生成器重复产出（见下）。

        关键机制：
        - 任务队列：异步队列，用于在任务生成器和 worker 之间传递任务
        - 固定worker池：创建 max_sem 个 worker 持续处理任务，避免协程数量爆炸
        - 哨兵模式：使用 None 作为退出信号，优雅地关闭 worker
        - 回调机制：task.add_done_callback(task_set.discard) 自动清理已完成的 worker

        注意：
        - 使用固定worker池替代动态创建worker，从根本上解决协程数量问题
        - seqId 用于标识任务的顺序，从 0 开始递增
        - 支持暂停：通过 self._is_pause 标志控制，暂停时每 10 秒检查一次
        """
        self.log.info(self.format_log(f"starting with init_params: {init_params}"))
        # 轮次归属：禁止两轮并存（另一轮存活时直接让路，不抢队列 / 不回收 worker）
        current_task = asyncio.current_task()
        other = self._other_round_alive()
        if other is not None:
            self.log.warning(
                self.format_log(
                    f"event=round_overlap_skipped 另一轮次仍在运行（{other.get_name()}），"
                    "本轮跳过，禁止两轮并存"
                )
            )
            return
        # 同谱系入口占位移交给真正执行的 run 任务；_round_task 只由 run() 登记。
        self._round_task = current_task
        self._round_entry_task = None
        self._start_round_deadline()

        # 任务被 cancel（杀旧开新 / 停机）时 done_callback 同步复位状态，
        # 保证 _is_running 不残留 STUCK、_round_task 不占用下一轮。
        def _on_round_task_done(task: asyncio.Task) -> None:
            # 仅当本轮仍是当前轮次时清理：新轮已接管时不能清掉它的截止时间与状态。
            if self._round_task is task:
                self._round_task = None
                self._round_deadline_mono = 0.0
                self._round_start_mono = 0.0
                self._round_winding_down = False
                self._round_soft_alert_last_mono = 0.0
                for plugin in self._plugins:
                    reset = getattr(plugin, "reset_status", None)
                    if callable(reset):
                        reset()

        current_task.add_done_callback(_on_round_task_done)

        # 本轮统计复位：最终失败计数 / 告警聚合窗口。
        # 熔断状态**不**复位 —— 「杀旧开新」几秒一次，复位会让熔断形同虚设。
        self._final_fail_tally = FinalFailTally()
        self._failure_kind_counts = Counter()
        self._recent_fail_ids.clear()
        self._alert_throttle.reset()

        seqId = 0
        worker_model = WorkerModel(params=init_params, seqId=seqId)

        # 先回收上一轮残留的 worker：调度器"杀旧开新"只 cancel 了 run() 所在协程，
        # worker 是独立 task，会继续阻塞在旧队列上。
        await self._reap_leftover_workers()

        # 重建任务队列：爬虫实例是复用的（调度器"杀旧开新"会 cancel 上一轮），
        # 上一轮被中断时队列中可能残留未执行任务、且 unfinished_tasks 计数可能不为 0
        # （cancel 打断在 get() 与 task_done() 之间时），残留会导致本轮统计被污染、
        # 甚至下一轮 join() 永久等待。
        # 残留任务**不能静默丢弃**：先按业务 id 写回重试队列，下一轮会重新取到。
        await self._persist_leftover_queue_tasks()

        # 本轮两条车道都重建（并发闸同理）：取消后计数偏差随本轮一起丢弃。
        fast_queue: asyncio.Queue[WorkerModel | None] = asyncio.Queue()
        slow_queue: asyncio.Queue[WorkerModel | None] = asyncio.Queue()
        fast_gate = ConcurrencyLimit(self.max_sem)
        slow_base_limit = self._slow_lane_base_limit()
        slow_gate = ConcurrencyLimit(slow_base_limit)
        self.fast_queue = fast_queue
        self.slow_queue = slow_queue
        self.fast_gate = fast_gate
        self.slow_gate = slow_gate
        # 本轮生效车道：由爬虫 Config 声明，队列与并发闸都取这一条
        queue = fast_queue if self.proxy_tier is ProxyTier.FAST else slow_queue
        gate = fast_gate if self.proxy_tier is ProxyTier.FAST else slow_gate
        self.task_queue = queue

        await asyncio_gather(
            *[x.on_run_start(worker_model) for x in self._plugins], log=self.log
        )

        # 创建固定数量的 worker 池
        # 确保 worker 数量不超过信号量大小，也不超过一个合理上限
        worker_count = self.max_sem

        task_set = set()

        # 启动固定数量的 worker（只挂在生效车道上；另一条车道保留结构但不占协程）
        for _ in range(worker_count):
            task = asyncio.create_task(self.worker(queue, gate))
            task_set.add(task)
            self._worker_tasks.add(task)
            task.add_done_callback(task_set.discard)
            task.add_done_callback(self._worker_tasks.discard)

        # 代理背压（按 hot/warm 分档计数收缩 slow 并发）已停用：
        # 取免费池回退到「随机一条 status 可用」的老语义后，hot/warm 不再代表
        # 「可用量」，按它收缩并发只会误伤正常抓取（老版本也没有这个机制）。

        # 本轮已经入队过的业务 id（种子任务 + 补跑批次）。
        # 任务生成器若稍后产出同一个 id（pending 落在游标前方、或生成器把种子再产出
        # 一次时很常见），必须跳过，否则同一 business_id 会被执行两次。
        # 只累积种子 + 补跑批次（数量级 = 1 + RETRY_BATCH_LIMIT），不随整轮增长。
        pre_ids = {
            business_id
            for business_id in (
                self.retry_business_id(param) for param in pre_params or []
            )
            if business_id is not None
        }
        enqueued_ids: set[int] = set()

        # 处理初始参数（仅当 init_params 不为 None 时才入队执行）
        if init_params is not None:
            seed_id = self.retry_business_id(init_params)
            if seed_id is not None and seed_id in pre_ids:
                self.log.info(
                    self.format_log(
                        f"种子任务的业务 id 已在补跑批次中，跳过重复任务：{seed_id}"
                    )
                )
            else:
                seqId += 1
                await queue.put(worker_model)
                if seed_id is not None:
                    enqueued_ids.add(seed_id)

        # 先跑「上一轮没写成功」的补跑任务：它们不依赖游标，必须优先执行，
        # 否则游标会一直停在最小 pending 之前（见各爬虫 retry_task_type 声明）。
        for param in pre_params or []:
            business_id = self.retry_business_id(param)
            if business_id is not None:
                if business_id in enqueued_ids:
                    self.log.warning(
                        self.format_log(f"补跑批次内重复的业务 id，已跳过：{business_id}")
                    )
                    continue
                enqueued_ids.add(business_id)
            self.log.info(self.format_log(f"补跑重试任务: {param}"))
            await queue.put(WorkerModel(params=param, seqId=seqId, from_retry=True))
            seqId += 1

        # 开始循环生成任务（只跑补跑批次时直接跳过生成器：不发散新一轮抓取）
        try:
            if only_pre_params:
                self.log.info(
                    self.format_log("only_pre_params=True：只执行补跑批次，不生成新任务")
                )
            else:
                async for param in self.key_params_gen(init_params):
                    self._maybe_log_round_soft_alert()
                    if self._round_stop_is_requested():
                        self.log.warning(
                            self.format_log(
                                "event=round_wind_down 收到优雅收尾请求，停止生成新任务："
                                f"reason={self._round_stop_reason or '-'}"
                            )
                        )
                        break
                    if self._round_deadline_reached():
                        self.log.warning(
                            self.format_log(
                                "event=round_wind_down 到达显式配置的轮次截止时间，"
                                "停止生成新任务并优雅收尾"
                            )
                        )
                        break
                    business_id = self.retry_business_id(param)
                    if business_id is not None and business_id in enqueued_ids:
                        self.log.debug(
                            self.format_log(
                                f"该业务 id 已在本轮队列中，跳过重复任务：{business_id}"
                            )
                        )
                        continue
                    worker_model = WorkerModel(params=param, seqId=seqId)
                    seqId += 1
                    self.log.debug(self.format_log(f"生成任务: {param}"))
                    if await self.is_stop():
                        self.log.info(self.format_log("触发终止条件，停止生成新任务。"))
                        break

                    # 修复：正确处理协程列表
                    should_stop_results = await asyncio_gather(
                        *[x.should_stop_check() for x in self._plugins], log=self.log
                    )
                    if True in should_stop_results:
                        self.log.info(self.format_log("触发终止条件，停止生成新任务。"))
                        break

                    if self._is_pause:
                        while self._is_pause:
                            await asyncio.sleep(10)

                    # 智能背压控制：根据队列大小动态调整生成速度
                    queue_size = queue.qsize()
                    if queue_size >= worker_count:
                        # 队列达到max_sem限制，暂停生成直到有空间
                        while queue.qsize() >= worker_count:
                            if self._round_stop_is_requested():
                                break
                            if self._round_deadline_reached():
                                break
                            await asyncio.sleep(0.1)
                    if self._round_stop_is_requested() or self._round_deadline_reached():
                        break

                    await queue.put(worker_model)

        except Exception as e:
            self.log.exception(self.format_log(f"任务生成器异常: {e}"))

        self.log.info(
            self.format_log(
                f"任务生成完成。正在等待剩余任务完成，当前活跃任务数：{len(task_set)}，队列大小：{self.task_queue.qsize()}"
            )
        )

        # 等待队列中的所有任务被处理完毕。
        # 两个竞态要一起处理：
        # 1. join() 与失败任务重排入队之间：join 的等待 future 已被唤醒、但协程尚未恢复时，
        #    worker 仍可能 put 一个重排任务，此时 join 会直接返回而漏掉该任务；
        # 2. 延迟重入队：任务还在 sleep，尚未 put 回队列，join() 看不到它。
        # 因此 join 返回后要同时确认「队列为空」且「没有挂起的延迟重入队任务」。
        #
        # 关键修复（2026-11 线上「启动后 HTTP 无响应 / CPU 100%」）：
        # ``queue.join()`` 在 ``_unfinished_tasks == 0`` 时**立即返回且不 await**。
        # 旧写法在「队列非空但 unfinished=0」（重排竞态窗口）那一条分支里只有 log.debug，
        # 整个 while 体一次 await 都没有 → 忙等把事件循环（含 uvicorn）彻底饿死 4.5 分钟。
        # 现在保证**每一轮循环都至少 await 一次**，并对日志做节流。
        if self._round_stop_is_requested() or self._round_deadline_reached():
            # 停止生成后立刻把未消费的队列写回 pending，避免继续消化
            await self._wind_down_round(queue)

        last_wait_log_ts = 0.0
        while True:
            self._maybe_log_round_soft_alert()
            if self._round_stop_is_requested():
                self.log.warning(
                    self.format_log(
                        "event=round_wind_down 收到优雅收尾请求，持久化队列后结束本轮："
                        f"reason={self._round_stop_reason or '-'}"
                    )
                )
                await self._wind_down_round(queue)
                break
            if self._round_deadline_reached():
                self.log.warning(
                    self.format_log(
                        "event=round_wind_down 等待收尾阶段到达轮次截止，"
                        "持久化队列后结束本轮"
                    )
                )
                await self._wind_down_round(queue)
                break
            if queue.empty() and not self._pending_requeues:
                break
            unfinished = getattr(queue, "_unfinished_tasks", 0)
            if unfinished > 0:
                # 真正有未完成任务：join 会挂起等待，不消耗 CPU
                await queue.join()
            else:
                # 队列非空但 unfinished=0（重排竞态）：必须让出事件循环
                await asyncio.sleep(0.05)
            if time.monotonic() - last_wait_log_ts >= 5:
                last_wait_log_ts = time.monotonic()
                self.log.debug(
                    self.format_log(
                        f"收尾等待中：队列 {queue.qsize()} 个，"
                        f"延迟重入队 {len(self._pending_requeues)} 个，"
                        f"未完成计数 {unfinished}。"
                    )
                )

        # 发送哨兵值通知所有 worker 退出
        # 发送 worker_count 个哨兵值，确保所有 worker 都能收到退出信号
        for _ in range(worker_count):
            await queue.put(None)

        # 等待所有活跃的 worker 任务完成
        if task_set:
            await asyncio.gather(*task_set, return_exceptions=True)

        self.log.info(self.format_log("所有任务已完成。"))

        await self.on_run_end(worker_model)

        # 收尾：最终失败汇总 + 告警窗口积压补推（有积压才推）
        await self._log_final_fail_summary()
        await self._flush_failure_alert()
        self.log.info(self.format_log("run finished."))

        # 清理队列中可能残留的项目（理论上应该为空，因为所有worker已完成）
        while not queue.empty():
            await queue.get()

        # 收尾回收：正常路径 worker 已收到哨兵退出，这里兜底清理被 cancel 的个别 worker。
        await self._reap_leftover_workers()
        # 正常结束立即释放轮次占位（取消路径由 current_task.add_done_callback 兜底）
        if self._round_task is current_task:
            self._round_task = None


class IncrementalIdCrawler(UnlimitedCrawler[ParamsType], Generic[ParamsType]):
    """按自增业务 id 连续采集的爬虫基类。

    多个爬虫（动态详情 / 话题 / 官方抽奖 / 预约）都在重复「自增 id + 重试参数还原」
    这套模板。子类只需声明：

    - ``id_field``：参数模型里的业务 id 字段名；
    - ``make_params(business_id)``：用业务 id 构造参数对象；
    - ``include_seed_in_key_params``：是否先产出传入的 seed（默认 True）。

    ``retry_business_id`` / ``retry_params`` 直接由 ``id_field`` + ``make_params`` 派生，
    避免每个爬虫各写一份相同的实现。
    """

    id_field: ClassVar[str] = "id"
    include_seed_in_key_params: ClassVar[bool] = True

    def make_params(self, business_id: int) -> ParamsType:
        raise NotImplementedError

    def business_id_of(self, params: ParamsType | None) -> int | None:
        if params is None:
            return None
        return getattr(params, self.id_field, None)

    def retry_business_id(self, params: ParamsType | None) -> int | None:
        return self.business_id_of(params)

    def retry_params(self, business_id: int) -> ParamsType:
        return self.make_params(business_id)

    async def key_params_gen(
        self, params: ParamsType
    ) -> AsyncGenerator[ParamsType, None]:
        current = self.business_id_of(params)
        if current is None:
            return
        if self.include_seed_in_key_params:
            yield self.make_params(current)
        while True:
            current += 1
            yield self.make_params(current)
