# -*- coding: utf-8 -*-
import inspect
import random
import time
from datetime import datetime, timedelta
from typing import Final, Literal, Optional, AsyncGenerator, Any
from apscheduler.triggers.cron import CronTrigger
from loguru import logger as default_logger
from CONFIG import CONFIG
from log.base_log import myfastapi_logger
from Models.base.custom_pydantic import CustomBaseModelHashable, CustomBaseModel
from Service.BaseCrawler.CrawlerType import UnlimitedCrawler
from Service.BaseCrawler.config import CrawlerConfig
from Service.BaseCrawler.model.base import ParamsType, WorkerStatus
from Service.BaseCrawler.round_lifecycle import (
    CrawlerRoundProgress,
    RoundDecision,
    RoundDecisionAction,
    RoundStuckPolicy,
    evaluate_running_round,
)
from Utils.通用.Common import GLOBAL_SCHEDULER
from Utils.通用.Tool import format_duration
from Utils.推送 import push_switch
from Utils.推送.PushMe import (
    PushSubject,
    a_push_error,
    a_pushme,
    async_pushme_try_catch_decorator,
)
import asyncio
from typing import Callable
from dao.commStorageRedisObj import comm_storage_redis_obj


class CrawlerExecutionInfoModel(CustomBaseModel):
    crawler_name: str
    default_interval_seconds: int
    #: 上一次**成功**执行结束时间（兼容历史 Redis key）
    last_exec_time: datetime | None = None
    #: 上一次**尝试**执行时间（成功 / 失败都推进；被外部中断的一轮会回滚）
    last_attempt_time: datetime | None = None


#: 回滚 ``last_attempt_time`` 的 Redis 写超时（秒）。
#: cancel 分支处于停机路径上，不能被 Redis 卡住，也不能把异常继续往上抛。
_ATTEMPT_ROLLBACK_TIMEOUT_SECONDS: Final[float] = 2.0


class CrawlerExecutionInfo:
    info: CrawlerExecutionInfoModel

    def __init__(
        self,
        crawler_name: str,
        default_interval_seconds: int = 2 * 3600,
        logger=default_logger,
    ):
        self.logger = logger
        self.info = CrawlerExecutionInfoModel(
            crawler_name=crawler_name,
            default_interval_seconds=default_interval_seconds,
        )
        self._exec_info_redis_key = f"{self.info.crawler_name}_last_exec_time.txt"
        self._attempt_info_redis_key = (
            f"{self.info.crawler_name}_last_attempt_time.txt"
        )

    async def load_last_exec_time(self):
        """每次调用都回源 Redis 刷新 ``last_exec_time`` / ``last_attempt_time``。

        10 分钟级的触发频率下两个 GET 的开销可以忽略，换来的是「运维用 redis-cli
        删掉 / 修改节流键后，运行中的进程下一次判定就能感知」，不需要重启进程。

        注意：键被删除时必须把内存里的旧值一起失效——``last_exec_time`` 回退到
        默认起点（1970-01-02 00:00:00）、``last_attempt_time`` 回退到 ``None``，
        否则「删了键却还在用进程内缓存」等于没删。
        """
        ts_str = await comm_storage_redis_obj.get_val(self._exec_info_redis_key)
        if ts_str:
            self.info.last_exec_time = datetime.fromtimestamp(float(ts_str))
            self.logger.info(
                f"[{self.info.crawler_name}] 加载上次执行时间：{self.info.last_exec_time}"
            )
        else:
            self.logger.info(
                f"[{self.info.crawler_name}] 未找到上次执行时间，使用默认值。"
            )
            self.info.last_exec_time = datetime.fromtimestamp(
                86400
            )  # 默认时间点：1970-01-02 00:00:00
        ts_str = await comm_storage_redis_obj.get_val(self._attempt_info_redis_key)
        if ts_str:
            self.info.last_attempt_time = datetime.fromtimestamp(float(ts_str))
            self.logger.info(
                f"[{self.info.crawler_name}] 加载上次尝试时间："
                f"{self.info.last_attempt_time}"
            )
        else:
            self.info.last_attempt_time = None

    async def save_last_exec_time(self):
        now = datetime.now()
        self.info.last_exec_time = now
        await comm_storage_redis_obj.set_val(
            self._exec_info_redis_key, str(now.timestamp())
        )

    async def save_last_attempt_time(self):
        """记录「本轮已尝试」时间：失败也要更新。

        否则失败轮永远不推进 last_exec_time，``is_need_to_execute`` 恒为真，
        任何一次触发都会立刻开跑（线上出现「跑完一轮立刻又开新一轮」）。

        被外部中断（进程重启 / 容器停机 / 部署）的一轮走 ``restore_attempt_time``
        回滚，不在这里区分。
        """
        now = datetime.now()
        self.info.last_attempt_time = now
        await comm_storage_redis_obj.set_val(
            self._attempt_info_redis_key, str(now.timestamp())
        )

    async def restore_attempt_time(self, prev: datetime | None):
        """把 ``last_attempt_time`` 回滚到本轮开跑前的值（用于被外部中断的轮次）。

        进程重启 / 容器停机 / 部署会 cancel 正在执行的一轮，这一轮既没有成功也不是
        真正的失败，不能推进节流基准：否则重启后 ``is_need_to_execute`` 会拿「本轮
        开跑时刻」当参考，``delta`` 远小于 ``default_interval_seconds``，
        启动补跑全部被跳过（线上表现为「重启后该爬虫等同停机」）。

        ``prev is None`` 表示开跑前 Redis 里本来没有尝试记录，此时删除对应键。
        Redis 写带 ``_ATTEMPT_ROLLBACK_TIMEOUT_SECONDS`` 短超时，失败只打 WARNING，
        不影响调用方继续传播取消。同进程「杀旧开新」也会走这里，回滚后新任务会重新
        写一个新的 attempt，节流语义不变。
        """
        self.info.last_attempt_time = prev
        try:
            if prev is None:
                await asyncio.wait_for(
                    comm_storage_redis_obj.del_val(self._attempt_info_redis_key),
                    timeout=_ATTEMPT_ROLLBACK_TIMEOUT_SECONDS,
                )
            else:
                await asyncio.wait_for(
                    comm_storage_redis_obj.set_val(
                        self._attempt_info_redis_key, str(prev.timestamp())
                    ),
                    timeout=_ATTEMPT_ROLLBACK_TIMEOUT_SECONDS,
                )
        except Exception as e:  # noqa: BLE001 回滚失败只告警，不影响退出流程
            self.logger.warning(
                f"[{self.info.crawler_name}] 回滚 last_attempt_time 失败：{e!r}"
            )
            return
        self.logger.info(
            f"[{self.info.crawler_name}] 已回滚 last_attempt_time：{prev}"
        )

    async def last_exec_gap_seconds(self) -> float | None:
        """距上一次**成功**执行结束的秒数；从未成功执行过返回 ``None``。

        与 ``is_need_to_execute`` 的区别：这里不看 ``last_attempt_time``，
        失败 / 被中断的一轮不算「上一轮结束」，不能因此把下一次 cron 跳过。
        """
        await self.load_last_exec_time()
        last_end = self.info.last_exec_time
        if last_end is None or last_end <= datetime.fromtimestamp(86400):
            # 86400 = 1970-01-02 00:00:00，load_last_exec_time 的「无记录」默认值
            return None
        return max(0.0, (datetime.now() - last_end).total_seconds())

    async def is_need_to_execute(self) -> bool:
        """判断是否需要执行爬虫（按「上次尝试时间」与「上次成功时间」的较大者节流）。"""
        await self.load_last_exec_time()
        reference = max(
            (
                item
                for item in (self.info.last_exec_time, self.info.last_attempt_time)
                if item is not None
            ),
            default=None,
        )
        if reference is None:
            self.logger.info(
                f"[{self.info.crawler_name}] 上次执行时间为空，将执行一次。"
            )
            return True
        now = datetime.now()
        delta = (now - reference).total_seconds()
        if delta >= self.info.default_interval_seconds:
            self.logger.info(
                f"[{self.info.crawler_name}] 满足执行条件，delta={delta:.0f}s"
            )
            return True
        else:
            self.logger.info(
                f"[{self.info.crawler_name}] 不满足执行条件，delta={delta:.0f}s"
            )
            return False


#: 首跑策略标签（写进 WARNING 日志，便于一眼区分三类任务）
POLICY_STARTUP_CATCHUP: Final[str] = "startup_catchup"
POLICY_HIGH_FREQ_JITTER: Final[str] = "high_freq_jitter"
POLICY_CRON_ONLY: Final[str] = "cron_only"

#: 「最短轮次间隔」只对日级 / 月级任务生效。
#: 高频 cron（如 STUCK_CHECK 每 10 分钟）的周期可能恰好等于 default_interval_seconds，
#: 也会走 run() 的 else 分支，不能把它们的正常节拍当成「轮次过短」跳过。
_MIN_ROUND_CRON_PERIOD_SECONDS: Final[float] = 24 * 3600


def _should_run_on_startup_by_cron(cron_expr: str) -> bool:
    """**默认**是否允许「启动抖动窗内补跑一次」（只按 cron 频率自动判定）。

    判据：minute 或 hour 字段带 ``*``（如 ``*/10 * * * *``、``0 */5 * * *``），
    即一天触发多次的高频任务 → 默认补跑；像 ``0 0 * * *``、``30 4 1 * *``
    这种「某天某点」的日级/月级任务 → **默认等 cron 下次触发**。

    ⚠️ 自动判定只是「默认安全值」，不代表业务语义：
    冷数据归档 / 表空间维护这类重活必须保持默认（或显式 ``run_on_startup=False``）；
    日级**数据爬取**任务（GET_DYN / GET_TOPIC / SAMSCCLUB ...）重启后需要补跑一次，
    必须在 ``CrawlerScheduler`` 构造时**显式**传 ``run_on_startup=True``。
    以后新增日级任务时，若忘了这个显式标记，它会默认等 cron 而不补跑 ——
    这是刻意的安全侧默认（宁可晚跑，也不要把重活压到启动瞬间）。

    补跑不等于「立即抓取」：任务仍走 ``BaseScheduler.run()`` →
    ``CrawlerExecutionInfo.is_need_to_execute()``，按 Redis 的 last_exec_time +
    default_interval_seconds 节流，刚抓过就会被跳过。
    """
    minute, hour, _day, _month, _day_of_week = cron_expr.split()
    return "*" in minute or "*" in hour


def _first_run_time(trigger: CronTrigger, run_on_startup: bool) -> datetime:
    """首次运行时间策略（只决定「什么时候触发」，不决定「是否真的抓取」）。

    - ``run_on_startup=True``：现在 + 0~``startup_jitter_seconds`` 随机偏移，
      把启动风暴摊平到 1 分钟内。用于高频任务与**显式声明要补跑的日级爬虫**；
      触发后 ``run()`` 仍会按 ``is_need_to_execute()`` 节流，不绕过判断。
    - ``run_on_startup=False``：直接用 cron 的**下一次触发时间**，不允许启动即跑。
      2026-11-15 的事故就是每日 0 点的冷数据归档被抖动提前触发，同步 gzip 读回
      占住事件循环 238.97s，导致 uvicorn 端口已 listen 但 HTTP 全部超时。
    """
    if run_on_startup:
        jitter = max(0.0, CONFIG.crawler_runtime.startup_jitter_seconds)
        return datetime.now() + timedelta(seconds=random.uniform(0, jitter))
    now = datetime.now(trigger.timezone)
    next_fire = trigger.get_next_fire_time(None, now)
    # 理论上 cron 总能算出下一次；兜底避免 next_run_time=None 让任务永远不会跑
    return next_fire or now + timedelta(days=1)


class BaseScheduler:
    """
    定时任务调度器

    ``startup_policy`` 三态（见 ``_should_run_on_startup_by_cron``）：
    ``high_freq_jitter`` 高频任务启动抖动 / ``startup_catchup`` 日级爬虫显式声明的
    启动补跑（仍受 ``is_need_to_execute`` 节流）/ ``cron_only`` 重活只等 cron。
    """

    startup_policy: str

    def __init__(
        self,
        func: Callable,
        cron_expr: str,
        default_interval_seconds: int = 2 * 3600,
        crawler_name: str = "",
        logger=default_logger,
        run_on_startup: bool | None = None,
        min_round_gap_seconds: float | None = None,
    ):
        self.func = func
        self.crawler_asyncio_task = None
        # 最近一次调度评估点对运行中旧轮的决策（供状态接口 / 排查观测）
        self.last_round_decision: str = ""
        self.last_round_decision_reason: str = ""
        self.last_round_decision_ts: int = 0
        # 首次触发（启动抖动窗内的补跑 / cron 首跑）单独留痕，便于在 WARNING 日志里
        # 证明「补跑被 is_need_to_execute 节流跳过」而不是没跑起来
        self._first_fire = True
        self.cron_expr = cron_expr
        self.job_id = f"crawler_job_{crawler_name}"
        self.logger = logger
        # 自动判定的结果单独留一份：日志要区分「高频抖动」与「日级显式补跑」
        self._cron_default_run_on_startup = _should_run_on_startup_by_cron(cron_expr)
        # None = 按 cron 频率自动判定（默认只有高频补跑、日级默认等 cron）；
        # 显式传值可覆盖：日级爬虫要补跑就传 True，归档/维护重活传 False
        self.run_on_startup = (
            self._cron_default_run_on_startup
            if run_on_startup is None
            else run_on_startup
        )
        if not self.run_on_startup:
            self.startup_policy = POLICY_CRON_ONLY
        elif self._cron_default_run_on_startup:
            self.startup_policy = POLICY_HIGH_FREQ_JITTER
        else:
            self.startup_policy = POLICY_STARTUP_CATCHUP
        # 初始化执行信息管理器
        self.exec_info = CrawlerExecutionInfo(
            crawler_name=crawler_name,
            default_interval_seconds=default_interval_seconds,
            logger=self.logger,
        )
        # 日级 / 月级任务的最小轮次间隔（秒）：上一轮成功结束到本次 cron 触发
        # 小于该值时跳过本次触发，顺延到下一次 cron。
        # None = 跟随 CONFIG.crawler_runtime；<=0 = 关闭（维护类任务可显式传 0）。
        self.min_round_gap_seconds = (
            max(0.0, float(CONFIG.crawler_runtime.min_round_gap_seconds))
            if min_round_gap_seconds is None
            else max(0.0, float(min_round_gap_seconds))
        )

        # 构建cron trigger
        minute, hour, day, month, day_of_week = cron_expr.split()
        self.trigger = CronTrigger(
            minute=minute, hour=hour, day=day, month=month, day_of_week=day_of_week
        )
        # cron 相邻两次触发的间隔（秒）：
        # - 周期 < default_interval_seconds（高频任务，如 5 分钟 cron + 12h 间隔）：
        #   cron 只负责唤醒，是否真的执行仍由 interval 节流决定；
        # - 周期 >= default_interval_seconds（日级 / 月级任务）：cron 触发本身就是
        #   期望的执行节拍；但若距上一轮成功结束不足 min_round_gap_seconds，
        #   本次触发仍会跳过（见 _skip_due_to_short_gap）。
        self.cron_period_seconds = self._compute_cron_period_seconds()
        # 添加或更新任务
        self._add_or_update_job()

    def _compute_cron_period_seconds(self) -> float:
        """计算 cron 相邻两次触发的间隔（秒）；算不出来时按「低频」处理。"""
        now = datetime.now(self.trigger.timezone)
        first = self.trigger.get_next_fire_time(None, now)
        second = self.trigger.get_next_fire_time(first, first) if first else None
        if first is None or second is None:
            return float("inf")
        return (second - first).total_seconds()

    def _add_or_update_job(self):
        job = GLOBAL_SCHEDULER.get_job(self.job_id)
        if job:
            GLOBAL_SCHEDULER.reschedule_job(
                job_id=self.job_id,
                trigger=self.trigger,
            )
        else:
            # 三态首跑策略：高频抖动 / 日级显式补跑 / 重活等 cron
            first_run = _first_run_time(self.trigger, self.run_on_startup)
            GLOBAL_SCHEDULER.add_job(
                self.run,
                name=self.job_id,
                trigger=self.trigger,
                id=self.job_id,
                next_run_time=first_run,
                coalesce=True,  # 错过的任务合并为一次
                max_instances=1,  # 同时最多允许一个实例
                misfire_grace_time=24 * 3600,  # 允许延迟最多 1 天
            )
            jitter = max(0.0, CONFIG.crawler_runtime.startup_jitter_seconds)
            policy_detail = {
                POLICY_STARTUP_CATCHUP: (
                    "日级爬虫启动补跑：仍在抖动窗内只触发一次，"
                    "run() 继续走 is_need_to_execute 节流（不是立即重复抓取）"
                ),
                POLICY_HIGH_FREQ_JITTER: (
                    "高频任务启动抖动：一天多次，摊平启动风暴"
                ),
                POLICY_CRON_ONLY: (
                    "重活等 cron 下次触发：不在启动抖动窗内执行"
                ),
            }[self.startup_policy]
            # 三类策略统一 WARNING 且落 error_fastapi_log.log（LOG_LEVEL=WARNING 可见）：
            # 只有看到「首次运行时间 = cron 下次触发」+ policy=cron_only，才能确认
            # 重启没有把归档拉起来；看到 policy=startup_catchup 才能确认日级爬虫会补跑。
            myfastapi_logger.warning(
                f"event=crawler_job_added "
                f"job={self.exec_info.info.crawler_name} "
                f"policy={self.startup_policy} cron={self.cron_expr} "
                f"首次运行时间={first_run:%Y-%m-%d %H:%M:%S} "
                f"jitter={jitter:.0f}s —— {policy_detail}"
            )

    def is_round_running(self) -> bool:
        """判断当前是否真的有一轮爬虫任务在执行（与 APScheduler 排期无关）。

        依据 ``crawler_asyncio_task`` 的存活状态；任务已结束（done）按空闲处理。
        """
        task = self.crawler_asyncio_task
        return task is not None and not task.done()

    async def crawler_needs_catchup(self) -> bool:
        """爬虫是否仍未追平最新水位（由爬虫可选实现 ``needs_catchup_round()``）。

        追平型爬虫（如 GET_DYN）在未追平时不能被日级间隔节流 / 短间隔跳过挡住：
        调度入口据此放行，等到扫描追平后主轮会按自身业务条件正常退出。
        没有该钩子的爬虫一律返回 False，保持原有节流语义。
        """
        crawler = getattr(self, "crawler", None)
        if crawler is None:
            return False
        hook = getattr(crawler, "needs_catchup_round", None)
        if not callable(hook):
            return False
        try:
            result = hook()
            if inspect.isawaitable(result):
                result = await result
            return bool(result)
        except Exception as e:  # noqa: BLE001 判定失败按「不需要追平」处理，避免误放行
            self.logger.warning(
                f"[{self.exec_info.info.crawler_name}] 检查爬虫是否追平失败，"
                f"按不需要追平处理：{e!r}"
            )
            return False

    def _stuck_policy(self) -> RoundStuckPolicy:
        """当前卡死判定阈值（全部来自 CONFIG.crawler_runtime，env 可覆盖）。"""
        return RoundStuckPolicy.from_runtime(CONFIG.crawler_runtime)

    async def _collect_round_progress(self) -> CrawlerRoundProgress | None:
        """采集旧轮的通用进度快照；无钩子 / 异常时返回 None（保守不重启）。"""
        crawler = getattr(self, "crawler", None)
        if crawler is None:
            return None
        snapshot_fn = getattr(crawler, "round_progress_snapshot", None)
        if not callable(snapshot_fn):
            return None
        try:
            result = snapshot_fn()
            if inspect.isawaitable(result):
                result = await result
        except Exception as e:  # noqa: BLE001 进度采样失败按无钩子处理，不误杀旧轮
            self.logger.warning(
                f"[{self.exec_info.info.crawler_name}] 采集轮次进度失败：{e!r}"
            )
            return None
        if not isinstance(result, CrawlerRoundProgress):
            return None
        return result

    async def _evaluate_running_round(
        self, progress: CrawlerRoundProgress | None = None
    ) -> RoundDecision:
        """评估运行中旧轮：健康/追平 → 继续；卡死 → 优雅收尾重开。"""
        if progress is None:
            progress = await self._collect_round_progress()
        if progress is None:
            return RoundDecision(
                RoundDecisionAction.CONTINUE_RUNNING,
                "progress_hook_unavailable",
                "爬虫未提供进度快照，保守继续旧轮不重启",
            )
        return evaluate_running_round(progress, policy=self._stuck_policy())

    def _record_round_decision(
        self,
        decision: RoundDecision,
        progress: CrawlerRoundProgress | None = None,
        *,
        manual: bool = False,
    ) -> None:
        """记录并落日志：健康旧轮 continue / 卡死优雅重启（可观测）。"""
        now = int(time.time())
        self.last_round_decision = decision.action.value
        self.last_round_decision_reason = decision.reason
        self.last_round_decision_ts = now
        crawler = getattr(self, "crawler", None)
        record = getattr(crawler, "record_round_decision", None)
        if callable(record):
            try:
                record(decision.action.value, decision.reason)
            except Exception:  # noqa: BLE001 状态记录失败不影响调度
                pass
        job = self.exec_info.info.crawler_name
        round_no = getattr(progress, "round_no", 0) if progress is not None else 0
        if decision.should_restart:
            event = (
                "round_manual_graceful_restart"
                if manual
                else "round_stuck_graceful_restart"
            )
            myfastapi_logger.warning(
                f"event={event} job={job} round_no={round_no} "
                f"action={decision.action.value} reason={decision.reason} "
                f"detail={decision.detail}"
            )
        else:
            myfastapi_logger.warning(
                f"event=round_continue_running job={job} round_no={round_no} "
                f"action={decision.action.value} reason={decision.reason} "
                f"detail={decision.detail}"
            )

    def _touch_crawler_progress(self) -> None:
        """健康旧轮合并本次触发：刷新心跳，避免 health_status 误判 STUCK。"""
        crawler = getattr(self, "crawler", None)
        for plugin in getattr(crawler, "plugins", None) or []:
            touch = getattr(plugin, "touch_progress", None)
            if callable(touch):
                try:
                    touch()
                except Exception:  # noqa: BLE001 心跳失败不影响调度
                    pass

    async def _graceful_stop_round(self, reason: str) -> None:
        """优雅终止运行中的旧轮（队列 + 延迟重入队写回 pending），不先硬 cancel。

        流程：请求协作式停止 → 等待旧轮自行收尾 → 超时才兜底落盘并强制取消。
        正常路径旧轮 run() 会自己调用 ``_wind_down_round`` 持久化队列后正常退出。
        """
        task = self.crawler_asyncio_task
        if task is None or task.done():
            self.crawler_asyncio_task = None
            return
        job = self.exec_info.info.crawler_name
        crawler = getattr(self, "crawler", None)
        timeout = self._stuck_policy().graceful_stop_timeout_seconds
        myfastapi_logger.warning(
            f"event=round_graceful_stop job={job} reason={reason} timeout={timeout:.0f}s"
        )
        request_stop = getattr(crawler, "request_round_stop", None)
        if callable(request_stop):
            try:
                request_stop(reason)
            except Exception as e:  # noqa: BLE001 请求失败继续等待/兜底
                self.logger.warning(
                    f"[{job}] 申请优雅收尾失败：{e!r}"
                )
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=max(0.0, timeout))
        except asyncio.TimeoutError:
            myfastapi_logger.warning(
                f"event=round_graceful_stop_timeout job={job} reason={reason} "
                f"timeout={timeout:.0f}s action=persist_then_cancel"
            )
            persist = getattr(crawler, "force_persist_round_leftovers", None)
            if callable(persist):
                try:
                    await persist(reason)
                except Exception as e:  # noqa: BLE001 落盘失败仍要释放旧轮
                    self.logger.exception(
                        f"[{job}] 强制收尾落盘失败：{e!r}"
                    )
            inner_round = getattr(crawler, "_round_task", None)
            targets: list[asyncio.Task] = []
            for candidate in (task, inner_round):
                if (
                    candidate is not None
                    and candidate is not asyncio.current_task()
                    and not candidate.done()
                    and candidate not in targets
                ):
                    candidate.cancel()
                    targets.append(candidate)
            for candidate in targets:
                try:
                    await candidate
                except asyncio.CancelledError:
                    pass
                except Exception as e:  # noqa: BLE001 收尾异常只记录
                    self.logger.warning(
                        f"[{job}] 旧轮收尾异常：{e!r}"
                    )
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 旧轮异常结束也要允许开新轮
            self.logger.warning(f"[{job}] 旧轮优雅收尾期间异常结束：{e!r}")
        finally:
            # 兜底复位状态插件：即使旧轮被取消/异常结束也不残留 stuck / 假运行
            for plugin in getattr(crawler, "plugins", None) or []:
                reset = getattr(plugin, "reset_status", None)
                if callable(reset):
                    try:
                        reset()
                    except Exception:  # noqa: BLE001
                        pass
            if self.crawler_asyncio_task is task:
                self.crawler_asyncio_task = None
            # 让出一次事件循环，等旧轮 done_callback 清掉 _round_task
            await asyncio.sleep(0)

    def _start_round_task(self) -> asyncio.Task:
        """创建新一轮后台任务：先清除上一轮遗留的优雅停止请求。"""
        crawler = getattr(self, "crawler", None)
        clear_stop = getattr(crawler, "clear_round_stop_request", None)
        if callable(clear_stop):
            clear_stop()
        self.crawler_asyncio_task = asyncio.create_task(
            self._run_and_save_exec_time()
        )
        return self.crawler_asyncio_task

    async def run_now(self, force: bool = True) -> None:
        """控制面入口：立即触发一轮执行（供管理端 start / restart 调用）。

        ``force=True`` 时绕过 ``is_need_to_execute`` 间隔节流；若旧轮仍在运行，
        走「请求优雅收尾 + 落盘 → 开新轮」路径，不再硬 cancel。``run()`` 内部
        不 await 抓取本身（只创建后台任务），因此本方法很快返回。
        """
        await self.run(force=force)

    def reschedule_cron_next(self) -> datetime:
        """确保 job 在调度器上，且下一次触发严格取 cron 的下一次触发时间。

        控制面 start / restart 专用：立即执行交给 ``run_now()``，这里只维护排期。
        - 不用 ``next_run_time=now``：会和强制触发叠成两次执行；
        - 不用启动抖动（``_first_run_time``）：日级任务会在几秒后再次触发，
          把刚起的强制任务杀掉重跑。
        """
        now = datetime.now(self.trigger.timezone)
        next_fire = self.trigger.get_next_fire_time(None, now) or (
            now + timedelta(days=1)
        )
        if GLOBAL_SCHEDULER.get_job(self.job_id) is None:
            GLOBAL_SCHEDULER.add_job(
                self.run,
                name=self.job_id,
                trigger=self.trigger,
                id=self.job_id,
                next_run_time=next_fire,
                coalesce=True,
                max_instances=1,
                misfire_grace_time=24 * 3600,
            )
        else:
            GLOBAL_SCHEDULER.reschedule_job(job_id=self.job_id, trigger=self.trigger)
        return next_fire

    async def _skip_due_to_short_gap(self, needs_catchup: bool | None = None) -> bool:
        """日级任务：距上一轮成功结束过短时，跳过本次 cron 触发。

        上一轮如果一直追到下一轮启动前几个小时才结束，下一次 cron 能爬的新数据
        只有几个小时；启动一轮会很快结束（甚至凑不够停止条数而空转），因此直接
        跳过本次触发，顺延到下一次 cron（跳到下下轮），攒够一个完整窗口再跑。

        只看 ``last_exec_time``（成功结束），不看 ``last_attempt_time``：
        失败 / 被中断的一轮不算「上一轮结束」，不能因此跳过下一次 cron。

        ``min_round_gap_seconds <= 0`` 时关闭该策略；``force=True`` 的控制面触发
        也不会走这里（管理端明确要求立即跑）。
        """
        if self.min_round_gap_seconds <= 0:
            return False
        # 只对日级 / 月级任务生效：高频 cron 的周期可能恰好等于 interval，
        # 也会走到这里，但不能把每 10 分钟一次的正常节拍当成「轮次过短」。
        if self.cron_period_seconds < _MIN_ROUND_CRON_PERIOD_SECONDS:
            return False
        # 未追平的爬虫（如 GET_DYN 落后最新动态水位）：不能因为上一轮刚结束就跳过，
        # 否则会一直被顺延，永远追不上最新。
        if needs_catchup is None:
            needs_catchup = await self.crawler_needs_catchup()
        if needs_catchup:
            return False
        try:
            gap = await self.exec_info.last_exec_gap_seconds()
        except Exception as e:  # noqa: BLE001 读不到节流键时按「执行」处理，不能因此停爬
            self.logger.warning(
                f"[{self.exec_info.info.crawler_name}] 读取上次成功结束时间失败，"
                f"本轮按需要执行处理：{e!r}"
            )
            return False
        if gap is None or gap >= self.min_round_gap_seconds:
            return False
        myfastapi_logger.warning(
            f"event=crawler_round_skipped_short_gap "
            f"job={self.exec_info.info.crawler_name} "
            f"gap={format_duration(gap)} "
            f"min_gap={format_duration(self.min_round_gap_seconds)} "
            "上一轮刚结束、本轮可爬数据量不足，跳过本次 cron，顺延到下一次"
        )
        return True

    @async_pushme_try_catch_decorator
    async def run(self, force: bool = False):
        """调度入口（cron 触发 / 启动补跑 / 控制面强制触发共用）。

        调度触发是**评估点**而不是强制重启点：
        - 旧轮仍在运行且非 force：采样进度快照，健康推进 / 已追平 → 继续当前轮
          （打 ``event=round_continue_running``，不 cancel、不开新轮）；真正卡死才
          优雅收尾后开新轮；
        - ``force=True``（管理端 Restart 走 ``run_now``）：绕过间隔节流；若旧轮在跑，
          先优雅收尾（队列 + 延迟重入队写回 pending）再开新轮，不再硬 cancel。
        """
        # 定时任务每次触发都会走到这里，属于正常调度流程，用 debug 记录即可，
        # 避免污染 CRITICAL 级别（只应保留真正的严重故障）。
        is_first_fire = self._first_fire
        self._first_fire = False
        self.logger.debug(
            f"[{self.exec_info.info.crawler_name}] 定时任务被触发，正在检查是否需要执行..."
        )

        running = self.is_round_running()
        should_execute = False
        if running:
            if force:
                decision = RoundDecision(
                    RoundDecisionAction.GRACEFUL_RESTART,
                    "manual_force",
                    "控制面强制触发：优雅收尾旧轮后开新轮，绕过间隔节流",
                )
                progress = await self._collect_round_progress()
                self._record_round_decision(decision, progress, manual=True)
                await self._graceful_stop_round(decision.reason)
                should_execute = True
            else:
                progress = await self._collect_round_progress()
                decision = await self._evaluate_running_round(progress)
                self._record_round_decision(decision, progress)
                if not decision.should_restart:
                    # 健康旧轮继续跑，新触发合并到当前轮并刷新心跳
                    self._touch_crawler_progress()
                    return
                await self._graceful_stop_round(decision.reason)
                should_execute = True
        else:
            needs_catchup = False if force else await self.crawler_needs_catchup()
            if force:
                # 控制面（管理端 start / restart）要求「立即跑一轮」，绕过间隔节流。
                # last_attempt_time 仍由 _run_and_save_exec_time 在执行前立即推进。
                self.logger.info(
                    f"[{self.exec_info.info.crawler_name}] 控制面强制触发，跳过间隔节流"
                )
                should_execute = True
            elif needs_catchup:
                # 追平型爬虫尚未追平最新水位：跳过 is_need_to_execute 间隔节流与
                # 日级短间隔跳过，立即重启一轮继续扫描；追平后主轮按业务条件正常退出。
                self.logger.info(
                    f"[{self.exec_info.info.crawler_name}] 尚未追平最新水位，"
                    "跳过日级/间隔节流继续执行本轮"
                )
                should_execute = True
            elif is_first_fire and self.run_on_startup:
                # 启动补跑不是 cron 的正常节拍，仍按「上次执行 / 尝试时间」节流，
                # 避免每次重启都把刚跑过的爬虫再压一遍。
                should_execute = await self.exec_info.is_need_to_execute()
            elif self.cron_period_seconds < self.exec_info.info.default_interval_seconds:
                # 高频任务（cron 周期短于节流间隔）：cron 只负责唤醒，
                # 真正的执行节拍由 default_interval_seconds 控制。
                should_execute = await self.exec_info.is_need_to_execute()
            else:
                # 日级 / 月级任务：cron 周期本身已 >= 节流间隔，常规触发直接执行。
                # 但若上一轮成功结束距本次触发过短（可爬数据量不足），跳过本次，
                # 顺延到下一次 cron（见 _skip_due_to_short_gap）。
                should_execute = not await self._skip_due_to_short_gap(
                    needs_catchup=needs_catchup
                )

        if should_execute:
            try:
                self.logger.debug(
                    f"[{self.exec_info.info.crawler_name}] 开始执行爬虫任务..."
                )
                # 调用异步 main 函数；不 await，立即返回，
                # 下次触发进入 run() 做进度评估（不杀旧轮，卡死才优雅收尾重开）
                self._start_round_task()
            except Exception as e:
                self.logger.exception(
                    f"[{self.exec_info.info.crawler_name}] 创建爬虫任务失败：{e}"
                )
                await a_push_error(
                    subject="运行异常",
                    content=f"{self.exec_info.info.crawler_name} 创建任务失败\n错误详情：{str(e)}",
                )
        else:
            self.logger.info(
                f"[{self.exec_info.info.crawler_name}] 当前不满足执行条件，跳过本次任务。"
            )
            # INFO 在 LOG_LEVEL=WARNING 下不落盘，启动补跑是否真的被节流就无从确认。
            # 只在「首次触发 + 日级补跑策略」补一条 WARNING 到 error_fastapi_log.log，
            # 证明补跑走的是 run() → is_need_to_execute()，而不是没被调度起来，
            # 也不改动任何节流判断本身。
            if is_first_fire and self.startup_policy == POLICY_STARTUP_CATCHUP:
                myfastapi_logger.warning(
                    f"event=crawler_startup_catchup_skipped "
                    f"job={self.exec_info.info.crawler_name} "
                    f"interval={self.exec_info.info.default_interval_seconds}s "
                    "启动补跑被 is_need_to_execute 节流跳过（距上次执行不足间隔，不是漏跑）"
                )

    async def _run_and_save_exec_time(self):
        """在后台执行爬虫任务，完成后保存执行时间。

        开始 / 结束推送的开关见 ``Utils.推送.push_switch``：
        本地文件（接口改，热生效）优先，其次环境变量 CRAWLER_PUSH_START / CRAWLER_PUSH_END；
        默认全关，``*`` / ``all`` 匹配全部爬虫。
        """
        crawler_name = self.exec_info.info.crawler_name
        start_ts = time.time()
        # 本轮开跑前的 attempt：被外部中断（重启 / 停机 / 部署）时用于回滚
        prev_attempt = self.exec_info.info.last_attempt_time
        # 先记录「已尝试」：失败也推进节流基准，避免 is_need_to_execute 恒为真；
        # 被 cancel 的一轮会在下面的 CancelledError 分支回滚
        try:
            await self.exec_info.save_last_attempt_time()
        except Exception as e:  # noqa: BLE001 记录失败不能阻断本轮执行
            self.logger.warning(
                f"[{crawler_name}] 记录 last_attempt_time 失败：{e}"
            )
        await self._push_stage(
            crawler_name, "start", f"开始时间：{datetime.now():%Y-%m-%d %H:%M:%S}"
        )
        try:
            await self.func()
            await self.exec_info.save_last_exec_time()
            await self._push_stage(
                crawler_name,
                "end",
                "状态：执行完成\n"
                f"开始时间：{datetime.fromtimestamp(start_ts):%Y-%m-%d %H:%M:%S}\n"
                f"结束时间：{datetime.now():%Y-%m-%d %H:%M:%S}\n"
                f"耗时：{format_duration(time.time() - start_ts)}",
            )
        except asyncio.CancelledError:
            self.logger.warning(
                f"[{self.exec_info.info.crawler_name}] 爬虫任务被终止（外部中断 / 优雅收尾超时兜底）。"
            )
            # 被外部中断的一轮不是真实失败：回滚 attempt，让重启后的启动补跑仍按
            # 「上一轮真正的结束时间」判断（否则 15h 内都会被节流跳过）。
            # 回滚本身也处于停机路径，二次取消 / Redis 超时都不能影响取消传播。
            try:
                await self.exec_info.restore_attempt_time(prev_attempt)
            except asyncio.CancelledError:
                pass
            await self._push_stage(
                crawler_name,
                "end",
                "状态：执行被终止（外部中断 / 优雅收尾超时兜底）\n"
                f"开始时间：{datetime.fromtimestamp(start_ts):%Y-%m-%d %H:%M:%S}\n"
                f"耗时：{format_duration(time.time() - start_ts)}",
            )
            raise
        except Exception as e:
            self.logger.exception(
                f"[{self.exec_info.info.crawler_name}] 爬虫执行出错：{e}"
            )
            pushed = await self._push_stage(
                crawler_name,
                "end",
                "状态：执行失败\n"
                f"开始时间：{datetime.fromtimestamp(start_ts):%Y-%m-%d %H:%M:%S}\n"
                f"耗时：{format_duration(time.time() - start_ts)}\n"
                f"错误详情：{e}",
            )
            # 结束开关已推送「执行失败」时不再重复发一条「运行异常」；
            # 开关关闭（默认）时保持原有的失败告警行为不变。
            if not pushed:
                await a_push_error(
                    subject="运行异常",
                    content=f"{self.exec_info.info.crawler_name} 执行异常\n错误详情：{str(e)}",
                )

    async def _push_stage(
        self, crawler_name: str, stage: Literal["start", "end"], content: str
    ) -> bool:
        """按开关推送「开始 / 结束」通知；返回是否真的推送了。

        推送失败只记日志，不影响爬虫任务。
        """
        try:
            # 最终开关 = 本地文件配置（接口改，热生效）优先，其次环境变量
            enabled = (
                push_switch.is_start_enabled(crawler_name)
                if stage == "start"
                else push_switch.is_end_enabled(crawler_name)
            )
            if not enabled:
                return False
            if stage == "start":
                await a_pushme(
                    f"{crawler_name} 爬虫开始执行",
                    content,
                    subject=PushSubject.INFO,
                )
            elif content.startswith("状态：执行完成"):
                await a_pushme(
                    f"{crawler_name} 爬虫执行完成",
                    content,
                    subject=PushSubject.SUCCESS,
                )
            else:
                await a_push_error(
                    content=content,
                    subject=f"{crawler_name} 爬虫{content.splitlines()[0].removeprefix('状态：')}",
                    topic=PushSubject.FAILURE,
                )
            return True
        except Exception as e:
            self.logger.warning(
                f"[{crawler_name}] 推送 {stage} 通知失败：{e!r}"
            )
            return False

    def terminate(self):
        """请求优雅终止当前轮次（优先协作式停止；无钩子才兜底 cancel）。"""
        task = self.crawler_asyncio_task
        if task is None or task.done():
            return False
        crawler = getattr(self, "crawler", None)
        request_stop = getattr(crawler, "request_round_stop", None)
        if callable(request_stop):
            try:
                request_stop("manual_terminate")
                return True
            except Exception:  # noqa: BLE001 走兜底取消
                pass
        task.cancel()
        return True

    def start(self):
        if not GLOBAL_SCHEDULER.running:
            self.logger.critical("调度器未运行，请确保已启动 GLOBAL_SCHEDULER。")
        GLOBAL_SCHEDULER.resume_job(self.job_id)

    def pause(self):
        """
        暂停任务计划，对当前正在执行任务无影响
        """
        GLOBAL_SCHEDULER.pause_job(self.job_id)

    def remove(self):
        """
        移除将来的任务计划，对当前正在执行的任务无影响
        """
        GLOBAL_SCHEDULER.remove_job(self.job_id)

    def add_job(self):
        """
        添加任务到调度器
        """
        job = GLOBAL_SCHEDULER.get_job(self.job_id)
        if job is None:
            GLOBAL_SCHEDULER.add_job(
                self.run,
                name=self.job_id,
                trigger=self.trigger,
                id=self.job_id,
                # 与 _add_or_update_job 同一口径：重新挂载时也不允许长周期任务「立刻开跑」
                next_run_time=_first_run_time(self.trigger, self.run_on_startup),
                coalesce=True,
                max_instances=1,
                misfire_grace_time=3600,
            )
            self.logger.info(
                f"[{self.exec_info.info.crawler_name}] 任务已重新添加到调度器"
            )


class GenericCrawlerScheduler(BaseScheduler):
    """
    通用爬虫调度器，用于调度任意爬虫类
    """

    def __init__(
        self,
        crawler: Any,
        cron_expr: str,
        default_interval_seconds: int = 2 * 3600,
        crawler_name: Optional[str] = None,
        run_on_startup: bool | None = None,
        min_round_gap_seconds: float | None = None,
    ):
        self.crawler = crawler
        # 统一「调度器名 == 爬虫实例名 == 卡住监控名」：
        # 未显式指定时依次回退「爬虫自身声明的名字 → 类名」，
        # 并把最终名字回填到爬虫实例，使其日志前缀与告警推送也能区分同类多实例
        # （例如 LotteryApiRobot 的 DYN / RESERVE 两个实例）。
        resolved_name = (
            crawler_name
            or getattr(crawler, "crawler_name", "")
            or crawler.__class__.__name__
        )
        crawler.crawler_name = resolved_name
        # 回填名义轮次间隔：仅作为超长轮次软告警 / 显式开启 round_deadline_enabled 时
        # 的基准；CrawlerType 默认不按时间硬收尾，轮次由业务退出条件结束。
        crawler.round_interval_seconds = default_interval_seconds
        super().__init__(
            func=self.crawler.main,
            cron_expr=cron_expr,
            default_interval_seconds=default_interval_seconds,
            crawler_name=resolved_name,
            logger=self.crawler.log,
            run_on_startup=run_on_startup,
            min_round_gap_seconds=min_round_gap_seconds,
        )


if __name__ == "__main__":

    class MockParams(CustomBaseModelHashable):
        a: int

        def __hash__(self):
            return hash(self.a)

    class MockCrawlerConfig(CrawlerConfig):
        pass

    class MockCrawler(UnlimitedCrawler[MockParams]):
        """模拟的爬虫类，仅用于测试"""

        Config = MockCrawlerConfig

        async def handle_fetch(self, params: ParamsType) -> WorkerStatus | Any:
            self.log.info(f"[MockCrawler] 模拟爬虫正在执行 handle_fetch...{params}")
            await asyncio.sleep(1)

        async def key_params_gen(
            self, params: ParamsType
        ) -> AsyncGenerator[MockParams, None]:
            for i in range(10):
                yield MockParams(a=i)

        async def is_stop(self) -> bool: ...

        async def main(self):
            self.log.info("[MockCrawler] 开始执行 main 方法...")
            await self.run()
            self.log.info("[MockCrawler] main 方法执行完成")

    async def _test_scheduler():
        # 启动全局调度器（如果尚未启动）
        if not GLOBAL_SCHEDULER.running:
            GLOBAL_SCHEDULER.start()
        # 创建爬虫和调度器
        crawler = MockCrawler()
        scheduler = GenericCrawlerScheduler(
            crawler=crawler,
            cron_expr="*/1 * * * *",  # 每分钟执行一次
            default_interval_seconds=60,  # 至少间隔 60 秒才能再次执行
        )

        default_logger.info("调度器已启动，等待任务触发...")

        try:
            # 让主函数持续运行一段时间以便观察定时任务
            await asyncio.sleep(300)  # 5分钟
        except KeyboardInterrupt:
            default_logger.info("收到退出信号，正在关闭调度器...")
        finally:
            scheduler.remove()
            GLOBAL_SCHEDULER.shutdown()

    asyncio.run(_test_scheduler())
