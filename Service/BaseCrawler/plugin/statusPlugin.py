from bili_common.models import StrEnumAutoDoc
from pydantic import BaseModel, Field, JsonValue, PrivateAttr, computed_field
import dataclasses
import datetime
import enum
import inspect
import numbers
import time
from collections.abc import Mapping
from typing import Any
# numpy 仅服务 SequentialNullStopPlugin._status_vector（差分法算连续 nullData）；
# 若要极省内存可替换为 array('b') + 手写扫描，但收益 <10MB 且属热路径，需先做基准对比。
import numpy as np
from Models.base.custom_pydantic import CustomBaseModel
from Service.BaseCrawler.base.core import ParamsType, BaseCrawler
from Service.BaseCrawler.model.base import WorkerModel, WorkerStatus
from Service.BaseCrawler.plugin.base import CrawlerPlugin
from Utils.通用.Tool import format_duration, ts_2_DateTime


class CrawlerHealthStatus(StrEnumAutoDoc):
    """爬虫健康状态枚举"""

    NORMAL = "normal"  # 正常运行
    STUCK = "stuck"  # 爬虫卡住
    STOPPED = "stopped"  # 已停止


# region WorkerModel 的可序列化摘要
# 接口（AllStat / GetSingleScrapyStatus）会把 StatsPlugin 整体交给 pydantic 序列化。
# WorkerModel.params 是各爬虫自定义的参数模型，可能直接持有 SQLAlchemy 实体 / 领域对象
# （如 GetOthersLotDyn 的 RobotTaskParams.obj -> BiliSpaceUserItem -> TLotuserinfo），
# 直接透传会抛 `PydanticSerializationError: Unable to serialize unknown type`。
# 因此对外只暴露下面的摘要模型：字段白名单 + 值白名单投影，禁止把任意对象放进响应。
_MAX_SUMMARY_DEPTH = 2  # 最大递归层级，超过后只保留类型名
_MAX_SUMMARY_FIELDS = 30  # 单个对象最多保留的字段数
_MAX_SUMMARY_ITEMS = 10  # 集合 / 映射最多保留的元素数
_MAX_SUMMARY_STR_LEN = 200  # 单个字符串最大长度


def _type_label(value: Any) -> str:
    """无法安全序列化的值的替身：只保留类型名"""
    value_type = type(value)
    return f"<{value_type.__module__}.{value_type.__qualname__}>"


def _object_items(value: Any) -> list[tuple[str, Any]]:
    """取对象的一层「字段名 -> 值」，跳过私有属性（如 SQLAlchemy 的 _sa_instance_state）"""
    if isinstance(value, BaseModel):
        items: list[tuple[str, Any]] = [
            (name, getattr(value, name, None)) for name in type(value).model_fields
        ]
        items.extend((str(key), item) for key, item in (value.model_extra or {}).items())
        return items
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return [
            (field.name, getattr(value, field.name, None))
            for field in dataclasses.fields(value)
            if not field.name.startswith("_")
        ]
    return [
        (str(name), item)
        for name, item in vars(value).items()
        if not str(name).startswith("_")
    ]


def to_json_safe(value: Any, depth: int = 0) -> JsonValue:
    """把任意对象投影成「只含基础类型」的 JSON 安全值。

    白名单策略：只放行 None / bool / int / float / str / 枚举 / 时间 / Mapping /
    list·tuple·set / pydantic 模型与 dataclass 的字段；其余对象（SQLAlchemy 实体、
    协程、连接池等）一律降级成类型名字符串，并且始终受深度与数量上限约束，
    避免把大对象（如整轮动态集合）灌进接口响应。
    """
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, enum.Enum):
        return to_json_safe(value.value, depth)
    if isinstance(value, str):
        if len(value) <= _MAX_SUMMARY_STR_LEN:
            return value
        return f"{value[:_MAX_SUMMARY_STR_LEN]}..."
    if isinstance(value, numbers.Integral):
        return int(value)
    if isinstance(value, numbers.Real):
        return float(value)
    if isinstance(value, datetime.datetime):
        # 接口约定：时间字段统一为秒级 int
        return int(value.timestamp())
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return int(value.total_seconds())
    if depth >= _MAX_SUMMARY_DEPTH:
        return _type_label(value)
    if isinstance(value, Mapping):
        return {
            str(key): to_json_safe(item, depth + 1)
            for key, item in list(value.items())[:_MAX_SUMMARY_ITEMS]
        }
    if isinstance(value, (list, tuple, set, frozenset)):
        return [
            to_json_safe(item, depth + 1) for item in list(value)[:_MAX_SUMMARY_ITEMS]
        ]
    try:
        items = _object_items(value)
    except Exception:
        return _type_label(value)
    if not items:
        return _type_label(value)
    return {
        name: to_json_safe(item, depth + 1)
        for name, item in items[:_MAX_SUMMARY_FIELDS]
    }


def _timestamp_seconds(value: datetime.datetime | int | float | None) -> int:
    """统一成秒级 int 时间戳"""
    if value is None:
        return 0
    if isinstance(value, datetime.datetime):
        return int(value.timestamp())
    return int(value)


class WorkerSummaryModel(CustomBaseModel):
    """WorkerModel 的可序列化摘要（对外接口只暴露这个，不透传 WorkerModel 本身）"""

    seqId: int = Field(default=0, description="任务序号（自增）从0开始")
    fetchStatus: int = Field(
        default=WorkerStatus.pending.value, description="任务状态码"
    )
    fetchStatusStr: str = Field(default="", description="任务状态名")
    retry_count: int = Field(default=0, description="重试次数")
    created_at: int = Field(default=0, description="创建时间（unix 秒）")
    updated_at: int = Field(default=0, description="更新时间（unix 秒）")
    params: JsonValue = Field(
        default=None,
        description="任务参数的安全投影（仅基础类型；ORM 实体等降级为类型名）",
    )

    @classmethod
    def from_worker_model(
        cls, worker_model: WorkerModel | None
    ) -> "WorkerSummaryModel | None":
        """把 WorkerModel 投影为摘要；入参为 None 时返回 None"""
        if worker_model is None:
            return None
        status = worker_model.fetchStatus
        return cls(
            seqId=worker_model.seqId,
            fetchStatus=int(status),
            fetchStatusStr=getattr(status, "name", str(status)),
            retry_count=worker_model.retry_count,
            created_at=_timestamp_seconds(worker_model.created_at),
            updated_at=_timestamp_seconds(worker_model.updated_at),
            params=to_json_safe(worker_model.params),
        )


# endregion


class StatsPlugin(CrawlerPlugin[ParamsType]):
    """
    一个用于收集和提供爬虫运行统计信息的插件。

    设置项（pydantic 字段，通过 PluginConfig.plugin_kwargs 传入）：
        push_result: 爬虫运行结束时是否推送统计结果摘要。
            仅在本次运行存在最终失败任务（爬虫出问题）时才推送，正常运行不推送。
    """

    push_result: bool = Field(
        default=False,
        description=(
            "爬虫运行结束(on_run_end)时是否推送统计结果摘要；"
            "仅在本次运行存在最终失败任务（爬虫出问题）时才推送，正常运行不推送"
        ),
    )

    # 运行时统计状态必须声明为 PrivateAttr：
    # CrawlerPlugin 的 model_config 带 extra="allow"，此前在 __init__ 里直接给
    # _init_params 等赋值会被写进模型 __dict__，序列化（接口返回）时变成
    # “Unexpected field `_init_params`” 之类的 PydanticSerializationUnexpectedValue 告警。
    _init_params: WorkerModel | None = PrivateAttr(default=None)
    _end_params: WorkerModel | None = PrivateAttr(default=None)
    _end_success_params: WorkerModel | None = PrivateAttr(default=None)
    _end_null_params: WorkerModel | None = PrivateAttr(default=None)
    _is_running: bool = PrivateAttr(default=False)
    _start_time: float = PrivateAttr(default_factory=time.time)
    _last_update_time: float = PrivateAttr(default=0.0)
    _processed_items_count: int = PrivateAttr(default=0)
    _null_count: int = PrivateAttr(default=0)
    _succ_count: int = PrivateAttr(default=0)
    # 本次尝试失败但已重新入队的次数（非最终失败）
    _requeued_count: int = PrivateAttr(default=0)
    # 最终失败（不再重试）的任务次数
    _final_fail_count: int = PrivateAttr(default=0)
    # 已重排、但还没走到 on_worker_end 的 seqId，用于把「待重试」与「最终失败」区分开
    _pending_requeue_seq_ids: set[int] = PrivateAttr(default_factory=set)
    # 运行中的参数集合
    _running_params_set: set[WorkerModel] = PrivateAttr(default_factory=set)
    # 熔断快照读取异常日志节流时间戳（monotonic）
    _breaker_snapshot_warn_at: float = PrivateAttr(default=0.0)

    async def on_run_start(self, init_worker_model: WorkerModel):
        """
        在爬虫的 run 方法开始执行时触发，记录初始参数并重置统计数据。
        """
        self.log.info(
            self.crawler.format_log(
                f"StatsPlugin: Crawler run started. Init params: {init_worker_model}"
            )
        )
        self._init_params = init_worker_model
        self._is_running = True
        self._start_time = time.time()
        self._last_update_time = time.time()  # Initial update time
        self._processed_items_count = 0
        self._null_count = 0
        self._succ_count = 0
        self._requeued_count = 0
        self._final_fail_count = 0
        self._pending_requeue_seq_ids = set()
        self._running_params_set = set()
        await super().on_run_start(init_worker_model)

    async def on_task_requeue(self, worker_model: WorkerModel):
        """
        任务被重新入队时触发：记为一次「重试」而不是「最终失败」。

        这里只登记 seqId，真正的归类在 on_worker_end 中完成（重排先于 on_worker_end 执行）。
        """
        self._requeued_count += 1
        self._pending_requeue_seq_ids.add(worker_model.seqId)
        return await super().on_task_requeue(worker_model)

    async def on_worker_end(self, worker_model: WorkerModel):
        """
        在单条任务（worker）完成处理后触发，更新已处理项数量和最后更新时间。
        速度的计算现在放在 property 中。
        """
        self._processed_items_count += 1
        self._last_update_time = time.time()  # Update wall clock time
        status = worker_model.fetchStatus
        if worker_model.seqId in self._pending_requeue_seq_ids:
            # 本次已被重新入队（fetchStatus 此时已被重置为 pending）：
            # 只计一次重试，不按最终状态归类，避免"待重试"被算成最终失败
            self._pending_requeue_seq_ids.discard(worker_model.seqId)
        elif status in (WorkerStatus.complete, WorkerStatus.nullData):
            self._succ_count += 1
            if status == WorkerStatus.complete:
                self._end_success_params = worker_model
            if status == WorkerStatus.nullData:
                self._end_null_params = worker_model
                self._null_count += 1
        elif status in (
            WorkerStatus.fail,
            WorkerStatus.timeoutError,
            WorkerStatus.pending,
        ):
            # 走到这里说明本次没有被重排：要么已达最大重试次数，要么配置不重排、
            # 要么 worker 被异常打断（状态仍为 pending）。都算作最终失败。
            self._final_fail_count += 1
        self._end_params = worker_model
        # Log current speed by calling the property, which calculates it on demand
        self._running_params_set.discard(worker_model)
        # self.log.debug(
        #     self.crawler.format_log(
        #         f"StatsPlugin: params:{worker_model.params} Worker finished. Total processed: {self._processed_items_count}, "
        #         f"Current Speed: {self.crawling_speed:.2f} items/s"
        #     )
        # )
        await super().on_worker_end(worker_model)

    async def on_worker_start(self, worker_model: WorkerModel):
        self._running_params_set.add(worker_model)
        await super().on_worker_start(worker_model)

    def touch_progress(self) -> None:
        """轻量心跳：刷新最后更新时间（同步、无 IO）。

        用于「本轮还在推进但暂时没有 worker 完成」的阶段（如批量扫描空窗窗口），
        避免 health_status 因 last_update_time 超过 10 分钟而误判 STUCK。
        """
        if self._is_running:
            self._last_update_time = time.time()

    def reset_status(self) -> None:
        """同步复位运行状态（取消 / 杀旧开新路径的兜底，无任何 IO）。

        调度器 cancel 旧 run() 时 ``on_run_end`` 可能来不及异步执行；
        先同步把 ``_is_running`` 与运行集合清掉，避免 health_status 长期 STUCK、
        以及下一轮 ``main()`` 误判「仍在运行」直接返回（假运行）。
        """
        self._is_running = False
        self._running_params_set.clear()

    async def on_run_end(self, end_param: WorkerModel):
        """
        在爬虫的 run 方法完全结束时触发，记录最终参数。
        总时长和速度的计算现在放在 property 中。
        """
        # 先复位状态再做日志 / 推送：即使收尾中途再次被取消，也不会残留 stuck 状态
        self.reset_status()
        self.log.info(
            self.crawler.format_log(
                f"StatsPlugin: Crawler run ended. End params: {end_param}"
            )
        )
        self._end_params = end_param
        # No need to calculate _total_run_duration or _current_speed here,
        # the properties will return the final values when accessed.

        success_rate = (
            (self._succ_count / self._processed_items_count * 100)
            if self._processed_items_count
            else 0.0
        )
        failure_kinds = getattr(self.crawler, "_failure_kind_counts", None)
        kind_text = (
            "、".join(f"{name}={count}" for name, count in failure_kinds.most_common())
            if failure_kinds
            else "无"
        )
        recent_ids = getattr(self.crawler, "_recent_fail_ids", None)
        summary = (
            f"StatsPlugin 运行结束统计:\n"
            f"  爬虫名称: {self.crawler.crawler_name}\n"
            f"  代理策略: proxy_tier={getattr(self.crawler, 'proxy_tier', '')}\n"
            f"  重入队策略: requeue_strategy={getattr(self.crawler, 'requeue_strategy', '')}\n"
            f"  开始时间: {self.start_time_str:%Y-%m-%d %H:%M:%S}\n"
            f"  结束时间: {self.last_update_time_str:%Y-%m-%d %H:%M:%S}\n"
            f"  总运行时长: {format_duration(self.total_run_duration)}\n"
            f"  尝试次数(含重试): {self._processed_items_count}\n"
            f"  成功次数(含空数据): {self._succ_count}\n"
            f"  有效数据数: {self.valid_count}\n"
            f"  空数据数: {self._null_count}\n"
            f"  重排重试次数: {self._requeued_count}\n"
            f"  最终失败数: {self._final_fail_count}\n"
            f"  失败原因分类: {kind_text}\n"
            f"  最近失败业务 id: {'、'.join(recent_ids) if recent_ids else '无'}\n"
            f"  成功率(按尝试次数): {success_rate:.1f}%\n"
            f"  平均速度: {self.crawling_speed:.2f} 项/秒\n"
            f"  是否运行中: {self._is_running}\n"
            f"  健康状态: {self.health_status}"
        )
        self.log.info(self.crawler.format_log(summary))
        # 仅在爬虫出问题（本次运行存在最终失败任务）时才推送通知，正常运行不推送
        if self.push_result and self._final_fail_count > 0:
            try:
                # 延迟导入：PushMe -> CONFIG -> BaseCrawler.config 会反向依赖本模块，
                # 顶层导入会造成循环导入，故在使用时再导入。
                from Utils.推送.PushMe import a_pushme, server_label

                await a_pushme(
                    f"{server_label()} {self.crawler.crawler_name} 爬虫运行结束(存在最终失败任务)",
                    summary,
                )
            except Exception as e:
                self.log.warning(
                    self.crawler.format_log(f"StatsPlugin: 推送统计结果失败: {e!r}")
                )
        await super().on_run_end(end_param)

    # --- 原始 WorkerModel 访问（不参与序列化，仅供业务侧内部读取 params）---
    # computed_field 只输出 WorkerSummaryModel 摘要，这里补上与 PrivateAttr 一一对应的
    # 原始对象访问器，避免业务侧为了拿 params 而把对象塞回响应。
    @property
    def init_worker_model(self) -> WorkerModel | None:
        """最开始的任务原始对象（不透出到接口）"""
        return self._init_params

    @property
    def end_worker_model(self) -> WorkerModel | None:
        """最后一个任务的原始对象（不透出到接口）"""
        return self._end_params

    @property
    def end_success_worker_model(self) -> WorkerModel | None:
        """最后成功处理的任务原始对象（不透出到接口）"""
        return self._end_success_params

    # --- Public properties to access statistics ---
    @computed_field
    @property
    def init_params(self) -> WorkerSummaryModel | None:
        """最开始的参数（可序列化摘要）"""
        return WorkerSummaryModel.from_worker_model(self._init_params)

    @computed_field
    @property
    def end_params(self) -> WorkerSummaryModel | None:
        """最后一个任务（含参数与最终状态的摘要）"""
        return WorkerSummaryModel.from_worker_model(self._end_params)

    @computed_field
    @property
    def end_success_params(self) -> WorkerSummaryModel | None:
        """最后成功处理的参数（可序列化摘要）"""
        return WorkerSummaryModel.from_worker_model(self._end_success_params)

    @computed_field
    @property
    def is_running(self) -> bool:
        """爬虫是否正在运行"""
        return self._is_running

    @computed_field
    @property
    def round_start(self) -> int:
        """当前轮次开始时间（秒级 int 时间戳，0 = 尚未开跑）"""
        return int(getattr(self.crawler, "round_start", 0) or 0)

    @computed_field
    @property
    def round_deadline(self) -> int:
        """当前轮次优雅收尾截止时间（秒级 int 时间戳，0 = 未设置）"""
        return int(getattr(self.crawler, "round_deadline", 0) or 0)

    @computed_field
    @property
    def round_no(self) -> int:
        """进程内轮次序号"""
        return int(getattr(self.crawler, "round_no", 0) or 0)

    @computed_field
    @property
    def is_winding_down(self) -> bool:
        """是否已达轮次截止、正在优雅收尾"""
        return bool(getattr(self.crawler, "_round_winding_down", False))

    @computed_field
    @property
    def is_caught_up(self) -> bool:
        """是否已追平最新动态水位（仅追平型爬虫有意义，其余默认 False）"""
        return bool(getattr(self.crawler, "is_caught_up", False))

    @computed_field
    @property
    def scan_cursor_rid(self) -> int:
        """当前扫描游标（下一条待扫描 rid；0 = 未设置 / 不适用）"""
        return int(getattr(self.crawler, "scan_cursor_rid", 0) or 0)

    @computed_field
    @property
    def latest_watermark_rid(self) -> int:
        """最新动态水位 rid（0 = 尚未解析 / 不适用）"""
        return int(getattr(self.crawler, "latest_watermark_rid", 0) or 0)

    @computed_field
    @property
    def latest_watermark_pub_time(self) -> int:
        """最新动态水位发布时间（秒级 int 时间戳，0 = 未知 / 不适用）"""
        return int(getattr(self.crawler, "latest_watermark_pub_time", 0) or 0)

    @computed_field
    @property
    def round_decision(self) -> str:
        """调度触发对当前轮的最新决策（continue_running / graceful_restart）"""
        return str(getattr(self.crawler, "round_decision", "") or "")

    @computed_field
    @property
    def round_decision_reason(self) -> str:
        """最新调度决策原因（healthy_progress / caught_up_normal_exit / no_progress 等）"""
        return str(getattr(self.crawler, "round_decision_reason", "") or "")

    @computed_field
    @property
    def round_decision_ts(self) -> int:
        """最新调度决策时间（秒级 int 时间戳，0 = 尚未决策）"""
        return int(getattr(self.crawler, "round_decision_ts", 0) or 0)

    @computed_field
    @property
    def round_progress_seq(self) -> int:
        """本轮任意可观测进展序号"""
        return int(getattr(self.crawler, "_round_progress_seq", 0) or 0)

    @computed_field
    @property
    def round_last_progress_ts(self) -> int:
        """最近一次任意可观测进展时间（秒级 int 时间戳，0 = 未知）"""
        return int(getattr(self.crawler, "_round_last_progress_ts", 0) or 0)

    @computed_field
    @property
    def round_last_content_ts(self) -> int:
        """最近一次内容成功进展时间（秒级 int 时间戳，0 = 本轮无成功）"""
        return int(getattr(self.crawler, "_round_last_content_ts", 0) or 0)

    @computed_field
    @property
    def last_update_time(self) -> float:
        """最后一次任务完成的时间戳 (Unix timestamp)"""
        return self._last_update_time

    @computed_field
    @property
    def last_update_time_str(self) -> datetime.datetime:
        return ts_2_DateTime(self.last_update_time)

    @computed_field
    @property
    def processed_items_count(self) -> int:
        """已处理的尝试次数（含失败重试，非去重任务数）"""
        return self._processed_items_count

    @computed_field
    @property
    def attempt_count(self) -> int:
        """尝试次数，与 processed_items_count 相同，语义更明确"""
        return self._processed_items_count

    @computed_field
    @property
    def requeued_count(self) -> int:
        """失败/超时后被重新入队重试的次数（这些任务后续可能重试成功）"""
        return self._requeued_count

    @computed_field
    @property
    def fail_count(self) -> int:
        """最终失败次数（不再重试），不含已重排重试的任务"""
        return self._final_fail_count

    @computed_field
    @property
    def fail_attempt_count(self) -> int:
        """失败的尝试次数 = 最终失败 + 重排重试"""
        return self._final_fail_count + self._requeued_count

    @computed_field
    @property
    def valid_count(self) -> int:
        """有效数据数 = 成功数 - 空数据数"""
        return self._succ_count - self._null_count

    @computed_field
    @property
    def start_time(self) -> float:
        """爬虫的启动时间 (Unix timestamp)"""
        return self._start_time

    @computed_field
    @property
    def start_time_str(self) -> datetime.datetime:
        return ts_2_DateTime(self.start_time)

    @computed_field
    @property
    def total_run_duration(self) -> float:
        """
        总运行时长 (秒)。
        无论爬虫是否仍在运行，此属性都将返回从启动到当前时间点或结束的总时长。
        """
        if self.start_time == 0.0 or self.last_update_time == 0.0:
            return 0.0
        return self.last_update_time - self.start_time

    @computed_field
    @property
    def crawling_speed(self) -> float:
        """
        当前的爬取速度 (项/秒)。
        此属性在每次访问时根据当前已处理项数量和总运行时长重新计算。
        """
        current_duration = self.total_run_duration  # Use the calculated property
        if current_duration > 0:
            return self._processed_items_count / current_duration
        return 0.0

    @computed_field
    @property
    def null_count(self) -> int:
        """返回 null 数据的数量"""
        return self._null_count

    @computed_field
    @property
    def succ_count(self) -> int:
        """成功处理的任务数量"""
        return self._succ_count

    @computed_field
    @property
    def running_params_set(self) -> list[WorkerSummaryModel]:
        """运行中任务的参数摘要列表（按 seqId 排序，保证输出稳定）"""
        summaries: list[WorkerSummaryModel] = []
        for worker_model in sorted(
            self._running_params_set, key=lambda model: model.seqId
        ):
            summary = WorkerSummaryModel.from_worker_model(worker_model)
            if summary is not None:
                summaries.append(summary)
        return summaries

    @computed_field
    @property
    def breaker(self) -> JsonValue:
        """代理池熔断快照（未接入熔断的爬虫返回 None）。

        只在接口层做投影：``Service/BaseCrawler/resilience.py`` 依赖 ``CONFIG``，
        而本模块被 ``Service.BaseCrawler.config`` 在 ``CONFIG`` 初始化期间导入，
        顶层 import 会形成循环导入，因此这里用 duck-typing 取快照。

        ``computed_field`` 必须保持同步 property（pydantic 序列化上下文不能 await），
        因此优先调用同步的 ``snapshot_now()``；兼容只有异步 ``snapshot()`` 的旧对象时，
        必须显式关闭协程，避免 ``RuntimeWarning: coroutine was never awaited``。
        """
        breaker = getattr(self.crawler, "_breaker", None)
        if breaker is None:
            return None
        try:
            snapshot_now = getattr(breaker, "snapshot_now", None)
            if callable(snapshot_now):
                return snapshot_now().model_dump(mode="json")
            snapshot = getattr(breaker, "snapshot", None)
            if not callable(snapshot):
                return None
            result = snapshot()
            if inspect.isawaitable(result):
                close = getattr(result, "close", None)
                if callable(close):
                    close()
                return None
            return result.model_dump(mode="json")
        except Exception as exc:  # noqa: BLE001 观测字段失败不能影响统计接口
            now = time.monotonic()
            if now - self._breaker_snapshot_warn_at >= 60.0:
                self._breaker_snapshot_warn_at = now
                self.log.warning(f"StatsPlugin.breaker 快照读取失败：{exc!r}")
            return None

    @computed_field
    @property
    def health_status(self) -> CrawlerHealthStatus:
        """
        爬虫健康状态。

        判断逻辑：
        - 如果未运行 (is_running=False)，返回 STOPPED
        - 如果正在运行：
          - 如果有运行中的参数 (running_params_set 不为空)：
            - 检查所有运行中参数的 updated_at 时间
            - 如果任一参数的 updated_at 超过 1 天，返回 STUCK（爬虫卡住）
          - 如果没有运行中的参数 (running_params_set 为空)：
            - 检查最后更新时间 (last_update_time)
            - 如果最后更新时间超过 10 分钟未更新，返回 STUCK
          - 否则返回 NORMAL（正常运行）
        """
        if not self.is_running:
            return CrawlerHealthStatus.STOPPED

        # 有运行中的参数时，检查参数的更新时间
        # 注意：这里必须读 PrivateAttr 里的原始 WorkerModel（updated_at 是 datetime），
        # 不能用 running_params_set 那个 computed_field 的摘要（时间已转成秒级 int）。
        if self._running_params_set:
            current_time = datetime.datetime.now()
            one_day_ago = current_time - datetime.timedelta(days=1)

            if next(
                (
                    wm
                    for wm in self._running_params_set
                    if wm.updated_at < one_day_ago
                ),
                None,
            ):
                return CrawlerHealthStatus.STUCK
        else:
            # 没有运行中的参数时，检查最后更新时间
            # 如果超过10分钟没有更新，可能卡住了
            current_time = datetime.datetime.now()
            last_update_time = datetime.datetime.fromtimestamp(self.last_update_time)
            time_since_last_update = current_time - last_update_time

            if time_since_last_update.total_seconds() > 600:  # 10分钟
                return CrawlerHealthStatus.STUCK

        return CrawlerHealthStatus.NORMAL


class SequentialNullStopPlugin(CrawlerPlugin[ParamsType]):
    """
    一个用于在连续多个任务（按原始生成顺序）返回 null 结果时触发停止的插件。
    """

    def __init__(self, max_consecutive_nulls: int | None = None, **data):
        super().__init__(**data)
        if max_consecutive_nulls is None:
            # 允许宿主爬虫在 super().__init__() 之前设置 self.null_stop_max_consecutive
            max_consecutive_nulls = getattr(
                self.crawler, "null_stop_max_consecutive", 5
            )
        self._max_consecutive_nulls: int = max_consecutive_nulls
        # --- 核心状态变量 ---
        # 向量化存储所有任务的状态，**只存 WorkerStatus 的整数值**，dtype 固定 int8。
        # 注意：不能存 Enum 成员本身——`np.array([])` 默认是 float64，
        # `np.append(空 float 数组, [WorkerStatus.pending, ...])` 会把枚举降级存成 float64，
        # 取出来的元素是 numpy.float64，没有 `.value` 属性，
        # 统计最长连续 null 时会报 `AttributeError: 'numpy.float64' object has no attribute 'value'`。
        self._status_vector = np.array([], dtype=np.int8)
        self._sequential_null_count: int = 0

    async def on_run_start(self, init_worker_model: WorkerModel):
        """
        在爬虫运行开始时重置所有状态变量。
        """
        self.log.info(
            self.crawler.format_log(
                f"插件启动，连续 {self._max_consecutive_nulls} 个 null 将触发停止。"
            )
        )
        self._status_vector = np.array([], dtype=np.int8)
        self._sequential_null_count = 0
        await super().on_run_start(init_worker_model)

    async def on_worker_end(self, worker_model: WorkerModel) -> Any:
        task_id = worker_model.seqId
        status = worker_model.fetchStatus
        # 统一转成整数值再入数组：WorkerStatus 是 IntEnum，取 .value；
        # 若外部直接塞了 int / numpy 标量，则用 int() 兜底。
        status_value = int(getattr(status, "value", status))

        # 如果任务ID超出了当前向量的范围，就用 pending 状态扩展它
        current_len = len(self._status_vector)
        if task_id >= current_len:
            needed_extension = task_id - current_len + 1
            self._status_vector = np.append(
                self._status_vector,
                np.full(needed_extension, WorkerStatus.pending.value, dtype=np.int8),
            )
        # 直接在相应位置记录状态
        self._status_vector[task_id] = status_value

        return await super().on_worker_end(worker_model)

    def _calculate_max_streak(self) -> int:
        """
        使用差分法高效计算 _status_vector 中最长的连续 null 区块的长度。
        """
        # 如果向量为空，则不可能有 streak
        if self._status_vector.size == 0:
            return 0

        # 1. _status_vector 本身就是 int8 的「枚举整数值」数组（见 on_worker_end），
        #    无需再做 `.value` 提取
        all_values = self._status_vector

        # 2. 直接创建 0/1 的整数数组
        binary_arr = np.where(all_values == WorkerStatus.nullData.value, 1, 0)

        # 3. 在数组两端用整数 0 进行填充
        padded_arr = np.concatenate(([0], binary_arr, [0]))

        # 4. 直接在整数数组上计算差分
        diffs = np.diff(padded_arr)

        # 5. 找到所有开始的索引
        starts = np.where(diffs == 1)[0]
        if starts.size == 0:
            return 0  # 如果从未出现过 null，返回 0

        ends = np.where(diffs == -1)[0]

        # 6. 计算所有连续区块的长度并返回最大值
        return int(np.max(ends - starts))

    async def should_stop_check(self) -> bool:
        """
        高效地检查是否应停止爬虫。
        1. 计算全局最长的 null 序列。
        2. 将其赋值给 self._sequential_null_count。
        3. 判断是否满足停止条件。
        """
        # 步骤 1: 调用辅助函数，计算当前全局的最大连续 null 计数
        self._sequential_null_count = self._calculate_max_streak()
        # (可选) 日志记录，便于调试
        self.log.debug(
            self.crawler.format_log(
                f"全局最长连续 null 计数已更新为: {self._sequential_null_count}"
            )
        )

        # 步骤 3: 使用新赋值的变量来判断是否停止
        if self._sequential_null_count >= self._max_consecutive_nulls:
            self.log.warning(
                self.crawler.format_log(
                    f"连续 null 计数已达到最大值 {self._max_consecutive_nulls}，将停止运行。"
                )
            )
            return True

        return False

    async def on_run_end(self, end_param: WorkerModel) -> None:
        """
        在爬虫运行完全结束时调用。
        """
        self._sequential_null_count = self._calculate_max_streak()
        self.log.info(
            self.crawler.format_log(
                f"插件结束。最终已处理的连续 null 计数: {self._sequential_null_count}。"
            )
        )
        await super().on_run_end(end_param)

    # --- 公开属性以访问统计信息 ---
    @property
    def sequential_null_count(self) -> int:
        """获取当前基于已处理任务的连续 null 结果数量。"""
        return self._sequential_null_count
