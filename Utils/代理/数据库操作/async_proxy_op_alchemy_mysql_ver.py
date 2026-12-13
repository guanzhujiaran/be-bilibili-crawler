# -*- coding: utf-8 -*-
"""
异步sqlalchemy操作方法
"""

from bili_common.models import StrEnumAutoDoc
import ast
import asyncio
import datetime
import json
import random
import time
from dataclasses import dataclass
from typing import List, Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Field
from sqlalchemy import select, func, update, and_, or_, delete, case
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker

from CONFIG import CONFIG
from dao.base.sqlHelperBase import SqlHelperBase
from log.base_log import sql_log
from Models.v1.background_service.background_service_model import ProxyStatusResp
from Utils.通用.Common import GLOBAL_SCHEDULER, log_sql_retry_wrapper, asyncio_gather
from Utils.数据库.SqlalchemyTool import sqlalchemy_model_2_dict
from Utils.redisTool.RedisManager import RedisManagerBase
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.request_context import current_attempt_state
from Utils.代理.数据库操作.ProxyHealth import (
    ProxyFailureKind,
    ProxyHealthCounts,
    ProxyHealthRecord,
    ProxyHealthState,
    ProxyPersistSnapshot,
    proxy_health_store,
    proxy_prefix_of,
    seed_health_record,
)
from Utils.代理.数据库操作.SqlAlcheyObj.ProxyModel import ProxyTab
from Utils.代理.数据库操作.comm import get_scheme_ip_port_form_proxy_dict

DEFAULT_CHUNK_SIZE = 1000  # Adjust as needed
# zset 与 MySQL 短暂不一致时，最多换几个候选代理（每次都把自己剔除）
ZSET_ZOMBIE_MAX_RETRY = 3
# 整点重建 zset 的最低条数门槛：低于它宁可不动，避免把代理池清空
ZSET_MIN_REBUILD_SIZE = 300
# 僵尸口径：用过但净失败（success_times < 0），已被真实业务请求反复证明不可用。
# 不以 score 为条件：score 每次失败 -10、下限 10，本库中 score<=0 恒为 0 行
# （见计划书 1.3），用它做过滤条件等于不过滤。
ZOMBIE_SUCCESS_TIMES_MAX = 0
# fresh 池（新鲜度优先）：只保留最近被源站列出 / 新入库的代理，score = 源站时间戳
FRESH_PROXY_KEEP_SECONDS = 24 * 3600
# 从 fresh 池取代理时，只在「最新的一批」里随机，避免老成员反复被抽中
FRESH_PROXY_PICK_WINDOW = 300
# 代理池概览（GetProxyStatus）的进程内缓存 TTL（秒）。
# 4 个计数都是 158 万行表的全量聚合，冷查询合计 300~400ms；代理池本身是分钟级变化，
# 30s 缓存对可观测性没有影响，又足以让轮询该接口的前端 / 网关稳定拿到毫秒级响应。
# 刻意用进程内缓存而不是 Redis：代理池 Redis 已整体废弃（见 ProxyCommOp 模块注释）。
PROXY_STATUS_CACHE_TTL_SECONDS = 30

database = CONFIG.database


def is_zombie_success_times(success_times: int | None) -> bool:
    """``success_times`` 是否代表「用过但从未成功」的僵尸代理。

    与 SQL 侧 ``coalesce(success_times, 0) < ZOMBIE_SUCCESS_TIMES_MAX`` 口径一致：
    NULL（从未被使用）不算僵尸。
    """
    return (success_times or 0) < ZOMBIE_SUCCESS_TIMES_MAX


# ---------------------------------------------------------------------------
# 失败原因计数（MySQL 侧可聚合口径，见 ProxyEvent.py / clear_unusable_proxy）
# ---------------------------------------------------------------------------
#: 失败原因 → ``proxy_tab`` 的计数列。每次失败只累加对应的一列，
#: 其余列在「窗口滚动」时一起清零（见 ``build_fail_counter_values``）。
FAIL_COUNTER_COLUMNS: dict[ProxyFailureKind, str] = {
    ProxyFailureKind.NETWORK: "fail_network_times",
    ProxyFailureKind.RESPONSE: "fail_response_times",
    ProxyFailureKind.UNKNOWN: "fail_unknown_times",
    ProxyFailureKind.RISK_CONTROL: "quarantine_times",
}

#: 允许进入**删除候选**的原因 → ``ProxyHealthConfig`` 里的阈值字段名。
#: ``response`` 只降权 / 冷却，``risk_control`` 永不删除（本次修复的核心口径），
#: 两者都不在表里，``build_cleanup_candidate_condition`` 对它们返回 None。
_CLEANUP_THRESHOLD_FIELDS: dict[ProxyFailureKind, str] = {
    ProxyFailureKind.NETWORK: "fail_network_delete_threshold",
    ProxyFailureKind.UNKNOWN: "fail_unknown_delete_threshold",
}

#: 清理任务真实删除的原因（顺序 = 分批 / 日志顺序）
CLEANUP_DELETE_KINDS: tuple[ProxyFailureKind, ...] = (
    ProxyFailureKind.NETWORK,
    ProxyFailureKind.UNKNOWN,
)

#: 入库时必须由代码补齐的「计数 / 时间」列。
#:
#: 上游只构造 ``ProxyTab(proxy=..., status=..., update_ts=..., score=..., add_ts=...)``，
#: 其余列在 ORM 实例上是 ``None``，而 ``sqlalchemy_model_2_dict`` 会把它们原样带进
#: INSERT 的 VALUES —— SQLAlchemy 对显式 ``None`` 渲染的是 ``NULL``，不会回退到
#: ``server_default``，于是 MySQL 报 1048（``Column 'fail_network_times' cannot be null``）。
#: 这里统一归一为 0，**不依赖 DB 默认值兜底**（DB 默认值只对「列未出现在 INSERT 中」生效）。
PROXY_TAB_ZERO_DEFAULT_COLUMNS: tuple[str, ...] = (
    "success_times",
    "fail_network_times",
    "fail_response_times",
    "fail_unknown_times",
    "quarantine_times",
    "fail_window_start_ts",
    "last_fail_ts",
    "last_success_ts",
)


def normalize_proxy_tab_insert_values(data_dict: dict) -> dict:
    """把 proxy_tab 入库行里的 ``None`` 计数 / 时间列归一为 0（原地修改并返回）。"""
    for column_name in PROXY_TAB_ZERO_DEFAULT_COLUMNS:
        if column_name in data_dict and data_dict[column_name] is None:
            data_dict[column_name] = 0
    return data_dict


def build_success_values(columns, now: int) -> dict:
    """成功时对计数列的更新值。

    ``success_times`` 的原有语义是「净成功次数」（正数 +1）；
    历史僵尸（负数）一旦探测成功直接复位为 0 —— 否则要连续成功十几次
    才能爬回非负，慢档探活永远追不上 137 万条存量。
    """
    current = func.coalesce(columns.success_times, 0)
    return {
        "success_times": case((current < 0, 0), else_=current + 1),
        "last_success_ts": now,
    }


def build_fail_counter_values(
    columns, kind: ProxyFailureKind, now: int, window_seconds: int
) -> dict:
    """失败时按 ``kind`` 分桶累加计数，并处理「窗口滚动」。

    计数含义是**当前窗口内**的失败次数：一旦距窗口起点超过
    ``window_seconds``，本次失败先把所有原因的计数清零再记 1，
    窗口起点更新为 ``now``。这样 ``fail_*_times`` 始终可解释为「近 N 天」。

    ``columns`` 只需要提供同名属性（``ProxyTab`` 类或单测里的 SQLite 表列）。
    """
    window_start = columns.fail_window_start_ts
    window_stale = or_(
        window_start.is_(None),
        window_start <= now - max(1, int(window_seconds)),
    )
    values: dict = {}
    for item_kind, column_name in FAIL_COUNTER_COLUMNS.items():
        column = getattr(columns, column_name)
        if item_kind is kind:
            values[column_name] = case(
                (window_stale, 1), else_=func.coalesce(column, 0) + 1
            )
        else:
            values[column_name] = case((window_stale, 0), else_=func.coalesce(column, 0))
    values["fail_window_start_ts"] = case(
        (window_stale, now), else_=window_start
    )
    values["last_fail_ts"] = now
    return values


def build_cleanup_candidate_condition(columns, kind: ProxyFailureKind, now: int, cfg):
    """构造某原因下的删除候选条件；不可删除的原因返回 ``None``。

    候选 = 窗口内该原因失败次数达阈值 + 窗口起点仍在有效期内
    + 窗口内没有成功记录 + 净成功次数为负（僵尸）。最后一条是保守约束：
    净成功仍为正的代理说明历史上成功多于失败，不因一个窗口内的波动被删。
    """
    threshold_field = _CLEANUP_THRESHOLD_FIELDS.get(kind)
    if threshold_field is None:
        return None
    threshold = max(1, int(getattr(cfg, threshold_field)))
    window_seconds = max(1, int(cfg.zombie_window_days)) * 86400
    counter = getattr(columns, FAIL_COUNTER_COLUMNS[kind])
    window_start = columns.fail_window_start_ts
    return and_(
        counter >= threshold,
        window_start.isnot(None),
        # 窗口起点必须严格晚于「now - 窗口长度」：与滚动时 <= 判定保持同一口径
        window_start > now - window_seconds,
        # 窗口内 success_total == 0：从未成功，或最后一次成功早于窗口起点
        or_(
            columns.last_success_ts.is_(None),
            columns.last_success_ts < window_start,
        ),
        func.coalesce(columns.success_times, 0) < ZOMBIE_SUCCESS_TIMES_MAX,
    )


class ProxyKeyLookup(BaseModel):
    """一轮抓取前对候选代理做的批量存在性 / 存活检查结果。

    用途：抓取一轮去重后常有 9 万条候选，逐条 ``get_proxy_by_key`` 要 9 万次查询；
    事先用 ``IN (...)`` 批量问一次（每 1000 条一批），后续入库只查内存。
    """

    existing: set[str] = Field(default_factory=set, description="库中已存在的代理串")
    alive: set[str] = Field(
        default_factory=set, description="已存在且未被判死（status=0 且非僵尸）的代理串"
    )

    def is_new(self, proxy_key: str) -> bool:
        return proxy_key not in self.existing

    def is_alive(self, proxy_key: str) -> bool:
        return proxy_key in self.alive


def to_proxy_key(proxy_info_dict: dict | str) -> str | None:
    """代理字典 / JSON 串 → 代理串。

    口径必须与 ``proxy_tab.computed_proxy_str`` 生成列一致（即代理 JSON 对象
    第一个 key 的 value），否则按串等值查不到任何行。
    """
    try:
        if isinstance(proxy_info_dict, str):
            proxy_info_dict = json.loads(proxy_info_dict)
        return get_scheme_ip_port_form_proxy_dict(proxy_info_dict)
    except Exception:
        return str(proxy_info_dict)


def _is_local_ipv6_proxy(proxy_key: str) -> bool:
    """判断代理串是否为「本地 IPv6 代理」（配置项 PROXY_SERVER / CONFIG.my_ipv6_addr）。

    它是配置项而不是代理池成员：**不写 proxy_db**（没有行可写）。
    注意：它不再豁免健康记账 —— 自建出口是一条固定出口，健康度按它所在的 /64
    前缀统计（见 ``ProxyHealth.proxy_prefix_of``），否则它会永不降权、永不冷却。
    """
    local = (CONFIG.my_ipv6_addr or "").strip().rstrip("/")
    return bool(local) and proxy_key.strip().rstrip("/") == local


def is_local_ipv6_proxy(proxy_key: str) -> bool:
    """只读判断：该代理串是否为本机自建出口（不写 proxy_db，但仍按前缀记账）。"""
    return _is_local_ipv6_proxy(proxy_key)



@dataclass(frozen=True)
class ProxyPickResult:
    """一次「按档位挑代理」的结果 + 诊断信息。

    ``blocked_by_prefix`` 是本次候选里因「前缀冷却 / 在途打满」被跳过的条数，
    ``task_excluded`` 是因「本任务内已失败」被跳过的条数：两者合计占比高说明
    **不是池子没货**，而是可用网段 / 本任务排除把候选压没了，上层据此扩大采样重抽。
    """

    proxy: ProxyTab | None
    candidates: int = 0
    blocked_by_prefix: int = 0
    task_excluded: int = 0
    gate_blocked: int = 0
    #: fast 档降级到了哪一级：""（未降级）/ "warm" / "cold"
    fallback_stage: str = ""

    @property
    def blocked_ratio(self) -> float:
        if not self.candidates:
            return 0.0
        return (self.blocked_by_prefix + self.task_excluded) / self.candidates

    @property
    def prefix_blocked_ratio(self) -> float:
        return self.blocked_ratio


@dataclass
class SelectionStats:
    """一次取代理的全链路诊断计数（供异常文案与扩样判定共用）。"""

    tier: str = ""
    candidates: int = 0
    task_excluded: int = 0
    prefix_blocked: int = 0
    gate_blocked: int = 0
    expanded: bool = False
    db_scanned: int = 0
    verified_samples: int = 0
    #: 「Redis 分档集合里有、MySQL 点查不到（已删 / 已置黑）」的脏成员数。
    #: 它们会被 ``forget_state`` 摘掉并换下一条候选，**不算**「没有可用代理」。
    stale_member: int = 0
    #: 本次取用的降级阶段：""（未降级）/ "warm" / "suspect" / "cold" / "degraded"。
    #: 直接取用 cold（未验证）时固定为 "cold"，日志里按 ``fallback_stage=`` 输出。
    fallback_stage: str = ""

    @property
    def blocked_ratio(self) -> float:
        if not self.candidates:
            return 0.0
        return (self.task_excluded + self.prefix_blocked) / self.candidates

    def absorb(self, result: ProxyPickResult) -> None:
        """合并一次候选批的挑取结果（多轮采样时累加）。"""
        self.candidates += result.candidates
        self.task_excluded += result.task_excluded
        self.prefix_blocked += result.blocked_by_prefix
        self.gate_blocked += result.gate_blocked
        if result.fallback_stage:
            self.fallback_stage = result.fallback_stage

    def merge(self, other: "SelectionStats") -> None:
        """合并另一份诊断（已验证取样 / DB 采样两条路径共用一份统计）。"""
        self.candidates += other.candidates
        self.task_excluded += other.task_excluded
        self.prefix_blocked += other.prefix_blocked
        self.gate_blocked += other.gate_blocked
        self.verified_samples += other.verified_samples
        self.db_scanned += other.db_scanned
        self.stale_member += other.stale_member
        self.expanded = self.expanded or other.expanded
        if other.fallback_stage:
            self.fallback_stage = other.fallback_stage

    def to_log_str(self) -> str:
        return (
            f"tier={self.tier} 候选={self.candidates} "
            f"fast闸门={self.gate_blocked} 段冷却={self.prefix_blocked} "
            f"本任务排除={self.task_excluded} "
            f"MySQL已不可用={self.stale_member} "
            f"扩大采样={'是' if self.expanded else '否'} "
            f"已验证取样={self.verified_samples} 扫描行={self.db_scanned}"
            f" fallback_stage={self.fallback_stage or '-'}"
        )


class _ColdPickQuota:
    """进程内「每分钟最多直接取用多少条 cold 代理」的滑动计数。

    为什么要限流：冷池（``status=0`` 且 ``success_times`` 为 NULL/0）在线上有
    58 万条，按 ``cold_probe_ratio`` 直接掺入业务请求后，不设上限等于用业务 QPS
    全速消耗同一批坏代理 —— 失败一次很快就换下一条，重试预算全花在冷代理上。
    每个进程（crawler / query 容器各一份）独立计数，分钟对齐即可，无需 Redis。
    """

    __slots__ = ("_minute", "_count")

    def __init__(self) -> None:
        self._minute = -1
        self._count = 0

    def allows(self, limit: int) -> bool:
        """``limit<=0`` 表示不限制；否则本分钟计数未达上限才允许再取。"""
        if limit <= 0:
            return True
        minute = int(time.time() // 60)
        if minute != self._minute:
            self._minute = minute
            self._count = 0
        return self._count < limit

    def note(self) -> None:
        self._count += 1

    @property
    def count(self) -> int:
        """本分钟已直接取用的 cold 条数（日志 / 观测用）。"""
        return self._count

    def reset(self) -> None:
        self._minute = -1
        self._count = 0


_cold_pick_quota = _ColdPickQuota()


class SQLHelperClass(SqlHelperBase):
    def __init__(self):
        mysql_db_url = CONFIG.database.MYSQL.proxy_db_URI
        # 爬虫专用连接池，设置 is_crawler=True
        super().__init__(mysql_db_url=mysql_db_url, is_crawler=True)
        self._lock = asyncio.Lock()
        self._underscore_spe_time = 24 * 3600  # 0分以下的无响应代理休眠时间
        self._412_sep_time = 2 * 3600  # 0分以上但是"-412"风控的代理休眠时间
        self.engine.dialect.supports_sane_rowcount = (
            False  # 避免了批量update报错stableData
        )
        # 首次运行加抖动：重启瞬间代理池复位 / 健康落盘会与所有爬虫的首批任务
        # 同时抢 MySQL 与事件循环（线上表现为启动后 HTTP 数分钟无响应）。
        jitter = max(0.0, CONFIG.crawler_runtime.startup_jitter_seconds)
        GLOBAL_SCHEDULER.add_job(
            self.refresh_proxy,
            "interval",
            seconds=600,
            next_run_time=datetime.datetime.now()
            + datetime.timedelta(seconds=random.uniform(0, jitter)),
            misfire_grace_time=600,
        )
        # 冷却中的代理需要持续回写 update_ts（心跳），否则 refresh_proxy 会在 2 小时后
        # 把它们复位成 status=0，风控层的 2~6h 冷却就白设了。周期取
        # PROXY_HEALTH__PERSIST_INTERVAL（默认 60s），远小于 refresh 的 2h 窗口。
        GLOBAL_SCHEDULER.add_job(
            self.flush_proxy_health,
            "interval",
            seconds=max(10, CONFIG.proxy_health.persist_interval),
            next_run_time=datetime.datetime.now()
            + datetime.timedelta(seconds=random.uniform(0, jitter)),
            misfire_grace_time=120,
        )
        # 取代理改为「MySQL 随机主键起点」，需要知道 id 范围；
        # 每 10 分钟的任务顺带刷新即可，这里只在首次为空时懒加载。
        self._proxy_id_range: tuple[int, int] | None = None
        self._proxy_id_range_ts: int = 0
        # 代理池概览的进程内缓存（见 PROXY_STATUS_CACHE_TTL_SECONDS）
        self._proxy_status_cache: ProxyStatusResp | None = None
        self._proxy_status_cache_ts: float = 0.0
        # 健康状态冷启动播种是否已做过（进程级，只做一次）
        self._health_bootstrapped: bool = False
        # 分档集合自愈（摘除「Redis 有 / MySQL 无」的脏成员）是否已做过（进程级）
        self._health_pruned: bool = False

    @log_sql_retry_wrapper()
    async def clear_unusable_proxy(self, dry_run: bool = False) -> dict[str, int]:
        """按「失败原因 + 时间窗口」分批清理僵尸代理（物理删行，口径保守）。

        判定（只在清理任务里执行，不影响取用）：

        - ``network``：近 ``zombie_window_days`` 天内 ``fail_network_times`` 达到
          ``fail_network_delete_threshold`` 且窗口内没有成功记录；
        - ``unknown``：同上，阈值 ``fail_unknown_delete_threshold``；
        - ``response``：**永不删除**（只降权 / 冷却）；
        - ``risk_control``（412/352）：**永不删除**，只保留前缀冷却。

        删除分两阶段：先按主键取一批候选（``clean_batch_size``），
        再在短事务里按主键删除，批间 sleep；单轮总量不超过
        ``clean_max_rows_per_run``。绝不一次 DELETE 全部候选。

        :param dry_run: 只统计各原因分组的候选行数并打日志，不删任何行。
        :return: ``{原因: 行数}``；dry-run 时是候选数，否则是本轮实际删除数。
        """
        cfg = CONFIG.proxy_health
        now = int(time.time())
        candidates = await self.count_cleanup_candidates(now)
        candidate_text = " / ".join(
            f"{kind} 候选 {candidates[kind]} 行" for kind in candidates
        )
        if dry_run:
            sql_log.warning(f"代理池清理 dry-run：{candidate_text}")
            return candidates

        # 返回 / 日志统一带四类原因：response / risk_control 恒为 0，
        # 用于每轮都能直接看到「风险类没有被误删」。
        deleted = {
            ProxyFailureKind.NETWORK.value: 0,
            ProxyFailureKind.RESPONSE.value: 0,
            ProxyFailureKind.RISK_CONTROL.value: 0,
            ProxyFailureKind.UNKNOWN.value: 0,
        }
        # 与 refresh_proxy / flush_proxy_health 的批量写互斥，避免顺着不同索引
        # 加锁形成 AB-BA 死锁；拿不到锁就跳过本轮（下一天再清）。
        token = await self._acquire_batch_write_lock()
        if token is None:
            sql_log.warning("proxy_tab 批量写正被健康心跳占用，本轮代理清理跳过")
            return deleted
        batch = max(1, int(cfg.clean_batch_size))
        max_rows = max(batch, int(cfg.clean_max_rows_per_run))
        sleep_seconds = max(0.0, float(cfg.clean_batch_sleep_seconds))
        total = 0
        try:
            while total < max_rows:
                round_deleted = 0
                for kind in CLEANUP_DELETE_KINDS:
                    if total >= max_rows:
                        break
                    limit = min(batch, max_rows - total)
                    ids = await self._select_cleanup_candidate_ids(kind, now, limit)
                    if not ids:
                        continue
                    removed = await self._delete_proxy_ids(ids)
                    deleted[kind.value] += removed
                    total += removed
                    round_deleted += removed
                    if removed > 0 and sleep_seconds > 0:
                        await asyncio.sleep(sleep_seconds)
                if round_deleted <= 0:
                    break
        finally:
            await self._release_batch_write_lock(token)

        remaining_zombie = await self.get_zombie_proxy_num()
        deleted_text = " / ".join(f"{kind} 删除 {count} 行" for kind, count in deleted.items())
        sql_log.warning(
            f"代理池清理：{candidate_text}；{deleted_text}；"
            f"本轮共删除 {total} 行，剩余 success_times<0 代理 {remaining_zombie} 条"
        )
        return deleted

    async def count_cleanup_candidates(self, now: int | None = None) -> dict[str, int]:
        """按原因统计删除候选行数（供 dry-run 与清理日志；不删任何行）。

        返回顺序固定为 ``network / response / risk_control / unknown``：
        其中 response 与 risk_control 按口径恒为 0（永不删除），
        写进结果是为了让日志能直接对照「风险类没有被误伤」。
        """
        ts = int(now if now is not None else time.time())
        counts = {
            ProxyFailureKind.NETWORK.value: 0,
            ProxyFailureKind.RESPONSE.value: 0,
            ProxyFailureKind.RISK_CONTROL.value: 0,
            ProxyFailureKind.UNKNOWN.value: 0,
        }
        for kind in ProxyFailureKind:
            cond = build_cleanup_candidate_condition(ProxyTab, kind, ts, CONFIG.proxy_health)
            if cond is None:
                continue
            sql = select(func.count(ProxyTab.proxy_id)).where(cond)
            async with self.async_session() as session:
                res = await session.execute(sql)
            counts[kind.value] = int(res.scalars().first() or 0)
        return counts

    async def _select_cleanup_candidate_ids(
        self, kind: ProxyFailureKind, now: int, limit: int
    ) -> list[int]:
        """取一批删除候选主键（按主键升序，走 ``ix_proxy_tab_fail_window``）。"""
        cond = build_cleanup_candidate_condition(ProxyTab, kind, now, CONFIG.proxy_health)
        if cond is None:
            return []
        sql = (
            select(ProxyTab.proxy_id)
            .where(cond)
            .order_by(ProxyTab.proxy_id)
            .limit(max(1, int(limit)))
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
        return [int(row) for row in res.scalars().all() if row is not None]

    async def _delete_proxy_ids(self, proxy_ids: list[int]) -> int:
        """按主键删除一批代理（短事务，单批行数由调用方控制）。"""
        if not proxy_ids:
            return 0
        async with self.async_session() as session:
            async with session.begin():
                res = await session.execute(
                    delete(ProxyTab).where(ProxyTab.proxy_id.in_(proxy_ids))
                )
        return int(res.rowcount or 0)

    async def get_zombie_proxy_num(self) -> int:
        """僵尸代理数量（用过但净失败）。只做观测，不参与删行决策。"""
        sql = select(func.count(ProxyTab.proxy_id)).where(
            func.coalesce(ProxyTab.success_times, 0) < ZOMBIE_SUCCESS_TIMES_MAX
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
        return res.scalars().first() or 0

    # ---------------- 方案 C：代理明细统一回 MySQL ----------------

    async def get_proxy_by_key(self, proxy_key: str) -> ProxyTab | None:
        """按代理串取整行。

        ``proxy_tab.computed_proxy_str`` 是持久化生成列且带索引，等值查走索引，
        单行毫秒级；这是方案 C 下读取代理明细的唯一入口。
        """
        if not proxy_key:
            return None
        sql = select(ProxyTab).where(ProxyTab.computed_proxy_str == proxy_key).limit(1)
        async with self.async_session() as session:
            res = await session.execute(sql)
        return res.scalars().first()

    async def lookup_proxy_keys(self, proxy_keys: list[str]) -> ProxyKeyLookup:
        """批量查询一批代理串是否已在库、是否仍可用（供一轮抓取做内存预筛）。

        只取三列（生成列 + status + success_times），每 1000 条一批走
        ``computed_proxy_str`` 索引，9 万条候选 ≈ 90 次查询，替代 9 万次单条查询。
        """
        lookup = ProxyKeyLookup()
        unique_keys = list(dict.fromkeys(k for k in proxy_keys if k))
        for start in range(0, len(unique_keys), DEFAULT_CHUNK_SIZE):
            chunk = unique_keys[start : start + DEFAULT_CHUNK_SIZE]
            sql = select(
                ProxyTab.computed_proxy_str,
                ProxyTab.status,
                ProxyTab.success_times,
            ).where(ProxyTab.computed_proxy_str.in_(chunk))
            async with self.async_session() as session:
                res = await session.execute(sql)
                for proxy_key, status, success_times in res.all():
                    if not proxy_key:
                        continue
                    lookup.existing.add(proxy_key)
                    if status == 0 and not is_zombie_success_times(success_times):
                        lookup.alive.add(proxy_key)
        return lookup

    async def get_proxies_by_keys(self, proxy_keys: list[str]) -> dict[str, ProxyTab]:
        """批量取整行（``computed_proxy_str`` 等值 / IN 走索引），只返回**仍可用**的行。

        供「从已验证分档取样」后回 MySQL 确认使用：一次 IN 查询，避免 N 次单行查询。
        """
        keys = [k for k in dict.fromkeys(proxy_keys) if k]
        if not keys:
            return {}
        sql = select(ProxyTab).where(
            ProxyTab.computed_proxy_str.in_(keys),
            ProxyTab.status == 0,
            or_(
                ProxyTab.success_times.is_(None),
                ProxyTab.success_times >= ZOMBIE_SUCCESS_TIMES_MAX,
            ),
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
        return {
            row.computed_proxy_str: row
            for row in res.scalars().all()
            if row is not None and row.computed_proxy_str
        }

    @log_sql_retry_wrapper()
    async def select_score_top_proxy(self) -> ProxyTab | None:
        """取分数最高的一条（不再经过 Redis zset）。"""
        sql = select(ProxyTab).order_by(ProxyTab.score.desc()).limit(1)
        async with self.async_session() as session:
            res = await session.execute(sql)
        return res.scalars().first()

    async def _get_proxy_id_range(self) -> tuple[int, int]:
        """``proxy_id`` 的 [min, max]，缓存 1 小时（随机起点要用）。"""
        now = int(time.time())
        if self._proxy_id_range and now - self._proxy_id_range_ts < 3600:
            return self._proxy_id_range
        sql = select(func.min(ProxyTab.proxy_id), func.max(ProxyTab.proxy_id))
        async with self.async_session() as session:
            res = await session.execute(sql)
            row = res.first()
        min_id, max_id = (row[0] or 0, row[1] or 0) if row else (0, 0)
        self._proxy_id_range = (int(min_id), int(max_id))
        self._proxy_id_range_ts = now
        return self._proxy_id_range

    async def _select_candidate_rows(
        self, start_id: int, limit: int, probe_zombie: bool = False
    ) -> list[ProxyTab]:
        """从随机主键起点往后取一批候选行（走 ``(proxy_id, status, ...)`` 索引）。

        为什么不用 ``ORDER BY RAND()``：线上实测 69 万可用行时 **2.3 秒/次**，
        每次业务请求都要等 2 秒，不可接受；``LIMIT 1 OFFSET 30万`` 也要 1.7 秒。
        这里用「随机主键起点 + ``ORDER BY proxy_id LIMIT N``」，实测 **14~18ms**，
        N 只取十几条（健康状态在 Redis，需要多取几条才能筛出合格代理），
        仍然是索引范围扫描，不排序、不全表扫。

        :param probe_zombie: 只取 ``success_times<0`` 的僵尸代理（slow 档按
            ``slow_zombie_probe_ratio`` 小比例探活，成功即把 success_times 复位为 0）。
            fast 档永远传 False —— 不得改变 fast 的取用语义。
        """
        if probe_zombie:
            success_filter = (
                func.coalesce(ProxyTab.success_times, 0) < ZOMBIE_SUCCESS_TIMES_MAX
            )
        else:
            success_filter = or_(
                ProxyTab.success_times.is_(None),
                ProxyTab.success_times >= ZOMBIE_SUCCESS_TIMES_MAX,
            )
        sql = (
            select(ProxyTab)
            .where(
                ProxyTab.proxy_id >= start_id,
                ProxyTab.status == 0,
                success_filter,
            )
            .order_by(ProxyTab.proxy_id)
            .limit(limit)
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
        # 过滤 None：单测 / 驱动返回的空行不应进入候选集（否则会在取 key 时炸）
        return [row for row in res.scalars().all() if row is not None]

    @staticmethod
    def _proxy_key_of(proxy_tab: ProxyTab) -> str:
        """取代理串（优先用生成列，避免再解析一次 JSON）。"""
        return proxy_tab.computed_proxy_str or to_proxy_key(proxy_tab.proxy) or ""

    async def _select_cold_candidate_rows(
        self, start_id: int, limit: int
    ) -> list[ProxyTab]:
        """从随机主键起点取一批 **cold（未验证）** 行：``status=0`` 且 ``success_times`` 为 NULL/0。

        与 ``_select_candidate_rows`` 的区别只在成功次数口径：这里只要「从未成功过」的行
        （线上冷池 ≈ 58 万条），供业务请求按 ``cold_probe_ratio`` 直接取用验证。
        取数方式一致：随机主键起点 + ``ORDER BY proxy_id LIMIT N`` 的索引范围扫描，
        不用 ``ORDER BY RAND()``（详见 ``_select_candidate_rows`` 的成本说明）。
        """
        sql = (
            select(ProxyTab)
            .where(
                ProxyTab.proxy_id >= start_id,
                ProxyTab.status == 0,
                or_(
                    ProxyTab.success_times.is_(None),
                    ProxyTab.success_times == ZOMBIE_SUCCESS_TIMES_MAX,
                ),
            )
            .order_by(ProxyTab.proxy_id)
            .limit(limit)
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
        return [row for row in res.scalars().all() if row is not None]

    async def _pick_cold_proxy_direct(
        self,
        tier: ProxyTier,
        min_id: int,
        max_id: int,
        *,
        allow_cold_probe: bool,
        exclude_keys: frozenset[str] | set[str],
        exclude_prefixes: frozenset[str],
    ) -> ProxyTab | None:
        """业务请求按 ``cold_probe_ratio`` 直接取一条 cold 代理（成功即升 hot）。

        这是「非独立探活」路径：cold 不再只能由专门的探活任务带进请求，业务请求本身
        按比例直接从 MySQL 冷池随机取一条未验证代理 —— 成功后走 ``record_success``
        （一次成功即 hot），失败走现有的 ``_failure_transition`` 降档 / 淘汰，
        与池内其它代理的记账口径完全一致。

        闸门（顺序即短路顺序）：

        1. 只在 ``allow_cold_probe=True`` 时生效（``RequestConf.allow_cold_probe`` 或
           ``PROXY_HEALTH__COLD_PROBE_ENABLED``），默认关闭；
        2. **不影响 fast 档**：fast 保持严格准入（EWMA + 冷却 + 在途），不从这里取；
        3. ``cold_probe_ratio`` 抽签不过就回已验证池；
        4. 单任务最多一条（``ProxyAttemptState.cold_used``），避免重试预算连续被 cold 吃掉；
        5. 每进程每分钟最多 ``cold_pick_per_minute`` 条，避免同一批坏代理被全速消耗。
        """
        if not allow_cold_probe or tier is ProxyTier.FAST:
            return None
        cfg = CONFIG.proxy_health
        ratio = max(0.0, min(1.0, float(cfg.cold_probe_ratio)))
        if ratio <= 0 or random.random() >= ratio:
            return None
        attempt = current_attempt_state()
        if attempt is not None and attempt.cold_used:
            # 单任务最多换一次 cold：已经赌过一条，本次回到已验证池 / 正常车道
            return None
        if not _cold_pick_quota.allows(int(cfg.cold_pick_per_minute)):
            sql_log.debug(
                f"cold 直接取用已达每分钟上限（{cfg.cold_pick_per_minute} 条，"
                f"tier={tier.value}），本次改用已验证池"
            )
            return None
        batch = max(1, cfg.candidate_batch)
        rows: list[ProxyTab] = []
        for _ in range(max(1, cfg.pick_attempts)):
            rows = await self._select_cold_candidate_rows(
                random.randint(min_id, max_id), batch
            )
            if rows:
                break
        if not rows:
            return None
        keys = [self._proxy_key_of(row) for row in rows]
        prefixes = [proxy_prefix_of(key) for key in keys]
        snapshot = await proxy_health_store.read_selection_state(
            keys, prefixes, excluded_prefixes=exclude_prefixes
        )
        now = int(time.time())
        candidates: list[ProxyTab] = []
        for row, key, prefix in zip(rows, keys, prefixes):
            if not key or key in exclude_keys:
                continue
            # cold 行同样不得落在「在途打满 / 风控冷却中」的网段上
            if not snapshot.prefix_allows(prefix, now, enforce_health=True):
                continue
            candidates.append(row)
        if not candidates:
            return None
        proxy = random.choice(candidates)
        _cold_pick_quota.note()
        if attempt is not None:
            attempt.note_cold_used()
        sql_log.info(
            f"event=proxy_pick fallback_stage=cold tier={tier.value} "
            f"proxy={self._proxy_key_of(proxy)} "
            f"ratio={ratio:g} 本分钟已取={_cold_pick_quota.count}"
            f"/{cfg.cold_pick_per_minute or '不限'} 扫描行={len(rows)}"
        )
        return proxy

    async def _pick_proxy_by_tier(
        self,
        rows: list[ProxyTab],
        tier: ProxyTier,
        exclude_prefixes: frozenset[str] = frozenset(),
        exclude_keys: frozenset[str] | set[str] = frozenset(),
    ) -> ProxyTab | None:
        """``_pick_proxy_by_tier_detailed`` 的简版（只返回代理，供测试 / 老调用点使用）。"""
        result = await self._pick_proxy_by_tier_detailed(
            rows, tier, exclude_prefixes=exclude_prefixes, exclude_keys=exclude_keys
        )
        return result.proxy

    async def _pick_proxy_by_tier_detailed(
        self,
        rows: list[ProxyTab],
        tier: ProxyTier,
        exclude_prefixes: frozenset[str] = frozenset(),
        exclude_keys: frozenset[str] | set[str] = frozenset(),
        allow_cold_probe: bool = False,
    ) -> ProxyPickResult:
        """在一批候选行里按档位挑一条，并返回诊断信息。

        - **前缀闸门（先过）**：fast 档看「同 /64、/24 冷却 / 在途打满」；
          slow 档只排除「本任务已失败过的网段」（段级冷却/在途只记账）；
        - ``exclude_keys``：本任务内已失败的代理串。**必须在这里计数**而不是在
          查询前提前过滤，否则 ``candidates`` / 扩样比例会把它们算丢
          （线上 fast 空池时「候选全被排除」却永远触发不了扩样）；
        - ``fast``：优先「未冷却 + EWMA 达标 + 在途未打满」；取不到时**分级降级**
          （warm → cold 探测），而不是直接抛「没有可用代理」——
          线上 24h 里 176 次 fast 空池，绝大多数是「自建出口 -352 冷却 + 可用网段被
          前缀冷却压到接近 0」，此时用 warm/cold 兜底远比让整条车道停摆划算；
        - ``slow``（免费池默认车道）：地址冷却**优先规避但不空池**（全在冷却时回退到
          最快解冻的候选），EWMA / 段级冷却 / 段级在途 / dead 只记账与排序
          （开关见 ``ProxyHealthConfig.slow_skip_*``）；
        - **状态优先序：hot → warm → suspect**；``cold``（无健康记录 = 未验证）
          只有 ``allow_cold_probe=True``（显式探活）时才进入候选。
          池内 99.6% 的行都是 cold，随机取用等于让业务流量替代理池做验证
          （2026-12-02：usable 48 万 / hot 22 条，业务请求成功率 0）。
        """
        keys = [self._proxy_key_of(row) for row in rows]
        prefixes = [proxy_prefix_of(key) for key in keys]
        snapshot = await proxy_health_store.read_selection_state(
            keys, prefixes, excluded_prefixes=exclude_prefixes
        )
        now = int(time.time())
        cfg = CONFIG.proxy_health
        # fast 档必须过段级闸门；slow 档默认只排除「本任务内失败过的网段」
        enforce_prefix_health = (
            tier is ProxyTier.FAST or cfg.slow_skip_cooled_prefix
        )

        scored: list[tuple[ProxyTab, str, ProxyHealthRecord, int]] = []
        blocked_by_prefix = 0
        task_excluded = 0
        for row, key, prefix in zip(rows, keys, prefixes):
            if key and key in exclude_keys:
                # 先判任务级排除：它的前缀通常也在 exclude_prefixes 里，
                # 反过来判会把「本任务排除」误记成「段冷却」。
                task_excluded += 1
                continue
            if not snapshot.prefix_allows(
                prefix, now, enforce_health=enforce_prefix_health
            ):
                blocked_by_prefix += 1
                continue
            record = snapshot.address.records.get(key) or seed_health_record(
                row.success_times, row.score
            )
            scored.append((row, key, record, snapshot.address_in_flight.get(key)))
        if blocked_by_prefix or task_excluded:
            sql_log.debug(
                f"本次候选 {len(rows)} 条：段冷却 / 在途挡掉 {blocked_by_prefix} 条、"
                f"本任务已失败排除 {task_excluded} 条（tier={tier.value}）"
            )

        if tier is ProxyTier.FAST:
            fast_candidates = [
                item
                for item in scored
                if proxy_health_store.is_fast_eligible(item[2], item[3], now)
            ]
            gate_blocked = len(scored) - len(fast_candidates)
            if fast_candidates:
                return ProxyPickResult(
                    proxy=random.choice(fast_candidates)[0],
                    candidates=len(rows),
                    blocked_by_prefix=blocked_by_prefix,
                    task_excluded=task_excluded,
                    gate_blocked=gate_blocked,
                )
            degraded = self._fast_degrade(scored, now, allow_cold_probe=allow_cold_probe)
            if degraded is not None:
                proxy, stage = degraded
                return ProxyPickResult(
                    proxy=proxy,
                    candidates=len(rows),
                    blocked_by_prefix=blocked_by_prefix,
                    task_excluded=task_excluded,
                    gate_blocked=gate_blocked,
                    fallback_stage=stage,
                )
            sql_log.debug(
                f"fast 档本次候选 {len(rows)} 条均不达标"
                f"（需 ewma>={cfg.fast_min_ewma}、未冷却、在途<{cfg.fast_max_in_flight}；"
                f"warm/cold 兜底也未命中；fast 闸门挡掉 {gate_blocked} 条）"
            )
            return ProxyPickResult(
                proxy=None,
                candidates=len(rows),
                blocked_by_prefix=blocked_by_prefix,
                task_excluded=task_excluded,
                gate_blocked=gate_blocked,
            )

        # slow 档：地址冷却**优先规避**（412/352 保护），但绝不因为「全在冷却」而空池。
        # 状态优先序 hot → warm → suspect；cold（未验证）只在显式探活时参与。
        # EWMA / 段级冷却 / 段级在途 / dead 只记账与排序，不参与过滤。
        fresh = [
            item
            for item in scored
            if not (cfg.slow_skip_cooled_address and item[2].is_cooling(now))
            and not (cfg.slow_skip_dead and item[2].state is ProxyHealthState.DEAD)
        ]
        verified = [
            item for item in fresh if item[2].state is not ProxyHealthState.COLD
        ]
        unverified = [
            item for item in fresh if item[2].state is ProxyHealthState.COLD
        ]
        usable = verified if verified else (unverified if allow_cold_probe else [])
        if not usable:
            # 回退时优先「最快解冻」的候选项（dead 排最后）；cold 仍然受
            # ``allow_cold_probe`` 约束 —— 冷却中的未验证代理既不可信又要再赌一次。
            fallback_pool = [
                item
                for item in scored
                if item[2].state is not ProxyHealthState.COLD or allow_cold_probe
            ]
            if fallback_pool:
                usable = sorted(
                    fallback_pool,
                    key=lambda item: (
                        item[2].state is ProxyHealthState.DEAD,
                        item[2].remaining_cooldown(now),
                    ),
                )[:3]
                sql_log.debug(
                    f"slow 档候选 {len(scored)} 条全部在冷却 / dead，回退使用其中"
                    f"{len(usable)} 条最快解冻的候选（取到代理优先于规避冷却；"
                    f"tier={tier.value}）"
                )
        if not usable:
            return ProxyPickResult(
                proxy=None,
                candidates=len(rows),
                blocked_by_prefix=blocked_by_prefix,
                task_excluded=task_excluded,
            )
        # 显式探活：按比例把 cold / suspect 掺进来，用来把新代理「养」成 hot
        if allow_cold_probe and random.random() < cfg.cold_probe_ratio:
            probes = [
                item
                for item in usable
                if item[2].state
                in (
                    ProxyHealthState.COLD,
                    ProxyHealthState.SUSPECT,
                    ProxyHealthState.WARM,
                )
            ]
            if probes:
                return ProxyPickResult(
                    proxy=random.choice(probes)[0],
                    candidates=len(rows),
                    blocked_by_prefix=blocked_by_prefix,
                    task_excluded=task_excluded,
                    fallback_stage="cold",
                )
        # 严格优先序：hot → warm → suspect（suspect 只降级、不直接排除，
        # 它是「连续失败到阈值、但仍可能恢复」的那一档，slow 档允许低频复用）
        for state, stage in (
            (ProxyHealthState.HOT, ""),
            (ProxyHealthState.WARM, "warm"),
            (ProxyHealthState.SUSPECT, "suspect"),
        ):
            bucket = [item for item in usable if item[2].state is state]
            if bucket:
                return ProxyPickResult(
                    proxy=random.choice(bucket)[0],
                    candidates=len(rows),
                    blocked_by_prefix=blocked_by_prefix,
                    task_excluded=task_excluded,
                    fallback_stage=stage,
                )
        return ProxyPickResult(
            proxy=random.choice(usable)[0],
            candidates=len(rows),
            blocked_by_prefix=blocked_by_prefix,
            task_excluded=task_excluded,
            fallback_stage="cold" if allow_cold_probe else "degraded",
        )

    def _fast_degrade(
        self,
        scored: list[tuple[ProxyTab, str, ProxyHealthRecord, int]],
        now: int,
        allow_cold_probe: bool = False,
    ) -> tuple[ProxyTab, str] | None:
        """fast 档取不到「达标」代理时的分级降级：warm → cold 探测。

        只降级到「未冷却 + 在途未打满」的候选：坏出口已经在健康状态里被扣分了，
        这里放宽的只是 EWMA 门槛（历史成功率略低于 0.9 的老代理），而不是冷却闸门。
        返回 ``(代理行, 降级阶段)``，阶段用于日志与 ``fallback_stage`` 观测。

        ``cold``（无健康记录）降级只在 ``allow_cold_probe=True`` 时可用：
        未验证代理必须显式探活，不能靠 fast 车道被动带进来。
        """
        cfg = CONFIG.proxy_health
        max_in_flight = max(1, cfg.fast_max_in_flight)
        if cfg.fast_fallback_to_warm:
            warm = [
                item
                for item in scored
                if item[2].state is ProxyHealthState.WARM
                and not item[2].is_cooling(now)
                and item[3] < max_in_flight
            ]
            if warm:
                sql_log.debug(
                    f"fast 档无达标代理，降级到 warm 兜底（{len(warm)} 条候选）"
                )
                return random.choice(warm)[0], "warm"
        if allow_cold_probe and cfg.fast_fallback_to_cold:
            cold = [
                item
                for item in scored
                if item[2].state in (ProxyHealthState.COLD, ProxyHealthState.SUSPECT)
                and not item[2].is_cooling(now)
                and item[3] < max_in_flight
            ]
            if cold:
                sql_log.debug(
                    f"fast 档无达标代理，降级到 cold 探测（{len(cold)} 条候选）"
                )
                return random.choice(cold)[0], "cold"
        return None

    async def select_random_proxy(
        self,
        tier: ProxyTier = ProxyTier.FAST,
        exclude: frozenset[str] | set[str] | None = None,
        allow_cold_probe: bool = False,
    ) -> ProxyTab | None:
        """按档位从 MySQL 随机取一条可用代理（只返回代理，兼容老调用点）。"""
        proxy, _ = await self.select_random_proxy_detailed(
            tier=tier, exclude=exclude, allow_cold_probe=allow_cold_probe
        )
        return proxy

    async def select_random_proxy_detailed(
        self,
        tier: ProxyTier = ProxyTier.FAST,
        exclude: frozenset[str] | set[str] | None = None,
        allow_cold_probe: bool = False,
    ) -> tuple[ProxyTab | None, SelectionStats]:
        """按档位从 MySQL 随机取一条可用代理，并返回**全链路诊断计数**。

        :param tier: ``slow`` 地址冷却优先规避、但全在冷却时回退（不空池），
            EWMA / 段级冷却 / 段级在途 / dead 只记账与排序
            （见 ``ProxyHealthConfig.slow_skip_*``）；``fast`` 保持严格准入
            （EWMA + 冷却 + 在途）。两档的状态优先序都是 hot → warm → suspect。
        :param exclude: 本次任务已失败的代理串（换代理用）。这里会**按其前缀归并**：
            同 /64、/24 内换地址不重试（风控按段聚合）。两个档位都会排除它。
        :param allow_cold_probe: 显式探活：允许把 cold（无健康记录 = 未验证）代理
            放进本次请求。默认 False —— 池内 99.6% 的行都是 cold，
            业务流量不该替代理池做验证（2026-12-02 事故）。置 True 后按
            ``cold_probe_ratio`` 直接从 MySQL 冷池取（``_pick_cold_proxy_direct``）：
            成功一次即升 hot，失败按现有降档淘汰；受
            ``cold_pick_per_minute`` 与「单任务一条」约束，且 fast 档不参与。

        ``SelectionStats`` 里分别记录「本任务排除 / 段冷却 / fast 闸门」挡掉的条数：
        任务级排除**不再在查询前提前过滤**，否则会从 ``candidates`` 与扩样比例里消失。
        """
        min_id, max_id = await self._get_proxy_id_range()
        cfg = CONFIG.proxy_health
        stats = SelectionStats(tier=tier.value)
        if max_id <= 0:
            return None, stats
        excluded = exclude or frozenset()
        # 失败代理 → 失败前缀：同段内换地址对风控没有意义，整段跳过
        excluded_prefixes = frozenset(
            prefix for prefix in (proxy_prefix_of(k) for k in excluded) if prefix
        )
        batch = max(1, cfg.candidate_batch)
        attempts = max(1, cfg.pick_attempts)

        # 第零步（只在不 fast、且开了 cold 探活时）：按 ``cold_probe_ratio`` 直接从
        # MySQL 冷池取一条未验证代理。必须在「已验证分档取样」之前 —— 那一步一旦命中
        # 就 return（``select_random_proxy_detailed`` 的历史早退），后面的 cold 掺入分支
        # 永远不可达，冷池 58 万条就一条也用不上（2026-12-13 生产现场）。
        cold = await self._pick_cold_proxy_direct(
            tier,
            min_id,
            max_id,
            allow_cold_probe=allow_cold_probe,
            exclude_keys=excluded,
            exclude_prefixes=excluded_prefixes,
        )
        if cold is not None:
            stats.fallback_stage = "cold"
            return cold, stats

        # 第一步：从「已验证分档集合」（hot → warm → suspect）直接取样。
        # 代理池 68 万行里已验证的只有几千条，随机主键起点几乎抽不到（实测 80 次中 1 次），
        # 不先从这里取，就等于「名义上优先好代理、实际全用冷代理」。
        verified, vstats = await self._pick_from_verified_pool_detailed(
            tier, excluded, excluded_prefixes
        )
        stats.merge(vstats)
        if verified is not None:
            return verified, stats
        # 8 条已验证取样全被挡 → 允许扩样一次（否则 fast 空池只能等下一轮）
        if (
            tier is ProxyTier.FAST
            and vstats.candidates > 0
            and vstats.blocked_ratio >= cfg.prefix_block_expand_ratio
            and vstats.candidates < cfg.candidate_batch_max
        ):
            expanded_size = min(
                cfg.candidate_batch_max,
                max(cfg.verified_sample * 2, vstats.candidates * 2),
            )
            verified, v2 = await self._pick_from_verified_pool_detailed(
                tier, excluded, excluded_prefixes, sample_size=expanded_size
            )
            v2.expanded = True
            stats.merge(v2)
            sql_log.debug(
                f"已验证取样 {vstats.candidates} 条全部被挡"
                f"（段冷却 {vstats.prefix_blocked} / 本任务排除 {vstats.task_excluded}），"
                f"扩大取样到 {expanded_size} 条"
            )
            if verified is not None:
                return verified, stats

        # 分档集合里一条都没有 = Redis 还没播种（进程刚起 / Redis 被清空）：
        # 这时允许用随机采样做一次**冷启动兜底**，否则整条车道会一直「无候选」，
        # 而播种是后台任务，等它完成前完全取不到代理更糟。
        cold_bootstrap = vstats.verified_samples <= 0
        if cold_bootstrap:
            # 分档集合为空（Redis 刚起 / 被清空 / 明细全部过期）：懒触发一次播种，
            # 让 hot/warm 名单尽快可用，业务请求不必长期靠冷启动采样兜底。
            self._ensure_health_bootstrapped()
        if not allow_cold_probe and not cold_bootstrap and tier is not ProxyTier.FAST:
            # slow 档（爬虫默认车道）未验证代理不得进入业务请求：直接判「无候选」，
            # 让上层快速失败 / 等池子恢复，而不是拿 99.6% 的 cold 行去赌。
            # fast 档仍保留随机采样：它的准入闸门（EWMA + 冷却 + 在途）本身就会
            # 把 cold 挡在外面，采样只是给「Redis 分档集合漏掉的好代理」留一条兜底。
            sql_log.debug(
                f"已验证分档（hot/warm/suspect）本次无合格候选，且未开显式探活："
                f"不使用 cold 代理（tier={tier.value}，{stats.to_log_str()}）"
            )
            return None, stats
        effective_cold_probe = bool(allow_cold_probe or cold_bootstrap)

        fetched_any = False
        # 自适应采样：当候选里「被前缀冷却 / 在途打满 / 本任务排除」挡掉的比例很高时，
        # 说明不是池子没货，而是**可用网段 / 本任务排除**把候选压没了。
        # 此时把候选批翻倍、轮次 +1 再抽，而不是直接判定「无合格代理」。
        attempts_left = attempts
        current_batch = batch
        while attempts_left > 0:
            attempts_left -= 1
            # 每次都从随机主键起点取一批：健康状态在 Redis，单条太容易筛空
            start_id = random.randint(min_id, max_id)
            # slow 档按比例掺入僵尸代理探活（success_times<0）：
            # 不探活的话它们永远不失败、永远到不了删除阈值，137 万条存量无法重新分类。
            # fast 档永远不取僵尸（probe_zombie=False），取用语义保持不变。
            probe_zombie = (
                tier is ProxyTier.SLOW
                and random.random() < cfg.slow_zombie_probe_ratio
            )
            rows = await self._select_candidate_rows(
                start_id, current_batch, probe_zombie=probe_zombie
            )
            stats.db_scanned += len(rows)
            if rows:
                fetched_any = True
            result = await self._pick_proxy_by_tier_detailed(
                rows,
                tier,
                exclude_prefixes=excluded_prefixes,
                exclude_keys=excluded,
                allow_cold_probe=effective_cold_probe,
            )
            stats.absorb(result)
            if result.proxy is not None:
                return result.proxy, stats
            if (
                not stats.expanded
                and tier is ProxyTier.FAST
                and current_batch < cfg.candidate_batch_max
                and result.candidates > 0
                and result.blocked_ratio >= cfg.prefix_block_expand_ratio
            ):
                stats.expanded = True
                current_batch = min(cfg.candidate_batch_max, current_batch * 2)
                attempts_left = max(attempts_left, 1)
                sql_log.debug(
                    f"fast 候选 {result.candidates} 条中段冷却 {result.blocked_by_prefix} 条 / "
                    f"本任务排除 {result.task_excluded} 条"
                    f"（比例 {result.blocked_ratio:.0%}），"
                    f"扩大采样到 {current_batch} 条重抽"
                )
        if not fetched_any:
            # 所有随机起点都落在「末段空洞」（id 已被删干净）之后的兜底：从头取一批
            rows = await self._select_candidate_rows(min_id, max(current_batch, batch))
            stats.db_scanned += len(rows)
            result = await self._pick_proxy_by_tier_detailed(
                rows,
                tier,
                exclude_prefixes=excluded_prefixes,
                exclude_keys=excluded,
                allow_cold_probe=effective_cold_probe,
            )
            stats.absorb(result)
            if result.proxy is not None:
                return result.proxy, stats
        if tier is ProxyTier.FAST:
            # fast 档取不到：可能是 Redis 刚清空（还没播种）。懒触发一次播种，
            # 这样即使调度器没跑（开发环境 IS_DEV=1），fast 车道也不会长期空池。
            self._ensure_health_bootstrapped()
        sql_log.debug(f"本次未取到代理：{stats.to_log_str()}")
        return None, stats

    async def _pick_from_verified_pool(
        self,
        tier: ProxyTier,
        exclude: frozenset[str] | set[str],
        exclude_prefixes: frozenset[str] = frozenset(),
        sample_size: int | None = None,
    ) -> ProxyTab | None:
        """兼容老调用点：只返回代理。"""
        proxy, _ = await self._pick_from_verified_pool_detailed(
            tier, exclude, exclude_prefixes, sample_size=sample_size
        )
        return proxy

    async def _pick_from_verified_pool_detailed(
        self,
        tier: ProxyTier,
        exclude: frozenset[str] | set[str],
        exclude_prefixes: frozenset[str] = frozenset(),
        sample_size: int | None = None,
        _resample_left: int = 2,
    ) -> tuple[ProxyTab | None, SelectionStats]:
        """从「已验证分档」（hot → warm → suspect）里取样，并返回诊断计数。

        为什么不能只靠随机主键起点：已验证代理只占池子的极小比例（实测几千 / 68 万），
        32 行候选里出现一条的概率约 0.4%，相当于「名义上优先、实际上全用冷代理」。
        分档集合（``SRANDMEMBER``）才是可枚举的好代理名单，取样是 O(count)。

        取样后要回 MySQL 做一次点查（``computed_proxy_str`` 有索引）：
        Redis 只是缓存，MySQL 才是「这行还能不能用」的真相。
        已经被删 / 被置黑的成员**先摘掉、再从剩余候选里抽**（并计入
        ``stats.stale_member``）：脏成员只代表「簿记脏数据」，不代表池子没货。

        另外按**前缀**再过一遍：hot 集合里常有几十条落在同一个 `/24` 上，
        整段被风控时它们会一起失效（实测单 /24 最多 108 条），必须按段去重。
        段级闸门只对 fast 档强制（或 slow 显式打开 ``slow_skip_cooled_prefix``）；
        slow 档默认只排除「本任务内失败过的网段」，与老版本口径一致。
        """
        cfg = CONFIG.proxy_health
        stats = SelectionStats(tier=tier.value)
        enforce_prefix_health = (
            tier is ProxyTier.FAST or cfg.slow_skip_cooled_prefix
        )
        # 状态优先序 hot → warm → suspect：suspect 只对 slow 档有意义
        # （fast 档 EWMA 门槛本来就会把它挡在外面，抽样里带上只会浪费名额）
        states = (ProxyHealthState.HOT, ProxyHealthState.WARM)
        if tier is not ProxyTier.FAST:
            states = (*states, ProxyHealthState.SUSPECT)
        sample_count = max(1, int(sample_size or cfg.verified_sample))
        raw_keys = await proxy_health_store.sample_state_keys(states, sample_count)
        stats.candidates = len(raw_keys)
        stats.verified_samples = len(raw_keys)
        if not raw_keys:
            return None, stats
        keys = [key for key in raw_keys if key not in exclude]
        stats.task_excluded = len(raw_keys) - len(keys)
        if not keys:
            return None, stats

        prefixes = [proxy_prefix_of(key) for key in keys]
        snapshot = await proxy_health_store.read_selection_state(
            keys, prefixes, excluded_prefixes=exclude_prefixes
        )
        now = int(time.time())
        stale: list[str] = []
        candidates: list[tuple[str, ProxyHealthRecord]] = []
        cooling: list[tuple[str, ProxyHealthRecord]] = []
        for key, prefix in zip(keys, prefixes):
            record = snapshot.address.records.get(key)
            if record is None:
                # 分档集合里有、明细已过期：属于残留，清掉
                stale.append(key)
                continue
            if not snapshot.prefix_allows(
                prefix, now, enforce_health=enforce_prefix_health
            ):
                stats.prefix_blocked += 1
                continue
            if tier is ProxyTier.FAST:
                if not proxy_health_store.is_fast_eligible(
                    record, snapshot.address_in_flight.get(key), now
                ):
                    stats.gate_blocked += 1
                    continue
            elif cfg.slow_skip_cooled_address and not proxy_health_store.is_slow_eligible(
                record, now
            ):
                # slow 档默认优先规避冷却，但全命中时不空池（见下面的回退）
                cooling.append((key, record))
                continue
            candidates.append((key, record))
        if stale:
            await asyncio_gather(
                *[proxy_health_store.forget_state(key) for key in stale], log=sql_log
            )
        if not candidates and cooling and tier is not ProxyTier.FAST:
            candidates = sorted(cooling, key=lambda item: item[1].remaining_cooldown(now))[:3]
            sql_log.debug(
                f"slow 档已验证分档 {len(cooling)} 条全部在冷却，回退使用其中"
                f"{len(candidates)} 条最快解冻的候选"
            )
        if not candidates and stale and _resample_left > 0:
            # 抽到的成员全是「明细已过期」的残留（分档集合与明细不同步）：
            # 清掉后立即重抽，避免把「簿记残留」误判成「池子没货」。
            return await self._pick_from_verified_pool_detailed(
                tier,
                exclude,
                exclude_prefixes,
                sample_size=sample_size,
                _resample_left=_resample_left - 1,
            )
        if not candidates and len(stale) >= 3:
            # 连续几轮抽到的**全部**是残留（>=3 条，排除单条脏数据）：分档簿记不可用，
            # 而不是「代理都不可用」。把 verified_samples 归零 = 让调用方走冷启动
            # 播种 + 采样自愈（boot 会把 MySQL 里真正成功过的代理写回 warm 集合）。
            stats.verified_samples = 0
        if not candidates:
            return None, stats

        # Redis 只是缓存，MySQL 才是「这行还能不能用」的真相：一次 IN 点查确认整批候选
        # （最多 ``verified_sample`` 条，走 ``computed_proxy_str`` 索引）。
        # 缺行 = 脏成员（被删 / 被置黑 / 自建出口被误记）：forget_state 摘除后
        # **继续从剩余候选里抽**，绝不能把一条簿记脏数据判成「没有可用代理」——
        # 2026-12-07 GET_OTHERS_LOT_DYN 每轮池级失败的根因就是这里 return None。
        rows = await self.get_proxies_by_keys([key for key, _ in candidates])
        alive = [(key, record) for key, record in candidates if key in rows]
        stale_members = [key for key, _ in candidates if key not in rows]
        if stale_members:
            stats.stale_member += len(stale_members)
            await asyncio_gather(
                *[proxy_health_store.forget_state(key) for key in stale_members],
                log=sql_log,
            )
            sql_log.warning(
                f"已验证分档里有 {len(stale_members)} 条成员在 MySQL 已不可用"
                f"（Redis 脏成员），已从 hot/warm/suspect 摘除并换下一条候选："
                f"{', '.join(stale_members[:5])}"
                f"{' …' if len(stale_members) > 5 else ''}"
            )
        if not alive:
            # 抽到的候选全是脏成员：按预算重抽（分档集合可能还留着别的残留），
            # 仍为空才判「本次无候选」，由调用方决定是否走随机采样兜底。
            # 注意**不能**把 verified_samples 归零：那会让 slow 档转去用 cold 代理，
            # 放大 2026-12-02 事故的口子。
            if _resample_left > 0:
                proxy, sub_stats = await self._pick_from_verified_pool_detailed(
                    tier,
                    exclude,
                    exclude_prefixes,
                    sample_size=sample_size,
                    _resample_left=_resample_left - 1,
                )
                stats.merge(sub_stats)
                return proxy, stats
            return None, stats

        # 状态优先序 hot → warm → suspect；同档内按 EWMA 加权（成功率越高的越先抽到，
        # 但不会把流量全压在少数几条上）
        chosen_pool: list[tuple[str, ProxyHealthRecord]] = []
        for state in (
            ProxyHealthState.HOT,
            ProxyHealthState.WARM,
            ProxyHealthState.SUSPECT,
        ):
            chosen_pool = [item for item in alive if item[1].state is state]
            if chosen_pool:
                break
        if not chosen_pool:
            chosen_pool = alive
        weights = [max(0.05, record.ewma_success) for _, record in chosen_pool]
        chosen_key = random.choices(
            [key for key, _ in chosen_pool], weights=weights, k=1
        )[0]
        return rows[chosen_key], stats

    def _ensure_health_bootstrapped(self) -> None:
        """首次需要时触发一次健康状态播种（后台任务，不阻塞请求）。"""
        if self._health_bootstrapped:
            return
        # 先置位再起任务：并发请求同时失败时只播种一次
        self._health_bootstrapped = True
        try:
            asyncio.create_task(self._bootstrap_health_quietly())
        except RuntimeError as e:  # 没有运行中的事件循环（同步脚本入口）
            sql_log.warning(f"没有可用事件循环，跳过健康状态播种：{e}")

    async def _bootstrap_health_quietly(self) -> None:
        try:
            await self.bootstrap_proxy_health()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 后台播种失败不能影响请求路径
            sql_log.exception(f"健康状态播种失败：{type(e).__name__} {e}")

    @log_sql_retry_wrapper()
    async def select_proxy(
        self,
        mode: Literal["single", "all", "rand"] = "single",
        channel="bili",
        tier: ProxyTier = ProxyTier.FAST,
        exclude: frozenset[str] | set[str] | None = None,
    ) -> ProxyTab | List[ProxyTab] | None:
        """
        选择一个可用的代理
        :param channel:
        :param mode: single 就选择分数最高的未被风控的代理 默认是rand，改成single之后从分数最高的代理开始用，这样获取响应特别快
        :param tier: 代理档位（fast=只用已验证的；slow=允许掺 cold 探测）
        :param exclude: 本次任务内已失败的代理串
        :return:[{...}, {...}] proxy_dict
        """
        if mode == "rand":
            # MySQL 随机（随机主键起点，实测 ~15ms）；不再经过 Redis zset。
            # 注意：不能用这里的 `ORDER BY RAND()` 分支，69 万可用行时 2.3s/次。
            return await self.select_random_proxy(tier=tier, exclude=exclude)
        if mode == "single":
            return await self.select_score_top_proxy()
        available_status = 0
        available_score = 0
        _412_status = -412
        _412_sep_time = self._412_sep_time
        _underscore_spe_time = self._underscore_spe_time
        sql = select(ProxyTab).where(
            or_(
                and_(
                    ProxyTab.status == available_status,
                    ProxyTab.score >= available_score,
                ),
                and_(
                    ProxyTab.status == _412_status,
                    ProxyTab.score >= available_score,
                    int(time.time()) - ProxyTab.update_ts >= _412_sep_time,
                ),
                and_(
                    ProxyTab.score < available_score,
                    int(time.time()) - ProxyTab.update_ts >= _underscore_spe_time,
                ),
            )
        )
        if channel == "zhihu":
            sql = select(ProxyTab).where(
                and_(
                    ProxyTab.zhihu_status == available_status,
                    ProxyTab.score >= available_score,
                    ProxyTab.success_times > 0,
                )
            )
        if mode == "single":
            sql = (
                sql.order_by(ProxyTab.score.desc(), ProxyTab.update_ts.desc())
                .limit(1)
                .order_by(func.random())
            )
        elif mode == "all":
            # sql = sql.limit(10000).order_by(func.random())  # 1万条一取差不多，多了没啥用
            pass
        else:
            sql = sql.order_by(func.random()).limit(1)
        async with self.async_session() as session:
            res = await session.execute(sql)
        if mode == "all":
            ret_list_dict = res.scalars().all()
            return list(ret_list_dict)
        else:
            ret_list_dict = res.scalars().first()
            if ret_list_dict:
                return ret_list_dict
            else:
                return None

    async def select_proxy_detailed(
        self,
        mode: Literal["single", "all", "rand"] = "single",
        channel="bili",
        tier: ProxyTier = ProxyTier.FAST,
        exclude: frozenset[str] | set[str] | None = None,
        allow_cold_probe: bool = False,
    ) -> tuple[ProxyTab | List[ProxyTab] | None, SelectionStats]:
        """``select_proxy`` 的诊断版：额外返回闸门挡掉的计数（取不到代理时用于文案归因）。"""
        if mode == "rand":
            return await self.select_random_proxy_detailed(
                tier=tier, exclude=exclude, allow_cold_probe=allow_cold_probe
            )
        proxy = await self.select_proxy(
            mode=mode, channel=channel, tier=tier, exclude=exclude
        )
        return proxy, SelectionStats(tier=tier.value)

    @log_sql_retry_wrapper()
    async def is_exist_proxy_by_proxy(self, proxy: dict) -> int:
        """
        查询是否存在这个代理
        :param proxy: 代理IP字典，数据来源于 ProxyTab.proxy 字段。
        :return:int 1：存在 0：不存在
        """
        proxy_str = get_scheme_ip_port_form_proxy_dict(proxy)
        sql = select(func.count(ProxyTab.proxy_id)).where(
            ProxyTab.computed_proxy_str == proxy_str
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
            exist_num = res.scalars().first()
        return exist_num or 0

    @log_sql_retry_wrapper()
    async def remove_list_dict_data_by_proxy(self) -> int:
        """按 ``computed_proxy_str`` 去重 ``proxy_tab``，返回删除行数（分批、可打断）。

        与旧实现的区别：

        - 分组列从 JSON 列 ``proxy`` 改为持久化生成列 ``computed_proxy_str``
          （已有索引），避免 ``GROUP BY`` JSON 列的全表排序；
        - **不再把重复行实例化成 ORM 对象**：先只取重复行的 ``proxy_id``（一批
          ``proxy_dedup_delete_batch`` 个 int），再按主键 ``DELETE``；
        - 每批一个短事务，循环到返回行数 < 批次上限为止，不会一次长事务锁住整表。
        """
        if CONFIG.proxy_health.proxy_dedup_use_legacy_delete:
            return await self._remove_duplicates_legacy()
        batch = max(100, int(CONFIG.proxy_health.proxy_dedup_delete_batch))
        deleted_total = 0
        while True:
            ids = await self._select_duplicate_proxy_ids(batch)
            if not ids:
                break
            async with self.async_session() as session:
                async with session.begin():
                    res = await session.execute(
                        delete(ProxyTab).where(ProxyTab.proxy_id.in_(ids))
                    )
                    deleted = int(res.rowcount or 0)
            deleted_total += deleted
            if len(ids) < batch or deleted <= 0:
                break
        if deleted_total > 0:
            sql_log.warning(f"代理表去重完成：删除重复行 {deleted_total} 条")
        else:
            sql_log.info("代理数据重复记录不存在")
        return deleted_total

    async def _select_duplicate_proxy_ids(self, limit: int) -> list[int]:
        """取一批「同一 ``computed_proxy_str`` 下非最大 proxy_id」的行主键。

        只 select 主键（int），不加载 ORM 实体；``LIMIT`` 保证单批可被取消 / 打断。
        注意 MySQL 的多表 ``DELETE ... JOIN`` 不支持 ``LIMIT``，所以这里先取 id
        再按主键删除，语义等价且满足「分批 + 可打断」。
        """
        keep_subq = (
            select(
                ProxyTab.computed_proxy_str.label("proxy_str"),
                func.max(ProxyTab.proxy_id).label("keep_id"),
            )
            .where(ProxyTab.computed_proxy_str.isnot(None))
            .group_by(ProxyTab.computed_proxy_str)
            .subquery()
        )
        sql = (
            select(ProxyTab.proxy_id)
            .join(
                keep_subq,
                ProxyTab.computed_proxy_str == keep_subq.c.proxy_str,
            )
            .where(ProxyTab.proxy_id < keep_subq.c.keep_id)
            .order_by(ProxyTab.proxy_id)
            .limit(limit)
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
        return [int(row) for row in res.scalars().all() if row is not None]

    async def _remove_duplicates_legacy(self) -> int:
        """旧实现（ORM 全量加载 + 逐条 delete）：仅用于回滚对照，默认不启用。"""
        subquery = select(func.max(ProxyTab.proxy_id)).group_by(ProxyTab.proxy)
        sql = select(ProxyTab).where(ProxyTab.proxy_id.not_in(subquery))
        removed = 0
        async with self.async_session() as session:
            async with session.begin():
                res = await session.execute(sql)
                original = res.scalars().all()
                if not original:
                    sql_log.info("代理数据重复记录不存在")
                    return 0
                for record in original:
                    await session.delete(record)
                removed = len(original)
        sql_log.warning(f"代理表去重完成（legacy）：删除重复行 {removed} 条")
        return removed

    @log_sql_retry_wrapper()
    async def update_to_proxy_list(
        self,
        proxy_tab: ProxyTab,
        change_score_num=10,
        kind: ProxyFailureKind | None = None,
    ) -> bool:
        """更新单条代理的分数 / 状态 / 失败原因计数。

        更新只用 update（upsert 会导致主键增长异常）。

        :param change_score_num: 修改的分（>=0 视为成功，<0 视为失败）
        :param kind: 失败原因。失败时按 kind 分桶累加 ``proxy_tab.fail_*_times``
            （窗口内滚动，见 ``build_fail_counter_values``）；成功时忽略。
            为 None 的历史调用点只做分数 / success_times 增减，不计原因。
        """
        proxy_key = to_proxy_key(proxy_tab.proxy)
        if not proxy_key:
            sql_log.warning(f"代理串解析为空，跳过分数更新：{proxy_tab.proxy}")
            return False
        if _is_local_ipv6_proxy(proxy_key):
            # 本地 IPv6 代理（PROXY_SERVER）不是代理池成员：不参与分数更新，
            # 否则每次请求都会走到「不存在」分支并刷屏。
            sql_log.debug(f"本地 IPv6 代理不参与分数更新，已跳过：{proxy_key}")
            return False
        now = int(time.time())
        values: dict = {
            "status": proxy_tab.status,
            # 分数钳制在 ±10000（与原实现一致），成功/失败次数用 SQL 原子增减
            "score": func.least(
                10000,
                func.greatest(
                    -10000,
                    func.coalesce(ProxyTab.score, 0) + change_score_num,
                ),
            ),
            "update_ts": now,
        }
        if change_score_num >= 0:
            values.update(build_success_values(ProxyTab, now))
        else:
            values["success_times"] = func.coalesce(ProxyTab.success_times, 0) - 1
            if kind is not None:
                values.update(
                    build_fail_counter_values(
                        ProxyTab,
                        kind,
                        now,
                        max(1, int(CONFIG.proxy_health.zombie_window_days)) * 86400,
                    )
                )
        sql = update(ProxyTab).where(ProxyTab.computed_proxy_str == proxy_key).values(**values)
        async with self.async_session() as session:
            async with session.begin():
                res = await session.execute(sql)
        if not res.rowcount:
            # 代理已被清理（或本地代理）：属可预期噪音，只留 DEBUG 明细
            sql_log.debug(f"代理在 MySQL 不存在，跳过分数更新：{proxy_key}")
            return False
        return True

    @log_sql_retry_wrapper()
    async def add_to_proxy_tab_database(self, proxy_tab: ProxyTab) -> bool:
        """
        添加数据（带 MySQL ON DUPLICATE KEY UPDATE）
        :param proxy_tab:
        :return:
        """
        async with self.async_session() as session:
            async with session.begin():
                # 通过 MySQL 方言实现幂等 upsert
                data_dict = sqlalchemy_model_2_dict(proxy_tab)
                # 过滤掉 MySQL 生成列，避免 (3105) 错误
                data_dict.pop("computed_proxy_str", None)
                # 计数 / 时间列不能显式写 NULL（1048）；统一归一为 0
                data_dict = normalize_proxy_tab_insert_values(data_dict)
                stmt = mysql_insert(ProxyTab.__table__).values(**data_dict)
                # 非主键字段使用 INSERT 值更新，同时排除生成列
                update_cols = {
                    c.name: stmt.inserted[c.name]
                    for c in ProxyTab.__table__.columns
                    if not c.primary_key and c.name != "computed_proxy_str"
                }
                await session.execute(stmt.on_duplicate_key_update(**update_cols))
                # 刷新生成的主键或其它服务器端默认值
                await session.flush()
                # 释放这个data数据，避免持久化会话耦合

        return True

    @log_sql_retry_wrapper()
    async def remove_proxy(self, proxy_tab: ProxyTab):
        """
        删除
        :param proxy_tab:
        :return:
        """
        async with self.async_session() as session:
            sql = select(ProxyTab).where(
                ProxyTab.proxy_id == proxy_tab.proxy_id
            )  # 删除无效代理，暂时先不用
            async with session.begin():
                res = await session.execute(sql)
                original = res.scalars().all()
                if original:
                    for record in original:
                        # async with self.async_lock:
                        await session.delete(record)

    @log_sql_retry_wrapper()
    async def get_412_proxy_num(self) -> int:
        sql = select(func.count(ProxyTab.proxy_id)).where(ProxyTab.status == -412)
        async with self.async_session() as session:
            result = await session.execute(sql)
        res = result.scalars().first()
        return res

    async def get_latest_add_ts(self) -> int:
        """最近一次入库代理的 ``add_ts``（代理源最新产出时间）。

        只取 ``add_ts`` 一列：原实现 ``select(ProxyTab)`` 会把整行（含 JSON 列
        ``proxy``）取回内存再排序，158 万行实测 1.6~2.0s；改成单列 + ``add_ts``
        索引后走「索引倒序取第一条」，实测 < 2ms。
        """
        try:
            sql = select(ProxyTab.add_ts).order_by(ProxyTab.add_ts.desc()).limit(1)
            async with self.async_session() as session:
                result = await session.execute(sql)
            return result.scalars().first() or 0
        except Exception as e:
            sql_log.exception(e)
            return 0

    @log_sql_retry_wrapper()
    async def get_all_proxy_nums(self) -> int:
        sql = select(func.count(ProxyTab.proxy_id))
        async with self.async_session() as session:
            # async with self.async_lock:
            result = await session.execute(sql)
        res = result.scalars().first()
        if res:
            return res
        else:
            return 0

    @log_sql_retry_wrapper()
    async def get_available_proxy_nums(self):
        sql = select(func.count(ProxyTab.proxy_id)).where(
            and_(ProxyTab.score >= 0, ProxyTab.status != -412)
        )
        async with self.async_session() as session:
            # async with self.async_lock:
            result = await session.execute(sql)
        res = result.scalars().first()
        if res:
            return res
        else:
            return 0

    # region 定时任务
    @log_sql_retry_wrapper()
    async def refresh_proxy(self):
        avaliable_score = -50
        available_status = 0
        now = int(time.time())
        _412_sep_time = self._412_sep_time
        ___sql = (
            update(ProxyTab)
            .where(
                and_(
                    ProxyTab.status != available_status,
                    now - ProxyTab.update_ts >= _412_sep_time,
                    ProxyTab.score >= avaliable_score,
                    # 不再要求 success_times >= -3：慢档探活失败会让僵尸的
                    # success_times 继续下降，旧条件会把它们永久锁在不可用，
                    # 清理计数也就永远累加不到阈值。僵尸的取用准入由取代理侧控制
                    # （fast 不取 success_times<0，slow 只小比例探活），
                    # 这里只负责把「非风控」状态在两小时后复位。
                ),
            )
            .values(status=available_status, update_ts=now)
        )
        __sql = (
            update(ProxyTab)
            .where(
                and_(
                    ProxyTab.score < avaliable_score,
                    now - ProxyTab.update_ts >= self._underscore_spe_time,
                )
            )
            .values(status=available_status, update_ts=now, score=50)
        )
        # 与 flush_proxy_health 的批量心跳互斥：两个批量 UPDATE 顺着不同索引
        # （status 索引 vs computed_proxy_str 索引）加锁，并发会互相等对方的
        # 二级索引条目 → MySQL 1213 死锁。拿不到锁就跳过本轮，下个周期再来。
        token = await self._acquire_batch_write_lock()
        if token is None:
            sql_log.warning("proxy_tab 批量写正被健康心跳占用，本轮 refresh 跳过")
            return
        try:
            # 两个复位拆成两个事务：原来放在同一个事务里，等于同时持有
            # 「status 索引范围」+「score 索引范围」两套行锁，死锁面翻倍；
            # 两者互不依赖（都只是把行复位成可用），拆开语义不变、失败可单独重试。
            async with self.async_session() as session:
                async with session.begin():
                    # 刷新超过两小时的 412 风控代理：不改变分数，只改变 status
                    await session.execute(___sql)
            async with self.async_session() as session:
                async with session.begin():
                    # 刷新超过 24 小时的低分代理：复位 status 并把 score 拉回 50
                    await session.execute(__sql)
            # 上面的批量复位只看「update_ts 是否够旧」，不足以表达健康状态机里的冷却：
            # 风控层冷却 2~6h、网络层冷却 10~30min，必须由 Redis 冷却集合兜底拉回，
            # 否则 412 代理会在 2 小时后被复位成可用（历史 bug）。
            cooling_keys = await proxy_health_store.list_cooling_keys(
                limit=max(1, CONFIG.proxy_health.persist_batch)
            )
            if cooling_keys:
                cooling_keys = await self._filter_still_cooling(cooling_keys)
                # min_interval=0：这里是「刚被复位成 0」之后的立即回写，不能跳过
                await self._mark_proxy_unavailable(cooling_keys, status=-412, now=now)
                sql_log.warning(
                    f"【刷新代理池】有 {len(cooling_keys)} 条代理仍在健康冷却中，"
                    f"已保持不可用（不会被 refresh 复位）"
                )
        finally:
            await self._release_batch_write_lock(token)
        return

    async def _filter_still_cooling(
        self, proxy_keys: list[str], health=None
    ) -> list[str]:
        """从冷却集合里剔除「已经解冻」的代理。

        必要性：冷却集合是快照，读出来到写库之间代理可能已经成功（成功会立即清冷却），
        此时若仍把它写成 ``status != 0``，它会在 MySQL 里躺到下一次 refresh（最长 2h）
        才会重新可用 —— 等于把好代理误封 2 小时。

        :param health: 调用方已取回的 ``ProxyHealthMap``；不传则回源一次 pipeline。
        """
        if not proxy_keys:
            return []
        if health is None:
            health = await proxy_health_store.get_many(proxy_keys)
        now = int(time.time())
        still_cooling: list[str] = []
        for key in proxy_keys:
            if not health.has(key):
                # Redis 明细已过期但冷却集合里还有：按「仍在冷却」保守处理
                still_cooling.append(key)
                continue
            if health.get(key).is_cooling(now):
                still_cooling.append(key)
        return still_cooling

    #: proxy_tab 批量写的建议锁名（refresh_proxy 与 flush_proxy_health 互斥）
    _PROXY_TAB_WRITE_LOCK = "proxy_tab:batch_write"

    async def _acquire_batch_write_lock(self) -> str | None:
        cfg = CONFIG.proxy_health
        return await proxy_health_store.acquire_write_lock(
            self._PROXY_TAB_WRITE_LOCK,
            ttl=cfg.batch_write_lock_ttl,
            wait=cfg.batch_write_lock_wait,
        )

    async def _release_batch_write_lock(self, token: str) -> None:
        await proxy_health_store.release_write_lock(self._PROXY_TAB_WRITE_LOCK, token)

    @staticmethod
    def _build_unavailable_stmt(
        chunk: list[str], status: int, ts: int, min_interval: int = 0
    ):
        """构造「置为不可用」的批量 UPDATE。

        ``min_interval > 0`` 时只更新「状态不是目标值」或「update_ts 已经旧于该间隔」的行：
        心跳只需要保证 ``update_ts`` 不比 ``refresh_proxy`` 的 2h 窗口更旧，
        每轮全量重写几千行等于白白放大行锁数量，也是死锁的温床。
        """
        conditions = [ProxyTab.computed_proxy_str.in_(chunk)]
        if min_interval > 0:
            conditions.append(
                or_(
                    ProxyTab.status != status,
                    ProxyTab.update_ts < ts - max(1, int(min_interval)),
                )
            )
        return (
            update(ProxyTab)
            .where(and_(*conditions))
            .values(status=status, update_ts=ts)
        )

    async def _mark_proxy_unavailable(
        self,
        proxy_keys: list[str],
        status: int,
        now: int | None = None,
        min_interval: int = 0,
    ) -> int:
        """把一批代理置为不可用并刷新 update_ts（不改变 score / success_times 语义）。

        UPDATE 仍分块（每批 200 个主键）而不是一条大 SQL：避免长事务与超长 IN；
        但 SELECT 主键改为整批一次（超过 ``_PROXY_KEY_SELECT_CHUNK`` 才拆），
        不再「每 200 条一次 SELECT」把一轮心跳放大成几十次往返。

        **按主键升序加锁**（2026-11 线上 1213 死锁的直接修复）：
        调用方传进来的 key 顺序是「冷却集合 / 前缀成员集合」的遍历顺序，每次都不一样；
        两个批量事务若按不同顺序更新同一批行，就会互相等对方的行锁。这里先查主键、
        排序后再按 id 升序分块更新，让所有批量写共享同一把「加锁顺序」，AB-BA 环自然消失。

        :param min_interval: 心跳间隔（秒）。>0 时对「已经是该状态且 update_ts 仍新鲜」
            的行直接跳过，既减少写放大，也把单轮的加锁行数压到很小。
        """
        if not proxy_keys:
            return 0
        ts = now if now is not None else int(time.time())
        # 去重：冷却集合与前缀成员集合可能包含同一条代理，重复写同一行只是浪费行锁。
        unique_keys = list(dict.fromkeys(key for key in proxy_keys if key))
        if not unique_keys:
            return 0
        # 一次 SELECT 取回整批主键，再按 id 升序分块 UPDATE：
        # 旧实现是「每 200 条一次 SELECT + 一次 UPDATE」，一轮心跳几十次往返；
        # 现在 SELECT 次数降到 1~几次（超过 _PROXY_KEY_SELECT_CHUNK 才拆），
        # 加锁顺序仍然全局按主键升序，不会回退成一条大 SQL。
        id_rows = await self._select_proxy_ids(unique_keys)
        if not id_rows:
            return 0
        # 升序：与 refresh_proxy（按 status 索引扫描、天然按主键顺序）保持同一顺序
        id_rows.sort(key=lambda item: item[0])
        touched = 0
        for id_start in range(0, len(id_rows), 200):
            ids = [pid for pid, _ in id_rows[id_start : id_start + 200]]
            stmt = self._build_unavailable_stmt_by_ids(ids, status, ts, min_interval)
            async with self.async_session() as session:
                async with session.begin():
                    res = await session.execute(stmt)
            touched += res.rowcount or 0
        return touched

    #: 按代理串查主键时单条 SELECT 的 IN 上限（避免一次塞进过多字面量）
    _PROXY_KEY_SELECT_CHUNK = 1000

    async def _select_proxy_ids(self, proxy_keys: list[str]) -> list[tuple[int, str]]:
        """按代理串批量查主键（``computed_proxy_str`` 有索引，等值 IN 走索引）。"""
        keys = [key for key in dict.fromkeys(proxy_keys) if key]
        if not keys:
            return []
        rows: list[tuple[int, str]] = []
        for start in range(0, len(keys), self._PROXY_KEY_SELECT_CHUNK):
            chunk = keys[start : start + self._PROXY_KEY_SELECT_CHUNK]
            sql = select(ProxyTab.proxy_id, ProxyTab.computed_proxy_str).where(
                ProxyTab.computed_proxy_str.in_(chunk)
            )
            async with self.async_session() as session:
                res = await session.execute(sql)
            rows.extend(
                (int(pid), str(key or ""))
                for pid, key in res.all()
                if pid is not None
            )
        return rows

    @staticmethod
    def _build_unavailable_stmt_by_ids(
        proxy_ids: list[int], status: int, ts: int, min_interval: int = 0
    ):
        """按主键构造「置为不可用」的批量 UPDATE（锁定顺序由 id 升序保证）。"""
        conditions = [ProxyTab.proxy_id.in_(proxy_ids)]
        if min_interval > 0:
            conditions.append(
                or_(
                    ProxyTab.status != status,
                    ProxyTab.update_ts < ts - max(1, int(min_interval)),
                )
            )
        return (
            update(ProxyTab)
            .where(and_(*conditions))
            .values(status=status, update_ts=ts)
        )

    @log_sql_retry_wrapper()
    async def flush_proxy_health(self) -> int:
        """把 Redis 里的冷却状态定期「落盘」到 MySQL（心跳）。

        本方法**不写失败原因计数**（``fail_*_times`` 只由 ``ProxyEvent`` 记账），
        只复用 ``proxy_tab`` 的 status / update_ts：冷却中的代理保持 ``status != 0``，
        并持续刷新 ``update_ts``，使 ``refresh_proxy`` 的「update_ts 超过 2 小时
        才复位」条件永远不成立。

        明细（连续失败、EWMA、冷却到期时间）留在 Redis 热缓存 —— 它本来就是
        「可重建的观测数据」，丢失只会让代理退回 cold（需重新探测），不会破坏业务。

        前缀级冷却（412/352 记在 /64、/24 上）没有对应的 MySQL 行可写，
        因此按 ``prefix_members``（该段下被实际用过的代理串）把整段一起置为不可用：
        只读「当前冷却中的前缀」，成本与前缀数量同阶，不扫全表。

        整个落盘只发 **2 次 Redis pipeline**（冷却集合 + 明细/成员），
        不再逐前缀串行读取；MySQL 侧按主键升序分块 UPDATE，保持既有死锁防护。
        """
        # 进程首次执行时先做一次冷启动播种：Redis 空 → fast 车道没有任何候选，
        # 会把「上线 / 清缓存」变成一次全量停摆。
        if not self._health_bootstrapped:
            await self.bootstrap_proxy_health()
            self._health_bootstrapped = True
        # 分档集合自愈（每进程一次）：清掉「Redis 有、MySQL 已不可用」的历史脏成员
        # （自建出口被旧逻辑误记 / 代理行已删除）。取样时的 forget_state 只能清掉
        # 「恰好被抽中」的那部分，启动后全量扫一遍才能清彻底。
        try:
            await self.prune_health_state_sets_once()
        except Exception as e:  # noqa: BLE001 自愈失败不能影响心跳
            sql_log.warning(f"分档集合自愈失败（不影响心跳）：{type(e).__name__} {e}")
        cfg = CONFIG.proxy_health
        limit = max(1, cfg.persist_batch)
        # 与 refresh_proxy 的批量复位互斥：两者顺着不同索引加锁，
        # 并发会形成 AB-BA 循环等待（MySQL 1213 死锁）。
        token = await self._acquire_batch_write_lock()
        if token is None:
            sql_log.debug("proxy_tab 批量写正被 refresh_proxy 占用，本轮心跳跳过")
            return 0
        try:
            # 地址级 + 前缀级一次性取回（2 段 pipeline），后面的过滤全在内存里做。
            # heartbeat_seconds 让「明细读取」也遵守 30min 心跳：每轮只读到期项，
            # 不再每 60s 把 1900+ 地址 / 1600+ 前缀的 HGETALL+SMEMBERS 全量拉一遍。
            snapshot_started = time.monotonic()
            snapshot = await proxy_health_store.read_persist_snapshot(
                limit=limit, heartbeat_seconds=cfg.persist_heartbeat_seconds
            )
            snapshot_ms = (time.monotonic() - snapshot_started) * 1000
            # 写库前再确认一次：读快照到写库之间代理可能已经成功解冻，
            # 不能把刚恢复的好代理误标成不可用（否则要等 refresh 才回来）。
            keys = await self._filter_still_cooling(
                snapshot.cooling_keys, snapshot.address
            )
            touched = 0
            if keys:
                touched += await self._mark_proxy_unavailable(
                    keys, status=-412, min_interval=cfg.persist_heartbeat_seconds
                )
                if touched:
                    sql_log.debug(
                        f"代理冷却落盘：{len(keys)} 条冷却中，回写 {touched} 行"
                    )

            prefix_keys, prefix_touched = await self._flush_prefix_cooling(
                limit, snapshot
            )
            if prefix_touched:
                sql_log.warning(
                    f"前缀冷却落盘：{prefix_keys} 个网段冷却中，回写 {prefix_touched} 行"
                    f"（同 /64、/24 内所有代理一并置为不可用）"
                )
            # 只有 MySQL 写成功后才记账：写失败时下一轮仍会重新读取并重试。
            proxy_health_store.mark_persist_seen(
                snapshot.cooling_keys,
                snapshot.cooling_prefixes,
                heartbeat_seconds=cfg.persist_heartbeat_seconds,
            )
            sql_log.debug(
                f"代理健康心跳完成：快照读取 {snapshot_ms:.1f}ms，"
                f"地址 {len(snapshot.cooling_keys)} 条 / 前缀 {len(snapshot.cooling_prefixes)} 个到期，"
                f"回写 {touched + prefix_touched} 行"
            )
            return touched + prefix_touched
        finally:
            await self._release_batch_write_lock(token)

    async def _flush_prefix_cooling(
        self, limit: int, snapshot: ProxyPersistSnapshot | None = None
    ) -> tuple[int, int]:
        """把「冷却中的前缀」整段写回 MySQL：返回 (前缀数, 回写行数)。

        调用方必须已持有批量写建议锁（本方法只被 ``flush_proxy_health`` 调用）。
        ``snapshot`` 由调用方传入时不再发 Redis 读：一轮心跳共用同一份快照。
        """
        if snapshot is None:
            snapshot = await proxy_health_store.read_persist_snapshot(limit=limit)
        prefixes = snapshot.cooling_prefixes
        if not prefixes:
            return 0, 0
        prefixes = await self._filter_still_cooling_prefixes(
            prefixes, snapshot.prefixes
        )
        if not prefixes:
            return 0, 0
        # 成员已在快照里批量取回（SMEMBERS 全量），这里只做内存归并。
        members: list[str] = []
        for prefix in prefixes:
            members.extend(snapshot.prefix_members.get(prefix) or [])
        keys = [key for key in dict.fromkeys(members) if key]
        if not keys:
            return len(prefixes), 0
        touched = await self._mark_proxy_unavailable(
            keys,
            status=-412,
            min_interval=CONFIG.proxy_health.persist_heartbeat_seconds,
        )
        return len(prefixes), touched

    async def _filter_still_cooling_prefixes(
        self, prefixes: list[str], prefix_map=None
    ) -> list[str]:
        """剔除「已经解冻」的前缀（同一前缀在冷却集合里但明细已恢复）。

        :param prefix_map: 调用方已取回的 ``ProxyPrefixMap``；不传则回源一次 pipeline。
        """
        if not prefixes:
            return []
        if prefix_map is None:
            prefix_map = await proxy_health_store.get_prefixes(prefixes)
        now = int(time.time())
        still: list[str] = []
        for prefix in prefixes:
            if not prefix_map.has(prefix):
                # 明细已过期但冷却集合里还有：按「仍在冷却」保守处理
                still.append(prefix)
                continue
            if prefix_map.get(prefix).is_cooling(now):
                still.append(prefix)
        return still

    async def prune_health_state_sets(self, limit: int = 5000) -> int:
        """自愈：把「Redis 分档集合里有、MySQL 已不可用」的成员从集合里摘掉。

        两类历史脏数据：

        - 自建出口（``CONFIG.my_ipv6_addr``）被旧逻辑按地址级记进了 hot / warm；
        - 代理行已被删除 / 置黑，但 Redis 分档集合里的成员还在。

        它们会让 ``_pick_from_verified_pool_detailed`` 白跑点查；运气差时整次取代理
        被判成「没有可用代理」。这里按 ``SSCAN`` 有界枚举三个分档集合，再按
        ``DEFAULT_CHUNK_SIZE`` 分批点查 MySQL，缺行即 ``forget_states``。

        每进程只在首次心跳时跑一次（有界、不扫全表）；之后的零散脏成员由取样时的
        ``forget_state`` 兜底。
        """
        keys = await proxy_health_store.list_state_keys(
            (ProxyHealthState.HOT, ProxyHealthState.WARM, ProxyHealthState.SUSPECT),
            limit=limit,
        )
        if not keys:
            return 0
        alive: set[str] = set()
        for start in range(0, len(keys), DEFAULT_CHUNK_SIZE):
            chunk = keys[start : start + DEFAULT_CHUNK_SIZE]
            alive.update(await self.get_proxies_by_keys(chunk))
        stale = [key for key in keys if key not in alive]
        if not stale:
            sql_log.debug(f"分档集合自愈：检查 {len(keys)} 条成员，全部在 MySQL 可用")
            return 0
        removed = await proxy_health_store.forget_states(stale)
        sql_log.warning(
            f"分档集合自愈：检查 {len(keys)} 条成员，摘除 {removed} 条"
            f"「Redis 有 / MySQL 无」的脏成员："
            f"{', '.join(stale[:5])}{' …' if len(stale) > 5 else ''}"
        )
        return removed

    async def prune_health_state_sets_once(self) -> int:
        """进程内一次性的分档集合自愈（启动任务与首次心跳共用，避免重复扫）。"""
        if self._health_pruned:
            return 0
        self._health_pruned = True
        return await self.prune_health_state_sets()

    @log_sql_retry_wrapper()
    async def bootstrap_proxy_health(self, limit: int = 5000) -> int:
        """冷启动播种：把 MySQL 里「历史上确实成功过」的代理写进 Redis 健康缓存。

        只读一次 ``(status, success_times)`` 索引的范围查询（``success_times >= 3``
        在 158 万行的池子里只有几千条，走索引毫秒级），**不是**选代理的常规路径
        （常规路径必须保持随机主键起点 O(1)）。

        播种口径与 ``seed_health_record`` 完全一致：``ewma`` 只给到刚好达标的
        ``fast_min_ewma``，状态为 ``warm``（不是 hot）—— 它们还需要被真实请求再验证一次。
        """
        cfg = CONFIG.proxy_health
        min_success = max(1, cfg.seed_success_times)
        sql = (
            select(
                ProxyTab.computed_proxy_str,
                ProxyTab.success_times,
                ProxyTab.score,
            )
            .where(
                ProxyTab.status == 0,
                ProxyTab.success_times >= min_success,
                ProxyTab.score >= cfg.seed_min_score,
            )
            .limit(max(1, limit))
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
            rows = res.all()
        if not rows:
            return 0
        keys = [row[0] for row in rows if row[0] and not is_local_ipv6_proxy(row[0])]
        existing = await proxy_health_store.get_many(keys)
        to_seed = []
        for key, success_times, score in rows:
            if not key or is_local_ipv6_proxy(key) or existing.has(key):
                continue
            record = seed_health_record(success_times, score)
            if record.state is ProxyHealthState.COLD:
                continue
            to_seed.append((key, record))
        if not to_seed:
            return 0
        written = await proxy_health_store.bulk_seed(to_seed)
        if written:
            sql_log.warning(
                f"代理健康冷启动播种：从 MySQL 历史表现播种 {written} 条"
                f"（success_times>={min_success} 且 score>={cfg.seed_min_score}）"
            )
        return written

    async def get_proxy_health_counts(self, force: bool = False) -> ProxyHealthCounts:
        """分档数量（hot/warm/suspect/quarantine/dead/cooling），供背压与接口观测。"""
        return await proxy_health_store.get_counts(force=force)

    @log_sql_retry_wrapper()
    async def get_proxy_by_ip(self, ip: str) -> ProxyTab | None:
        """按 'scheme://ip:port' 取代理。

        方案 C 下不再走 Redis 明细 hash，直接按代理串等值查（computed_proxy_str 带索引）。
        """
        return await self.get_proxy_by_key(ip)

    @log_sql_retry_wrapper()
    async def get_black_proxy_num(self) -> int:
        """黑名单（status != 0）代理数量。

        方案 C 下 Redis 不再保存黑名单 hash，改由 MySQL 统计；
        `(status, score, success_times, update_ts)` 索引可覆盖该计数。
        """
        sql = select(func.count(ProxyTab.proxy_id)).where(ProxyTab.status != 0)
        async with self.async_session() as session:
            res = await session.execute(sql)
        return res.scalars().first() or 0

    async def get_proxy_database_redis(self) -> ProxyStatusResp:
        """代理池概览（Redis 池已废弃，改为 MySQL 实时统计）。

        4 个计数都是 158 万行表的全量聚合（实测冷查询合计 300~400ms），
        而该接口会被前端 / 网关周期轮询，因此在进程内缓存
        ``PROXY_STATUS_CACHE_TTL_SECONDS`` 秒：命中约 1~2ms，
        过期后的第一次请求仍需付一次全量聚合并并发的代价。
        """
        now = time.monotonic()
        if (
            self._proxy_status_cache is not None
            and now - self._proxy_status_cache_ts < PROXY_STATUS_CACHE_TTL_SECONDS
        ):
            return self._proxy_status_cache

        (
            total_count,
            black_count,
            usable_count,
            unknown_count,
            cold_count,
            latest_add_ts,
        ) = await asyncio_gather(
            self.get_all_proxy_nums(),
            self.get_black_proxy_num(),
            # usable 口径 = **有成功记录的可用行（已验证）**。
            # 以前是「status=0 且非僵尸」，把 48 万条从未验证过的行也算进 usable，
            # 与 hot/warm 的真实可用量差 4 个数量级（2026-12-02：usable 484098 / hot 22）。
            self.get_usable_proxy_num(),
            self.get_unknown_proxy_num(),
            self.get_cold_proxy_num(),
            self.get_latest_add_ts(),
            log=sql_log,
        )
        # 健康分档来自 Redis 热缓存（自带 10s 进程内缓存，失败时返回全 0，不影响本接口）；
        # cold 用 MySQL 的「status=0 且从未成功过」口径，不再用「可用行 - 已播种数」估算
        # （播种只覆盖有成功记录的行，估算值没有独立含义）。
        health_counts = await proxy_health_store.get_counts()
        # 用 model_copy 而不是原地改：counts 是带缓存的共享对象，不能污染其它读取方。
        health_counts = health_counts.model_copy(update={"cold": max(0, cold_count or 0)})
        resp = ProxyStatusResp(
            proxy_total_count=total_count or 0,
            proxy_black_count=black_count or 0,
            # 真实「从未使用」口径（success_times 为 NULL 或 0），
            # 不再用「total - black」冒充（旧口径来自已废弃的 Redis zset 成员数）
            proxy_unknown_count=unknown_count or 0,
            proxy_usable_count=usable_count or 0,
            free_proxy_fetch_ts=latest_add_ts or 0,
            proxy_hot_count=health_counts.hot,
            proxy_warm_count=health_counts.warm,
            proxy_suspect_count=health_counts.suspect,
            proxy_quarantine_count=health_counts.quarantine,
            proxy_dead_count=health_counts.dead,
            proxy_cooling_count=health_counts.cooling,
            proxy_cold_count=health_counts.cold,
        )
        self._proxy_status_cache = resp
        self._proxy_status_cache_ts = time.monotonic()
        return resp

    async def get_usable_proxy_num(self) -> int:
        """**已验证**可用的行数（status=0 且至少有 1 次成功记录）。

        口径变更（2026-12-02）：旧口径是「status=0 且非僵尸」，把 48 万条
        ``success_times`` 为 NULL / 0 的未验证行也算成「可用」，接口报 usable=484098
        而 hot 只有 22 条，运维据此判断「池子有货」是错的。
        现在冷/热分开：可用 = 有成功记录，未验证的行由 ``get_cold_proxy_num`` 单独统计。

        条件保持可走 ``(status, success_times)`` 索引：``success_times >= 1``
        是范围条件，不能写成 ``coalesce(...)``（函数调用会导致全表扫描）。
        """
        sql = select(func.count(ProxyTab.proxy_id)).where(
            ProxyTab.status == 0,
            ProxyTab.success_times >= 1,
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
        return res.scalars().first() or 0

    async def get_unknown_proxy_num(self) -> int:
        """从未被业务请求使用过的代理数（``success_times`` 为 NULL 或 0）。"""
        sql = select(func.count(ProxyTab.proxy_id)).where(
            or_(
                ProxyTab.success_times.is_(None),
                ProxyTab.success_times == 0,
            )
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
        return res.scalars().first() or 0

    async def get_cold_proxy_num(self) -> int:
        """``status=0`` 但从未成功过（``success_times`` 为 NULL / 0）的行数。

        这是「cold / 未验证」的真实口径：它们不是「可用代理」，只是还没被验证过
        （或验证过但从没成功）。业务请求默认不取它们，只能由显式探活带入。
        """
        sql = select(func.count(ProxyTab.proxy_id)).where(
            ProxyTab.status == 0,
            or_(
                ProxyTab.success_times.is_(None),
                ProxyTab.success_times == 0,
            ),
        )
        async with self.async_session() as session:
            res = await session.execute(sql)
        return res.scalars().first() or 0



SQLHelper = SQLHelperClass()

if __name__ == "__main__":

    async def _test_select_one_proxy():
        print(await SQLHelper.select_proxy("rand"))

    async def _test_get_proxy_by_ip():
        print(await SQLHelper.get_proxy_by_ip("http://116.203.206.103:8080"))

    asyncio.run(_test_select_one_proxy())
