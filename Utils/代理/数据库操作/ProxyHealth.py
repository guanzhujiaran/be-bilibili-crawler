"""代理健康状态机（Redis 热缓存）。

## 为什么需要它

原实现里代理健康只有 ``proxy_tab`` 的 ``score`` / ``success_times`` 两个**净累计**字段：

- ``score`` 每次失败 -10、成功 +10，长期互相抵消，反映不出「最近是否还能用」；
- ``success_times`` 同理，且没有「连续失败」概念，坏代理要失败很多次才被稀释到低位；
- ``refresh_proxy`` 每 10 分钟把所有满足条件的 ``status`` 复位成 0，
  412 冷却 2 小时的设计因此形同虚设。

结果是：坏代理永远被随机抽到，worker 一直在重试同一批坏代理。

## 设计

- 状态机：``hot`` / ``warm`` / ``suspect`` / ``quarantine`` / ``dead``，
  外加隐式状态 ``cold``（Redis 无记录 = 未验证，只能被 slow 档探测）；
- 连续失败 ``warm_after_fails`` / ``suspect_after_fails`` 触发降档与指数冷却，
  成功一次即清零并回到 hot；
- 风控层（412/352）按 IP 冷却 2~6h，网络层冷却 10~30min；
- 明细放 Redis（热缓存），负责**取用准入**（分档 / 连续失败 / EWMA / 冷却 / 在途）；
- MySQL 侧 ``proxy_tab`` 负责**行的真值与清理判定**：status / score / success_times
  记录可用性与净累计，``fail_network_times`` / ``fail_response_times`` /
  ``fail_unknown_times`` / ``quarantine_times`` 按失败原因分桶（窗口内滚动），
  只供 ``clear_unusable_proxy`` 判定，**不参与取用**；
- 冷却中的代理由 ``SQLHelper.flush_proxy_health`` 定期回写 ``update_ts``，
  使 ``refresh_proxy`` 的「update_ts 超过 2 小时才复位」条件不成立 —— 冷却不会被复位。

## 前缀级（网段）维度

地址级状态机对「换地址 = 同 IP」的出口无效（自建 go-proxy 每拨号在同 /64 内随机选地址，
风控按 /64 聚合；public 池也常整段同生共死）。因此再维护一层**前缀级**状态：

- IPv6 按 ``prefix_v6_length``（默认 /64）、IPv4 按 ``prefix_v4_length``（默认 /24）归并，
  见 ``Utils/代理/mdoel/ProxyPrefix.py``；
- **判定看前缀**（准入 / 熔断 / 在途配额），地址级明细只留作日志与排障；
- 412/352 记在前缀上，冷却阶梯 2h → 6h → 24h（``prefix_risk_cooldown_*``），
  同一轮冷却用 ``SET NX`` 互斥，并发命中不会把阶梯瞬间打满；
- 前缀下「被实际用过」的代理串记在 ``prefix_members``，冷却时据此把整段写回 MySQL；
- **自建出口（``CONFIG.my_ipv6_addr``）不是 ``proxy_tab`` 成员**：只记前缀级，
  绝不进地址级分档集合（``is_self_built_exit`` / ``prefix_only``）。否则取样会抽到
  「Redis 有、MySQL 点查不到」的脏成员，整次取代理被判成「没有可用代理」。

所有方法都是**尽力而为**：Redis 不可用时降级为「无记录」（cold），
绝不把异常抛进业务请求路径（代理池故障不能拖垮爬虫）。
"""

import asyncio
import contextlib
import math
import random
import secrets
import threading
import time
from collections.abc import Callable
from typing import Any, Iterable, Sequence

import redis.asyncio as aioredis
from bili_common.models import StrEnumAutoDoc
from pydantic import Field

from CONFIG import CONFIG
from log.base_log import sql_log
from Models.base.custom_pydantic import CustomBaseModel
from Utils.代理.mdoel.ProxyPrefix import proxy_prefix

#: 明细 key 的存活时间（秒）：代理长期不用会自动淡出，不会无限膨胀
_RECORD_TTL = 7 * 24 * 3600
#: 状态集合 key 前缀
_STATE_SET_PREFIX = "proxy_health:v1:state:"
#: 明细 hash 前缀（每个代理一个 key）
_DETAIL_PREFIX = "proxy_health:v1:detail:"
#: 在途计数 key 前缀
_IN_FLIGHT_PREFIX = "proxy_health:v1:inflight:"
#: 冷却集合（zset：member=代理串，score=冷却到期时间戳）
_COOLING_KEY = "proxy_health:v1:cooling"
#: 前缀级明细 hash 前缀（IPv6 /64、IPv4 /24 归并后的一条记录）
_PREFIX_DETAIL_PREFIX = "proxy_health:v1:prefix_detail:"
#: 前缀级状态集合 key 前缀
_PREFIX_STATE_SET_PREFIX = "proxy_health:v1:prefix_state:"
#: 前缀级冷却集合（zset：member=前缀，score=冷却到期时间戳）。
#: 兼容口径：这是 **全局桶** ``*``；按 scope 记账时用 ``prefix_cooling:<scope>``。
_PREFIX_COOLING_KEY = "proxy_health:v1:prefix_cooling"
#: 按 scope 的前缀级冷却集合前缀（``prefix_cooling:<scope>``）
_PREFIX_COOLING_SCOPE_PREFIX = "proxy_health:v1:prefix_cooling:"
#: 前缀在途并发计数 key 前缀
_PREFIX_IN_FLIGHT_PREFIX = "proxy_health:v1:prefix_inflight:"
#: 前缀 → 该段内被实际使用过的代理串（冷却时把整段写回 MySQL 的依据）
_PREFIX_MEMBERS_PREFIX = "proxy_health:v1:prefix_members:"
#: 风控冷却「一轮」的互斥标记：同一段并发命中 412 时只算一次阶梯升级
_PREFIX_EPISODE_PREFIX = "proxy_health:v1:prefix_episode:"
#: 通道 QPS 配额（固定 1 秒窗口）
_QPS_PREFIX = "proxy_health:v1:qps:"
#: proxy_tab 批量写的建议锁（Redis SET NX EX）
_WRITE_LOCK_PREFIX = "proxy_batch_lock:"


class ProxyHealthState(StrEnumAutoDoc):
    """代理健康状态。

    流转（失败累计 cf，成功清零）：

    - ``cold``：无健康记录（未验证）。只能被 slow 档按比例探测；
    - ``hot``：最近表现良好（``ewma_success`` 高、未在冷却），fast 档的主池；
    - ``warm``：连续失败 >= warm_after_fails，冷却时间开始指数增长；
    - ``suspect``：连续失败 >= suspect_after_fails，只允许 slow 档低频探测；
    - ``quarantine``：风控层命中（412/352）或连续失败 >= quarantine_after_fails，
      按 IP 长冷却（2~6h），期间任何档位都不取；
    - ``dead``：连续失败 >= dead_after_fails，长冷却且不进 fast 池，
      只有 slow 档冷却到期后的探测能把它救回来。
    """

    COLD = "cold"
    HOT = "hot"
    WARM = "warm"
    SUSPECT = "suspect"
    QUARANTINE = "quarantine"
    DEAD = "dead"

    @property
    def is_usable(self) -> bool:
        return self in (ProxyHealthState.HOT, ProxyHealthState.WARM)


class ProxyFailureKind(StrEnumAutoDoc):
    """代理失败的分流口径。

    - ``network``：网络层（curl 28/7/35、407、连接失败、超时）；
      扣分 + 连续失败计数 + 10~30 分钟冷却；
    - ``risk_control``：风控层（412 / 352）；按 IP 冷却 2~6 小时；
    - ``response``：代理返回了真实的上游错误（HTTP 通了但内容不可用）；
      按网络层处理，但单独记数，便于区分「代理坏」和「上游坏」；
    - ``unknown``：无法归类；按网络层处理。
    """

    NETWORK = "network"
    RISK_CONTROL = "risk_control"
    RESPONSE = "response"
    UNKNOWN = "unknown"


class ProxyHealthRecord(CustomBaseModel):
    """单个代理的健康明细（Redis 热缓存里的一条记录）。"""

    state: ProxyHealthState = Field(default=ProxyHealthState.COLD)
    consecutive_fail: int = Field(default=0, description="连续失败次数，成功即清零")
    ewma_success: float = Field(
        default=0.0, description="近期成功率 EWMA（0~1），fast 档准入依据"
    )
    cooldown_until: int = Field(default=0, description="冷却到期 unix 秒；0 表示未冷却")
    success_total: int = 0
    fail_total: int = 0
    quarantine_total: int = Field(default=0, description="被风控层命中的累计次数")
    update_ts: int = 0
    last_kind: ProxyFailureKind | None = None

    def is_cooling(self, now: int | None = None) -> bool:
        return self.cooldown_until > (now if now is not None else int(time.time()))

    def remaining_cooldown(self, now: int | None = None) -> int:
        return max(0, self.cooldown_until - (now if now is not None else int(time.time())))


class ProxyHealthMap(CustomBaseModel):
    """一批代理的健康记录（field=代理串）。

    用模型包一层而不是到处传裸 dict：调用方只能通过 ``records`` / ``get`` 访问，
    避免「键拼错 / 缺省值不一致」这类低级错误扩散到选代理逻辑里。
    """

    records: dict[str, ProxyHealthRecord] = Field(default_factory=dict)

    def get(self, proxy_key: str) -> ProxyHealthRecord:
        return self.records.get(proxy_key) or ProxyHealthRecord()

    def has(self, proxy_key: str) -> bool:
        return proxy_key in self.records

    def __len__(self) -> int:
        return len(self.records)


class ProxyInFlightMap(CustomBaseModel):
    """一批代理的当前在途并发数。"""

    counts: dict[str, int] = Field(default_factory=dict)

    def get(self, proxy_key: str) -> int:
        return self.counts.get(proxy_key, 0)

    def __len__(self) -> int:
        return len(self.counts)


class ProxyHealthCounts(CustomBaseModel):
    """分档数量快照（供调度做背压 / 供接口与日志观测）。

    前缀口径（``prefix_*``）才是「实际可用性」：地址级 hot 里有一大批是
    「同一 /24 同生共死」的成员，整段冷却时它们一条都取不到。
    """

    cold: int = Field(default=0, description="无健康记录（未验证）的代理数，需抽样估算")
    hot: int = 0
    warm: int = 0
    suspect: int = 0
    quarantine: int = 0
    dead: int = 0
    cooling: int = Field(default=0, description="当前处于冷却中的代理数")
    # ---- 前缀口径（IPv6 /64、IPv4 /24 归并）----
    prefix_hot: int = 0
    prefix_warm: int = 0
    prefix_suspect: int = 0
    prefix_quarantine: int = 0
    prefix_dead: int = 0
    prefix_cooling: int = Field(default=0, description="当前处于冷却中的前缀数（全局桶）")
    prefix_cooling_by_scope: dict[str, int] = Field(
        default_factory=dict,
        description="按风控域（scope）统计的冷却前缀数；键 ``*`` 为历史全局桶",
    )
    update_ts: int = 0

    @property
    def known_total(self) -> int:
        return self.hot + self.warm + self.suspect + self.quarantine + self.dead

    @property
    def usable_total(self) -> int:
        """未被冷却、可参与取用的数量（hot + warm）。"""
        return self.hot + self.warm

    @property
    def prefix_known_total(self) -> int:
        return (
            self.prefix_hot
            + self.prefix_warm
            + self.prefix_suspect
            + self.prefix_quarantine
            + self.prefix_dead
        )

    def to_log_str(self) -> str:
        scope_text = ",".join(
            f"{scope}={count}" for scope, count in sorted(self.prefix_cooling_by_scope.items())
        )
        return (
            f"hot={self.hot} warm={self.warm} suspect={self.suspect} "
            f"quarantine={self.quarantine} dead={self.dead} "
            f"cooling={self.cooling} cold={self.cold} | "
            f"prefix(hot={self.prefix_hot} warm={self.prefix_warm} "
            f"suspect={self.prefix_suspect} quarantine={self.prefix_quarantine} "
            f"dead={self.prefix_dead} cooling={self.prefix_cooling}"
            f"{'; by_scope=' + scope_text if scope_text else ''})"
        )


class ProxyPrefixRecord(ProxyHealthRecord):
    """前缀级健康明细（IPv6 /64、IPv4 /24 归并后的一条记录）。

    字段复用地址级（state / cf / ewma / cd / 计数），只多出两个专属字段：

    - ``risk_level``：412/352 风控冷却阶梯（0 = 还没被风控命中过），
      每进入一轮新冷却升一级、成功后回落一级；
    - ``unresolvable_hits``：captcha 硬拒绝（no_geetest）累计命中次数，
      用来决定出口隔离的阶梯时长（30→60→120 分钟），成功后同样回落。
    """

    risk_level: int = Field(default=0, description="风控冷却阶梯档位（0 起）")
    unresolvable_hits: int = Field(
        default=0, description="captcha 硬拒绝（no_geetest）累计命中次数"
    )


class ProxyPrefixMap(CustomBaseModel):
    """一批前缀的健康记录（field=前缀串）。缺失的按「无记录 = 未冷却」处理。"""

    records: dict[str, ProxyPrefixRecord] = Field(default_factory=dict)

    def get(self, prefix: str) -> ProxyPrefixRecord:
        return self.records.get(prefix) or ProxyPrefixRecord()

    def has(self, prefix: str) -> bool:
        return prefix in self.records

    def __len__(self) -> int:
        return len(self.records)


class ProxySelectionState(CustomBaseModel):
    """一次选代理用的健康快照（地址级明细 + 前缀级闸门）。

    选代理时必须保持「随机主键起点 O(1)」：这里只对**已取回的候选批**做批量读
    （一条 pipeline），逐条判定都在内存里完成，不新增任何全表扫描。
    """

    address: ProxyHealthMap = Field(default_factory=ProxyHealthMap)
    address_in_flight: ProxyInFlightMap = Field(default_factory=ProxyInFlightMap)
    prefixes: ProxyPrefixMap = Field(default_factory=ProxyPrefixMap)
    prefix_in_flight: ProxyInFlightMap = Field(default_factory=ProxyInFlightMap)
    excluded_prefixes: frozenset[str] = Field(
        default_factory=frozenset, description="本任务内已失败代理所在的前缀（同段不再换地址重试）"
    )

    def prefix_allows(
        self,
        prefix: str,
        now: int | None = None,
        enforce_health: bool = True,
    ) -> bool:
        """该前缀是否放行（冷却 / 在途配额 / 本任务排除，三者任一命中即拒）。

        :param enforce_health: ``False`` 时只保留「本任务内已失败网段」这一条排除，
            不看段级冷却与段级在途。slow 档默认就是这个口径（对齐老版本
            ``select_proxy("rand")``：网段冷却/在途只记账，不当闸门）。
        """
        if not prefix:
            return True
        if prefix in self.excluded_prefixes:
            return False
        if not enforce_health:
            return True
        return proxy_health_store.is_prefix_eligible(
            self.prefixes.get(prefix), self.prefix_in_flight.get(prefix), now
        )


class ProxyPersistSnapshot(CustomBaseModel):
    """``flush_proxy_health`` 一轮心跳所需的 Redis 快照。

    把「地址级冷却集合 + 前缀级冷却集合 + 两者明细 + 前缀成员集合」一次性取回，
    供落盘阶段在内存里做过滤与拼装，避免逐前缀串行往返。
    """

    cooling_keys: list[str] = Field(default_factory=list)
    address: ProxyHealthMap = Field(default_factory=ProxyHealthMap)
    cooling_prefixes: list[str] = Field(default_factory=list)
    prefixes: ProxyPrefixMap = Field(default_factory=ProxyPrefixMap)
    prefix_members: dict[str, list[str]] = Field(
        default_factory=dict, description="前缀 → 该段下被实际使用过的代理串（全量）"
    )


class PrefixFailurePlan(CustomBaseModel):
    """一次前缀级失败要落地的变更（把「读 → 决策 → 写」拆开，便于单测）。

    - ``claim_episode``：需要抢占「本轮风控冷却」的互斥标记；
    - ``cooldown``：本次要施加的冷却秒数（0 = 不冷却，只累加计数）；
    - ``next_risk_level``：抢占成功后要写入的阶梯档位。
    """

    state: ProxyHealthState = Field(default=ProxyHealthState.COLD)
    cooldown: int = Field(default=0, description="本次施加的冷却秒数，0 表示不冷却")
    claim_episode: bool = Field(default=False, description="是否需要抢占本轮冷却的互斥标记")
    next_risk_level: int = Field(default=0, description="抢占成功后写入的阶梯档位")
    risk_control: bool = Field(default=False, description="是否为 412/352 类风控信号")


class CaptchaUnresolvableIsolation(CustomBaseModel):
    """一次 captcha 硬拒绝（no_geetest）施加到出口前缀上的隔离结果。"""

    prefix: str = Field(description="出口前缀（IPv4 /24、IPv6 /64 …）")
    scope: str = Field(description="生效的风控域（归一化后的 scope 桶）")
    hits: int = Field(description="该前缀累计命中次数（决定阶梯档位）")
    cooldown: int = Field(description="本次施加的冷却秒数")
    until: int = Field(description="冷却到期时间（unix 秒）")


class PrefixCoolingItem(CustomBaseModel):
    """运维只读视图里的一条「前缀 × 风控域」隔离明细。"""

    prefix: str
    scope: str
    state: ProxyHealthState
    risk_level: int
    cooldown_until: int
    remaining_seconds: int
    fail_total: int
    success_total: int
    unresolvable_hits: int


class PrefixCoolingSnapshot(CustomBaseModel):
    """运维只读视图：指定风控域当前仍在冷却的前缀列表。"""

    scope: str
    now: int
    items: list[PrefixCoolingItem] = Field(default_factory=list)


class PrefixCoolingClearRequest(CustomBaseModel):
    """受控清除请求：必须给出操作人与理由，便于事后审计。"""

    prefix: str = Field(min_length=1, description="要解除隔离的前缀串")
    scope: str | None = Field(default=None, description="风控域；空 = 全局桶 *")
    operator: str = Field(min_length=1, description="操作人（必填，写审计日志）")
    reason: str = Field(min_length=1, description="操作理由（必填，写审计日志）")


class PrefixCoolingClearResult(CustomBaseModel):
    """受控清除的执行回执。"""

    prefix: str
    scope: str
    operator: str
    reason: str
    cleared_cooling: bool = Field(default=False, description="是否从冷却 zset 摘除")
    cleared_detail: bool = Field(default=False, description="是否重写了前缀明细")
    deleted_episode_keys: int = Field(default=0, description="删除的本轮冷却互斥标记数")


def seed_health_record(
    success_times: int | None, score: int | None
) -> ProxyHealthRecord:
    """Redis 无记录时的冷启动推断（不发 Redis 读写，纯计算）。

    口径刻意保守：只有「历史上成功过若干次且分数为正」的老代理才被当成 ``warm``
    并给出刚好达标的 EWMA；其余一律 ``cold``（只能被 slow 档探测），
    避免 Redis 被清空后 fast 档又一次次抽到从未验证的垃圾代理。
    """
    cfg = CONFIG.proxy_health
    cfg_min_success = max(1, cfg.seed_success_times)
    if (success_times or 0) >= cfg_min_success and (score or 0) >= cfg.seed_min_score:
        return ProxyHealthRecord(
            state=ProxyHealthState.WARM,
            consecutive_fail=0,
            ewma_success=min(1.0, cfg.fast_min_ewma),
            success_total=int(success_times or 0),
            update_ts=int(time.time()),
        )
    return ProxyHealthRecord()


def is_self_built_exit(proxy_key: str) -> bool:
    """该代理串是否为本机自建出口（``CONFIG.my_ipv6_addr`` 配置项）。

    自建出口**不是** ``proxy_tab`` 成员：MySQL 侧没有这一行
    （``update_to_proxy_list`` 直接跳过）。一旦把它的地址级状态写进
    ``hot`` / ``warm`` / ``suspect``，取样时就会抽到「Redis 有、MySQL 查不到」的
    脏成员，整次取代理被判成「没有可用代理」（2026-12-07 动态爬虫池级失败根因）。
    它只参与**前缀级**（IPv6 /64、IPv4 /24）健康统计。
    """
    local = (CONFIG.my_ipv6_addr or "").strip().rstrip("/")
    if not local:
        return False
    return (proxy_key or "").strip().rstrip("/") == local


class ProxyHealthStore:
    """代理健康状态的 Redis 存储（异步、短超时、永不抛异常）。"""

    def __init__(self) -> None:
        cfg = CONFIG.proxy_health
        # 连接池延迟到首次使用时创建：本模块会被 CONFIG / SQLHelper 间接 import，
        # 模块导入期不应建立任何 socket。
        self._pool: aioredis.ConnectionPool | None = None
        # 客户端与连接池一起缓存：redis-py 的 asyncio 客户端可并发复用，
        # 每次调用都 new 一个 Redis 只会给心跳 / 选代理热路径增加无谓开销。
        self._client: aioredis.Redis | None = None
        self._cfg = cfg
        self._counts_cache: ProxyHealthCounts | None = None
        self._counts_cache_ts: float = 0.0
        self._warn_ts: float = 0.0
        # 已观测到「处于冷却」的前缀：只用于冷却结束打一条 WARNING。
        # 冷却开始的那条 WARNING 在 record_failure 里（带阶梯档次）。
        self._cooling_prefixes: set[str] = set()
        # 冷却成员最近一次「明细被心跳读取」的单调时钟：按 persist_heartbeat_seconds
        # 只读到期项，避免每 60s 把上千个前缀的 HGETALL / SMEMBERS 全量解析一遍。
        # 键是 (命名空间, 成员)：命名空间 "a"=地址级、"p"=前缀级，两者不会互相覆盖。
        self._persist_seen: dict[tuple[str, str], float] = {}
        # ---- 健康记账合批（write-behind）----
        # 每次 record_success / record_failure 都同步执行 2 次 Redis pipeline，
        # 在风控风暴时会放大连接创建 → getaddrinfo 风暴。这里把「写」攒进内存队列，
        # 由后台 flusher 每 0.5~2s 合批成一次 pipeline；读（_read_state）仍同步，
        # 保证状态迁移计算读到的前值是最新落库值（最终一致只影响写，不影响准入判定）。
        self._write_buffer: list[Callable[[Any], None]] = []
        self._write_buffer_lock = threading.Lock()
        self._flush_tasks: set[asyncio.Task[None]] = set()
        self._flush_loop_task: asyncio.Task[None] | None = None
        # 合批写入的前缀冷却本地镜像：冷却是「准入判定」，不能因为写被延迟而
        # 把刚命中风控的代理误判为可用。写缓冲时同步更新，读取时取本地与 Redis 的较大值。
        self._local_prefix_cooling: dict[tuple[str, str], int] = {}

    # region 基础设施
    @property
    def cfg(self):
        return CONFIG.proxy_health

    def _get_client(self) -> aioredis.Redis:
        """复用同一个 Redis 客户端（连接池仍是首次使用时才创建）。

        redis-py 的 asyncio 客户端本身并发安全（每个命令从连接池取一条连接），
        旧实现每次调用都 ``Redis(connection_pool=...)`` 新建客户端，
        抓栈里它出现在每次心跳 / 选代理的热路径上，纯属无谓开销。
        """
        client = self._client
        if client is not None:
            return client
        if self._pool is None:
            redis_cfg = CONFIG.database.proxyRedis
            cfg = self.cfg
            # host 已在 CONFIG 导入期由服务名固化为 IP（DNS_CACHE__PIN_SERVICE_HOSTS），
            # 连接池重连不再触发 getaddrinfo；health_check_interval 让空闲连接轻量探活，
            # 避免超时后整池同时重连形成解析 / 握手风暴。
            self._pool = aioredis.ConnectionPool.from_url(
                url=(
                    f"redis://:{redis_cfg.pwd}@{redis_cfg.host}:{redis_cfg.port}"
                    f"/{redis_cfg.db}?decode_responses=True"
                ),
                max_connections=64,
                socket_timeout=cfg.redis_timeout,
                socket_connect_timeout=cfg.redis_timeout,
                socket_keepalive=True,
                health_check_interval=30,
            )
        self._client = aioredis.Redis(
            connection_pool=self._pool,
            health_check_interval=30,
        )
        return self._client

    def _warn(self, msg: str) -> None:
        """Redis 异常限流告警：热路径上失败一次不能刷屏。"""
        now = time.monotonic()
        if now - self._warn_ts < 60:
            return
        self._warn_ts = now
        sql_log.warning(f"代理健康缓存不可用（本次仅告警一次/分钟）：{msg}")

    # region 健康记账合批（write-behind）
    def _enqueue_write(self, build_commands: Callable[[Any], None]) -> None:
        """把一次「写 pipeline 的命令序列」攒进内存队列，不等待 Redis 往返。

        ``build_commands(pipe)`` 必须是纯函数式的：在 flusher 里拿到一个 pipeline 后
        重放命令。调用方传进来的闭包已对 record 做 ``model_copy(deep=True)``，
        后续业务对返回 record 的改动不会污染待写内容。
        """
        cfg = self.cfg
        if not cfg.health_write_batch_enabled:
            return
        with self._write_buffer_lock:
            self._write_buffer.append(build_commands)
            should_flush = len(self._write_buffer) >= cfg.health_write_batch_size
        if should_flush:
            self._schedule_flush()

    def _schedule_flush(self) -> None:
        """在后台调度一次 flush（绝不在请求返回路径同步等 Redis）。"""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return  # 无事件循环（同步上下文）：交给后台周期 flusher
        task = loop.create_task(self.flush_writes())
        self._flush_tasks.add(task)
        task.add_done_callback(self._flush_tasks.discard)

    async def flush_writes(self) -> None:
        """把缓冲的写命令合成一次 pipeline 执行（单测可直接 await 本方法）。"""
        cfg = self.cfg
        with self._write_buffer_lock:
            if not self._write_buffer:
                return
            batch = self._write_buffer[: cfg.health_write_max_buffer]
            self._write_buffer = self._write_buffer[cfg.health_write_max_buffer :]
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                for build_commands in batch:
                    build_commands(pipe)
                await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"合批写入健康记录失败（{len(batch)} 条）：{type(e).__name__} {e}")

    async def _periodic_flush(self) -> None:
        """后台定时 flusher：按窗口把未落盘的记账写回 Redis。"""
        while True:
            await asyncio.sleep(self.cfg.health_write_flush_interval)
            await self.flush_writes()

    async def start_write_flusher(self) -> None:
        """启动后台 flusher（ lifespan 调用；重复调用幂等）。"""
        if self._flush_loop_task and not self._flush_loop_task.done():
            return
        self._flush_loop_task = asyncio.create_task(self._periodic_flush())

    async def stop_write_flusher(self) -> None:
        """停止 flusher 并落盘最后一批，避免退出时丢太多记账。"""
        if self._flush_loop_task:
            self._flush_loop_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._flush_loop_task
            self._flush_loop_task = None
        await self.flush_writes()
        for task in list(self._flush_tasks):
            if not task.done():
                task.cancel()

    # endregion 健康记账合批

    @staticmethod
    def _detail_key(proxy_key: str) -> str:
        return f"{_DETAIL_PREFIX}{proxy_key}"

    @staticmethod
    def _state_set_key(state: ProxyHealthState) -> str:
        return f"{_STATE_SET_PREFIX}{state.value}"

    @staticmethod
    def _in_flight_key(proxy_key: str) -> str:
        return f"{_IN_FLIGHT_PREFIX}{proxy_key}"

    @staticmethod
    def _normalize_scope(scope: str | None) -> str:
        """scope 归一化：空值 / ``*`` 都是历史全局桶。"""
        return str(scope) if scope else "*"

    @classmethod
    def _prefix_detail_key(cls, prefix: str, scope: str | None = None) -> str:
        """前缀明细 key：全局桶沿用旧 key，scope 桶用 ``prefix_detail:<scope>|<prefix>``。"""
        scope_name = cls._normalize_scope(scope)
        if scope_name == "*":
            return f"{_PREFIX_DETAIL_PREFIX}{prefix}"
        return f"{_PREFIX_DETAIL_PREFIX}{scope_name}|{prefix}"

    @classmethod
    def _prefix_cooling_key(cls, scope: str | None = None) -> str:
        """前缀冷却 zset key：``*`` 用旧 key，其余用 ``prefix_cooling:<scope>``。"""
        scope_name = cls._normalize_scope(scope)
        if scope_name == "*":
            return _PREFIX_COOLING_KEY
        return f"{_PREFIX_COOLING_SCOPE_PREFIX}{scope_name}"

    @staticmethod
    def _prefix_state_set_key(state: ProxyHealthState) -> str:
        return f"{_PREFIX_STATE_SET_PREFIX}{state.value}"

    @staticmethod
    def _prefix_in_flight_key(prefix: str) -> str:
        return f"{_PREFIX_IN_FLIGHT_PREFIX}{prefix}"

    @staticmethod
    def _prefix_members_key(prefix: str) -> str:
        return f"{_PREFIX_MEMBERS_PREFIX}{prefix}"

    @classmethod
    def _prefix_episode_key(cls, prefix: str, scope: str | None = None) -> str:
        """「本轮风控冷却」互斥标记：scope 桶必须独立，否则 A 接口的冷却会挡住 B 接口。"""
        scope_name = cls._normalize_scope(scope)
        if scope_name == "*":
            return f"{_PREFIX_EPISODE_PREFIX}{prefix}"
        return f"{_PREFIX_EPISODE_PREFIX}{scope_name}|{prefix}"

    # endregion

    # region 读取
    async def get(self, proxy_key: str) -> ProxyHealthRecord:
        if not proxy_key:
            return ProxyHealthRecord()
        try:
            client = self._get_client()
            raw = await client.hgetall(self._detail_key(proxy_key))
        except Exception as e:  # noqa: BLE001 健康缓存失败必须降级
            self._warn(f"hgetall 失败：{type(e).__name__} {e}")
            return ProxyHealthRecord()
        return self._parse(raw)

    async def get_many(self, proxy_keys: Sequence[str]) -> ProxyHealthMap:
        """批量读取（选代理时对一批候选一次取回，pipeline 单次往返）。

        只返回**有记录**的代理：没有记录的由调用方按 ``seed_health_record`` 推断，
        Redis 里不会因为「读到一次空值」就写满冷数据。
        """
        keys = [k for k in proxy_keys if k]
        if not keys:
            return ProxyHealthMap()
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                for key in keys:
                    pipe.hgetall(self._detail_key(key))
                results = await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"批量 hgetall 失败：{type(e).__name__} {e}")
            return ProxyHealthMap()
        return ProxyHealthMap(
            records={key: self._parse(raw) for key, raw in zip(keys, results) if raw}
        )

    def _parse(self, raw: dict) -> ProxyHealthRecord:
        if not raw:
            return ProxyHealthRecord()
        try:
            return ProxyHealthRecord(
                state=ProxyHealthState(raw.get("state") or ProxyHealthState.COLD.value),
                consecutive_fail=int(raw.get("cf") or 0),
                ewma_success=float(raw.get("ewma") or 0.0),
                cooldown_until=int(raw.get("cd") or 0),
                success_total=int(raw.get("ok") or 0),
                fail_total=int(raw.get("fail") or 0),
                quarantine_total=int(raw.get("qn") or 0),
                update_ts=int(raw.get("ts") or 0),
                last_kind=(
                    ProxyFailureKind(raw["kind"]) if raw.get("kind") else None
                ),
            )
        except Exception:  # noqa: BLE001 脏数据按 cold 处理
            return ProxyHealthRecord()

    async def get_prefix(
        self, prefix: str, scope: str | None = None
    ) -> ProxyPrefixRecord:
        """单个前缀的明细（无记录 = 未冷却，返回默认值）。"""
        if not prefix:
            return ProxyPrefixRecord()
        try:
            client = self._get_client()
            raw = await client.hgetall(self._prefix_detail_key(prefix, scope))
        except Exception as e:  # noqa: BLE001
            self._warn(f"读取前缀明细失败：{type(e).__name__} {e}")
            return ProxyPrefixRecord()
        return self._parse_prefix(raw)

    async def get_prefixes(
        self, prefixes: Sequence[str], scope: str | None = None
    ) -> ProxyPrefixMap:
        """批量读取前缀明细（选代理时一次 pipeline 取回，O(候选数)）。"""
        unique = [p for p in dict.fromkeys(prefixes) if p]
        if not unique:
            return ProxyPrefixMap()
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                for prefix in unique:
                    pipe.hgetall(self._prefix_detail_key(prefix, scope))
                results = await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"批量读取前缀明细失败：{type(e).__name__} {e}")
            return ProxyPrefixMap()
        return ProxyPrefixMap(
            records={
                prefix: self._parse_prefix(raw)
                for prefix, raw in zip(unique, results)
                if raw
            }
        )

    def _parse_prefix(self, raw: dict) -> ProxyPrefixRecord:
        if not raw:
            return ProxyPrefixRecord()
        base = self._parse(raw)
        try:
            return ProxyPrefixRecord(
                **base.model_dump(),
                risk_level=int(raw.get("rl") or 0),
                unresolvable_hits=int(raw.get("uc") or 0),
            )
        except Exception:  # noqa: BLE001 脏数据按 cold 处理
            return ProxyPrefixRecord()

    async def get_counts(self, force: bool = False) -> ProxyHealthCounts:
        """分档数量（SCARD，O(1)），进程内缓存 ``count_cache_seconds`` 秒。"""
        now = time.monotonic()
        cached = self._counts_cache
        if (
            not force
            and cached is not None
            and now - self._counts_cache_ts < max(0, self.cfg.count_cache_seconds)
        ):
            return cached
        ts = int(time.time())
        counts = ProxyHealthCounts(update_ts=ts)
        ordered = [s for s in ProxyHealthState if s is not ProxyHealthState.COLD]
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                for state in ordered:
                    pipe.scard(self._state_set_key(state))
                pipe.zcount(_COOLING_KEY, ts, "+inf")
                for state in ordered:
                    pipe.scard(self._prefix_state_set_key(state))
                pipe.zcount(_PREFIX_COOLING_KEY, ts, "+inf")
                results = await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"统计分档数量失败：{type(e).__name__} {e}")
            return cached or counts
        # 顺序与上面 pipe 的顺序一一对应（跳过 cold）
        split = len(ordered) + 1
        for state, value in zip(ordered, results[: len(ordered)]):
            setattr(counts, state.value, int(value or 0))
        counts.cooling = int(results[len(ordered)] or 0)
        for state, value in zip(ordered, results[split:-1]):
            setattr(counts, f"prefix_{state.value}", int(value or 0))
        counts.prefix_cooling = int(results[-1] or 0)
        # 按 scope 的前缀冷却统计：key 数量 = 用过的 scope 数（个位数），
        # 但为了不把扫描放在热路径，只在本次真正回源时做一次。
        try:
            scope_keys = [
                key
                async for key in client.scan_iter(
                    match=f"{_PREFIX_COOLING_SCOPE_PREFIX}*", count=100
                )
            ]
            by_scope: dict[str, int] = {"*": counts.prefix_cooling}
            if scope_keys:
                async with client.pipeline(transaction=False) as pipe:
                    for key in scope_keys:
                        pipe.zcount(key, ts, "+inf")
                    scope_counts = await pipe.execute()
                for key, value in zip(scope_keys, scope_counts):
                    scope_name = key[len(_PREFIX_COOLING_SCOPE_PREFIX) :]
                    if scope_name:
                        by_scope[scope_name] = int(value or 0)
            counts.prefix_cooling_by_scope = by_scope
        except Exception as e:  # noqa: BLE001 观测失败不影响主统计
            self._warn(f"统计按 scope 的前缀冷却失败：{type(e).__name__} {e}")
            counts.prefix_cooling_by_scope = {"*": counts.prefix_cooling}
        self._counts_cache = counts
        self._counts_cache_ts = now
        return counts

    async def get_in_flight(self, proxy_keys: Sequence[str]) -> ProxyInFlightMap:
        """批量取在途并发数（MGET 单次往返）。"""
        keys = [k for k in proxy_keys if k]
        if not keys:
            return ProxyInFlightMap()
        try:
            client = self._get_client()
            values = await client.mget([self._in_flight_key(k) for k in keys])
        except Exception as e:  # noqa: BLE001
            self._warn(f"读取在途计数失败：{type(e).__name__} {e}")
            return ProxyInFlightMap()
        return ProxyInFlightMap(
            counts={key: int(value or 0) for key, value in zip(keys, values)}
        )

    async def read_selection_state(
        self,
        proxy_keys: Sequence[str],
        prefixes: Sequence[str],
        excluded_prefixes: frozenset[str] | set[str] = frozenset(),
    ) -> ProxySelectionState:
        """选代理用的健康快照：**一次 pipeline** 取回地址级 + 前缀级（各含在途）。

        等价于原来的 ``get_many`` + ``get_in_flight``，再叠加前缀维度；
        合并成一条 pipeline 是为了不让「加一层前缀判定」变成 4 次 Redis 往返。
        """
        keys = [k for k in dict.fromkeys(proxy_keys) if k]
        unique_prefixes = [p for p in dict.fromkeys(prefixes) if p]
        if not keys and not unique_prefixes:
            return ProxySelectionState(excluded_prefixes=frozenset(excluded_prefixes))
        order: list[str] = []
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                for key in keys:
                    pipe.hgetall(self._detail_key(key))
                    order.append("address")
                if keys:
                    pipe.mget([self._in_flight_key(k) for k in keys])
                    order.append("address_flight")
                for prefix in unique_prefixes:
                    pipe.hgetall(self._prefix_detail_key(prefix))
                    order.append("prefix")
                if unique_prefixes:
                    pipe.mget([self._prefix_in_flight_key(p) for p in unique_prefixes])
                    order.append("prefix_flight")
                results = await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"批量读取选代理状态失败：{type(e).__name__} {e}")
            return ProxySelectionState(excluded_prefixes=frozenset(excluded_prefixes))
        address_records: dict[str, ProxyHealthRecord] = {}
        address_counts: dict[str, int] = {}
        prefix_records: dict[str, ProxyPrefixRecord] = {}
        prefix_counts: dict[str, int] = {}
        address_cursor = 0
        prefix_cursor = 0
        for kind, value in zip(order, results):
            match kind:
                case "address":
                    key = keys[address_cursor]
                    address_cursor += 1
                    if value:
                        address_records[key] = self._parse(value)
                case "address_flight":
                    address_counts = {
                        key: int(count or 0)
                        for key, count in zip(keys, value or [])
                    }
                case "prefix":
                    prefix = unique_prefixes[prefix_cursor]
                    prefix_cursor += 1
                    if value:
                        prefix_records[prefix] = self._parse_prefix(value)
                case "prefix_flight":
                    prefix_counts = {
                        prefix: int(count or 0)
                        for prefix, count in zip(unique_prefixes, value or [])
                    }
        return ProxySelectionState(
            address=ProxyHealthMap(records=address_records),
            address_in_flight=ProxyInFlightMap(counts=address_counts),
            prefixes=ProxyPrefixMap(records=prefix_records),
            prefix_in_flight=ProxyInFlightMap(counts=prefix_counts),
            excluded_prefixes=frozenset(excluded_prefixes),
        )

    async def list_cooling_keys(self, limit: int = 1000) -> list[str]:
        """当前仍在冷却的代理串（按到期时间升序，最多 ``limit`` 条）。"""
        now = int(time.time())
        try:
            client = self._get_client()
            # 顺手清掉已经过期的成员，zset 不会无限增长
            await client.zremrangebyscore(_COOLING_KEY, "-inf", now)
            return await client.zrangebyscore(_COOLING_KEY, now, "+inf", start=0, num=limit)
        except Exception as e:  # noqa: BLE001
            self._warn(f"读取冷却集合失败：{type(e).__name__} {e}")
            return []

    async def sample_state_keys(
        self, states: Sequence[ProxyHealthState], count: int
    ) -> list[str]:
        """从指定分档的集合里随机取样（``SRANDMEMBER``，O(count)，不扫全表）。

        这是「优先用已验证代理」的关键：代理池 68 万行里已验证的只有几千条，
        靠「随机主键起点 + 32 行候选」几乎抽不到（实测 80 次里只有 1 次）。
        分档集合本身就是一份可枚举的候选名单，直接从中取样才拿得到好代理。
        """
        states = [s for s in states if s is not ProxyHealthState.COLD]
        if not states or count <= 0:
            return []
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                for state in states:
                    pipe.srandmember(self._state_set_key(state), count)
                results = await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"取样已验证代理失败：{type(e).__name__} {e}")
            return []
        keys: list[str] = []
        seen: set[str] = set()
        # 按 states 顺序取（调用方把 hot 放在前面，天然优先），同一条只出现一次
        for group in results:
            for key in group or []:
                if key and key not in seen and len(keys) < count:
                    seen.add(key)
                    keys.append(key)
        return keys

    async def forget_state(self, proxy_key: str) -> None:
        """把一条代理从所有分档集合里摘掉（MySQL 里已不可用的僵尸成员）。

        MySQL 才是代理池的真相：行被删 / status 被置黑之后，Redis 集合里的残留
        必须清掉，否则每次取样都会抽到它、白跑一次查库。
        """
        await self.forget_states([proxy_key])

    async def forget_states(self, proxy_keys: Sequence[str]) -> int:
        """批量版 ``forget_state``：一次 pipeline 清掉一批脏成员，返回清理条数。

        供「取代理时抽到 MySQL 点查不到的成员」与启动自愈（``prune_state_sets``）
        共用：逐条 ``forget_state`` 会产生 N 次往返，脏成员成批出现时不可接受。
        """
        keys = [key for key in dict.fromkeys(proxy_keys) if key]
        if not keys:
            return 0
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                for proxy_key in keys:
                    for state in ProxyHealthState:
                        pipe.srem(self._state_set_key(state), proxy_key)
                    pipe.delete(self._detail_key(proxy_key))
                    prefix = proxy_prefix_of(proxy_key)
                    if prefix:
                        # 同时从「前缀成员集合」摘掉：它已经不可用，
                        # 前缀冷却时不该再为它回写 MySQL。
                        pipe.srem(self._prefix_members_key(prefix), proxy_key)
                await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"清理失效代理失败：{type(e).__name__} {e}")
            return 0
        return len(keys)

    async def list_state_keys(
        self, states: Sequence[ProxyHealthState], limit: int = 5000
    ) -> list[str]:
        """枚举指定分档集合的成员（``SSCAN``，有界；供启动自愈与排障用）。

        与 ``sample_state_keys`` 的区别是「全量枚举」而不是随机取样：启动时要把
        「Redis 有、MySQL 无」的历史脏成员一次性清干净，随机取样只能清到被抽中的那部分。
        """
        wanted = [state for state in states if state is not ProxyHealthState.COLD]
        if not wanted or limit <= 0:
            return []
        keys: list[str] = []
        seen: set[str] = set()
        try:
            client = self._get_client()
            for state in wanted:
                if len(keys) >= limit:
                    break
                async for key in client.sscan_iter(
                    self._state_set_key(state), count=500
                ):
                    if not key or key in seen:
                        continue
                    seen.add(key)
                    keys.append(key)
                    if len(keys) >= limit:
                        break
        except Exception as e:  # noqa: BLE001
            self._warn(f"枚举分档集合失败：{type(e).__name__} {e}")
        return keys

    # endregion

    # region 在途并发计数
    async def acquire_in_flight(self, proxy_key: str) -> None:
        """标记「有一请求正在用该代理」；TTL 保证进程崩溃后自动释放。"""
        if not proxy_key:
            return
        try:
            client = self._get_client()
            key = self._in_flight_key(proxy_key)
            async with client.pipeline(transaction=False) as pipe:
                pipe.incr(key)
                pipe.expire(key, max(1, self.cfg.in_flight_ttl))
                await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"在途计数 +1 失败：{type(e).__name__} {e}")

    async def release_in_flight(self, proxy_key: str) -> None:
        if not proxy_key:
            return
        try:
            client = self._get_client()
            key = self._in_flight_key(proxy_key)
            value = await client.decr(key)
            if value is not None and value <= 0:
                # 计数归零直接删 key，避免 -1 残留让该代理永久「看起来忙」
                await client.delete(key)
        except Exception as e:  # noqa: BLE001
            self._warn(f"在途计数 -1 失败：{type(e).__name__} {e}")

    async def get_prefix_in_flight(self, prefixes: Sequence[str]) -> ProxyInFlightMap:
        """批量取前缀在途并发数（MGET 单次往返）。"""
        unique = [p for p in dict.fromkeys(prefixes) if p]
        if not unique:
            return ProxyInFlightMap()
        try:
            client = self._get_client()
            values = await client.mget(
                [self._prefix_in_flight_key(p) for p in unique]
            )
        except Exception as e:  # noqa: BLE001
            self._warn(f"读取前缀在途计数失败：{type(e).__name__} {e}")
            return ProxyInFlightMap()
        return ProxyInFlightMap(
            counts={p: int(value or 0) for p, value in zip(unique, values)}
        )

    async def acquire_prefix_in_flight(self, prefix: str) -> None:
        """同前缀在途 +1（TTL 兜底，进程崩溃自动释放）。"""
        if not prefix:
            return
        try:
            client = self._get_client()
            key = self._prefix_in_flight_key(prefix)
            async with client.pipeline(transaction=False) as pipe:
                pipe.incr(key)
                pipe.expire(key, max(1, self.cfg.in_flight_ttl))
                await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"前缀在途 +1 失败：{type(e).__name__} {e}")

    async def release_prefix_in_flight(self, prefix: str) -> None:
        if not prefix:
            return
        try:
            client = self._get_client()
            key = self._prefix_in_flight_key(prefix)
            value = await client.decr(key)
            if value is not None and value <= 0:
                await client.delete(key)
        except Exception as e:  # noqa: BLE001
            self._warn(f"前缀在途 -1 失败：{type(e).__name__} {e}")

    # endregion

    # region 前缀级读取 / 冷却
    def _effective_scope(self, scope: str | None) -> str:
        """本次实际生效的 scope：灰度关闭时一律回退全局桶 ``*``。"""
        if not bool(getattr(self.cfg, "risk_scope_enforce", True)):
            return "*"
        return self._normalize_scope(scope)

    async def prefix_cooldown_until(
        self, prefix: str, scope: str | None = None
    ) -> int:
        """该前缀在指定风控域的冷却到期时间（unix 秒，0 = 不在冷却）。

        同时负责**冷却起止的可观测性**：首次观测到冷却打一条 WARNING，
        冷却到期后再打一条「冷却结束」WARNING（懒探测，不需要定时任务）。
        """
        if not prefix:
            return 0
        effective = self._effective_scope(scope)
        now = int(time.time())
        # 本地镜像优先：合批写尚未落盘时，刚施加的冷却必须立即对准入生效。
        local_until = self._local_prefix_cooling.get((effective, prefix), 0)
        if local_until <= now:
            self._local_prefix_cooling.pop((effective, prefix), None)
            local_until = 0
        try:
            client = self._get_client()
            raw = await client.hget(self._prefix_detail_key(prefix, effective), "cd")
        except Exception as e:  # noqa: BLE001
            raw = None
            if not local_until:
                self._warn(f"读取前缀冷却失败：{type(e).__name__} {e}")
                return 0
        until = max(local_until, int(float(raw or 0)))
        self._note_prefix_cooldown(prefix, until > now, until, now, effective)
        return until if until > now else 0

    def _note_prefix_cooldown(
        self,
        prefix: str,
        cooling: bool,
        until: int,
        now: int,
        scope: str = "*",
    ) -> None:
        """前缀冷却状态迁移日志（按 scope 独立记录，避免一个接口的日志掩盖另一个）。"""
        key = f"{scope}|{prefix}"
        if cooling:
            if key in self._cooling_prefixes:
                return
            self._cooling_prefixes.add(key)
            # 防御性上限：长期运行后集合不应无限增长
            if len(self._cooling_prefixes) > 10000:
                self._cooling_prefixes.clear()
                self._cooling_prefixes.add(key)
            sql_log.warning(
                f"前缀 {prefix} 在风控域 {scope} 处于风控冷却中，剩余 {max(0, until - now)}s"
                f"（到期后该前缀才会在该接口重新参与选代理；不换地址绕 412/352）"
            )
            return
        if key not in self._cooling_prefixes:
            return
        self._cooling_prefixes.discard(key)
        sql_log.warning(
            f"前缀 {prefix} 在风控域 {scope} 的风控冷却结束，恢复可用（观测时间 {now}），"
            f"该前缀重新参与该接口的选代理"
        )

    async def is_prefix_cooling(
        self, prefix: str, scope: str | None = None
    ) -> bool:
        """该前缀在指定风控域是否处于冷却（专线闸门用，一次 HGET）。"""
        return await self.prefix_cooldown_until(prefix, scope) > 0

    async def cool_prefix_for_captcha(
        self,
        proxy_key: str,
        *,
        scope: str | None = None,
        cooldown_ladder: Sequence[int],
    ) -> CaptchaUnresolvableIsolation:
        """captcha 硬拒绝（``code=0`` 但不下发 geetest）：对出口前缀做**阶梯**隔离。

        与 ``record_failure(RISK_CONTROL)`` 的区别（这是 no_geetest 专用语义）：

        - 不推进 412/352 的风控阶梯（2h → 6h → 24h），按 ``unresolvable_hits``
          走自己的冷却阶梯（默认 30 → 60 → 120 分钟，末级封顶）；
        - 不写地址级状态（不改分档集合 / 不剔除代理行），只写 ``(scope, 前缀)``；
        - 网络超时 / 抖动不走这里 —— 只有「服务端明确回了 code=0 但没有 geetest」
          才代表这个出口无法通过 captcha 解除风控；重复命中同一前缀会升级阶梯。

        Redis 不可用时退化为「不冷却」（返回 0 命中的空结果），不能把异常抛进请求路径。
        """
        prefix = proxy_prefix_of(proxy_key)
        ladder = [int(step) for step in cooldown_ladder if int(step) > 0]
        empty = CaptchaUnresolvableIsolation(
            prefix=prefix, scope=str(scope or "*"), hits=0, cooldown=0, until=0
        )
        if not prefix or not ladder:
            return empty
        effective = self._effective_scope(scope)
        now = int(time.time())
        try:
            _, prefix_records = await self._read_state(
                proxy_key, prefix, [effective], None, want_address=False
            )
        except Exception as e:  # noqa: BLE001
            self._warn(f"读取 captcha 出口隔离状态失败：{type(e).__name__} {e}")
            return empty
        record = prefix_records.get(effective) or ProxyPrefixRecord()
        previous_state = record.state
        record.unresolvable_hits = max(0, record.unresolvable_hits) + 1
        hits = record.unresolvable_hits
        seconds = ladder[min(hits - 1, len(ladder) - 1)]
        # 用 RISK_CONTROL 作为 last_kind：冷却期内的「成功」不解冻这轮隔离
        # （与 _prefix_success_transition 的口径一致），但仍不动 risk_level 阶梯。
        record.state = ProxyHealthState.QUARANTINE
        record.cooldown_until = max(record.cooldown_until, now + seconds)
        record.last_kind = ProxyFailureKind.RISK_CONTROL
        record.update_ts = now
        await self._save_state(
            proxy_key=proxy_key,
            record=ProxyHealthRecord(),
            previous_state=None,
            prefix=prefix,
            prefix_records={effective: record},
            prefix_previous_states={effective: previous_state},
            # 只写前缀级：no_geetest 不是设备 / 地址级失败
            write_address=False,
            register_member=False,
        )
        self._note_prefix_cooldown(
            prefix, True, record.cooldown_until, now, effective
        )
        return CaptchaUnresolvableIsolation(
            prefix=prefix,
            scope=effective,
            hits=hits,
            cooldown=seconds,
            until=record.cooldown_until,
        )

    async def list_prefix_cooling(
        self, limit: int = 1000, scope: str | None = None
    ) -> list[str]:
        """指定风控域下仍在冷却的前缀（按到期时间升序，最多 ``limit`` 条）。"""
        now = int(time.time())
        key = self._prefix_cooling_key(self._effective_scope(scope))
        try:
            client = self._get_client()
            await client.zremrangebyscore(key, "-inf", now)
            return await client.zrangebyscore(key, now, "+inf", start=0, num=limit)
        except Exception as e:  # noqa: BLE001
            self._warn(f"读取前缀冷却集合失败：{type(e).__name__} {e}")
            return []

    async def describe_prefix_cooling(
        self, scope: str | None = None, limit: int = 200
    ) -> PrefixCoolingSnapshot:
        """运维只读入口：列出指定风控域下仍在冷却的前缀与明细（不修改任何状态）。"""
        effective = self._effective_scope(scope)
        now = int(time.time())
        prefixes = await self.list_prefix_cooling(
            limit=max(1, min(int(limit), 1000)), scope=effective
        )
        detail_map = await self.get_prefixes(prefixes, effective) if prefixes else ProxyPrefixMap()
        items = [
            PrefixCoolingItem(
                prefix=prefix,
                scope=effective,
                state=detail_map.get(prefix).state,
                risk_level=detail_map.get(prefix).risk_level,
                cooldown_until=detail_map.get(prefix).cooldown_until,
                remaining_seconds=max(0, detail_map.get(prefix).cooldown_until - now),
                fail_total=detail_map.get(prefix).fail_total,
                success_total=detail_map.get(prefix).success_total,
                unresolvable_hits=detail_map.get(prefix).unresolvable_hits,
            )
            for prefix in prefixes
        ]
        return PrefixCoolingSnapshot(scope=effective, now=now, items=items)

    async def clear_prefix_cooling(
        self,
        prefix: str,
        scope: str | None,
        *,
        operator: str,
        reason: str,
    ) -> PrefixCoolingClearResult:
        """受控运维入口：人工清除指定 ``scope|前缀`` 的风控隔离。

        绝不自动绕过：只有显式调用、且带操作人与理由才生效，并写审计 WARNING。
        只清冷却闸门（zset / cd / state / 本轮互斥标记），保留 fail_total / risk_level
        等历史计数，避免解除后立刻被认为「从未失败过」。
        """
        effective = self._effective_scope(scope)
        self._local_prefix_cooling.pop((effective, prefix), None)
        result = PrefixCoolingClearResult(
            prefix=prefix, scope=effective, operator=operator, reason=reason
        )
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                pipe.zrem(self._prefix_cooling_key(effective), prefix)
                pipe.hgetall(self._prefix_detail_key(prefix, effective))
                pipe.delete(self._prefix_episode_key(prefix, effective))
                removed, raw, episode_deleted = await pipe.execute()
            result.cleared_cooling = bool(removed)
            result.deleted_episode_keys = int(episode_deleted or 0)
            if raw:
                record = self._parse_prefix(raw)
                record.cooldown_until = 0
                # 落到 cold：需要重新验证，不直接宣称 hot（不是自动绕过）
                record.state = ProxyHealthState.COLD
                record.last_kind = None
                async with client.pipeline(transaction=False) as pipe:
                    pipe.hset(
                        self._prefix_detail_key(prefix, effective),
                        mapping=self._prefix_record_mapping(record),
                    )
                    member = (
                        prefix if effective == "*" else f"{effective}|{prefix}"
                    )
                    for state in ProxyHealthState:
                        if state is not ProxyHealthState.COLD:
                            pipe.srem(self._prefix_state_set_key(state), member)
                    await pipe.execute()
                result.cleared_detail = True
        except Exception as e:  # noqa: BLE001
            self._warn(f"人工清除前缀风控隔离失败：{type(e).__name__} {e}")
            return result
        self._cooling_prefixes.discard(f"{effective}|{prefix}")
        sql_log.warning(
            f"event=proxy_prefix_cooling_manual_clear prefix={prefix} "
            f"scope={effective} operator={operator} reason={reason} "
            f"cleared_cooling={result.cleared_cooling} "
            f"cleared_detail={result.cleared_detail} "
            f"episode_keys={result.deleted_episode_keys}"
        )
        return result

    async def prefix_members(self, prefix: str) -> list[str]:
        """该前缀下被实际使用过的**全部**代理串（冷却时据此把整段写回 MySQL）。

        旧实现用 ``SRANDMEMBER 512`` 随机抽样，语义要求是「整段落盘」时必然漏成员：
        漏掉的那部分代理不会被标成不可用，refresh 之后还会继续被抽中。
        """
        if not prefix:
            return []
        try:
            client = self._get_client()
            return list(await client.smembers(self._prefix_members_key(prefix)) or [])
        except Exception as e:  # noqa: BLE001
            self._warn(f"读取前缀成员失败：{type(e).__name__} {e}")
            return []

    async def read_persist_snapshot(
        self,
        limit: int,
        scope: str | None = None,
        heartbeat_seconds: float = 0.0,
    ) -> ProxyPersistSnapshot:
        """一轮心跳所需的全部 Redis 数据：**2 段 pipeline** 取回（第二段按分片执行）。

        第 1 段：地址级 + 前缀级冷却集合（各自清过期、取未过期的前 ``limit`` 条）；
        第 2 段：对第 1 段取到的成员批量读明细 + 前缀成员集合（``SMEMBERS`` 全量），
        按 ``persist_pipeline_chunk`` 拆成多批逐组 await，避免单次解析 5000+ 响应。

        旧实现是「1 次取地址级 + 1 次取前缀级 + 每个前缀一次 SRANDMEMBER 串行 await」，
        187 个前缀就是近 190 次往返 —— 单轮心跳超过 60s 的直接原因。

        :param heartbeat_seconds: >0 时只读取「距上次成功读取已超过该间隔」的成员明细
            （与 ``_mark_proxy_unavailable`` 的 ``min_interval`` 同一语义）。调用方在
            写库成功后必须调用 :meth:`mark_persist_seen`，否则下一轮会重复读 ——
            这里刻意选择「宁可重复读、不可漏写」：漏写会让 refresh_proxy 在 2h 后
            把仍在冷却的代理复位成可用。
        """
        limit = max(1, int(limit))
        now = int(time.time())
        effective_scope = self._effective_scope(scope)
        prefix_cooling_key = self._prefix_cooling_key(effective_scope)
        client = self._get_client()
        try:
            async with client.pipeline(transaction=False) as pipe:
                pipe.zremrangebyscore(_COOLING_KEY, "-inf", now)
                pipe.zrangebyscore(_COOLING_KEY, now, "+inf", start=0, num=limit)
                pipe.zremrangebyscore(prefix_cooling_key, "-inf", now)
                pipe.zrangebyscore(
                    prefix_cooling_key, now, "+inf", start=0, num=limit
                )
                _, raw_keys, _, raw_prefixes = await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"读取心跳冷却集合失败：{type(e).__name__} {e}")
            return ProxyPersistSnapshot()
        cooling_keys = [key for key in (raw_keys or []) if key]
        cooling_prefixes = [prefix for prefix in (raw_prefixes or []) if prefix]
        if heartbeat_seconds > 0:
            cooling_keys = self._due_persist_members(
                cooling_keys, "a", heartbeat_seconds
            )
            cooling_prefixes = self._due_persist_members(
                cooling_prefixes, "p", heartbeat_seconds
            )
        if not cooling_keys and not cooling_prefixes:
            return ProxyPersistSnapshot()
        # 第二段命令按固定大小分片执行：redis-py 对每条响应都在**事件循环线程**上
        # 同步解析，5000+ 条一次 execute 会独占 loop 1s 以上（生产 event_loop_stall 的
        # 直接原因）；分片后每段只解析 ~persist_pipeline_chunk 条，单段同步耗时 <100ms，
        # 段与段之间 await 让出事件循环。
        chunk_size = max(1, int(getattr(self.cfg, "persist_pipeline_chunk", 100)))
        # (类别, 成员)：a=地址明细 HGETALL，p=前缀明细 HGETALL，m=前缀成员 SMEMBERS。
        commands: list[tuple[str, str]] = [("a", key) for key in cooling_keys]
        commands.extend(("p", prefix) for prefix in cooling_prefixes)
        commands.extend(("m", prefix) for prefix in cooling_prefixes)
        # 直接往容器的 records / dict 里写，避免所有分片读完后在事件循环上再做一次
        # 3600+ 条记录的集中模型构造（那同样是一段无法让出的同步 CPU）。
        address = ProxyHealthMap()
        prefixes = ProxyPrefixMap()
        prefix_members: dict[str, list[str]] = {}
        try:
            for start in range(0, len(commands), chunk_size):
                batch = commands[start : start + chunk_size]
                async with client.pipeline(transaction=False) as pipe:
                    for command, member in batch:
                        if command == "a":
                            pipe.hgetall(self._detail_key(member))
                        elif command == "p":
                            pipe.hgetall(
                                self._prefix_detail_key(member, effective_scope)
                            )
                        else:
                            pipe.smembers(self._prefix_members_key(member))
                    results = await pipe.execute()
                # 本分片的原始响应立即解析：parse 开销也被摊到各个分片里
                for (command, member), raw in zip(batch, results):
                    if command == "a":
                        if raw:
                            address.records[member] = self._parse(raw)
                    elif command == "p":
                        if raw:
                            prefixes.records[member] = self._parse_prefix(raw)
                    else:
                        prefix_members[member] = [
                            item for item in (raw or []) if item
                        ]
        except Exception as e:  # noqa: BLE001
            # 明细读不到：按「仍在冷却」保守处理（与旧的 get_many 降级口径一致）
            self._warn(f"读取心跳明细失败：{type(e).__name__} {e}")
            return ProxyPersistSnapshot(
                cooling_keys=cooling_keys, cooling_prefixes=cooling_prefixes
            )
        return ProxyPersistSnapshot(
            cooling_keys=cooling_keys,
            address=address,
            cooling_prefixes=cooling_prefixes,
            prefixes=prefixes,
            prefix_members=prefix_members,
        )

    def _due_persist_members(
        self, members: Sequence[str], namespace: str, heartbeat_seconds: float
    ) -> list[str]:
        """筛出「距上次成功读取 >= heartbeat_seconds」的成员（进程内记账）。"""
        now = time.monotonic()
        due: list[str] = []
        for member in members:
            last = self._persist_seen.get((namespace, member))
            if last is None or now - last >= heartbeat_seconds:
                due.append(member)
        return due

    def mark_persist_seen(
        self,
        keys: Sequence[str],
        prefixes: Sequence[str],
        heartbeat_seconds: float = 0.0,
    ) -> None:
        """记下本轮已成功写库的成员，供 ``_due_persist_members`` 做到期筛选。

        必须在 **MySQL 写成功之后** 调用：提前记账会让写失败的成员在接下来一个
        心跳周期内被跳过，虽然仍不会触发 2h 复位，但没有必要地延长了冷却代理的
        update_ts 空窗。
        """
        now = time.monotonic()
        for key in keys:
            self._persist_seen[("a", key)] = now
        for prefix in prefixes:
            self._persist_seen[("p", prefix)] = now
        # 防御性上限：冷却集合本身有界（几千），但历史成员可能长期堆积。
        # 超过 2× 心跳间隔没再被读到的条目已不可能影响「到期」判断，可以直接清掉。
        if len(self._persist_seen) > 20000:
            ttl = max(3600.0, heartbeat_seconds * 2)
            self._persist_seen = {
                member: ts for member, ts in self._persist_seen.items() if now - ts < ttl
            }

    # endregion

    # region 批量写建议锁（proxy_tab）
    @staticmethod
    def _write_lock_key(scope: str) -> str:
        return f"{_WRITE_LOCK_PREFIX}{scope}"

    async def acquire_write_lock(
        self, scope: str, ttl: int, wait: float = 0.0
    ) -> str | None:
        """抢占 proxy_tab 批量写的建议锁（``SET NX EX``），返回 token；抢不到返回 None。

        为什么需要：``refresh_proxy`` 的批量复位按 ``status`` 索引扫描加锁，
        ``flush_proxy_health`` 的心跳回写按 ``computed_proxy_str`` 索引加锁，
        两个事务会顺着不同索引去改同一批行的二级索引条目（status / update_ts / score
        都在索引里），形成 AB-BA 循环等待 —— 线上见到过 MySQL 1213。
        让两个**批量写**互斥，代价只有一次 Redis 往返；单行写（``update_to_proxy_list``）
        只持一把行锁，不会参与这种环。

        Redis 不可用时返回一个 token 放行：拿不到锁不该让业务停摆，
        真正的死锁仍有 ``log_sql_retry_wrapper`` 兜底重试。
        """
        if not scope:
            return None
        token = f"{int(time.time())}-{secrets.token_hex(8)}"
        key = self._write_lock_key(scope)
        deadline = time.monotonic() + max(0.0, wait)
        while True:
            try:
                client = self._get_client()
                acquired = await client.set(key, token, nx=True, ex=max(1, int(ttl)))
            except Exception as e:  # noqa: BLE001
                self._warn(f"抢占批量写建议锁失败：{type(e).__name__} {e}")
                return token
            if acquired:
                return token
            if time.monotonic() >= deadline:
                return None
            await asyncio.sleep(0.2)

    async def release_write_lock(self, scope: str, token: str) -> None:
        """释放建议锁（先比对 token 再删，避免误删别人后来抢到的锁）。"""
        if not scope or not token:
            return
        key = self._write_lock_key(scope)
        try:
            client = self._get_client()
            current = await client.get(key)
            if current == token:
                await client.delete(key)
        except Exception as e:  # noqa: BLE001
            self._warn(f"释放批量写建议锁失败：{type(e).__name__} {e}")

    # endregion

    # region 通道 QPS 配额
    async def acquire_qps(
        self, channel: str, per_second: float, max_wait: float = 1.0
    ) -> bool:
        """通道级 QPS 配额（固定 1 秒窗口，供自建出口这类「专线」限流）。

        - ``per_second <= 0`` 表示不限制；
        - 单窗口允许 ``ceil(per_second)`` 次（Redis 的 TTL 最小 1s，做不到更细的滑动窗口）；
        - 超配额时最多等待 ``max_wait`` 秒，仍拿不到就返回 False（由调用方快速失败，
          而不是把请求挂在这里）。Redis 不可用时**放行**：限流是保护措施，
          不能因为缓存故障把整条业务链路堵死。
        """
        if per_second <= 0 or not channel:
            return True
        allowance = max(1, math.ceil(per_second))
        deadline = time.monotonic() + max(0.0, max_wait)
        try:
            client = self._get_client()
        except Exception as e:  # noqa: BLE001
            self._warn(f"QPS 配额不可用：{type(e).__name__} {e}")
            return True
        while True:
            window = int(time.time())
            key = f"{_QPS_PREFIX}{channel}:{window}"
            try:
                count = int(await client.incr(key) or 0)
                if count == 1:
                    await client.expire(key, 2)
            except Exception as e:  # noqa: BLE001
                self._warn(f"QPS 配额计数失败：{type(e).__name__} {e}")
                return True
            if count <= allowance:
                return True
            remaining = min(window + 1 - time.time(), deadline - time.monotonic())
            if remaining <= 0:
                return False
            await asyncio.sleep(remaining + 0.005)

    # endregion

    # region 状态迁移
    async def record_success(
        self,
        proxy_key: str,
        previous: ProxyHealthRecord | None = None,
        *,
        scope: str | None = None,
        prefix_only: bool = False,
    ) -> ProxyHealthRecord:
        """成功：地址级 + 前缀级一起更新（一次 pipeline 读、一次 pipeline 写）。

        前缀级要更新两个维度：

        - 全局桶 ``*``：网络层 EWMA / 连续失败 / 网络冷却（与风控域无关）；
        - 当前风控域：解除/递减该接口的风控冷却与阶梯（``risk_level`` 按 scope 独立）。

        风控冷却期内的成功**不解冻**（见 ``_prefix_success_transition``）。

        :param prefix_only: 只记前缀级，**不碰地址级**（明细 / 分档集合 / 在途）。
            自建出口这类非 ``proxy_tab`` 成员用它 —— 写进地址级只会变成
            「Redis 抽得到、MySQL 查不到」的脏成员（见 ``is_self_built_exit``）。
        """
        if not proxy_key:
            return ProxyHealthRecord()
        prefix = proxy_prefix_of(proxy_key)
        now = int(time.time())
        scopes = self._prefix_scopes_for_success(scope)
        record, prefix_records = await self._read_state(
            proxy_key, prefix, scopes, previous, want_address=not prefix_only
        )
        # 必须在改字段**之前**记下旧状态：previous 与 record 常常是同一个对象，
        # 改完再读 previous.state 只会拿到 hot，旧状态集合就清不掉了。
        previous_state = record.state
        prefix_previous = {name: item.state for name, item in prefix_records.items()}
        if not prefix_only:
            self._success_transition(record, now)
        for prefix_record in prefix_records.values():
            self._prefix_success_transition(prefix_record, now)
        await self._save_state(
            proxy_key=proxy_key,
            record=record,
            previous_state=previous_state,
            prefix=prefix,
            prefix_records=prefix_records,
            prefix_previous_states=prefix_previous,
            write_address=not prefix_only,
            register_member=not prefix_only,
        )
        return record

    async def record_failure(
        self,
        proxy_key: str,
        kind: ProxyFailureKind = ProxyFailureKind.NETWORK,
        previous: ProxyHealthRecord | None = None,
        *,
        scope: str | None = None,
        force_dead: bool = False,
        prefix_only: bool = False,
    ) -> ProxyHealthRecord:
        """失败：地址级降档 + **前缀级冷却**。

        412/352 是段级风控信号，且各接口风控相互独立：

        - 风控层（``RISK_CONTROL``）只记在 ``(scope, 前缀)`` 上，阶梯按 scope 独立推进；
        - 网络层（``NETWORK`` / ``RESPONSE`` / ``UNKNOWN``）仍记在全局前缀上，
          与风控域无关（scope 只影响风控冷却维度）。

        :param force_dead: 直接把地址级状态置为 ``dead``（长冷却）。
            用于「代理返回非 JSON / 空 body」这类**确定不可用**的信号：
            这类失败不该累计 18 次才降档，第一条就应该把它从候选里摘掉。
            前缀级仍按 ``kind`` 的正常规则记账（单条代理返回垃圾不代表整段网段坏）。
        :param prefix_only: 只记前缀级冷却，**不碰地址级**。自建出口这类非
            ``proxy_tab`` 成员用它：段级（``/64``、``/24``）冷却照记，但绝不把自己
            写进 ``hot`` / ``warm`` / ``suspect`` 分档集合。
        """
        if not proxy_key:
            return ProxyHealthRecord()
        prefix = proxy_prefix_of(proxy_key)
        now = int(time.time())
        scopes = self._prefix_scopes_for_failure(kind, scope)
        record, prefix_records = await self._read_state(
            proxy_key, prefix, scopes, previous, want_address=not prefix_only
        )
        previous_state = record.state
        if not prefix_only:
            self._failure_transition(record, kind, now, force_dead=force_dead)
        prefix_previous = {name: item.state for name, item in prefix_records.items()}
        prefix_write_state = {name: True for name in prefix_records}
        if prefix:
            for scope_name, prefix_record in prefix_records.items():
                # 抢不到「本轮冷却」时不能写 state / cd / rl：并发命中 412 时，
                # 后到的请求读到的是旧值，直接写回去会把别人刚施加的冷却与阶梯冲掉。
                plan = self.plan_prefix_failure(prefix_record, kind, now, scope=scope_name)
                claimed = True
                if plan.claim_episode:
                    claimed = await self._claim_prefix_episode(
                        prefix, plan.cooldown, scope_name
                    )
                self._apply_prefix_failure(
                    prefix_record, plan, claimed, kind, now, scope=scope_name
                )
                prefix_write_state[scope_name] = (not plan.claim_episode) or claimed
                # 同一轮冷却只打印一次：并发命中时只有抢到标记的那条会升级阶梯。
                if plan.claim_episode and claimed:
                    sql_log.warning(
                        f"前缀 {prefix} 在风控域 {scope_name} 命中风控（{kind.value}）："
                        f"冷却 {plan.cooldown}s"
                        f"（阶梯 {plan.next_risk_level}/{len(self.prefix_risk_ladder())}），"
                        f"同段内不再换地址重试；触发地址 {proxy_key}"
                    )
        await self._save_state(
            proxy_key=proxy_key,
            record=record,
            previous_state=previous_state,
            prefix=prefix,
            prefix_records=prefix_records,
            prefix_previous_states=prefix_previous,
            prefix_write_state=prefix_write_state,
            write_address=not prefix_only,
            register_member=not prefix_only,
        )
        return record

    def _prefix_scopes_for_failure(
        self, kind: ProxyFailureKind, scope: str | None
    ) -> list[str]:
        """失败要落到的前缀维度：风控按 scope，网络层按全局桶。"""
        if kind is not ProxyFailureKind.RISK_CONTROL:
            return ["*"]
        effective = self._effective_scope(scope)
        scopes = [effective]
        if (
            effective != "*"
            and bool(getattr(self.cfg, "risk_scope_dual_write", False))
        ):
            scopes.append("*")
        return scopes

    def _prefix_scopes_for_success(self, scope: str | None) -> list[str]:
        """成功要更新的前缀维度：网络层全局桶 + 当前风控域（去重）。"""
        effective = self._effective_scope(scope)
        scopes = ["*"]
        if effective != "*":
            scopes.append(effective)
        return list(dict.fromkeys(scopes))

    def _success_transition(self, record: ProxyHealthRecord, now: int) -> None:
        """地址级成功迁移（纯计算，便于单测）。"""
        alpha = min(max(self.cfg.ewma_alpha, 0.01), 1.0)
        record.ewma_success = min(1.0, record.ewma_success * (1 - alpha) + alpha)
        record.consecutive_fail = 0
        record.success_total += 1
        record.state = ProxyHealthState.HOT
        record.cooldown_until = 0
        record.last_kind = None
        record.update_ts = now

    def _prefix_success_transition(
        self, record: ProxyPrefixRecord, now: int
    ) -> None:
        """前缀级成功迁移（纯计算）。

        风控冷却期内的成功**不解冻**：那些请求是冷却生效前发出去的，
        用它们把 2h→6h→24h 的惩罚抹掉，等于给风控开了后门。
        """
        alpha = min(max(self.cfg.ewma_alpha, 0.01), 1.0)
        previous_update = int(record.update_ts or 0)
        record.ewma_success = min(1.0, record.ewma_success * (1 - alpha) + alpha)
        record.consecutive_fail = 0
        record.success_total += 1
        record.update_ts = now
        if record.last_kind is ProxyFailureKind.RISK_CONTROL and record.is_cooling(now):
            return
        record.state = ProxyHealthState.HOT
        record.cooldown_until = 0
        record.last_kind = None
        record.risk_level = max(0, record.risk_level - 1)
        # 硬拒绝阶梯同样回落：隔离到期后能正常跑通的出口，不该永久背着 120 分钟
        record.unresolvable_hits = max(0, record.unresolvable_hits - 1)
        # 长时间没有被风控命中又恢复可用：按时间再回落一级，避免阶梯永久粘在高位
        decay_seconds = int(getattr(self.cfg, "prefix_risk_decay_seconds", 0) or 0)
        if (
            decay_seconds > 0
            and previous_update > 0
            and now - previous_update >= decay_seconds
        ):
            record.risk_level = max(0, record.risk_level - 1)
            record.unresolvable_hits = max(0, record.unresolvable_hits - 1)

    def _failure_transition(
        self,
        record: ProxyHealthRecord,
        kind: ProxyFailureKind,
        now: int,
        *,
        force_dead: bool = False,
    ) -> None:
        """地址级失败迁移（纯计算）：降档 + 指数冷却，风控层按 IP 长冷却。

        ``force_dead`` 时直接落到 ``dead``（长冷却），并把连续失败计数抬到
        ``dead_after_fails``：否则下一次成功前的状态仍是 warm/suspect，
        候选查询还会把这条已确定不可用的代理放回来。
        """
        alpha = min(max(self.cfg.ewma_alpha, 0.01), 1.0)
        record.ewma_success = max(0.0, record.ewma_success * (1 - alpha))
        record.consecutive_fail += 1
        record.fail_total += 1
        if kind is ProxyFailureKind.RISK_CONTROL:
            record.quarantine_total += 1
            state = ProxyHealthState.QUARANTINE
            cooldown = self._risk_cooldown()
        else:
            state = self._state_for_fails(record.consecutive_fail)
            cooldown = self._network_cooldown(record.consecutive_fail, state)
            if force_dead and state is not ProxyHealthState.DEAD:
                record.consecutive_fail = max(
                    record.consecutive_fail, int(self.cfg.dead_after_fails)
                )
                state = ProxyHealthState.DEAD
                cooldown = self._network_cooldown(record.consecutive_fail, state)
        record.state = state
        record.cooldown_until = now + cooldown
        record.last_kind = kind
        record.update_ts = now

    def plan_prefix_failure(
        self,
        record: ProxyPrefixRecord,
        kind: ProxyFailureKind,
        now: int | None = None,
        *,
        scope: str | None = None,
    ) -> PrefixFailurePlan:
        """前缀级失败决策（纯计算）。

        - 412/352：QUARANTINE + 阶梯冷却，需要抢占「本轮冷却」标记；
          阶梯档位 ``record.risk_level`` 来自**该 scope 的记录**，因此各接口独立推进；
          升级要求该 scope 的失败**绝对量**达到 ``prefix_risk_ladder_min_failures``，
          低样本 scope 只施加第一级冷却，不会 4 次失败就跳到 24h；
          距上次更新超过 ``prefix_risk_decay_seconds`` 时先按时间回落一级。
        - 网络层：连续失败达到 ``prefix_network_fail_threshold`` 才冷却，
          时长沿用 10~30min 区间（单个坏代理掉线不该停掉整段）。
        """
        now_ts = int(time.time()) if now is None else int(now)
        if kind is ProxyFailureKind.RISK_CONTROL:
            ladder_size = len(self.prefix_risk_ladder())
            level = min(max(self._decayed_risk_level(record, now_ts), 0), ladder_size - 1)
            # 绝对量门槛：低样本 scope 只停留在当前（通常第一级）冷却
            min_failures = max(1, int(self.cfg.prefix_risk_ladder_min_failures))
            should_escalate = (int(record.fail_total) + 1) >= min_failures
            return PrefixFailurePlan(
                state=ProxyHealthState.QUARANTINE,
                cooldown=self.prefix_risk_cooldown(level),
                claim_episode=True,
                next_risk_level=(
                    min(level + 1, ladder_size - 1) if should_escalate else level
                ),
                risk_control=True,
            )
        fails = record.consecutive_fail + 1
        if fails < max(1, self.cfg.prefix_network_fail_threshold):
            # 还没到段级信号：只累加计数（state 保持原值，不冷却、不改分档集合）
            return PrefixFailurePlan(state=record.state, cooldown=0)
        state = self._state_for_fails(fails)
        return PrefixFailurePlan(
            state=state, cooldown=self._network_cooldown(fails, state)
        )

    def _decayed_risk_level(self, record: ProxyPrefixRecord, now: int) -> int:
        """按时间自动衰减风控阶梯：距最后一次更新超过间隔就回落一级。

        只做纯计算（与 ``plan_prefix_failure`` 一样便于单测）；实际落库由
        ``_apply_prefix_failure`` 把 ``plan.next_risk_level`` 写回记录完成。
        成功路径 ``_prefix_success_transition`` 仍按「每次成功回落一级」处理。
        """
        level = max(0, int(record.risk_level))
        seconds = int(getattr(self.cfg, "prefix_risk_decay_seconds", 0) or 0)
        if seconds <= 0 or level <= 0:
            return level
        updated = int(record.update_ts or 0)
        if updated > 0 and now - updated >= seconds:
            return level - 1
        return level

    def _apply_prefix_failure(
        self,
        record: ProxyPrefixRecord,
        plan: PrefixFailurePlan,
        claimed: bool,
        kind: ProxyFailureKind,
        now: int,
        *,
        scope: str | None = None,
    ) -> None:
        """把前缀级失败决策落到记录上（纯计算，写库由 ``_save_state`` 统一做）。"""
        alpha = min(max(self.cfg.ewma_alpha, 0.01), 1.0)
        record.ewma_success = max(0.0, record.ewma_success * (1 - alpha))
        record.consecutive_fail += 1
        record.fail_total += 1
        if plan.risk_control:
            record.quarantine_total += 1
        if plan.claim_episode:
            record.state = plan.state
            if claimed:
                record.risk_level = plan.next_risk_level
                record.cooldown_until = now + plan.cooldown
            else:
                # 同一轮冷却内的重复命中：不升级阶梯，但保底不弱于当前阶梯
                record.cooldown_until = max(
                    record.cooldown_until, now + plan.cooldown
                )
        elif plan.cooldown:
            record.state = plan.state
            # 冷却只延长不缩短：并发失败时后到的请求不能把别人的冷却改小
            record.cooldown_until = max(record.cooldown_until, now + plan.cooldown)
        record.last_kind = kind
        record.update_ts = now

    def prefix_risk_ladder(self) -> tuple[int, int, int]:
        """风控冷却阶梯（2h → 6h → 24h，全部可配；最后一级即上限）。"""
        cfg = self.cfg
        first = max(1, int(cfg.prefix_risk_cooldown_first))
        second = max(first, int(cfg.prefix_risk_cooldown_second))
        cap = max(second, int(cfg.prefix_risk_cooldown_max))
        return (first, second, cap)

    def prefix_risk_cooldown(self, risk_level: int) -> int:
        """按阶梯档位取冷却秒数（超出末级按上限，不允许无限增长）。"""
        ladder = self.prefix_risk_ladder()
        return ladder[min(max(int(risk_level), 0), len(ladder) - 1)]

    async def _claim_prefix_episode(
        self, prefix: str, cooldown: int, scope: str | None = None
    ) -> bool:
        """抢占「本轮风控冷却」的互斥标记（``SET NX EX``，按 scope 独立）。

        并发命中 412 时只有第一条会升级阶梯，其余只累加计数；
        否则同一秒内的 10 个在途请求会把 2h→6h→24h 直接打满。
        """
        if not prefix:
            return False
        try:
            client = self._get_client()
            claimed = await client.set(
                self._prefix_episode_key(prefix, scope),
                int(time.time()),
                nx=True,
                ex=max(60, int(cooldown)),
            )
        except Exception as e:  # noqa: BLE001
            self._warn(f"抢占前缀冷却标记失败：{type(e).__name__} {e}")
            # 缓存异常时按「已抢占」处理：宁可多升一级，也不要漏掉风控信号
            return True
        return bool(claimed)

    def _state_for_fails(self, fails: int) -> ProxyHealthState:
        cfg = self.cfg
        if fails >= cfg.dead_after_fails:
            return ProxyHealthState.DEAD
        if fails >= cfg.quarantine_after_fails:
            return ProxyHealthState.QUARANTINE
        if fails >= cfg.suspect_after_fails:
            return ProxyHealthState.SUSPECT
        if fails >= cfg.warm_after_fails:
            return ProxyHealthState.WARM
        return ProxyHealthState.HOT

    def _network_cooldown(self, fails: int, state: ProxyHealthState) -> int:
        """网络层冷却：10~30 分钟，随降档次数指数增长后夹在区间内。"""
        cfg = self.cfg
        level = {
            ProxyHealthState.HOT: 0,
            ProxyHealthState.WARM: 1,
            ProxyHealthState.SUSPECT: 2,
            ProxyHealthState.QUARANTINE: 3,
            ProxyHealthState.DEAD: 4,
        }.get(state, 0)
        low = max(cfg.network_cooldown_min, 1)
        high = max(cfg.network_cooldown_max, low)
        raw = low * (2**level)
        cooldown = float(min(max(raw, low), high))
        upper = float(high)
        if state is ProxyHealthState.DEAD:
            # dead 走更长的冷却（默认 6h），上界同步放宽，不受 10~30min 区间限制
            cooldown = max(cooldown, float(cfg.dead_cooldown))
            upper = max(upper, float(cfg.dead_cooldown))
        # 抖动后仍要夹回区间上界，否则 30 分钟冷却会抖成 33 分钟
        return int(min(upper, max(float(low), self._jitter(cooldown))))

    def _risk_cooldown(self) -> int:
        """风控层冷却：2~6 小时，区间内均匀分布（避免同一批 IP 同时解冻）。"""
        cfg = self.cfg
        low = max(cfg.risk_cooldown_min, 1)
        high = max(cfg.risk_cooldown_max, low)
        return int(random.uniform(low, high))

    @staticmethod
    def _jitter(value: float) -> float:
        """±10% 抖动。"""
        return max(1.0, value * random.uniform(0.9, 1.1))

    @staticmethod
    def _record_mapping(record: ProxyHealthRecord) -> dict[str, str | int | float]:
        """记录 → Redis hash 字段（字段名短，减少热缓存体积）。"""
        return {
            "state": record.state.value,
            "cf": record.consecutive_fail,
            "ewma": round(record.ewma_success, 6),
            "cd": record.cooldown_until,
            "ok": record.success_total,
            "fail": record.fail_total,
            "qn": record.quarantine_total,
            "ts": record.update_ts,
            "kind": record.last_kind.value if record.last_kind else "",
        }

    async def _save(
        self,
        proxy_key: str,
        record: ProxyHealthRecord,
        previous_state: ProxyHealthState | None = None,
    ) -> None:
        """只写地址级明细（前缀维度由 ``_save_pair`` 负责）。"""
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                self._queue_state_write(pipe, proxy_key, record, previous_state)
                await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"写入健康记录失败：{type(e).__name__} {e}")

    @classmethod
    def _queue_state_write(
        cls,
        pipe,
        proxy_key: str,
        record: ProxyHealthRecord,
        previous_state: ProxyHealthState | None = None,
    ) -> None:
        """把地址级写入排进 pipeline：明细 + 状态集合 + 冷却 zset。

        防御：自建出口（``is_self_built_exit``）不是 ``proxy_tab`` 成员，**永不**写
        地址级明细 / 分档集合 / 冷却 zset —— 否则取样时抽到的成员在 MySQL 点查不到，
        整次取代理会被误判成「没有可用代理」。它的健康度只记在前缀维度上。
        """
        if is_self_built_exit(proxy_key):
            return
        detail_key = cls._detail_key(proxy_key)
        new_set = cls._state_set_key(record.state)
        pipe.hset(detail_key, mapping=cls._record_mapping(record))
        pipe.expire(detail_key, _RECORD_TTL)
        # 状态集合：旧状态移除、新状态加入（旧状态未知时全量移除一次）
        states = (
            [previous_state] if previous_state is not None else list(ProxyHealthState)
        )
        for state in states:
            if state is ProxyHealthState.COLD or state is record.state:
                continue
            pipe.srem(cls._state_set_key(state), proxy_key)
        pipe.sadd(new_set, proxy_key)
        pipe.expire(new_set, _RECORD_TTL)
        if record.cooldown_until:
            pipe.zadd(_COOLING_KEY, {proxy_key: record.cooldown_until})
        else:
            pipe.zrem(_COOLING_KEY, proxy_key)

    async def _read_state(
        self,
        proxy_key: str,
        prefix: str,
        scopes: Sequence[str],
        previous: ProxyHealthRecord | None,
        want_address: bool = True,
    ) -> tuple[ProxyHealthRecord, dict[str, ProxyPrefixRecord]]:
        """一次 pipeline 读取「地址 + 多个 scope 的前缀」明细（失败降级为 cold）。

        :param want_address: ``False`` 时完全跳过地址级读取（``prefix_only`` 记账用）。
        """
        unique_scopes = [s for s in dict.fromkeys(scopes) if s]
        wants: list[tuple[str, str]] = []
        if previous is None and want_address:
            wants.append(("address", ""))
        if prefix:
            wants.extend(("prefix", scope) for scope in unique_scopes)
        if not wants:
            return previous or ProxyHealthRecord(), {}
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                for kind, scope_name in wants:
                    if kind == "address":
                        pipe.hgetall(self._detail_key(proxy_key))
                    else:
                        pipe.hgetall(self._prefix_detail_key(prefix, scope_name))
                results = await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"读取健康明细失败：{type(e).__name__} {e}")
            return previous or ProxyHealthRecord(), {
                scope: ProxyPrefixRecord() for scope in unique_scopes
            }
        address = previous or ProxyHealthRecord()
        prefix_records: dict[str, ProxyPrefixRecord] = {}
        cursor = 0
        for kind, scope_name in wants:
            raw = results[cursor]
            cursor += 1
            if kind == "address":
                if previous is None:
                    address = self._parse(raw or {})
            else:
                prefix_records[scope_name] = self._parse_prefix(raw or {})
        return address, prefix_records

    async def _save_state(
        self,
        proxy_key: str,
        record: ProxyHealthRecord,
        previous_state: ProxyHealthState | None,
        prefix: str,
        prefix_records: dict[str, ProxyPrefixRecord],
        prefix_previous_states: dict[str, ProxyHealthState | None],
        prefix_write_state: dict[str, bool] | None = None,
        write_address: bool = True,
        register_member: bool = True,
    ) -> None:
        """一次 pipeline 写完「地址 + 多个 scope 的前缀」状态。

        :param write_address: ``False`` 时只写前缀维度（``prefix_only`` 记账用）。
        :param register_member: ``False`` 时不把该地址登记进前缀成员集合
            （自建出口不是池成员，前缀冷却时不该为它回写 MySQL）。
        """
        # 自建出口永远不写地址级（同 ``_queue_state_write`` 的防御口径）
        address_level = write_address and not is_self_built_exit(proxy_key)
        # 快照：合批写入会在请求返回之后才重放命令，不能让调用方后续的字段改动污染待写内容。
        record_snapshot = record.model_copy(deep=True)
        prefix_snapshot = {name: item.model_copy(deep=True) for name, item in prefix_records.items()}

        def build_commands(pipe: Any) -> None:
            if address_level:
                self._queue_state_write(pipe, proxy_key, record_snapshot, previous_state)
            if prefix:
                for scope_name, prefix_record in prefix_snapshot.items():
                    self._queue_prefix_write(
                        pipe,
                        proxy_key,
                        prefix,
                        prefix_record,
                        prefix_previous_states.get(scope_name),
                        write_state=(
                            True
                            if prefix_write_state is None
                            else prefix_write_state.get(scope_name, True)
                        ),
                        register_member=register_member and address_level,
                        scope=scope_name,
                    )

        if self.cfg.health_write_batch_enabled:
            # 冷却立即进本地镜像（准入判定不能等 flusher），其余字段走合批。
            if prefix:
                for scope_name, prefix_record in prefix_snapshot.items():
                    write_state = (
                        True
                        if prefix_write_state is None
                        else prefix_write_state.get(scope_name, True)
                    )
                    if write_state and prefix_record.cooldown_until:
                        scope_key = self._normalize_scope(scope_name)
                        key = (scope_key, prefix)
                        self._local_prefix_cooling[key] = max(
                            self._local_prefix_cooling.get(key, 0),
                            prefix_record.cooldown_until,
                        )
            self._enqueue_write(build_commands)
            return
        try:
            client = self._get_client()
            async with client.pipeline(transaction=False) as pipe:
                build_commands(pipe)
                await pipe.execute()
        except Exception as e:  # noqa: BLE001
            self._warn(f"写入健康记录失败：{type(e).__name__} {e}")

    def _queue_prefix_write(
        self,
        pipe,
        proxy_key: str,
        prefix: str,
        record: ProxyPrefixRecord,
        previous_state: ProxyHealthState | None,
        write_state: bool = True,
        register_member: bool = True,
        scope: str | None = None,
    ) -> None:
        """把前缀级写入排进 pipeline（明细 / 状态集合 / 冷却 zset 均按 scope 分开）。

        ``write_state=False`` 时只写计数 / EWMA / 时间戳，**不写** state / cd / rl：
        并发命中同一轮风控时，后到的请求读到的是旧值，写回会把冷却与阶梯冲掉。
        ``register_member=False`` 时不登记前缀成员（自建出口不是池成员）。
        """
        scope_name = self._normalize_scope(scope)
        detail_key = self._prefix_detail_key(prefix, scope_name)
        pipe.hset(
            detail_key,
            mapping=self._prefix_record_mapping(record, write_state=write_state),
        )
        pipe.expire(detail_key, _RECORD_TTL)
        if write_state:
            new_set = self._prefix_state_set_key(record.state)
            # 状态集合是跨 scope 共享的：member 必须带 scope，否则同一前缀在
            # A 接口 hot、B 接口 quarantine 时会同时挂在两个集合里，统计失真。
            member = prefix if scope_name == "*" else f"{scope_name}|{prefix}"
            states = (
                [previous_state]
                if previous_state is not None
                else list(ProxyHealthState)
            )
            for state in states:
                if state is ProxyHealthState.COLD or state is record.state:
                    continue
                pipe.srem(self._prefix_state_set_key(state), member)
            pipe.sadd(new_set, member)
            pipe.expire(new_set, _RECORD_TTL)
            cooling_key = self._prefix_cooling_key(scope_name)
            if record.cooldown_until:
                pipe.zadd(cooling_key, {prefix: record.cooldown_until})
            else:
                pipe.zrem(cooling_key, prefix)
        if register_member:
            # 成员集合：前缀冷却时据此把整段写回 MySQL（只记「实际用过」的池代理）
            members_key = self._prefix_members_key(prefix)
            pipe.sadd(members_key, proxy_key)
            pipe.expire(members_key, _RECORD_TTL)

    @staticmethod
    def _prefix_record_mapping(
        record: ProxyPrefixRecord, write_state: bool = True
    ) -> dict[str, str | int | float]:
        """前缀记录 → Redis hash 字段（与地址级共用短字段名）。"""
        mapping: dict[str, str | int | float] = {
            "cf": record.consecutive_fail,
            "ewma": round(record.ewma_success, 6),
            "ok": record.success_total,
            "fail": record.fail_total,
            "qn": record.quarantine_total,
            "ts": record.update_ts,
            "kind": record.last_kind.value if record.last_kind else "",
        }
        if write_state:
            mapping["state"] = record.state.value
            mapping["cd"] = record.cooldown_until
            mapping["rl"] = record.risk_level
            mapping["uc"] = record.unresolvable_hits
        return mapping

    async def bulk_seed(self, items: Iterable[tuple[str, ProxyHealthRecord]]) -> int:
        """批量播种（只在进程首次启动时用，一条 pipeline 写一批）。

        用途：Redis 被清空 / 首次上线时，把 MySQL 里「历史上确实成功过」的代理
        一次性写进健康缓存，避免 fast 车道在冷启动期间一个候选都没有。
        """
        entries = [(key, record) for key, record in items if key]
        if not entries:
            return 0
        written = 0
        try:
            client = self._get_client()
            for start in range(0, len(entries), 500):
                chunk = entries[start : start + 500]
                async with client.pipeline(transaction=False) as pipe:
                    for key, record in chunk:
                        detail_key = self._detail_key(key)
                        state_set = self._state_set_key(record.state)
                        pipe.hset(detail_key, mapping=self._record_mapping(record))
                        pipe.expire(detail_key, _RECORD_TTL)
                        pipe.sadd(state_set, key)
                        pipe.expire(state_set, _RECORD_TTL)
                        # 播种时一并登记前缀成员：这样首次前缀冷却就能把整段
                        # 写回 MySQL，不必等这些代理先失败一次。
                        prefix = proxy_prefix_of(key)
                        if prefix:
                            members_key = self._prefix_members_key(prefix)
                            pipe.sadd(members_key, key)
                            pipe.expire(members_key, _RECORD_TTL)
                    await pipe.execute()
                written += len(chunk)
        except Exception as e:  # noqa: BLE001
            self._warn(f"批量播种健康记录失败：{type(e).__name__} {e}")
        return written

    async def mark_db_success_times(self, proxy_key: str, success_total: int) -> None:
        """把 MySQL 的历史成功次数同步进 hot 计数（冷启动时用，避免观测口径从 0 开始）。"""
        record = await self.get(proxy_key)
        if record.success_total >= success_total:
            return
        record.success_total = success_total
        await self._save(proxy_key, record, previous_state=record.state)

    # endregion

    # region 决策
    def is_fast_eligible(
        self, record: ProxyHealthRecord, in_flight: int, now: int | None = None
    ) -> bool:
        """fast 档准入：未冷却 + EWMA 达标 + 在途并发未打满。"""
        cfg = self.cfg
        return (
            not record.is_cooling(now)
            and record.ewma_success >= cfg.fast_min_ewma
            and in_flight < max(1, cfg.fast_max_in_flight)
        )

    def is_slow_eligible(
        self, record: ProxyHealthRecord, now: int | None = None
    ) -> bool:
        """slow 档准入：未冷却即取（dead 只在探测抽签中放行）。"""
        return not record.is_cooling(now)

    def is_prefix_eligible(
        self,
        record: ProxyPrefixRecord,
        in_flight: int,
        now: int | None = None,
    ) -> bool:
        """前缀级准入：未冷却 + 同段在途未打满（fast / slow 都遵守）。

        - 前缀无记录 = 未验证过、也从未被风控命中 → 放行（新段不该被无条件挡掉）；
        - ``prefix_inflight_limit`` 是段级并发上限：同段并发打满会被整段封，
          宁可让上层快速失败 / 换段，也不要继续加压。
        """
        if record.is_cooling(now):
            return False
        return in_flight < max(1, self.cfg.prefix_inflight_limit)

    # endregion

    async def reset(self) -> int:
        """清空全部健康数据（运维 / 测试用），地址级与前缀级一起清。"""
        deleted = 0
        try:
            client = self._get_client()
            for state in ProxyHealthState:
                if state is ProxyHealthState.COLD:
                    continue
                deleted += int(await client.delete(self._state_set_key(state)) or 0)
                deleted += int(
                    await client.delete(self._prefix_state_set_key(state)) or 0
                )
            deleted += int(await client.delete(_COOLING_KEY) or 0)
            deleted += int(await client.delete(_PREFIX_COOLING_KEY) or 0)
            for pattern in (
                f"{_PREFIX_COOLING_SCOPE_PREFIX}*",
                f"{_DETAIL_PREFIX}*",
                f"{_PREFIX_DETAIL_PREFIX}*",
                f"{_PREFIX_MEMBERS_PREFIX}*",
                f"{_PREFIX_EPISODE_PREFIX}*",
                f"{_PREFIX_IN_FLIGHT_PREFIX}*",
                f"{_QPS_PREFIX}*",
            ):
                cursor = 0
                while True:
                    cursor, keys = await client.scan(
                        cursor=cursor, match=pattern, count=1000
                    )
                    if keys:
                        deleted += int(await client.delete(*keys) or 0)
                    if cursor == 0:
                        break
        except Exception as e:  # noqa: BLE001
            self._warn(f"清空健康数据失败：{type(e).__name__} {e}")
        self._counts_cache = None
        return deleted


proxy_health_store = ProxyHealthStore()


def proxy_prefix_of(proxy_key: str) -> str:
    """代理串 → 前缀标识（IPv6 /64、IPv4 /24，长度取 ``CONFIG.proxy_health``）。

    空串 / 无法解析时返回空串表示「不参与前缀维度」（调用方跳过前缀读写）。
    """
    if not (proxy_key or "").strip():
        return ""
    cfg = CONFIG.proxy_health
    return proxy_prefix(
        proxy_key,
        v4_length=cfg.prefix_v4_length,
        v6_length=cfg.prefix_v6_length,
    )


def proxy_prefixes_of(proxy_keys: Iterable[str]) -> list[str]:
    """批量取前缀（顺序与入参一一对应，便于与行 / key 对齐 zip）。"""
    return [proxy_prefix_of(key) for key in proxy_keys]


async def gather_counts() -> ProxyHealthCounts:
    """供日志 / 接口统一取分档数量（永不抛异常）。"""
    return await proxy_health_store.get_counts()


def format_records_for_log(
    records: Iterable[tuple[str, ProxyHealthRecord]]
) -> str:
    """调试用：把若干代理的健康状态拼成一行日志。"""
    parts = [
        f"{key}->{record.state.value}(cf={record.consecutive_fail},"
        f"ewma={record.ewma_success:.2f},cool={record.remaining_cooldown()}s)"
        for key, record in records
    ]
    return " | ".join(parts)


if __name__ == "__main__":

    async def _demo():
        store = proxy_health_store
        await store.reset()
        print(await store.get_counts(force=True))
        await store.record_failure("http://1.1.1.1:1", ProxyFailureKind.NETWORK)
        await store.record_failure("http://1.1.1.1:1", ProxyFailureKind.NETWORK)
        await store.record_failure("http://1.1.1.1:1", ProxyFailureKind.NETWORK)
        print(await store.get("http://1.1.1.1:1"))
        await store.record_failure("http://2.2.2.2:2", ProxyFailureKind.RISK_CONTROL)
        print(await store.get("http://2.2.2.2:2"))
        print(await store.get_counts(force=True))
        print(await store.list_cooling_keys())
        print((await store.get_counts(force=True)).model_dump_json())

    asyncio.run(_demo())
