from bili_common.models import StrEnumAutoDoc
from Service.BaseCrawler.plugin.statusPlugin import StatsPlugin, WorkerSummaryModel
import time
from typing import Any

from pydantic import computed_field, Field

from Models.base.custom_pydantic import CustomBaseModel


class BackgroundServiceName(StrEnumAutoDoc):
    """后台服务名称枚举"""

    DYN_DETAIL_DATABASE_CLEANER = "DYN_DETAIL_DATABASE_CLEANER"
    # 抽奖信息导出：与冷数据归档拆成两个独立调度，互不阻塞
    LOT_DYN_INFO_EXPORT = "LOT_DYN_INFO_EXPORT"
    TABLESPACE_MAINTENANCE = "TABLESPACE_MAINTENANCE"
    PROXY_POOL_CLEANER = "PROXY_POOL_CLEANER"
    GET_PROXY_METHODS_SCHEDULER = "GET_PROXY_METHODS_SCHEDULER"
    SAMSCCLUB_SCHEDULER = "SAMSCCLUB_SCHEDULER"
    SAMSCCLUB_SPU_DETAIL_SCHEDULER = "SAMSCCLUB_SPU_DETAIL_SCHEDULER"
    GET_RESERVE_INFO = "GET_RESERVE_INFO"
    GET_DYN = "GET_DYN"
    # GET_DYN 到期 pending 的定时补跑（每 15 分钟，只跑到期重试任务）
    GET_DYN_RETRY_SWEEP = "GET_DYN_RETRY_SWEEP"
    GET_TOPIC = "GET_TOPIC"
    REFRESH_BILI_LOTDATA_DATABASE = "REFRESH_BILI_LOTDATA_DATABASE"
    LOTTERY_API_ROBOT_DYN_SCHEDULER = "LOTTERY_API_ROBOT_DYN_SCHEDULER"
    LOTTERY_API_ROBOT_RESERVE_SCHEDULER = "LOTTERY_API_ROBOT_RESERVE_SCHEDULER"
    LIVE_LOTTERY_SCHEDULER = "LIVE_LOTTERY_SCHEDULER"
    GMFLV2_SCHEDULER = "GMFLV2_SCHEDULER"
    GET_OTHERS_LOT_DYN = "GET_OTHERS_LOT_DYN"
    # 增量轮（16:00-24:00 每 2h）：只跑阶段一最新页，与全量轮共用同一个机器人单例
    GET_OTHERS_LOT_DYN_INCREMENTAL = "GET_OTHERS_LOT_DYN_INCREMENTAL"
    STUCK_CHECK_SCHEDULER = "STUCK_CHECK_SCHEDULER"
    # 数据报告（周报 / 月报）：按抽奖数据自动生成，无个人作者（2.73.0）
    DATA_REPORT_WEEKLY = "DATA_REPORT_WEEKLY"
    DATA_REPORT_MONTHLY = "DATA_REPORT_MONTHLY"
    DATA_REPORT_YEARLY = "DATA_REPORT_YEARLY"


class ScrapyTypeEnum(StrEnumAutoDoc):
    """可查询的爬虫类型枚举，对应 get_scrapy_status 的合法入参"""

    DYN = "dyn"
    TOPIC = "topic"
    RESERVE = "reserve"
    OTHER_SPACE = "other_space"
    OTHER_DYN = "other_dyn"
    REFRESH_BILI_OFFICIAL = "refresh_bili_official"
    REFRESH_BILI_RESERVE = "refresh_bili_reserve"
    LIVE_LOTTERY = "live_lottery"


class ProgressStatusResp(CustomBaseModel):
    succ_count: int = 0
    start_ts: int = 0
    total_num: int = 0
    progress: float | int = Field(default=0, description="当前进度")
    is_running: bool = False
    update_ts: int = 0  # 最后更新时间
    running_params: list[WorkerSummaryModel] = Field(
        default_factory=list,
        description="运行中任务的状态摘要（seqId / 状态 / 重试次数 / 时间 / 参数投影）",
    )
    # ===== 代理池阻塞状态（前端据此显示「等待代理恢复」而不是「已停止」）=====
    waiting_for_proxy: bool = Field(
        default=False, description="是否正在等待代理池恢复（熔断开启）"
    )
    blocked_reason: str = Field(default="", description="被阻塞的原因（空串 = 未被阻塞）")

    @computed_field
    def update_time(self) -> str:
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.update_ts))

    @computed_field
    def start_time(self) -> str:
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.start_ts))


class BaseScrapyStatusResp(CustomBaseModel):
    succ_count: int = 0
    cur_stop_num: int = 0
    start_ts: int = 0
    freq: int | float = Field(default=0, description="爬取成功的频率，单位为（条/秒）")
    is_running: bool = False
    update_ts: int = 0  # 最后更新时间


class ProxyStatusResp(CustomBaseModel):
    """代理池概览（口径全部来自 MySQL ``proxy_tab``；Redis 代理池已整体废弃）。

    ``proxy_usable_count`` 的口径是**已验证可用**（``status=0`` 且 ``success_times>=1``）：
    2026-12-02 之前它把「从未成功过」的行也算进来（报 usable=484098、hot 仅 22 条），
    会让人误判「池子里有 48 万可用代理」。未验证的行现在单独记在
    ``proxy_cold_count``（``status=0`` 且 ``success_times`` 为 NULL / 0），
    它们只能被显式探活带入业务请求。
    """

    proxy_total_count: int = 0
    proxy_black_count: int = 0
    proxy_unknown_count: int = Field(
        default=0,
        description="从未被业务请求使用过的代理数（success_times IS NULL OR success_times = 0，"
        "不区分 status）；与 proxy_usable_count 非互斥口径",
    )
    proxy_usable_count: int = Field(
        default=0,
        description="已验证可用（status=0 且 success_times>=1）的代理数；"
        "未验证的行不计入，见 proxy_cold_count",
    )
    free_proxy_fetch_ts: int = Field(
        default=0, description="最近一次入库代理的 add_ts（代理源最新产出时间，unix 秒）"
    )
    # ===== 健康状态分档计数（Redis 热缓存，见 Utils/代理/数据库操作/ProxyHealth.py）=====
    # 与上面的 MySQL 统计口径互补：MySQL 只有 status/score 净累计，
    # 这里才是「当前有多少代理真的能用 / 在冷却」的实时视图，供调度做背压。
    proxy_hot_count: int = Field(default=0, description="hot：已验证可用，fast 档主池")
    proxy_warm_count: int = Field(default=0, description="warm：连续失败已降档")
    proxy_suspect_count: int = Field(
        default=0, description="suspect：只允许 slow 档低频探测"
    )
    proxy_quarantine_count: int = Field(
        default=0, description="quarantine：风控层命中，按 IP 长冷却"
    )
    proxy_dead_count: int = Field(default=0, description="dead：连续失败到上限")
    proxy_cooling_count: int = Field(default=0, description="当前处于冷却中的代理数")
    proxy_cold_count: int = Field(
        default=0,
        description="cold：status=0 但从未成功过的行数（MySQL 直算，未验证代理），"
        "业务请求默认不取用，只能由显式探活（allow_cold_probe）带入",
    )


class BapiLotteryGuardStatus(CustomBaseModel):
    """BAPI ``lottery_notice`` 限流 / 连续 null 退避状态（秒级时间戳）。"""

    enabled: bool = False
    max_qps: float = 0.0
    calls: int = 0
    hit_count: int = 0
    null_count: int = 0
    null_rate: float = 0.0
    consecutive_nulls: int = 0
    prefilter_skipped: int = 0
    backoff_count: int = 0
    backoff_active: bool = False
    backoff_until_ts: int = 0
    last_call_ts: int = 0


TypeScrapyStatus = StatsPlugin | ProgressStatusResp | None


class AllLotScrapyStatusResp(CustomBaseModel):
    official_scrapy_status: TypeScrapyStatus
    reserve_scrapy_status: TypeScrapyStatus
    other_space_scrapy_status: TypeScrapyStatus
    dyn_scrapy_status: TypeScrapyStatus
    topic_scrapy_status: TypeScrapyStatus
    live_lottery_scrapy_status: TypeScrapyStatus
    bapi_lottery_guard: BapiLotteryGuardStatus | None = None
