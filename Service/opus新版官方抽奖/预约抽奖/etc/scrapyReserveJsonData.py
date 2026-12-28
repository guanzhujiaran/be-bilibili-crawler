# -*- coding: utf-8 -*-
from Service.BaseCrawler.plugin.statusPlugin import (
    SequentialNullStopPlugin,
    StatsPlugin,
)
import asyncio
import os
import time
from dataclasses import dataclass
from functools import reduce
from typing import AsyncGenerator
import aiofiles
import pandas

from Utils.通用.CommMethods import methods
from dao.commStorageRedisObj import comm_storage_redis_obj
from log.base_log import reserve_lot_logger
from Models.base.custom_pydantic import CustomBaseModelHashable
from Service.BaseCrawler.CrawlerType import IncrementalIdCrawler
from Service.BaseCrawler.config import ReserveScrapyRobotConfig
from Service.BaseCrawler.model.base import WorkerStatus, WorkerModel
from Service.BaseCrawler.retry_queue import RetryTaskType

from Service.GrpcModule.Grpc.Bapi.BiliApi import (
    RESERVE_RELATION_INFO_BATCH_MAX,
    reserve_relation_info,
    reserve_relation_info_multi,
)
from Utils.GrpcUtils.response.check_resp import ReserveRelationInfoResponseError
from fastapi.background import BackgroundTasks
from Service.opus新版官方抽奖.Model.BaseLotModel import BaseSuccCounter, ProgressCounter
from Service.opus新版官方抽奖.预约抽奖.db.models import (
    TReserveRoundInfo,
    TUpReserveRelationInfo,
)
from Service.opus新版官方抽奖.预约抽奖.db.sqlHelper import bili_reserve_sqlhelper
from Utils.通用.Common import asyncio_gather
from Utils.推送.PushMe import a_push_error

BAPI = methods()

#: 连续多少个 id 都没有有效预约时，允许结束本轮（「空洞窗口」，按 id 计不按任务计）。
#: 默认 5 万：批量查询一跳 30 个 id，跑完约 12 分钟，足以跨过 B 站常见的批量跳号，
#: 又不至于让已经追平的每日轮次白扫几个小时。
DEFAULT_NULL_STOP_MAX = 50000
#: 「空洞窗口」自适应上限：整轮 0 命中（全程都在空洞里）时下一轮窗口翻倍，
#: 最多翻到这里 —— 百万级的 id 空洞靠 5 万 → 10 万 → 20 万 … 少数几轮就能跨过去。
DEFAULT_NULL_STOP_MAX_CAP = 1000000
#: 单轮扫描 id 上限（只结束本轮，游标停在已确认的扫描位置，下一轮续扫）。
#: 实测批量扫描约 45~70 个 id/秒（密集区命中多时更快），50 万 ≈ 2~3 小时；
#: 落后太多（比如几百万 id）不会一轮追平，但每一轮都能确定地前进、不丢数据。
DEFAULT_MAX_SCAN_IDS_PER_ROUND = 500000
#: 单轮运行时长上限（小时）
DEFAULT_MAX_ROUND_HOURS = 6
#: 单次批量查询的 id 数（接口硬上限 30：超过返回「查询的预约ID数量过多」）
DEFAULT_SCAN_BATCH = RESERVE_RELATION_INFO_BATCH_MAX
#: pending 重试次数达到该值后不再压制游标（仍留在队列里补跑）
DEFAULT_PENDING_BLOCK_MAX_ATTEMPTS = 3
#: 批量查询单窗口最多重试几次（之后结束本轮，游标不回退）
SCAN_BATCH_RETRY = 3
#: 连续多少轮「0 有效」就推送告警（env ``RESERVE_ZERO_VALID_ALERT_ROUNDS`` 可覆盖）
DEFAULT_ZERO_VALID_ALERT_ROUNDS = 2
#: Redis 里累计「连续 0 有效轮数」的键（跨进程重启保留；某轮出现有效数据即清零）
ZERO_VALID_ROUNDS_REDIS_KEY = "reserve_zero_valid_rounds"
#: Redis 里累计「连续整轮 0 命中」的轮数：驱动空洞窗口翻倍，命中一次即清零
GAP_STREAK_REDIS_KEY = "reserve_scan_gap_streak"
#: 空洞窗口最多翻几倍（2**6 = 64 倍，防止长期异常时窗口失控）
GAP_STREAK_MAX = 6
#: 尾部空洞回扫窗口：每轮回看水位下方最近多少个 id（B 站新预约可能分配在低号段空洞）
DEFAULT_RECHECK_SPAN = 10000


def _env_positive_int(name: str, default: int) -> int:
    """读正整数 env；缺失 / 非法 / <=0 时回退默认值。

    只用于本爬虫的「阈值类」参数：这类值写进 ``Settings`` 会牵动全局配置，
    而它们只在预约爬虫里有意义，所以直接读进程 env（不新增任何依赖）。
    """
    raw = os.getenv(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        value = int(str(raw).strip())
    except ValueError:
        reserve_lot_logger.warning(
            f"环境变量 {name}={raw!r} 不是整数，回退默认值 {default}"
        )
        return default
    if value <= 0:
        reserve_lot_logger.warning(
            f"环境变量 {name}={value} 不是正整数，回退默认值 {default}"
        )
        return default
    return value


def _env_non_negative_int(name: str, default: int) -> int:
    """读非负整数 env（0 表示关闭功能）；缺失 / 非法 / <0 时回退默认值。"""
    raw = os.getenv(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        value = int(str(raw).strip())
    except ValueError:
        reserve_lot_logger.warning(
            f"环境变量 {name}={raw!r} 不是整数，回退默认值 {default}"
        )
        return default
    if value < 0:
        reserve_lot_logger.warning(
            f"环境变量 {name}={value} 不能为负数，回退默认值 {default}"
        )
        return default
    return value


def single_resp_of(record: dict, sid: int) -> dict:
    """把批量响应里的单条记录还原成「单 id 查询」的响应形状。

    批量探测已经拿到完整记录，再单独请求一次同一 id 纯属浪费；缓存这个形状后
    ``add_reserve_info_by_resp_dict`` / ``_handle_success_code`` 无需改动即可复用。
    """
    return {
        "code": 0,
        "msg": "0",
        "message": "0",
        "ttl": 1,
        "data": {"list": {str(sid): record}},
        "ids": sid,
    }


def resolve_next_cursor(
    *,
    seed_id: int,
    scanned_to: int,
    pending_min: int | None,
    rollback: int,
    watermark: int | None = None,
) -> tuple[int, str]:
    """计算下一轮游标（纯函数，便于单测）。

    规则：
    - 基准 = 本轮**已确认扫描**的位置（``scanned_to``），不是「最后完成的任务」，
      这样整段空洞（一个任务都没产出）也能推进；
    - 留 ``rollback`` 条重叠（merge 幂等），且不后退到种子之前；
    - 只有当 pending 落在 ``(seed, scanned_to]`` 区间内时才用它压制游标 ——
      pending 比扫描位还大（人工回滚游标后的旧 pending）绝不能据此把游标推到
      ``pending-1``，那会跳过中间所有 id；pending 在种子之前则交给补跑批次；
    - 历史最大命中水位 ``watermark``（>0 时生效）是游标上限：扫描位 / 种子落到
      真实头部之外时，游标必须停在 ``watermark``，绝不能被空扫一路推着走。

    :return: (下一轮游标, 备注)：备注 ``blocked`` = 被 pending 压制；
        ``clamped`` = 被历史最大命中水位封顶；``ahead`` = pending 在扫描位之后
        （已忽略）；``""`` = 正常推进。
    """
    seed_id = int(seed_id)
    scanned_to = max(int(scanned_to), seed_id)
    next_cursor = max(seed_id, scanned_to - max(0, int(rollback)))
    note = ""
    if pending_min is not None:
        if seed_id < pending_min <= scanned_to:
            next_cursor, note = int(pending_min) - 1, "blocked"
        elif pending_min > scanned_to:
            note = "ahead"
    if watermark is not None and int(watermark) > 0:
        cap = int(watermark)
        if next_cursor > cap:
            next_cursor = cap
            if note != "blocked":
                note = "clamped"
    return next_cursor, note


class SuccCounter(BaseSuccCounter):
    first_reserve_id = 0
    latest_reserve_id: int = 0  # 最后的rid
    latest_succ_reserve_id: int = 0  # 最后获取成功的动态id


@dataclass
class DynamicTimestampInfo:
    dynamic_timestamp: int = 0
    ids: int = 0

    def get_time_str_until_now(self):
        return self.seconds_to_hms(int(time.time()) - self.dynamic_timestamp)

    def seconds_to_hms(self, seconds):
        hours = seconds // 3600
        minutes = (seconds % 3600) // 60
        secs = seconds % 60
        return f"{hours:02d}小时{minutes:02d}分{secs:02d}秒"


class ReserveParams(CustomBaseModelHashable):
    reserve_id: int = 0

    def __hash__(self):
        return hash(self.reserve_id)


class ReserveScrapyRobot(IncrementalIdCrawler[ReserveParams]):
    Config = ReserveScrapyRobotConfig
    stats_plugin: StatsPlugin | None = None
    null_stop_plugin: SequentialNullStopPlugin | None = None
    # 至少一次：失败的 sid 必须落 crawl_failed_task，下一轮优先补跑
    retry_task_type = RetryTaskType.RESERVE_SCRAPY.value
    id_field = "reserve_id"
    # 历史语义：传入的是「上一轮游标」，本轮从 +1 开始，不重复产出 seed
    include_seed_in_key_params = False

    def make_params(self, business_id: int) -> ReserveParams:
        return ReserveParams(reserve_id=business_id)

    def __init__(self):
        # region 统计类数据
        self.totoal_count = 0
        self.none_num = 0
        self.round_start_ts = 0
        # endregion

        self.sem_limit = 1  # 因为用的是自己的代理，所以速度可以慢点
        # 「空洞窗口」：连续多少个 id 没有任何有效预约就允许结束本轮（按 id 计，不按任务计）。
        # 旧口径是「连续 N 条 data=None 的任务」= N 次请求；现在批量扫描一跳 30 个 id，
        # 同样的空窗成本降到 1/30，所以窗口按 id 放大，避免 B 站跳号几万个 id 时被挡住。
        self.null_time_quit = _env_positive_int(
            "RESERVE_NULL_STOP_MAX", DEFAULT_NULL_STOP_MAX
        )
        # 整轮 0 命中（全程都在空洞里）时窗口逐轮翻倍的上限
        self.null_stop_window_cap = _env_positive_int(
            "RESERVE_NULL_STOP_MAX_CAP", DEFAULT_NULL_STOP_MAX_CAP
        )
        # 单次批量查询的 id 数：接口硬上限 30，配置超过也按上限截断
        self.scan_batch_size = min(
            _env_positive_int("RESERVE_SCAN_BATCH", DEFAULT_SCAN_BATCH),
            RESERVE_RELATION_INFO_BATCH_MAX,
        )
        # 单轮硬预算：到点只结束本轮，游标停在已确认的扫描位置，下一轮续扫（不丢数据）
        self.max_scan_ids_per_round = _env_positive_int(
            "RESERVE_MAX_SCAN_IDS_PER_ROUND", DEFAULT_MAX_SCAN_IDS_PER_ROUND
        )
        self.max_round_seconds = (
            _env_positive_int("RESERVE_MAX_ROUND_HOURS", DEFAULT_MAX_ROUND_HOURS) * 3600
        )
        # 重试次数达到该值仍 pending 的 sid 不再压制游标（否则一个坏 id 钉死游标）
        self.pending_block_max_attempts = _env_positive_int(
            "RESERVE_PENDING_BLOCK_MAX_ATTEMPTS", DEFAULT_PENDING_BLOCK_MAX_ATTEMPTS
        )
        # 尾部空洞回扫窗口（0 关闭）：B 站新预约 sid 可能补进已扫过的低号段空洞
        self.recheck_span = _env_non_negative_int(
            "RESERVE_RECHECK_SPAN", DEFAULT_RECHECK_SPAN
        )
        # 连续 n 轮「0 有效」就 pushme 告警（env ``RESERVE_ZERO_VALID_ALERT_ROUNDS``，默认 2）
        self.zero_valid_alert_rounds = _env_positive_int(
            "RESERVE_ZERO_VALID_ALERT_ROUNDS", DEFAULT_ZERO_VALID_ALERT_ROUNDS
        )
        # 配置（logger / 超时 / 重试 / 插件等）统一由 ReserveScrapyRobotConfig 控制；
        # 预约只挂 StatsPlugin：连续空 id 的停止由 _scan_stop_reason 判定（按 id 计，
        # 批量探测会直接跳过空 id，插件按任务计的口径对不上）。
        super().__init__()

        self._use_custom_proxy = True
        self._is_use_available_proxy = False  # 是否套用急需完成的api的那套设置
        self.sqlHelper = bili_reserve_sqlhelper
        self.current_dir = os.path.dirname(os.path.abspath(__file__))
        self.now_round_id = 0
        self.reserve_ids_worker_model_list: list[WorkerModel[ReserveParams]] = []
        self.ids_change_lock = asyncio.Lock()
        self.rollback_num = 100  # 获取完之后的回滚数量
        # region 本轮扫描状态（批量探测 + 空洞窗口）
        # ``_scan_pos``：已经拿到批量响应的最大 id；
        # ``_committed_pos``：已经确认过的最大 id —— 整批命中都已入队，或整批确认不存在。
        # 游标只认 ``_committed_pos``：批量探测一个任务都没产出时游标也能前进；
        # 任务在入队前被丢弃时游标不会越过它（下一轮重扫，idempotent）。
        self._scan_pos = 0
        self._committed_pos = 0
        self._scanned_ids = 0
        self._hit_ids = 0
        self._ids_since_hit = 0
        self._scan_started_ts = 0.0
        self._stop_reason = ""
        self._gap_streak = 0
        self._recheck_scanned_ids = 0
        self._recheck_hit_ids = 0
        # 历史最大命中 id 水位（Redis 持久化）：游标上限 + 追平判定基准
        self._watermark = 0
        self._seed_id = 0
        self._caught_up = False
        # 批量探测命中的原始响应：worker 取数时直接复用，不再单独请求一次
        self._batch_resp_cache: dict[int, dict] = {}
        # endregion
        self.dynamic_ts_lock = asyncio.Lock()
        self.highlight_word_list = [
            "jd卡",
            "京东卡",
            "红包",
            "主机",
            "显卡",
            "电脑",
            "天猫卡",
            "猫超卡",
            "现金",
            "见盘",
            "耳机",
            "鼠标",
            "手办",
            "景品",
            "ps5",
            "内存",
            "风扇",
            "散热",
            "水冷",
            "主板",
            "电源",
            "机箱",
            "fgo",
            "折现",
            "樱瞳",
            "盈通",
            "🧧",
            "键盘",
        ]  # 需要重点查看的关键词列表
        self.list_type_wrong = list()  # 出错动态内容
        self.list_deleted_maybe = list()  # 可能动态内容
        self.reserve_worker_model: WorkerModel[ReserveParams] | None = None
        self.dynamic_timestamp: DynamicTimestampInfo = DynamicTimestampInfo()
        self.unknown = os.path.join(self.current_dir, "log/未知类型.csv")  # 未知类型
        self.getfail = os.path.join(self.current_dir, "log/获取失败.csv")  # 获取失败
        # 文件
        self.list_getfail = list()
        self.list_unknown = list()
        # 内容
        self.refresh_progress_counter: ProgressCounter | None = None

    async def on_run_end(self, end_param: WorkerModel):
        """
        退出时必定执行
        """
        self.log.info(f"开始将日志写入文件")
        await self.write_in_file()
        self.log.info(f"日志写入文件完成")
        self.log.info(f"开始获取本轮统计信息")
        latest_reserve_lots = await self.generate_update_reserve_lotterys_by_round_id(
            self.now_round_id
        )
        new_round_info = TReserveRoundInfo(
            round_id=self.now_round_id,
            is_finished=True,
            round_start_ts=self.round_start_ts,
            # 本轮有效条数 = 取到数据的任务数（stats_plugin.valid_count）。
            # 旧写法 `totoal_count - 1 - none_num` 读的是 main() 在 run() 之后才赋的值，
            # 在 on_run_end 里恒为 0，只能是负数或离谱值，已废弃。
            round_add_num=max(0, int(self.stats_plugin.valid_count)),
            round_lot_num=len(latest_reserve_lots),
        )
        await self.sqlHelper.add_reserve_round_info(new_round_info)
        reserve_lot_logger.info(f"本轮统计信息获取结束")
        # 本轮扫描结果：0 命中 → 下一轮把空洞窗口翻倍（跨百万级跳号用）
        await self._update_gap_streak()
        # 连续 N 轮 0 有效：预约接口整体失效 / 游标越界的早期信号，必须先告警再刷新
        await self._track_zero_valid_rounds(int(self.stats_plugin.valid_count))
        reserve_lot_logger.info(f"开始刷新未开奖的预约抽奖")
        await self.refresh_not_drawn_lottery()
        reserve_lot_logger.info(f"刷新未开奖的预约抽奖结束")
        if os.path.exists(self.unknown):
            await self.file_remove_repeat_contents(self.unknown)
        if os.path.exists(self.getfail):
            await self.file_remove_repeat_contents(self.getfail)
        reserve_lot_logger.info(
            f"本轮扫描 {self._scanned_ids} 个 id（{self._hit_ids} 个命中），"
            f"尾部回扫 {self._recheck_scanned_ids} 个 id（{self._recheck_hit_ids} 个补回命中），"
            f"取数 {self.stats_plugin.processed_items_count} 次、"
            f"其中 {self.stats_plugin.valid_count} 条有效；"
            f"扫描位 {self._committed_pos}；停止原因：{self._stop_reason or '未记录'}"
        )
        await super().on_run_end(end_param)

    async def _track_zero_valid_rounds(self, valid_count: int) -> None:
        """追踪「连续 N 轮 0 有效」并在达到阈值时 pushme 告警。

        为什么需要它：批量扫描是「只把存在的 id 产出任务」，一轮 0 有效可能是
        正在跨一个很大的 id 空洞（正常），也可能是接口整体失效 / data 恒为 null /
        游标越过最新 sid（异常）。两种情况都值得让人知道；连续 0 有效轮数落在
        ``comm_storage_redis_obj``（跨进程重启保留），某一轮出现有效数据立即清零。

        告警内容刻意**保持稳定**（只写阈值、不写具体轮数 / 游标）：message-service
        按失败主题在冷却期内聚合 ``[f]`` 推送，内容一旦每轮不同就会退化成
        「一长串互不相同的条目」；逐轮明细只写本地日志。

        :param valid_count: 本轮有效数据数（``StatsPlugin.valid_count`` = 成功数 - null 数）
        """
        threshold = max(1, int(self.zero_valid_alert_rounds))
        if self.stats_plugin.processed_items_count <= 0 and self._scanned_ids <= 0:
            # 本轮既没有取数也没有扫描（例如只跑补跑批次的 sweep）：不算「0 有效」
            return
        try:
            raw = await comm_storage_redis_obj.get_val(ZERO_VALID_ROUNDS_REDIS_KEY)
            consecutive = int(str(raw).strip()) if raw and str(raw).strip() else 0
        except (TypeError, ValueError) as error:
            reserve_lot_logger.warning(f"连续 0 有效轮数解析失败，按 0 处理：{error}")
            consecutive = 0
        except Exception as error:  # Redis 异常不能拖垮本轮收尾
            reserve_lot_logger.warning(f"读取连续 0 有效轮数失败，按 0 处理：{error}")
            consecutive = 0
        if valid_count > 0:
            if consecutive:
                await self._reset_zero_valid_rounds("本轮出现有效数据")
            return
        consecutive += 1
        try:
            await comm_storage_redis_obj.set_val(
                ZERO_VALID_ROUNDS_REDIS_KEY, str(consecutive)
            )
        except Exception as error:  # 同上
            reserve_lot_logger.warning(f"写入连续 0 有效轮数失败：{error}")
        reserve_lot_logger.warning(
            f"本轮 0 有效预约（连续 {consecutive}/{threshold} 轮，"
            f"处理 {self.stats_plugin.processed_items_count} 条，"
            f"游标={self.reserve_worker_model.params if self.reserve_worker_model else '-'}）"
        )
        # 达到阈值后每再连续 threshold 轮提醒一次（避免每轮刷屏，又不至于长期失声）
        if consecutive < threshold or consecutive % threshold:
            return
        await a_push_error(
            subject="预约抽奖连续 0 有效",
            content=(
                f"预约抽奖已连续 {threshold} 轮（含）以上 0 有效，"
                "请检查 relation/info 返回码、data 是否为 null、游标是否越过最新 sid。"
            ),
        )

    async def _reset_zero_valid_rounds(self, reason: str) -> None:
        """清零「连续 0 有效」计数（某轮出现有效数据时调用）。"""
        try:
            await comm_storage_redis_obj.del_val(ZERO_VALID_ROUNDS_REDIS_KEY)
        except Exception as error:  # 计数清零失败不影响本轮收尾
            reserve_lot_logger.warning(f"清零连续 0 有效轮数失败：{error}")
        else:
            reserve_lot_logger.info(f"连续 0 有效轮数已清零（{reason}）")

    async def is_stop(self) -> bool:
        """本轮是否停止生成新任务：**统一由扫描器判定**，这里恒返回 False。

        旧实现（已删除）是「最近预约时间在 3h 内 + 连续 30 条 null + 检查 >10 次 → 停」。
        但预约 id 本身就是稀疏的：遇到第一条有效预约之后，接下来 30 来个 id 大概率都是
        空的，于是每一轮都在第一条有效预约之后几十个 id 就结束；再减掉 100 条回滚，
        游标几乎不动（线上表现为「每轮只回补 5861909-5862009」这种 100 个 id 的窗口，
        永远追不上 B 站的进度）。现在停止条件在 ``_scan_stop_reason`` 里：
        只有「连续空窗达到窗口」或「硬预算到点」才停，且游标停在已确认的扫描位置。
        """
        return False

    # region 批量扫描（id 空洞不再是「每轮只能跨 10000」）
    async def key_params_gen(
        self, params: ReserveParams | None = None
    ) -> AsyncGenerator[ReserveParams, None]:
        """按 id 连续扫描：批量探测 30 个 id，命中才产出任务（覆盖基类「逐个 +1」）。

        为什么改：预约 id 空间里存在**几十万到上百万的空洞**（B 站批量跳号 / 预约
        类型共用 id 空间），逐个 id 一个请求时跨不过去，叠加旧的「3h 内就停」逻辑
        等于原地踏步。批量接口（``ids=a,b,c``，单次 ≤30）只返回存在的 id，
        因此一次请求就能确认 30 个 id 的存亡：

        - 窗口内一个都不存在 → 不产出任务，游标直接前进 30（成本 1 次请求）；
        - 窗口内有命中的 id → 只给命中的 id 产出任务；它们的完整响应进
          ``_batch_resp_cache``，worker 取数时不再重复请求。

        停止/续扫口径见 ``_scan_stop_reason``；游标只认 ``_committed_pos``。
        """
        seed = self.business_id_of(params)
        if seed is None:
            return
        await self._reset_scan_state(int(seed))
        # 先回扫水位下方最近一段 id 的空洞（B 站新预约会补进已扫过的低号段），
        # 再做原有的向前续扫；回扫命中不推进前进游标。
        async for item in self._recheck_recent_holes():
            yield item
        while True:
            reason = self._scan_stop_reason()
            if reason:
                self._stop_reason = reason
                reserve_lot_logger.warning(f"预约扫描停止：{reason}")
                return
            # 预约接口要求串行：先等 worker 把队列清空，再做下一批探测，
            # 避免「批量探测」和「单个取数」同时打同一个接口。
            await self._wait_lane_idle()
            start = self._scan_pos + 1
            window_end, hits = await self._scan_window(
                start, max(1, int(self.scan_batch_size))
            )
            # 每完成一个扫描窗口刷新心跳：空窗扫描期间没有 worker 完成，
            # 不刷新会让 health_status 因 10 分钟无更新误判 stuck
            if self.stats_plugin is not None:
                self.stats_plugin.touch_progress()
            if hits is None:
                return
            scanned = window_end - start + 1
            self._scan_pos = window_end
            self._scanned_ids += scanned
            if not hits:
                self._ids_since_hit += scanned
                self._committed_pos = window_end
                continue
            self._ids_since_hit = 0
            self._hit_ids += len(hits)
            await self._note_batch_hits(hits)
            for sid in sorted(hits):
                self._batch_resp_cache[sid] = single_resp_of(hits[sid], sid)
            for sid in sorted(hits):
                yield ReserveParams(reserve_id=sid)
                # 生成器恢复执行 = 上一个任务已入队；游标可以安全越过它
                self._committed_pos = max(self._committed_pos, sid)
            self._committed_pos = max(self._committed_pos, window_end)

    async def _recheck_recent_holes(self) -> AsyncGenerator[ReserveParams, None]:
        """回扫水位下方最近一段 id 中「库内缺失」的空洞，捕获补号到低号段的新预约。

        B 站预约 sid 不保证按创建时间单调递增：游标扫过之后，新预约仍可能分配在
        已扫过的低号段（实测 5970011/5970015 等出现在水位 5971851 之后）。
        单向前进 + 水位封顶永远不会回看这些 id，因此每轮先查
        ``[head - recheck_span + 1, head]``（``head = min(seed, watermark)``），
        剔除库内已有有效记录后只对缺失 id 批量探测；命中即产出任务走既有写库/MQ 流程。
        回扫命中不推进前进阶段的 ``_scan_pos`` / ``_committed_pos`` / 连续空窗计数。
        """
        span = int(self.recheck_span)
        if span <= 0 or self._watermark <= 0:
            return
        head = min(int(self._seed_id), int(self._watermark))
        if head <= 0:
            return
        floor = max(1, head - span + 1)
        try:
            existing = await self.sqlHelper.get_valid_reserve_sids_in_range(
                floor, head
            )
        except Exception as error:
            reserve_lot_logger.warning(
                f"尾部空洞回扫读取库内已有 sid 失败，跳过回扫：{error}"
            )
            return
        candidates = [sid for sid in range(floor, head + 1) if sid not in existing]
        if not candidates:
            return
        reserve_lot_logger.info(
            f"尾部空洞回扫：区间 {floor}~{head}，库内已有 {len(existing)} 条，"
            f"待补查 {len(candidates)} 个 id"
        )
        offset = 0
        while offset < len(candidates):
            if (
                self.max_round_seconds > 0
                and time.time() - self._scan_started_ts >= self.max_round_seconds
            ):
                reserve_lot_logger.warning(
                    f"尾部空洞回扫因本轮时长到点提前结束"
                    f"（已补查 {self._recheck_scanned_ids}/{len(candidates)} 个 id）"
                )
                return
            batch_size = max(1, int(self.scan_batch_size))
            ids = candidates[offset : offset + batch_size]
            offset += len(ids)
            await self._wait_lane_idle()
            hits = await self._scan_ids(ids)
            if self.stats_plugin is not None:
                self.stats_plugin.touch_progress()
            if hits is None:
                reserve_lot_logger.warning(
                    "尾部空洞回扫批量查询失败，剩余回扫留待下轮（不影响前进游标）"
                )
                return
            self._recheck_scanned_ids += len(ids)
            if not hits:
                continue
            self._recheck_hit_ids += len(hits)
            await self._note_batch_hits(hits)
            for sid in sorted(hits):
                self._batch_resp_cache[sid] = single_resp_of(hits[sid], sid)
            for sid in sorted(hits):
                yield ReserveParams(reserve_id=sid)

    async def _reset_scan_state(self, seed: int) -> None:
        """重置本轮扫描状态；续扫点就是上一轮游标（seed 本身已处理过）。"""
        self._scan_pos = seed
        self._committed_pos = seed
        self._seed_id = seed
        self._scanned_ids = 0
        self._hit_ids = 0
        self._ids_since_hit = 0
        self._scan_started_ts = time.time()
        self._stop_reason = ""
        self._caught_up = False
        self._recheck_scanned_ids = 0
        self._recheck_hit_ids = 0
        self._batch_resp_cache.clear()
        self._gap_streak = await self._load_gap_streak()
        self._watermark = await self._load_watermark()

    def _current_null_window(self) -> int:
        """本轮的空洞窗口 = 基础窗口 × 2^gap_streak（上限 cap，且不小于基础窗口）。"""
        base = max(1, int(self.null_time_quit))
        cap = max(base, int(self.null_stop_window_cap))
        window = base * (2 ** max(0, int(self._gap_streak)))
        return min(window, cap)

    def _scan_stop_reason(self) -> str:
        """本轮是否结束：返回原因（空串 = 继续扫描）。

        只有两种情况会停，且两种都**不会丢 id**（游标停在已确认的扫描位置）：

        1. **硬预算**：本轮扫描 id 数 / 运行时长到点 —— 结束本轮，下一轮从游标续扫；
        2. **空洞窗口**：连续 ``_current_null_window()`` 个 id 没有任何有效预约。
           窗口会在「整轮 0 命中」时逐轮翻倍，专门对付几十万 / 上百万级的 id 跳号。
        """
        if (
            self.max_scan_ids_per_round > 0
            and self._scanned_ids >= self.max_scan_ids_per_round
        ):
            return (
                f"本轮已扫描 {self._scanned_ids} 个 id（上限 "
                f"{self.max_scan_ids_per_round}），游标停在 {self._committed_pos}，下轮续扫"
            )
        if (
            self.max_round_seconds > 0
            and time.time() - self._scan_started_ts >= self.max_round_seconds
        ):
            return (
                f"本轮已运行 {int(time.time() - self._scan_started_ts)}s（上限 "
                f"{self.max_round_seconds}s），游标停在 {self._committed_pos}，下轮续扫"
            )
        window = self._current_null_window()
        base = max(1, int(self.null_time_quit))
        if (
            self._watermark > 0
            and self._scan_pos >= self._watermark
            and self._ids_since_hit >= base
        ):
            # 已追平真实头部：按基础窗口判停，不再按翻倍后的空洞窗口硬扫到头部之外
            self._caught_up = True
            return (
                f"已追平历史最大命中水位 {self._watermark}（已扫到 {self._scan_pos}），"
                f"连续 {self._ids_since_hit} 个 id 无有效预约（基础窗口 {base}），"
                f"游标停在 {self._committed_pos}，不再前进"
            )
        if self._ids_since_hit >= window:
            return (
                f"连续 {self._ids_since_hit} 个 id 无有效预约（本轮窗口 {window}），"
                f"游标停在 {self._committed_pos}，下轮从该处续扫"
            )
        return ""

    async def _scan_window(
        self, start: int, size: int
    ) -> tuple[int, dict[int, dict] | None]:
        """批量查询 ``[start, start+size)``；返回 (实际扫到的末 id, 命中记录)。

        失败（业务错误 / 网络 / 代理）时重试 ``SCAN_BATCH_RETRY`` 次；仍失败则返回
        ``(start-1, None)``，由生成器结束本轮 —— 游标不回退，下一轮从同一个位置
        续扫，不会有 id 被跳过。
        """
        end = start + max(1, int(size)) - 1
        hits = await self._scan_ids(list(range(start, end + 1)))
        if hits is None:
            return start - 1, None
        return end, hits

    async def _scan_ids(self, ids: list[int]) -> dict[int, dict] | None:
        """批量探测任意 id 列表（≤30）；返回 ``{sid: record}``，失败重试后返回 None。"""
        if not ids:
            return {}
        id_list = [int(i) for i in ids]
        id_set = set(id_list)
        last_error: Exception | None = None
        for attempt in range(1, SCAN_BATCH_RETRY + 1):
            try:
                hits = await reserve_relation_info_multi(id_list)
                # 只认本批次请求的 id：接口若回显了窗口外的 id，绝不能让它把游标带偏
                return {
                    sid: record
                    for sid, record in hits.items()
                    if sid in id_set
                }
            except ReserveRelationInfoResponseError as error:
                last_error = error
                text = str(error)
                if "数量过多" in text and len(id_list) > 1:
                    # 接口上限判断比配置更严：把批量调小后拆分重扫（绝不少扫 id）
                    half = max(1, len(id_list) // 2)
                    if half < int(self.scan_batch_size):
                        self.scan_batch_size = half
                        reserve_lot_logger.warning(
                            f"预约批量查询被判定数量过多（{len(id_list)} 个 id），"
                            f"批量大小降到 {half}"
                        )
                    left = await self._scan_ids(id_list[:half])
                    if left is None:
                        return None
                    right = await self._scan_ids(id_list[half:])
                    if right is None:
                        return None
                    return {**left, **right}
            except Exception as error:  # 代理 / 网络 / 超时等：统一按可重试处理
                last_error = error
            reserve_lot_logger.warning(
                f"预约批量查询失败（{id_list[0]}~{id_list[-1]}，"
                f"第 {attempt}/{SCAN_BATCH_RETRY} 次）：{last_error}"
            )
            await asyncio.sleep(min(5 * attempt, 15))
        reserve_lot_logger.error(
            f"预约批量查询连续失败（{id_list[0]}~{id_list[-1]}）：{last_error}"
        )
        return None

    async def _wait_lane_idle(self) -> None:
        """等本车道队列清空（预约接口要求串行，避免与 worker 的取数并发）。"""
        queue = getattr(self, "task_queue", None)
        if queue is None:
            return
        while queue.qsize() > 0:
            await asyncio.sleep(0.05)

    async def _note_batch_hits(self, hits: dict[int, dict]) -> None:
        """用批量命中更新「最新预约」水位与历史最大命中 id 水位。"""
        max_hit_id = 0
        for sid, record in hits.items():
            max_hit_id = max(max_hit_id, int(sid))
            stime = record.get("stime")
            if not isinstance(stime, int) or stime <= 0:
                continue
            if stime > self.dynamic_timestamp.dynamic_timestamp:
                self.dynamic_timestamp.dynamic_timestamp = stime
                self.dynamic_timestamp.ids = max(self.dynamic_timestamp.ids, sid)
        if max_hit_id > self._watermark:
            self._watermark = max_hit_id
            await self._save_watermark(max_hit_id)

    async def _load_watermark(self) -> int:
        """读历史最大命中 id 水位（Redis 持久化；缺失 / 异常按 0 处理 = 不封顶）。"""
        try:
            raw = await comm_storage_redis_obj.get_val(
                comm_storage_redis_obj.RedisMap.reserve_last_hit_id
            )
            if not raw or not str(raw).strip():
                return 0
            return max(0, int(str(raw).strip()))
        except (TypeError, ValueError) as error:
            reserve_lot_logger.warning(f"历史最大命中水位解析失败，按 0 处理：{error}")
            return 0
        except Exception as error:
            reserve_lot_logger.warning(f"读取历史最大命中水位失败，按 0 处理：{error}")
            return 0

    async def _save_watermark(self, watermark: int) -> None:
        """持久化历史最大命中 id 水位（跨进程重启保留）。"""
        try:
            await comm_storage_redis_obj.set_val(
                comm_storage_redis_obj.RedisMap.reserve_last_hit_id,
                str(int(watermark)),
            )
        except Exception as error:
            reserve_lot_logger.warning(f"写入历史最大命中水位失败：{error}")

    async def _ensure_watermark_seeded(self) -> None:
        """Redis 无水位键时，用库内历史最大 sid 兜底初始化水位。

        用于修复「游标已经被推到真实头部之外」的存量状态：否则水位为 0 时
        不封顶，空扫仍会把游标一路推高。
        """
        if self._watermark > 0:
            return
        try:
            max_sid = await self.sqlHelper.get_max_reserve_sid()
        except Exception as error:
            reserve_lot_logger.warning(
                f"读取库内历史最大预约 sid 失败（水位按 0 处理）：{error}"
            )
            return
        if max_sid and int(max_sid) > 0:
            self._watermark = int(max_sid)
            await self._save_watermark(self._watermark)
            reserve_lot_logger.info(
                f"历史最大命中水位初始化：reserve_last_hit_id={self._watermark}"
            )

    async def _load_gap_streak(self) -> int:
        """读「连续整轮 0 命中」的轮数（决定本轮空洞窗口翻几倍）。"""
        try:
            raw = await comm_storage_redis_obj.get_val(GAP_STREAK_REDIS_KEY)
            if not raw or not str(raw).strip():
                return 0
            return max(0, min(int(str(raw).strip()), GAP_STREAK_MAX))
        except (TypeError, ValueError) as error:
            reserve_lot_logger.warning(f"空洞窗口翻倍计数解析失败，按 0 处理：{error}")
            return 0
        except Exception as error:
            reserve_lot_logger.warning(f"读取空洞窗口翻倍计数失败，按 0 处理：{error}")
            return 0

    async def _update_gap_streak(self) -> None:
        """整轮 0 命中 → 下一轮窗口翻倍；有命中 / 已追平水位 → 清零。

        只有「未追平且整轮 0 命中」才翻倍：追平之后（种子已在水位之上，或本轮
        命中「已追平」停止条件）仍翻倍会把窗口越推越大，白白空扫头部之外。
        """
        if self._scanned_ids <= 0:
            # 本轮没有扫描（例如只跑补跑批次的 sweep）：不动计数
            return
        reached_head = self._caught_up or (
            self._watermark > 0 and self._seed_id >= self._watermark
        )
        if self._hit_ids > 0 or self._recheck_hit_ids > 0 or reached_head:
            streak = 0
        else:
            streak = min(self._gap_streak + 1, GAP_STREAK_MAX)
        try:
            await comm_storage_redis_obj.set_val(GAP_STREAK_REDIS_KEY, str(streak))
        except Exception as error:
            reserve_lot_logger.warning(f"写入空洞窗口翻倍计数失败：{error}")
            return
        if streak:
            reserve_lot_logger.warning(
                f"本轮扫描 {self._scanned_ids} 个 id 但 0 命中，下一轮空洞窗口翻 "
                f"{2 ** streak} 倍（{self.null_time_quit} → "
                f"{min(self.null_time_quit * 2 ** streak, self.null_stop_window_cap)}）"
            )
        elif reached_head:
            reserve_lot_logger.info(
                f"已追平历史最大命中水位 {self._watermark}，空洞窗口不翻倍（保持基础值）"
            )
        elif self._gap_streak:
            reserve_lot_logger.info("本轮有命中，空洞窗口恢复到基础值")

    async def pending_min_business_id(self) -> int | None:
        """预约的游标压制口径：只让「重试次数还不够多」的 pending 压制游标。

        基类口径是「最小 pending 决定游标上限」。对预约来说，一个永远失败的 sid
        （例如接口持续返回未知业务码）会让游标永远停在它前面 —— 之后 B 站新产生的
        预约就再也扫不到，这是比漏掉单条更严重的**持续漏数据**。这里把「失败次数
        已达 ``pending_block_max_attempts``」的 sid 排除在压制之外：它仍留在
        ``crawl_failed_task`` 里由后续轮次继续补跑，只是不再挡住游标前进。
        """
        try:
            blocking = await self._retry_dao.min_pending_business_id(
                self.retry_task_type
            )
            if blocking is None:
                return None
            fresh = await self._retry_dao.min_pending_business_id(
                self.retry_task_type, max_attempts=self.pending_block_max_attempts
            )
        except Exception as error:
            reserve_lot_logger.warning(f"读取重试队列最小 pending 失败（暂不压制游标）：{error}")
            return None
        if fresh is None or fresh > blocking:
            reserve_lot_logger.warning(
                f"重试队列里的 sid={blocking} 已失败 ≥{self.pending_block_max_attempts} 次，"
                f"不再压制游标（仍留在 pending，后续轮次继续补跑）"
            )
        return fresh

    # endregion

    async def handle_fetch(self, params: ReserveParams) -> WorkerStatus:
        return await self.resolve_reserve(params.reserve_id)

    async def write_in_file(self):
        async def my_write(path_name, content_list: list, write_mode="a+"):
            async with aiofiles.open(path_name, mode=write_mode, encoding="utf-8") as f:
                await f.writelines("\n".join(str(i) for i in content_list))

            content_list.clear()

        if self.list_getfail:
            await my_write(self.getfail, self.list_getfail)
        if self.list_unknown:
            await my_write(self.unknown, self.list_unknown)

    async def resolve_reserve(self, sid: int, is_refresh=False) -> WorkerStatus:
        result = await self.resolve_reserve_by_sid(sid, is_refresh=is_refresh)
        if self.refresh_progress_counter and self.refresh_progress_counter.is_running:
            self.refresh_progress_counter.succ_count += 1
        return result

    async def _background_save_reserve_info(
        self, sid, round_id, x: TUpReserveRelationInfo
    ):
        if not sid:
            raise ValueError(f"sid不能为空\n{x}")
        resp_dict = await reserve_relation_info(sid)
        resp_dict["ids"] = sid
        _ = await self.sqlHelper.add_reserve_info_by_resp_dict(resp_dict, round_id)

    async def bulk_handle_fetch_reserve_info(
        self,
        sid_list: list[int | str],
        is_api_fetch: bool,
        background_tasks: BackgroundTasks | None,
        allow_refresh: bool = True,
    ) -> list[tuple[TUpReserveRelationInfo, dict]]:
        """批量读取预约关系信息。

        :param allow_refresh: 是否允许对「本地记录失效」的预约发起刷新（刷新会访问 B 站并写库）。
            纯查询角色（SERVICE_ROLE=query）传 False：只返回库里的既有数据，不做任何写入。
        """
        if not is_api_fetch:
            _: list[
                TUpReserveRelationInfo
            ] = await self.sqlHelper.get_reserve_by_ids_bulk(sid_list)
            round_id = self.now_round_id
        else:
            _ = []
            round_id = None
        resp = []

        for x in _:
            resp_dict = x.raw_JSON
            if not x or x.code != 0 or x.sid is None:
                if not allow_refresh:
                    resp.append((x, resp_dict))
                    continue
                self.log.info(f"刷新预约信息: {x.sid}")
                if background_tasks:
                    background_tasks.add_task(
                        self._background_save_reserve_info, x.ids, round_id, x
                    )
                else:
                    await self._background_save_reserve_info(x.ids, round_id, x)
            resp.append((x, resp_dict))
        return resp

    async def handle_fetch_reserve_info(
        self, sid, is_api_fetch: bool
    ) -> tuple[TUpReserveRelationInfo | None, dict]:
        if not is_api_fetch:
            _: TUpReserveRelationInfo | None = await self.sqlHelper.get_reserve_by_ids(
                sid
            )
            round_id = self.now_round_id
        else:
            _ = None
            round_id = None

        # 批量探测已经拿到这条 id 的完整响应：直接复用，省掉「发现」后再取一次。
        # 必须在「库内已有 code==0 记录」判断之后取走：库内已完整时不重复 merge
        # （merge 会重复投递 prize-extract / charge-lot 消息）。
        cached = self._batch_resp_cache.pop(int(sid), None)
        if _ and _.code == 0 and _.sid is not None:
            resp_dict = _.raw_JSON
        elif cached is not None:
            resp_dict = cached
            _ = await self.sqlHelper.add_reserve_info_by_resp_dict(resp_dict, round_id)
        else:
            resp_dict = await reserve_relation_info(sid)
            resp_dict["ids"] = sid
            _ = await self.sqlHelper.add_reserve_info_by_resp_dict(resp_dict, round_id)

        return _, resp_dict

    async def resolve_reserve_by_sid(
        self, sid: int, is_refresh: bool = False
    ) -> WorkerStatus:
        """
        解析动态json，然后以dict存到对应list里面
        :param is_refresh: True 就直接从api获取数据,False 则从本地数据库获取,不存在则尝试api获取
        :param sid: 预约id
        :return: WorkerStatus
        """
        while True:
            try:
                _, resp_dict = await self.handle_fetch_reserve_info(sid, is_refresh)
            except ReserveRelationInfoResponseError as e:
                # 接口业务错误（如 -500）：wrapper 已重试若干次仍失败，
                # 这里记录后直接跳过，返回 fail 且不再重新入队（该爬虫 requeue_on_fetch_fail=False）。
                reserve_lot_logger.warning(
                    f"预约[{sid}]接口错误，重试后仍失败，跳过且不入队：{e}"
                )
                self.list_getfail.append({"ids": sid, "error": str(e)})
                return WorkerStatus.fail
            if is_refresh:
                return WorkerStatus.complete
            dycode = resp_dict.get("code")
            dymsg = resp_dict.get("msg")
            dymessage = resp_dict.get("message")
            dydata = resp_dict.get("data")

            # data为空直接返回nullData
            if dydata is None:
                return WorkerStatus.nullData

            # 根据业务码分类处理
            if dycode == 0:
                return self._handle_success_code(sid, resp_dict, dydata)
            elif dycode == 404:
                self._log_and_record(
                    404, dymsg, dymessage, resp_dict, self.list_getfail
                )
                # 业务码 404 = 该预约不存在（已删除 / 从未创建），属于**终态**而不是
                # 可重试失败：若按 fail 处理会永远 pending 在重试队列里，把连续水位
                # 卡在它前面，导致每轮都从这条 sid 重爬整段。
                return WorkerStatus.nullData
            elif dycode == 500207:
                self.list_deleted_maybe.append(resp_dict)
                return WorkerStatus.nullData
            elif dycode == 500205:
                self.list_deleted_maybe.append(resp_dict)
                return WorkerStatus.complete
            elif dycode == -412:
                reserve_lot_logger.info(resp_dict)
                self.list_getfail.append(resp_dict)
                return WorkerStatus.fail
            else:
                self.list_unknown.append(resp_dict)
                reserve_lot_logger.warning(f"未知业务码: {dycode}, req: {resp_dict}")
                return WorkerStatus.fail

    def _handle_success_code(
        self, sid: int, req1_dict: dict, dydata: dict
    ) -> WorkerStatus:
        """处理业务码为0的情况"""
        try:
            sid_str = str(sid)
            list_data = dydata.get("list", {})
            if sid_str not in [str(x) for x in list_data.keys()]:
                reserve_lot_logger.warning(
                    f"\n第{self.stats_plugin.processed_items_count}次获取直播预约\t"
                    f"{time.strftime('%Y-%m-%d %H:%M:%S')}\trid:{sid}\n"
                    f"直播预约[{sid}]获取失败，响应不匹配！{req1_dict}"
                )
                # code=0 却没回这条 sid：等价于「该预约已不存在」，属终态（同 404），
                # 不能按可重试失败处理，否则重试队列会永久卡住连续水位。
                return WorkerStatus.nullData

            dynamic_timestamp = list_data.get(sid_str).get("stime")
            if sid > self.dynamic_timestamp.ids and dynamic_timestamp:
                self.dynamic_timestamp.dynamic_timestamp = dynamic_timestamp
                self.dynamic_timestamp.ids = sid

            reserve_lot_logger.info(
                f"\n第{self.stats_plugin.processed_items_count}次获取直播预约\t"
                f"{time.strftime('%Y-%m-%d %H:%M:%S')}\trid:{sid}\n"
                f"直播预约[{sid}]获取成功，直播预约创建时间：{BAPI.timeshift(self.dynamic_timestamp.dynamic_timestamp)}"
            )
            return WorkerStatus.complete
        except Exception as e:
            reserve_lot_logger.exception(
                f"{e}\n第{self.stats_plugin.processed_items_count}次获取直播预约\t"
                f"{time.strftime('%Y-%m-%d %H:%M:%S')}\trid:{sid}\n"
                f"直播预约失效，被删除:{req1_dict}\n"
                f"本轮已连续 {self._ids_since_hit} 个 id 没有有效预约"
            )
            return WorkerStatus.fail

    def _log_and_record(
        self, code: int, msg: str, message: str, data: dict, record_list: list
    ):
        """统一日志记录和列表追加"""
        reserve_lot_logger.info(f"{code}\n {msg}\n {message}")
        record_list.append(data)

    def remove_list_dict_duplicate(self, list_dict_data):
        """
        对list格式的dict进行去重

        """

        def run_function(x, y):
            return x if y in x else x + [y]

        return reduce(
            run_function,
            [
                [],
            ]
            + list_dict_data,
        )

    async def main(self):
        # 先取「上一轮没写成功」的 sid：它们在任务生成器之前入队，不依赖游标位置
        retry_params = await self.load_retry_params()
        await self._params_init()
        self._watermark = await self._load_watermark()
        await self._ensure_watermark_seeded()
        now_round: TReserveRoundInfo = await self.sqlHelper.get_latest_reserve_round()
        self.round_start_ts = (
            int(time.time()) if now_round.is_finished else now_round.round_start_ts
        )
        self.now_round_id = (
            now_round.round_id + 1 if now_round.is_finished else now_round.round_id
        )
        # 只采用最大的那个 ids，只爬取一次
        self.reserve_worker_model = max(
            self.reserve_ids_worker_model_list,
            key=lambda x: x.params.reserve_id,
        )
        async with self.dynamic_ts_lock:
            self.dynamic_timestamp = DynamicTimestampInfo()
        seed_id = int(self.reserve_worker_model.params.reserve_id)
        await self.run(self.reserve_worker_model.params, pre_params=retry_params)
        # 加上这个才是最终的ids，否则ids并不会改变
        # 注意：stats_plugin.end_params 是接口用的可序列化摘要（params 已被投影），
        # 这里要读原始 WorkerModel 的 params，必须用 end_worker_model。
        if self.stats_plugin.end_worker_model is not None:
            self.reserve_worker_model = self.stats_plugin.end_worker_model
        self.totoal_count = self.stats_plugin.succ_count
        # 本轮末尾的连续空 id 数（按 id 计；仅供统计 / 日志，不再作为停止闸门）
        self.none_num = int(self._ids_since_hit)
        # 游标 = 本轮**已确认扫描**的位置，而不是「最后完成的任务」：
        # 批量探测可能一个任务都没产出（整段空洞），此时 end_worker_model 还停在种子 id，
        # 用它会把这轮的扫描进度全部丢掉（旧实现每轮只推进 100 个 id 的放大器之一）。
        scanned_to = max(int(self._committed_pos), seed_id)
        # 连续水位：失败的 sid 一定在重试队列里，用「最小 pending」当闸门即可；
        # 但只压制落在本轮扫描区间内的 pending（见 resolve_next_cursor 的 docstring）。
        # 「失败次数已达上限」的 pending 由 pending_min_business_id 过滤掉（不压制游标）。
        pending_min = await self.pending_min_business_id()
        cursor, cursor_note = resolve_next_cursor(
            seed_id=seed_id,
            scanned_to=scanned_to,
            pending_min=pending_min,
            rollback=self.rollback_num,
            watermark=self._watermark,
        )
        finnal_rid = str(cursor)
        if cursor_note == "blocked":
            reserve_lot_logger.warning(
                f"重试队列还有未写入成功的 sid（最小 pending={pending_min}），"
                f"本轮游标回退到 {finnal_rid}，下一轮从该位置继续（不越过失败 sid）"
            )
        elif cursor_note == "clamped":
            reserve_lot_logger.warning(
                f"扫描位 {scanned_to} 超出历史最大命中水位 {self._watermark}，"
                f"本轮游标封顶到 {finnal_rid}（不再空扫推进）"
            )
        elif cursor_note == "ahead":
            reserve_lot_logger.warning(
                f"重试队列最小 pending={pending_min} 在本轮扫描位 {scanned_to} 之后，"
                f"不据此推进游标（该 sid 由下一轮补跑批次处理）"
            )
        reserve_lot_logger.info(
            f"本轮扫描 {self._scanned_ids} 个 id、命中 {self._hit_ids} 个，"
            f"扫描位 {scanned_to}，历史最大命中水位 {self._watermark}，游标 {finnal_rid}；"
            f"停止原因：{self._stop_reason or '未记录'}；"
            f"空洞窗口 {self._current_null_window()}（翻倍档位 {self._gap_streak}）\n"
            f"最终成功的ids：http://api.bilibili.com/x/activity/up/reserve/relation/info?ids={self.stats_plugin.end_success_worker_model}\n"
            f"最终ids: http://api.bilibili.com/x/activity/up/reserve/relation/info?ids={self.stats_plugin.end_worker_model}"
        )
        await comm_storage_redis_obj.set_val(
            comm_storage_redis_obj.RedisMap.reserve_scrapy_bot_rid_ls,
            finnal_rid,
        )
        reserve_lot_logger.info(f"结束rid设置完成\t{finnal_rid}")
        # 本轮扫描计数用完即清：爬虫实例会被调度器复用，残留值会污染下一轮统计
        self._scanned_ids = 0
        self._hit_ids = 0
        self._ids_since_hit = 0
        self._recheck_scanned_ids = 0
        self._recheck_hit_ids = 0
        self._stop_reason = ""

    async def generate_update_reserve_lotterys_by_round_id(
        self, round_id
    ) -> list[TUpReserveRelationInfo]:
        """
        获取特定round更新的预约抽奖并写入文件，如果本次round更新的抽奖数量为0,则报错退出！
        :return:
        """
        exclude_attrs = ["new_field", "reserve_round", "reserve_round_id", "raw_JSON"]
        latest_reserve_lottery = await self.sqlHelper.get_reserve_lotterys_by_round_id(
            round_id
        )
        newly_updated_reserve_list = self.sqlHelper.SqlAlchemyObjList2DictList(
            latest_reserve_lottery, TUpReserveRelationInfo, exclude_attrs
        )
        if not os.path.exists(os.path.join(self.current_dir, "result")):
            os.mkdir(os.path.join(self.current_dir, "result"))
        newly_updated_reserve_file_name = os.path.join(
            self.current_dir, "result/最后一次更新的直播预约抽奖.csv"
        )
        if len(newly_updated_reserve_list) == 0:
            reserve_lot_logger.error("更新抽奖数量为0，检查代码！")
        df = pandas.DataFrame(newly_updated_reserve_list)
        open(newly_updated_reserve_file_name, "w").close()
        df.to_csv(
            newly_updated_reserve_file_name,
            header=True,
            encoding="utf-8",
            index=False,
            sep="\t",
        )
        return newly_updated_reserve_list

    async def file_remove_repeat_contents(self, filename: str):
        s = set()
        l = []
        async with aiofiles.open(filename, "r", encoding="utf-8") as f:
            for line in await f.readlines():
                line = line.strip()
                if line not in s:
                    s.add(line)
                    l.append(line)
        if l:
            async with aiofiles.open(filename, "w", encoding="utf-8") as f:
                for line in l:
                    await f.write(line + "\n")

    async def refresh_not_drawn_lottery(self):
        self.refresh_progress_counter = ProgressCounter()
        all_not_drawn_reserve_lottery = (
            await self.sqlHelper.get_all_undrawn_reserve_lottery()
        )
        all_num = len(all_not_drawn_reserve_lottery)
        self.refresh_progress_counter.total_num = all_num
        running_num = 0
        reserve_lot_logger.debug(f"开始刷新未开奖的预约内容，共计{all_num}条")
        for reserve_lottery in all_not_drawn_reserve_lottery:
            await self.resolve_reserve(
                reserve_lottery.sid, is_refresh=True
            )  # 这里改成一个个执行,不然llm会限速
            running_num += 1
        self.refresh_progress_counter.is_running = False

    async def _params_init(self):
        """
        初始化信息
        :return:
        """
        if not os.path.exists(os.path.join(self.current_dir, "log")):
            os.mkdir(os.path.join(self.current_dir, "log"))
        # 不再区分大小 ids，只采用大的那个 ids（默认从 4996187 开始），只爬取一次
        self.reserve_ids_worker_model_list = [
            WorkerModel(params=ReserveParams(reserve_id=4996187), seqId=0),
        ]
        self.reserve_worker_model = self.reserve_ids_worker_model_list[0]
        try:
            if file_contents := await comm_storage_redis_obj.get_val(
                comm_storage_redis_obj.RedisMap.reserve_scrapy_bot_rid_ls
            ):
                # 只采用最大的那个 ids
                rid_list = [int(x) for x in file_contents.split("\n") if str(x).strip()]
                max_rid = max(rid_list)
                self.reserve_ids_worker_model_list = [
                    WorkerModel(params=ReserveParams(reserve_id=max_rid), seqId=0),
                ]
                self.reserve_worker_model = self.reserve_ids_worker_model_list[0]
            else:
                reserve_lot_logger.info(
                    f"获取rid开始文件失败，使用默认值：{self.reserve_worker_model}"
                )
            reserve_lot_logger.info(
                "获取rid开始文件成功\nids开始值：{}".format(self.reserve_worker_model)
            )
            if self.reserve_worker_model.params.reserve_id <= 0:
                reserve_lot_logger.exception(
                    f"rid开始文件内容不正确：{self.reserve_ids_worker_model_list}，使用默认值：{self.reserve_worker_model}"
                )
        except Exception as e:
            reserve_lot_logger.exception(
                f"获取rid开始文件失败，使用默认值：{self.reserve_worker_model}"
            )


reserve_robot = ReserveScrapyRobot()

if __name__ == "__main__":
    loop = asyncio.get_event_loop()
    rid_run = ReserveScrapyRobot()
    loop.run_until_complete(rid_run.main())
