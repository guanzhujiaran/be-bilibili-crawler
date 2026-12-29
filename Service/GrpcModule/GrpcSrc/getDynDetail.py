"""
通过grpc获取所有的图片动态
"""

from Service.BaseCrawler.plugin.statusPlugin import StatsPlugin


import asyncio
import datetime
import json
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from CONFIG import CONFIG, settings
from Models.base.custom_pydantic import CustomBaseModelHashable
from Service.BaseCrawler.CrawlerType import IncrementalIdCrawler
from Service.BaseCrawler.config import DynDetailScrapyConfig
from Service.BaseCrawler.model.base import WorkerStatus
from Service.BaseCrawler.retry_queue import RetryTaskType
from Service.GrpcModule.Grpc.Bapi.BiliApi import get_lot_notice, reserve_relation_info
from Service.GrpcModule.Grpc.grpc_api import bili_grpc
from Service.GrpcModule.GrpcSrc.DynObjectClass import dynAllDetail
from Service.GrpcModule.GrpcSrc.SQLObject.DynDetailSqlHelperMysqlVer import (
    grpc_sql_helper,
)
from Service.GetOthersLotDyn.Sql.sql_helper import (
    SqlHelper as OtherLotSqlHelper,
)
from Service.opus新版官方抽奖.Model.BaseLotModel import BaseSuccCounter, BaseStopCounter
from Service.opus新版官方抽奖.预约抽奖.db.sqlHelper import bili_reserve_sqlhelper
from Utils.通用.Common import sem_gen, asyncio_gather
from Utils.通用.dynamic_id_caculate import dynamic_id_2_ts
from Utils.通用.Tool import format_duration
from Utils.推送.PushMe import PushSubject, a_push_error
from Utils.通用.LogAggregator import LogAggregator
from bili_common.core.log_mask import (
    format_full_response,
    full_response_log_enabled,
    response_brief,
)


#: ``moduleItemNull`` 的汇总：动态详情里「出错提醒」的整段 moduleItem JSON 是排查细节，
#: 但故障期几乎每条动态都会命中，逐条 ERROR 会把日志与 loguru 队列一起打爆
#: （2026-12-03：41 分钟 27,567 条 WARNING）。这里只计数，每个聚合窗口
#: （默认 1 小时）汇总 1 条 WARNING，明细降 debug。
_module_item_null_agg = LogAggregator(interval=3600.0)
#: 接口响应解析/数据异常类告警推送节流：降级为 [w] 后不再走失败主题聚合，
#: 需要在推送点自己限频（同一类异常窗口内只推一次，明细仍写本地日志）。
_interface_alert_push_agg = LogAggregator(interval=60.0)
_module_item_null_count = 0


def _note_module_item_null(dynamic_id) -> str | None:
    """记一次 moduleItemNull；返回汇总文案（本轮窗口内无需输出时返回 None）。"""
    global _module_item_null_count
    _module_item_null_count += 1
    decision = _module_item_null_agg.hit("module_item_null")
    if not decision.allowed:
        return None
    total = _module_item_null_count
    _module_item_null_count = 0
    return (
        f"moduleItemNull 汇总：窗口内共 {total} 条动态的 moduleItem 为空"
        f"（最近 dynamic_id={dynamic_id}）"
    )


#: 动态详情扫描游标（`RUNTIME_DIR/dyn_detail_cursor.json`）：
#: 游标表示「下一条待扫描的 rid」，不再用库内最新动态发布时间判断断点是否有效。
_CURSOR_FILE_NAME = "dyn_detail_cursor.json"
_CURSOR_SOURCE_CURSOR = "cursor"
_CURSOR_SOURCE_BACKFILL = "backfill"
#: 每处理多少条 rid 或间隔多少秒把游标落盘一次（两个条件任一满足即写）
_CURSOR_PERSIST_EVERY_RIDS = 200
_CURSOR_PERSIST_INTERVAL_SECONDS = 30.0
#: 最新动态水位刷新间隔：避免每扫一条 rid 就查一次库 / 反查 gRPC
_WATERMARK_REFRESH_INTERVAL_SECONDS = 300.0
_WATERMARK_REFRESH_EVERY_RIDS = 5000
#: 单次解析最多用 gRPC 反查多少个候选（避免风控期逐个重试拖慢启动）
_WATERMARK_GRPC_REVERSE_MAX_ATTEMPTS = 2
#: 水位解析失败的告警聚合（故障期避免每轮刷 WARNING）
_watermark_resolve_fail_agg = LogAggregator(interval=3600.0)


@dataclass(frozen=True, slots=True)
class DynDetailCursor:
    """持久化扫描游标（值对象）。

    Attributes:
        rid: 下一条待扫描的 rid。
        updated_at: 最近一次落盘时间戳（秒）。
        source: 游标来源：``cursor``（正常扫描）/ ``backfill``（空库锚点回补中）。
    """

    rid: int
    updated_at: int
    source: str = _CURSOR_SOURCE_CURSOR


@dataclass(frozen=True, slots=True)
class DynDetailWatermark:
    """GET_DYN「追平最新动态」的水位值对象。

    Attributes:
        rid: 最新抽奖动态对应的 rid（扫描游标 > 该值即视为追平）。
        pub_time: 最新动态的发布时间（秒级 int，0 = 未知）。
        dynamic_id: 最新动态 id（0 = 未知）。
    """

    rid: int
    pub_time: int = 0
    dynamic_id: int = 0


class StopCounter(BaseStopCounter):
    def __init__(self):
        super().__init__(30)


class SuccCounter(BaseSuccCounter):
    first_dyn_id: int = 0
    latest_rid: int = 0  # 最后的rid
    latest_succ_dyn_id: int = 0  # 最后获取成功的动态id

    def __init__(self):
        super().__init__()

    def show_text(self) -> str:
        return f"平均获取速度：{self.show_pace():.2f} s/个动态\t最初的动态：{self.first_dyn_id}\t获取时间：{datetime.datetime.fromtimestamp(self.start_ts).strftime('%Y-%m-%d %H:%M:%S')}"


class DynDetailParams(CustomBaseModelHashable):
    rid: int

    def __hash__(self):
        return hash(self.rid)


class DynDetailScrapy(IncrementalIdCrawler[DynDetailParams]):
    Config = DynDetailScrapyConfig
    status_plugin: StatsPlugin | None = None
    # 至少一次：失败的 rid 必须落 crawl_failed_task，下一轮优先补跑（否则断点会越过它）
    retry_task_type = RetryTaskType.DYN_DETAIL.value
    id_field = "rid"
    # 游标持久化状态（类属性兜底，兼容不走 __init__ 的单测对象）
    _cursor_source: str = _CURSOR_SOURCE_CURSOR
    _cursor_last_persisted_rid: int = 0
    _cursor_pending_rid: int = 0
    _cursor_pending_count: int = 0
    _cursor_last_persist_monotonic: float = 0.0
    # 追平状态（类属性兜底，兼容不走 __init__ 的单测对象）
    OtherLotSqlhelper = None
    _latest_watermark_rid: int = 0
    _latest_watermark_pub_time: int = 0
    _latest_watermark_dynamic_id: int = 0
    _scan_cursor_rid: int = 0
    _watermark_last_refresh_mono: float = 0.0
    _watermark_scan_since_refresh: int = 0
    # 本轮水位是否已成功解析（类属性 True 兼容直接构造的单测对象；__init__/main 会复位）
    _watermark_round_valid: bool = True

    def make_params(self, business_id: int) -> DynDetailParams:
        return DynDetailParams(rid=business_id)

    async def key_params_gen(self, params: DynDetailParams):
        """按 rid 递增生成任务，追平最新动态水位后正常退出。

        退出条件：当前待扫描 rid > 本轮/刷新得到的最新动态水位 rid（``caught up``）。
        扫描期间按时间 / rid 数周期刷新水位（出口恢复后新动态不断出现时也会持续
        向前推进，直到追平最新）；水位未知时继续扫描，不提前退出（不丢失待扫区间）。
        游标在任务被消费方（run → 入队）接收后推进到 ``rid + 1``：
        失败 / 未完成任务仍由 ``crawl_failed_task``（worker 失败写回、
        残留队列恢复）兜底，因此游标前进不会丢失任务（至少一次）。
        """
        current = self.business_id_of(params)
        if current is None:
            return
        self._scan_cursor_rid = int(current)
        self._watermark_scan_since_refresh = 0
        try:
            while True:
                target_rid = (
                    int(getattr(self, "_latest_watermark_rid", 0) or 0)
                    if bool(getattr(self, "_watermark_round_valid", True))
                    else 0
                )
                if target_rid > 0 and current > target_rid:
                    self.log.info(
                        self.format_log(
                            "event=get_dyn_caught_up 已追平最新动态水位，本轮正常退出："
                            f"cursor_rid={current} watermark_rid={target_rid} "
                            "watermark_pub_time="
                            f"{int(getattr(self, '_latest_watermark_pub_time', 0) or 0)}"
                        )
                    )
                    break
                yield self.make_params(current)
                current += 1
                self._scan_cursor_rid = current
                self._note_scan_progress(current)
                # 游标推进是进度评估点的进展信号（即使出口受限推进缓慢也不被误判卡死）
                self.note_round_progress(desc=f"cursor_rid={current}")
                self._watermark_scan_since_refresh += 1
                if self._should_refresh_watermark(target_rid):
                    await self._maybe_refresh_watermark()
                    self._watermark_scan_since_refresh = 0
        finally:
            self._flush_cursor_progress()

    def __init__(self):
        self.offset = 10  # 每次获取rid的数量，数值最好不要超过10，太大的话传输会出问题
        self.BiliGrpc = bili_grpc
        self.succ_times = 0
        self.comm_headers = {
            "accept-language": "zh-CN,zh;q=0.9,en;q=0.8,en-GB;q=0.7,en-US;q=0.6",
            "content-type": "application/json;charset=UTF-8",
            "dnt": "1",
            "sec-ch-ua": '"Not.A/Brand";v="8", "Chromium";v="114", "Microsoft Edge";v="114"',
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": '"Windows"',
            "sec-fetch-dest": "empty",
            "sec-fetch-mode": "cors",
            "sec-fetch-site": "same-site",
            "user-agent": CONFIG.rand_ua,
        }
        self.Sqlhelper = grpc_sql_helper
        self.stop_counter: StopCounter = StopCounter()  # 停止标志
        self.stop_Flag_lock = asyncio.Lock()
        self.scrapy_sem = sem_gen()  # 同时运行的协程数量
        self.stop_limit_time = 2 * 3600  # 提前多少时间停止
        self.succ_counter = SuccCounter()
        self._BiliLotDataPublisher = None
        self._cursor_source = _CURSOR_SOURCE_CURSOR
        self._cursor_last_persisted_rid = 0
        self._cursor_pending_rid = 0
        self._cursor_pending_count = 0
        self._cursor_last_persist_monotonic = 0.0
        self.OtherLotSqlhelper = OtherLotSqlHelper
        self._latest_watermark_rid = 0
        self._latest_watermark_pub_time = 0
        self._latest_watermark_dynamic_id = 0
        self._scan_cursor_rid = 0
        self._watermark_last_refresh_mono = 0.0
        self._watermark_scan_since_refresh = 0
        self._watermark_round_valid = False
        # 配置（logger / 超时 / 重试 / 插件等）统一由 DynDetailScrapyConfig 控制
        super().__init__()

    async def handle_fetch(self, params: DynDetailParams) -> WorkerStatus:
        detail = (await self.get_grpc_single_dynDetail(params.rid))[0]
        await self.Sqlhelper.upsert_DynDetail(
            doc_id=detail.get("rid"),
            dynamic_id=detail.get("dynamic_id"),
            dynData=detail.get("dynData"),
            lot_id=detail.get("lot_id"),
            dynamic_created_time=detail.get("dynamic_created_time"),
        )
        # 必须显式返回状态：之前隐式返回 None 会被统一当作 complete，
        # 导致"动态不存在"这类空数据也被计入有效成功，统计与连续空数据停止条件都会失真
        if str(detail.get("dynamic_id")) == "-1":
            return WorkerStatus.nullData
        return WorkerStatus.complete

    async def is_stop(self) -> bool:
        # 水位已知时，退出条件只由 key_params_gen 的「追平最新水位」控制；
        # 旧的「连续 30 条近 2h 动态」停止条件可能在水位前提前截断扫描。
        if self.latest_watermark_rid > 0:
            return False
        return self.stop_counter.stop_flag

    @property
    def BiliLotDataPublisher(self):
        if not self._BiliLotDataPublisher:
            from Service.MQ.base.MQClient.BiliLotDataPublisher import (
                BiliLotDataPublisher,
            )

            self._BiliLotDataPublisher = BiliLotDataPublisher
        return self._BiliLotDataPublisher

    def _timeshift(self, timestamp: int) -> str:
        """
        时间戳转换日期
        :param timestamp:
        :return:
        """
        local_time = time.localtime(timestamp)
        realtime = time.strftime("%Y-%m-%d %H:%M:%S", local_time)
        return realtime

    def _timeunshift(self, datetime_str: str) -> int:
        timeArray = time.strptime(datetime_str, "%Y-%m-%d %H:%M:%S")
        timeStamp = int(time.mktime(timeArray))
        return timeStamp

    # region 从api获取信息操作

    async def _fetch_official_lot_data(
        self,
        business_type: int,
        business_id: int | str,
        origin_dynamic_id: int | str,
    ) -> dict:
        """拉取官方 / 预约 / 充电抽奖的 lottery_notice，返回 data。"""
        lot_notice_res = await get_lot_notice(
            business_type=business_type,
            business_id=business_id,
            origin_dynamic_id=origin_dynamic_id,
        )
        return lot_notice_res.get("data") or {}

    async def _publish_lot_data(self, lot_data: dict) -> None:
        """将抽奖数据投递到落库与大奖判断两条 MQ 链路。"""
        if not lot_data:
            return
        self.log.debug(f"抽奖动态！{lot_data}")
        await self.BiliLotDataPublisher.pub_upsert_official_reserve_charge_lot(
            lot_data,
            extra_routing_key="DynDetailScrapy.resolve_dynamic_details_card",
        )
        await self.BiliLotDataPublisher.pub_prize_extract_from_lot_data(
            lot_data_dict=lot_data,
            extra_routing_key="DynDetailScrapy.resolve_dynamic_details_card",
        )

    async def resolve_dynamic_details_card(self, dynData: dict, is_running_scrapy=True):
        """
        解析grpc返回的data里面的东西
        :param is_running_scrapy:
        :param dynData:
        :return: temp_rid, lot_id, dynamic_id, dynamic_created_time
        """
        try:
            # 安全检查：确保extend字段存在
            extend = dynData.get("extend")
            if not extend:
                self.log.warning(
                    f"动态数据缺少extend字段：{response_brief(dynData)}"
                )
                return None, None, None, None

            temp_rid = extend.get("businessId")
            dynamic_id = extend.get("dynIdStr")
            if not dynamic_id:
                self.log.warning(
                    f"动态缺少dynIdStr字段：{response_brief(dynData)}"
                )
                return None, None, None, None

            try:
                dynamic_calculated_ts = dynamic_id_2_ts(int(dynamic_id))
            except (ValueError, TypeError) as e:
                self.log.warning(f"动态ID格式错误：{dynamic_id}, 错误：{e}")
                return None, None, None, None

            if is_running_scrapy:
                if (
                    time.time() - dynamic_calculated_ts < self.stop_limit_time
                    and time.time() - dynamic_calculated_ts > 0
                ):
                    async with self.stop_Flag_lock:
                        self.log.debug(f"遇到终止动态！连续终止数+1！\n{dynData}")
                        self.stop_counter.cur_stop_continuous_num += 1
            dynamic_created_time = self._timeshift(
                dynamic_calculated_ts
            )  # 通过公式获取大致的时间，误差大概20秒左右
            moduels = dynData.get("modules")
            if not moduels:
                moduels = []

            lot_id = None
            lot_data = {}
            for module in moduels:
                if module.get("moduleAdditional"):
                    moduleAdditional = module.get("moduleAdditional")
                    if moduleAdditional.get("type") == "additional_type_up_reservation":
                        # lot_id不能在这里赋值，需要在底下判断是否为抽奖之后再赋值
                        up = moduleAdditional.get("up")
                        if up:
                            cardType = up.get("cardType")
                            if cardType == "upower_lottery":  # 12是充电抽奖
                                lot_rid = up.get("dynamicId")
                                lot_data = await self._fetch_official_lot_data(
                                    12, lot_rid, dynamic_id
                                )
                                if lot_data:
                                    lot_id = lot_data.get("lottery_id")
                            elif cardType == "reserve":  # 所有的预约
                                # 初始化 lot_rid，无论是否有 lotteryType
                                lot_rid = up.get("rid")
                                if up.get("lotteryType") is not None:  # 10 是预约抽奖
                                    pass  # lot_rid 已经在上面赋值
                                else:
                                    # 非抽奖类型的预约，不需要调用抽奖接口
                                    self.log.info(
                                        f"非抽奖预约卡片，跳过：http://www.bilibili.com/opus/{dynamic_id}"
                                    )
                                    continue  # 跳过本次循环
                                lot_data = await self._fetch_official_lot_data(
                                    10, lot_rid, dynamic_id
                                )
                                has_reserve_relation_ids = (
                                    await bili_reserve_sqlhelper.get_reserve_by_ids(
                                        lot_rid
                                    )
                                )
                                if (
                                    has_reserve_relation_ids
                                    and has_reserve_relation_ids.code == 0
                                    and has_reserve_relation_ids.sid != None
                                ):
                                    req1_dict = has_reserve_relation_ids.raw_JSON
                                else:
                                    req1_dict = await reserve_relation_info(lot_rid)
                                    req1_dict.update({"ids": lot_rid})
                                    await bili_reserve_sqlhelper.add_reserve_info_by_resp_dict(
                                        req1_dict, 1
                                    )  # 添加预约json到数据库
                                lot_id = lot_data.get("lottery_id")
                        else:
                            self.log.error(
                                f"Unknown card type： http://www.bilibili.com/opus/{dynamic_id}\t{json.dumps(moduleAdditional)}"
                            )
                    elif moduleAdditional.get("type") == "additional_type_ugc":
                        self.log.info(
                            f"视频卡片： http://www.bilibili.com/opus/{dynamic_id}\t{json.dumps(moduleAdditional)}"
                        )
                    elif moduleAdditional.get("type") == "additional_type_common":
                        self.log.info(
                            f"游戏/装扮卡片： http://www.bilibili.com/opus/{dynamic_id}\t{json.dumps(moduleAdditional)}"
                        )
                    elif moduleAdditional.get("type") == "additional_type_goods":
                        self.log.info(
                            f"会员购商品卡片： http://www.bilibili.com/opus/{dynamic_id}\t{json.dumps(moduleAdditional)}"
                        )
                    elif moduleAdditional.get("type") == "additional_type_vote":
                        self.log.info(
                            f"投票卡片： http://www.bilibili.com/opus/{dynamic_id}\t{json.dumps(moduleAdditional)}"
                        )
                    elif moduleAdditional.get("type") == "addition_vote_type_word":
                        self.log.info(
                            f"文字投票卡片： http://www.bilibili.com/opus/{dynamic_id}\t{json.dumps(moduleAdditional)}"
                        )
                    elif moduleAdditional.get("type") == "addition_vote_type_default":
                        self.log.info(
                            f"默认投票卡片： http://www.bilibili.com/opus/{dynamic_id}\t{json.dumps(moduleAdditional)}"
                        )
                    elif moduleAdditional.get("type") == "additional_type_esport":
                        self.log.info(
                            f"电子竞技赛事卡片： http://www.bilibili.com/opus/{dynamic_id}\t{json.dumps(moduleAdditional)}"
                        )
                    else:
                        self.log.error(
                            f"未知module： http://www.bilibili.com/opus/{dynamic_id}\t{json.dumps(module)}"
                        )
                if module.get("moduleDesc"):
                    moduleDesc = module.get("moduleDesc")
                    desc = moduleDesc.get("desc")
                    if desc:
                        for descNode in desc:
                            if (
                                descNode.get("type") == "desc_type_lottery"
                            ):  # 获取官方抽奖，这里的比较全
                                lot_id = descNode.get("rid")
                                lot_rid = dynData.get("extend").get("businessId")
                                lot_data = await self._fetch_official_lot_data(
                                    2, lot_rid, dynamic_id
                                )
                                if lot_data:
                                    lot_id = lot_data.get("lottery_id")
                if module.get("moduleItemNull"):
                    # ERROR → debug：整段 moduleItem JSON 有几十 KB，故障期逐条打会把
                    # 日志量放大两个数量级；改为「计数 + 每窗口 1 条汇总」，明细留 debug。
                    summary = _note_module_item_null(dynamic_id)
                    if summary:
                        self.log.warning(f"{summary}")
                    else:
                        self.log.debug(
                            f"moduleItemNull dynamic_id={dynamic_id}\t{json.dumps(module)}"
                        )
            if (
                dynData.get("extend").get("origDesc") and not lot_id
            ):  # 获取官方抽奖，这里的可能会漏掉开头的官方抽奖
                for descNode in dynData.get("extend").get("origDesc"):
                    if descNode.get("type") == "desc_type_lottery":
                        lot_id = descNode.get("rid")
                        lot_rid = dynData.get("extend").get("businessId")
                        lot_data = await self._fetch_official_lot_data(
                            2, lot_rid, dynamic_id
                        )
                        if lot_data:
                            lot_id = lot_data.get("lottery_id")
            await self._publish_lot_data(lot_data)
            return temp_rid, lot_id, dynamic_id, dynamic_created_time
        except Exception as e:
            # 顺序很重要：先打异常（真正的原因），摘要另起一行放 debug。
            # 历史写法把整个 dynData 拼在异常前面，几十 KB 的正文会把「解析动态详情出错：xxx」
            # 挤到日志末尾，看起来像「解析报错但真实原因是取不到 cookie」这种误判。
            self.log.exception(f"解析动态详情出错：{e}")
            self.log.debug(
                f"解析动态详情出错（dynData 摘要）：{response_brief(dynData)}"
            )
            if full_response_log_enabled():
                self.log.debug(f"解析动态详情出错（完整 dynData）：{format_full_response(dynData)}")
            alert_decision = _interface_alert_push_agg.hit(
                "dynamic_detail_parse_error", type(e).__name__
            )
            if alert_decision.allowed:
                await a_push_error(
                    subject="接口告警",
                    content=(
                        f"解析动态详情出错（等级=WARNING）：{type(e).__name__}: {e}\n"
                        f"响应摘要：{response_brief(dynData)}"
                        f"\nsuppressed={alert_decision.suppressed}"
                    ),
                    topic=PushSubject.WARNING,
                )
            else:
                self.log.debug(
                    f"解析动态详情告警推送已聚合（窗口内 suppressed={alert_decision.suppressed}）"
                )
            return 0, 0, 0, self._timeshift(0)

    async def _finish_single_detail(
        self,
        resp_list: dict,
        fallback_rid: int | str,
        *,
        mark_latest: bool = False,
        int_first_id: bool = False,
    ) -> list[dict]:
        """把单条 gRPC 响应解析成 dynAllDetail 并更新成功计数。

        两个入口（按 rid / 按 dynamic_id）只有「调哪个 gRPC 方法」和计数细节不同，
        解析与日志统一收敛到这里。
        """
        ret_dict_list: list[dict] = []
        dynamic_created_time = None
        if resp_list.get("item"):
            resp_data = resp_list.get("item")
            (
                temp_rid,
                lot_id,
                dynamic_id,
                dynamic_created_time,
            ) = await self.resolve_dynamic_details_card(resp_data)
            temp_detail_dict = dynAllDetail(
                rid=temp_rid,
                dynamic_id=dynamic_id,
                dynData=resp_data,
                lot_id=lot_id if lot_id else None,
                dynamic_created_time=dynamic_created_time,
            )
            ret_dict_list.append(temp_detail_dict.__dict__)
        else:
            ret_dict_list.append({"rid": fallback_rid, "dynamic_id": "-1"})

        self.succ_times += 1
        dynamic_id = ret_dict_list[0].get("dynamic_id")
        if dynamic_id != "-1":
            self.succ_counter.succ_count += 1
            if mark_latest:
                self.succ_counter.latest_succ_dyn_id = dynamic_id
            if not self.succ_counter.first_dyn_id:
                self.succ_counter.first_dyn_id = (
                    int(dynamic_id) if int_first_id else dynamic_id
                )
            self.log.info(
                f"{self.succ_counter.show_text()}\n总共成功获取{self.succ_times}次\t"
                f"{fallback_rid} 获取单个动态详情成功！http://www.bilibili.com/opus/{dynamic_id} "
                f"{dynamic_created_time if dynamic_created_time else ''}"
            )
        else:
            self.succ_counter.succ_count += 1
            self.log.info(
                f"{self.succ_counter.show_text()}\n总共成功获取{self.succ_times}次\t"
                f"获取单个动态详情成功，但动态被删除了！\t{resp_list}\t"
                f"http://t.bilibili.com/{fallback_rid}?type=2"
            )
        return ret_dict_list

    async def get_grpc_single_dynDetail(
        self, rid: int
    ) -> list[dict[str, Any] | dict[str, int | str]]:
        """
        获取单个grpc的动态详情
        :param rid:
        :return:
        """
        self.log.info(
            f"当前获取rid：{rid}，跳转连接：http://t.bilibili.com/{rid}?type=2"
        )
        resp_list = await self.BiliGrpc.grpc_get_dynamic_detail_by_type_and_rid(
            rid=rid, dynamic_type=2
        )
        return await self._finish_single_detail(
            resp_list, rid, mark_latest=True
        )

    async def get_grpc_single_dynDetail_by_dynamic_id(
        self, dynamic_id: int | str
    ) -> dict:
        """
        获取单个grpc的动态详情
        通过这个获取的rid是负数，防止干扰正常rid
        :param dynamic_id: 动态id
        :return:
        """
        self.log.info(
            f"当前获取dynamic_id：{dynamic_id}，跳转连接：http://t.bilibili.com/{dynamic_id}"
        )
        resp_list = await self.BiliGrpc.grpc_get_dynamic_detail_by_dynamic_id(
            dynamic_id=dynamic_id
        )
        ret = await self._finish_single_detail(
            resp_list, dynamic_id, int_first_id=True
        )
        return ret[0]

    # endregion
    async def get_single_detail_by_rid_list(
        self, rid_list: list[int]
    ) -> list[int] | None:
        """
        通过ridlist直接获取动态详情
        :param rid_list:
        :return:
        """
        async with self.scrapy_sem:
            try:
                for rid in rid_list:
                    self.log.debug(
                        f"当前执行【{rid_list.index(rid) + 1}/{len(rid_list)}】：动态rid列表：{rid_list}\n跳转连接：http://t.bilibili.com/{rid}?type=2"
                    )
                    detail = (await self.get_grpc_single_dynDetail(rid))[0]
                    await self.Sqlhelper.upsert_DynDetail(
                        doc_id=detail.get("rid"),
                        dynamic_id=detail.get("dynamic_id"),
                        dynData=detail.get("dynData"),
                        lot_id=detail.get("lot_id"),
                        dynamic_created_time=detail.get("dynamic_created_time"),
                    )
                return rid_list
            except Exception as e:
                self.log.exception(e)

    async def get_discontious_dynamics_by_single_detail(self):
        """
        通过获取单个rid动态的方式获取不连续的缺失动态
        :return:
        """
        all_rids = await self.Sqlhelper.get_discountious_rids()
        self.log.info(f"共有{len(all_rids)}条缺失动态")
        task_args_list = []  # [[1,2,3,4,5,6,7,8],[9,10,11,12,13,14,15],...]
        for rid_index in range(len(all_rids) // self.offset + 1):
            rids_list = all_rids[
                self.offset * rid_index : self.offset * (rid_index + 1)
            ]
            task_args_list.append(rids_list)
        thread_num = 50
        task_list = []
        for task_index in range(len(task_args_list) // thread_num + 1):
            args_list = task_args_list[
                thread_num * task_index : thread_num * (task_index + 1)
            ]  # 将task切片成[[0...49],[50....99]]
            for args in args_list:
                self.log.info(args)
                task = self.get_single_detail_by_rid_list(args)
                task_list.append(task)
        self.log.info(f"共创建{len(task_list)}个进程！")
        await asyncio_gather(*task_list, log=self.log)
        # for t in thread_list:
        #     t.join()

    async def get_lost_lottery_notice(self, limit_ts: int = 7 * 3600 * 24):
        """
        重新获取有lot_id，但是lotdata没存进去的抽奖
        :return:
        """
        self.log.debug("开始获取缺失的抽奖信息！")

        all_lots = await self.Sqlhelper.get_lost_lots(limit_ts)
        self.log.debug(f"共有{len(all_lots)}条缺失抽奖信息！")
        task_list = []
        for all_detail in all_lots:
            task = asyncio.create_task(
                self.resolve_dynamic_details_card(
                    json.loads(
                        all_detail.dynData if all_detail.dynData else "null",
                        strict=False,
                    )
                )
            )
            task_list.append(task)
        await asyncio_gather(*task_list, log=self.log)

    # region 持久化扫描游标

    @staticmethod
    def _runtime_dir() -> Path:
        """运行期状态目录：优先 ``RUNTIME_DIR``，否则用项目根下的 ``runtime/``"""
        raw = (settings.RUNTIME_DIR or "").strip()
        if raw:
            return Path(raw)
        return Path(__file__).resolve().parents[3] / "runtime"

    def _cursor_file_path(self) -> Path:
        return self._runtime_dir() / _CURSOR_FILE_NAME

    def _load_persisted_cursor(self) -> DynDetailCursor | None:
        """读取持久化游标；文件缺失 / 损坏 / 字段非法时返回 None（按缺失处理）。"""
        path = self._cursor_file_path()
        if not path.exists():
            return None
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            rid = int(payload["rid"])
            if rid <= 0:
                raise ValueError(f"非法游标 rid={rid!r}")
            updated_at = int(payload.get("updated_at") or 0)
            source = str(payload.get("source") or _CURSOR_SOURCE_CURSOR)
            if source not in (_CURSOR_SOURCE_CURSOR, _CURSOR_SOURCE_BACKFILL):
                raise ValueError(f"非法游标 source={source!r}")
            return DynDetailCursor(rid=rid, updated_at=updated_at, source=source)
        except Exception as e:  # noqa: BLE001 坏游标只降级为缺失，不阻断轮次
            self.log.warning(f"读取动态详情持久化游标失败（按缺失处理）：{path} {e!r}")
            return None

    def _write_persisted_cursor(self, rid: int, source: str) -> bool:
        """原子写入持久化游标（先临时文件再 ``os.replace``）。"""
        path = self._cursor_file_path()
        payload = {
            "rid": int(rid),
            "updated_at": int(time.time()),
            "source": source,
        }
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(
                prefix=f".{_CURSOR_FILE_NAME}.", dir=str(path.parent)
            )
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    json.dump(payload, f, ensure_ascii=False, indent=2)
                os.chmod(tmp_path, 0o644)
                os.replace(tmp_path, path)
            except Exception:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
                raise
        except Exception as e:  # noqa: BLE001 写盘失败只告警，不中断抓取
            self.log.warning(f"写入动态详情持久化游标失败：{path} {e!r}")
            return False
        self._cursor_source = source
        self._cursor_last_persisted_rid = int(rid)
        self._cursor_pending_rid = int(rid)
        self._cursor_pending_count = 0
        self._cursor_last_persist_monotonic = time.monotonic()
        self.log.debug(
            f"动态详情游标已落盘：rid={rid}\tsource={source}"
        )
        return True

    def _adopt_cursor(self, cursor: DynDetailCursor) -> None:
        """把已加载的游标作为本轮扫描进度基线。"""
        self._cursor_source = cursor.source
        self._cursor_last_persisted_rid = cursor.rid
        self._cursor_pending_rid = cursor.rid
        self._cursor_pending_count = 0
        self._cursor_last_persist_monotonic = time.monotonic()

    def _note_scan_progress(self, next_rid: int) -> None:
        """记录下一条待扫描 rid；满足条数或时间阈值时落盘。"""
        if next_rid <= self._cursor_last_persisted_rid:
            return
        self._cursor_pending_rid = max(self._cursor_pending_rid, next_rid)
        self._cursor_pending_count += 1
        now = time.monotonic()
        if (
            self._cursor_pending_count >= _CURSOR_PERSIST_EVERY_RIDS
            or now - self._cursor_last_persist_monotonic
            >= _CURSOR_PERSIST_INTERVAL_SECONDS
        ):
            self._flush_cursor_progress()

    def _flush_cursor_progress(self) -> None:
        """把已推进但尚未落盘的游标立即写入（只前进，不后退）。"""
        pending = self._cursor_pending_rid
        if pending <= 0 or pending <= self._cursor_last_persisted_rid:
            return
        source = self._cursor_source or _CURSOR_SOURCE_CURSOR
        self._write_persisted_cursor(pending, source)

    # endregion

    @property
    def _backfill_days(self) -> int:
        """空库 / 断点过旧时的回补窗口（天）：默认跟随冷归档保留窗口。

        库里本来只保留这么多天的热数据，被清空后回补这一窗口即可；
        `DYN_DETAIL_BACKFILL_DAYS` 可单独调小，不影响 `COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL`
        （后者还负责归档删库，不能为了回补范围去改它）。
        """
        return (
            settings.DYN_DETAIL_BACKFILL_DAYS
            or settings.COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL
        )

    async def _resolve_anchor_rid(self) -> int | None:
        """用「回补窗口起点」那条抽奖动态反查 rid，作为断点失效时的起始位置。

        回补窗口 = 冷归档保留窗口（`COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL`）：库里本来只保留
        这么多天的热数据，被清空后就等于这一窗口全丢，必须从窗口起点重新灌一遍。
        因此锚点取窗口内**最早**一条抽奖动态，而不是最新一条（最新只能补最近几天）。

        `lotdata` 与动态详情在同一个库，且官方 / 充电抽奖的 business_id 就是动态 id，
        通过 gRPC 取该动态详情即可拿到 `extend.businessId`（即 rid）。
        """
        since_ts = int(time.time()) - self._backfill_days * 86400
        # 只试最近几条：一次 gRPC 可能要重试多个代理，条数太多会明显拖慢任务启动
        dynamic_ids = await self.Sqlhelper.get_earliest_lot_dynamic_ids_since(
            since_ts=since_ts, limit=3
        )
        for dynamic_id in dynamic_ids:
            try:
                resp = await self.BiliGrpc.grpc_get_dynamic_detail_by_dynamic_id(
                    dynamic_id=dynamic_id
                )
            except Exception as e:
                self.log.warning(f"锚点动态 {dynamic_id} 反查 rid 失败：{e!r}")
                continue
            item = resp.get("item") if isinstance(resp, dict) else None
            if not item:
                self.log.warning(f"锚点动态 {dynamic_id} 无详情（可能已删除），尝试下一条")
                continue
            rid = (item.get("extend") or {}).get("businessId")
            try:
                return int(rid)
            except (TypeError, ValueError):
                self.log.warning(
                    f"锚点动态 {dynamic_id} 的 extend.businessId 非法：{rid!r}"
                )
                continue
        return None

    # region 最新动态水位 / 追平判定

    @property
    def scan_cursor_rid(self) -> int:
        """当前扫描游标（下一条待扫描 rid，状态接口用）。"""
        for attr in ("_scan_cursor_rid", "_cursor_pending_rid", "_cursor_last_persisted_rid"):
            value = int(getattr(self, attr, 0) or 0)
            if value > 0:
                return value
        return 0

    @property
    def latest_watermark_rid(self) -> int:
        """最新动态水位 rid（0 = 尚未解析到）。"""
        return int(getattr(self, "_latest_watermark_rid", 0) or 0)

    @property
    def latest_watermark_pub_time(self) -> int:
        """最新动态水位发布时间（秒级 int，0 = 未知）。"""
        return int(getattr(self, "_latest_watermark_pub_time", 0) or 0)

    @property
    def is_caught_up(self) -> bool:
        """扫描游标是否已追平最新动态水位（水位未知时视为未追平）。"""
        if not bool(getattr(self, "_watermark_round_valid", True)):
            return False
        watermark_rid = self.latest_watermark_rid
        if watermark_rid <= 0:
            return False
        return self.scan_cursor_rid > watermark_rid

    def _round_can_wind_down(self) -> bool:
        """GET_DYN 未追平最新水位前，即使误开时间截止也不收尾。"""
        return self.is_caught_up

    def _remember_watermark(self, watermark: DynDetailWatermark) -> None:
        """记录水位（只增不减，避免偶发旧数据让目标回退）。"""
        if int(watermark.rid) > int(getattr(self, "_latest_watermark_rid", 0) or 0):
            self._latest_watermark_rid = int(watermark.rid)
        if int(watermark.pub_time) > int(
            getattr(self, "_latest_watermark_pub_time", 0) or 0
        ):
            self._latest_watermark_pub_time = int(watermark.pub_time)
        if int(watermark.dynamic_id) > 0:
            self._latest_watermark_dynamic_id = int(watermark.dynamic_id)
        self._watermark_last_refresh_mono = time.monotonic()
        self._watermark_round_valid = True

    async def _reverse_dynamic_id_to_rid(self, dynamic_id: int) -> int:
        """通过 gRPC 动态详情反查 ``extend.businessId``（即 rid）；失败返回 0。"""
        try:
            resp = await self.BiliGrpc.grpc_get_dynamic_detail_by_dynamic_id(
                dynamic_id=dynamic_id
            )
        except Exception as e:  # noqa: BLE001 反查失败只降级，不阻断本轮扫描
            self.log.warning(f"最新动态 {dynamic_id} 反查 rid 失败：{e!r}")
            return 0
        item = resp.get("item") if isinstance(resp, dict) else None
        rid = ((item or {}).get("extend") or {}).get("businessId")
        try:
            return int(rid) if rid else 0
        except (TypeError, ValueError):
            return 0

    async def _resolve_latest_watermark(self) -> DynDetailWatermark | None:
        """解析最新动态水位：``t_lotdyninfo`` 最新 pubTime → 动态 id → rid。

        优先级：
        1. ``t_lotdyninfo`` 按 ``pubTime DESC`` 取最新若干条，优先用 ``t_riddynid``
           的 dynamic_id→rid 映射（不依赖 gRPC 出口）；
        2. 映射缺失时用 gRPC 按 dynamic_id 反查 ``extend.businessId``；
        3. 全部失败 / 查询异常时状态字段保留上次成功水位（仅观测，不用于本轮
           追平判定），打聚合 WARNING 后返回 None（调用方继续扫描，不提前退出）。
        """
        cached_rid = int(getattr(self, "_latest_watermark_rid", 0) or 0)
        helper = getattr(self, "OtherLotSqlhelper", None)
        if helper is None:
            return None
        self._watermark_last_refresh_mono = time.monotonic()
        candidates = ()
        try:
            candidates = await helper.get_latest_lot_dyn_candidates()
        except Exception as e:  # noqa: BLE001 读库失败按水位未知处理，不影响扫描
            self._log_watermark_resolve_failure(
                f"读取 t_lotdyninfo 最新动态水位失败：{e!r}"
            )
        grpc_attempts = 0
        for cand in candidates or ():
            rid = int(getattr(cand, "rid", 0) or 0)
            if rid <= 0:
                dynamic_id = int(getattr(cand, "dynamic_id", 0) or 0)
                if dynamic_id <= 0:
                    continue
                if grpc_attempts >= _WATERMARK_GRPC_REVERSE_MAX_ATTEMPTS:
                    break
                grpc_attempts += 1
                rid = await self._reverse_dynamic_id_to_rid(dynamic_id)
            if rid <= 0:
                continue
            watermark = DynDetailWatermark(
                rid=rid,
                pub_time=int(getattr(cand, "pub_time", 0) or 0),
                dynamic_id=int(getattr(cand, "dynamic_id", 0) or 0),
            )
            self._remember_watermark(watermark)
            return watermark
        # 解析失败：不返回旧缓存作为「已追平」依据，避免陈旧水位让本轮直接退出；
        # 旧水位仍保留在状态字段供观测，key_params_gen 按「水位未知」继续扫描。
        self._log_watermark_resolve_failure(
            "未能解析最新动态水位（t_lotdyninfo 无候选或反查 rid 失败），"
            "本轮继续扫描但暂不判定追平"
            + (f"（上次水位 rid={cached_rid}，仅供参考）" if cached_rid > 0 else "")
        )
        return None

    def _log_watermark_resolve_failure(self, message: str) -> None:
        decision = _watermark_resolve_fail_agg.hit("latest_watermark")
        if decision.allowed:
            self.log.warning(self.format_log(message))
        else:
            self.log.debug(self.format_log(f"{message}（日志已聚合）"))

    def _should_refresh_watermark(self, target_rid: int) -> bool:
        """是否到刷新水位的时机（无 helper 时禁用，避免测试/离线场景空转）。"""
        if getattr(self, "OtherLotSqlhelper", None) is None:
            return False
        if int(self._watermark_scan_since_refresh) >= _WATERMARK_REFRESH_EVERY_RIDS:
            return True
        last = float(getattr(self, "_watermark_last_refresh_mono", 0.0) or 0.0)
        if last <= 0:
            return int(target_rid) <= 0
        return time.monotonic() - last >= _WATERMARK_REFRESH_INTERVAL_SECONDS

    async def _maybe_refresh_watermark(self) -> int:
        """刷新水位（失败保留旧值），返回当前生效的水位 rid。"""
        if getattr(self, "OtherLotSqlhelper", None) is not None:
            await self._resolve_latest_watermark()
        return int(getattr(self, "_latest_watermark_rid", 0) or 0)

    async def _current_scan_cursor_rid(self) -> int | None:
        """读取当前扫描游标（持久化游标优先，否则库内断点）。"""
        cursor = self._load_persisted_cursor()
        if cursor is not None:
            return int(cursor.rid)
        try:
            breakpoint = await self.Sqlhelper.get_latest_rid_breakpoint()
        except Exception as e:  # noqa: BLE001 读不到断点时按未知处理
            self.log.warning(f"读取当前扫描游标失败：{e!r}")
            return None
        rid = getattr(breakpoint, "rid", None)
        try:
            return int(rid) if rid is not None else None
        except (TypeError, ValueError):
            return None

    async def needs_catchup_round(self) -> bool:
        """调度层 / 补跑 sweep 判断：扫描游标是否仍落后于最新动态水位。

        水位解析失败时返回 False（不盲目放行），由主轮 cron 或下次解析成功后再追平。
        """
        cursor_rid = await self._current_scan_cursor_rid()
        if cursor_rid is None:
            return False
        watermark = await self._resolve_latest_watermark()
        if watermark is None:
            return False
        return int(cursor_rid) <= int(watermark.rid)

    # endregion

    async def _resolve_latest_rid(self) -> int | None:
        """确定本轮动态详情爬取的起始 rid。

        - **优先使用持久化扫描游标**（``runtime/dyn_detail_cursor.json``）：
          它记录「下一条待扫描 rid」，代表真实扫描进度。库内最新动态发布时间
          ``latest_dynamic_ts`` 只衡量内容时间，扫描滞后超过保留窗口时**不再**
          否定游标（仅打 WARNING 作为指标），避免每轮被拉回窗口起点重扫；
        - 游标缺失：回退到库内 ``max(rid_int) + 1`` 断点，并立即落盘为游标；
          同样不因内容时间落后而回退重扫；
        - 空库（``bilidyndetail`` 无有效行）：忽略旧游标，从回补窗口起点那条
          抽奖动态反查 rid 作为锚点，并以 ``source=backfill`` 落盘；后续轮次
          直接读取该回补游标跨轮续跑；
        - 连锚点动态也拿不到（lotdata 也空 / 窗口内没有官方充电动态）：发告警并跳过
          本轮，提示先去同步数据，而不是静默什么都不做。

        **游标只随扫描进度前进，绝不因为重试队列有 pending 就回退。**
        失败 rid 不会写进 `dyndetail.bilidyndetail`，它们由 `crawl_failed_task` 的 pending
        批次单独补跑：`main()` 里的 `load_retry_params()` → `run(pre_params=...)`
        以及 `GET_DYN_RETRY_SWEEP` 的定时补跑。「至少一次」语义由这条链路保证，
        不需要（也不允许）把游标拉回最小 pending 处重扫区间——那样会每天重复抓同一段，
        游标几乎不前进（2026-12-11 生产事故：10 小时只推进 1.84 万 rid）。
        """
        now = int(time.time())
        keep_days = self._backfill_days
        breakpoint = await self.Sqlhelper.get_latest_rid_breakpoint()
        cursor = self._load_persisted_cursor()

        if breakpoint is not None:
            if cursor is not None:
                self._adopt_cursor(cursor)
                if breakpoint.latest_dynamic_ts is not None:
                    lag = now - breakpoint.latest_dynamic_ts
                    if lag > keep_days * 86400:
                        self.log.warning(
                            f"库内最新动态发布时间为 "
                            f"{self._timeshift(breakpoint.latest_dynamic_ts)}"
                            f"（落后 {format_duration(lag)}，超出 {keep_days} 天保留窗口）；"
                            f"按持久化扫描游标 rid={cursor.rid} 继续续爬"
                            "（内容时间仅作告警，不再用于否定游标）"
                        )
                self.log.info(
                    f"使用持久化扫描游标：rid={cursor.rid}\tsource={cursor.source}"
                    f"\tupdated_at={self._timeshift(cursor.updated_at) if cursor.updated_at else '-'}"
                )
                return cursor.rid

            # 游标文件缺失 / 损坏：回退库内断点（只告警内容时间落后，不回退重扫）
            if breakpoint.latest_dynamic_ts is not None:
                lag = now - breakpoint.latest_dynamic_ts
                if lag > keep_days * 86400:
                    self.log.warning(
                        f"持久化游标缺失，库内最新动态发布时间为 "
                        f"{self._timeshift(breakpoint.latest_dynamic_ts)}"
                        f"（落后 {format_duration(lag)}，超出 {keep_days} 天保留窗口）；"
                        f"仍按库内断点 rid={breakpoint.rid} 继续，仅作告警"
                    )
            self.log.info(
                f"未找到持久化扫描游标，回退使用库内断点 rid={breakpoint.rid} 并落盘"
            )
            self._write_persisted_cursor(breakpoint.rid, _CURSOR_SOURCE_CURSOR)
            return breakpoint.rid

        if cursor is not None:
            reason = (
                "dyndetail.bilidyndetail 为空（空库或尚未初始化），"
                f"忽略旧持久化游标 rid={cursor.rid}"
            )
        else:
            reason = "dyndetail.bilidyndetail 为空（空库或尚未初始化）"
        self._cursor_source = _CURSOR_SOURCE_BACKFILL

        anchor_rid = await self._resolve_anchor_rid()
        if anchor_rid is not None:
            self.log.warning(
                f"{reason}，改用保留窗口（最近 {keep_days} 天）起点那条抽奖动态反查到的 "
                f"rid={anchor_rid} 重新回补（source=backfill，支持跨轮续跑）；"
                "早于窗口的历史不再尝试"
            )
            self._write_persisted_cursor(anchor_rid, _CURSOR_SOURCE_BACKFILL)
            return anchor_rid

        message = (
            f"{reason}，且未能从保留窗口（最近 {keep_days} 天）内的抽奖动态反查到可用锚点"
            "（lotdata 无该窗口数据，或 gRPC 取详情失败），跳过本次动态详情爬取。"
            "请先从生产同步 dyndetail 数据"
            "（scripts/database/sync_lottery_from_prod），或确认抽奖 / 代理链路是否正常"
        )
        self.log.error(message)
        await a_push_error(
            subject="接口告警",
            content=f"GET_DYN（等级=WARNING）：{message}",
            topic=PushSubject.WARNING,
        )
        return None

    async def main(self):
        try:
            # 先取「上一轮没写成功」的 rid：它们在任务生成器之前入队，
            # 不依赖游标位置，代理恢复后一定会被重跑（至少一次）。
            # 注意顺序：load_retry_params() 内部会**先**把上一轮残留（worker /
            # 队列 / 延迟重入队任务）写回 crawl_failed_task，再读取 pending，
            # 因此「杀旧开新」刚写回的残留任务能进本轮的补跑批次，不会等到次日。
            # 它只领取临时入口占位 + 谱系令牌，retry_params 交给 run(pre_params=...)；
            # create_task(self.run(...)) 继承同一谱系，由 run() 正式登记轮次归属。
            retry_params = await self.load_retry_params()
            latest_rid = await self._resolve_latest_rid()
            if latest_rid is None:
                return
            task_list = []
            if latest_rid < settings.DYN_DETAIL_START_RID:
                configured_start = settings.DYN_DETAIL_START_RID
                # 避免把断点重置到保留窗口之外导致再次大批量回补：配置的起始 rid
                # 可能非常老，先用窗口起点抽奖动态反查 rid 作为安全下限，取两者较大值。
                anchor_rid = await self._resolve_anchor_rid()
                if anchor_rid is not None and anchor_rid > configured_start:
                    self.log.warning(
                        f"最后 rid 过小（{latest_rid} < {configured_start}），"
                        f"但保留窗口起点 rid={anchor_rid} 更新，按窗口下限 "
                        f"rid={anchor_rid} 重定位（避免回补窗口外旧动态）"
                    )
                    latest_rid = anchor_rid
                else:
                    self.log.info(
                        f"最后 rid 过小（{latest_rid} < {configured_start}），"
                        "启用默认起始 rid 并补缺动态！"
                    )
                    latest_rid = configured_start
                self._write_persisted_cursor(latest_rid, self._cursor_source)
                self.log.info("开始重新获取失败的动态！")
                task1 = asyncio.create_task(
                    self.get_discontious_dynamics_by_single_detail()
                )
                task_list.append(task1)
                await asyncio.sleep(30)
                self.log.info("重新获取有lot_id，但是lotdata没存进去的抽奖！")
                task2 = asyncio.create_task(self.get_lost_lottery_notice())
                task_list.append(task2)
            self._scan_cursor_rid = int(latest_rid)
            # 解析最新动态水位：主轮扫描追平该水位后由 key_params_gen 正常退出。
            # 出口风控期可能拿不到水位，此时本轮继续按无限扫描推进（不提前退出）。
            self._watermark_round_valid = False
            await self._resolve_latest_watermark()
            self.stop_counter = StopCounter()
            self.succ_counter = SuccCounter()
            self.succ_counter.is_running = True
            self.log.info("开始执行获取动态详情")
            self.log.debug(f"爬虫，启动！起始 rid 为：{latest_rid}")
            task3 = asyncio.create_task(
                self.run(DynDetailParams(rid=latest_rid), pre_params=retry_params)
            )
            task_list.append(task3)
            await asyncio_gather(*task_list, log=self.log)
            if self.is_caught_up:
                self.log.info(
                    self.format_log(
                        "event=get_dyn_round_caught_up 主轮已追平最新动态水位并退出："
                        f"cursor_rid={self.scan_cursor_rid} "
                        f"watermark_rid={self.latest_watermark_rid} "
                        f"watermark_pub_time={self.latest_watermark_pub_time}"
                    )
                )
            self.log.info("爬取动态任务全部完成！")
            # 抽奖信息导出不再跟在爬取任务尾部做：它属于「每日 dyn_backup」的一环，
            # 由 DYN_DETAIL_DATABASE_CLEANER 定时任务统一产出 csv.gz
            # （见 scripts/database/clean_backup_outdated_dynamic/cleaner.py）。
        except Exception as e:
            # 必须带堆栈：之前只打 e 的字符串，排查时只能靠猜行号
            self.log.exception(f"爬取动态任务出错：{e}")
            await a_push_error(
                subject="运行异常",
                content=f"爬取动态任务出错：{e}",
            )
        finally:
            self.succ_counter.is_running = False

dyn_detail_scrapy = DynDetailScrapy()
