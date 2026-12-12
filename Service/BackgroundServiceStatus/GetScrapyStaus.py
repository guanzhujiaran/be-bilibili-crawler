from typing import Literal, Any
from Models.v1.background_service.background_service_model import (
    ProgressStatusResp,
    TypeScrapyStatus,
)
from Service.BaseCrawler.plugin.statusPlugin import WorkerSummaryModel
from Service.opus新版官方抽奖.bili_lottery_api.refresh_bili_lot_database import (
    refresh_bili_lot_database_crawler,
)
from Service.opus新版官方抽奖.活动抽奖.话题抽奖.robot import topic_robot
from Service.opus新版官方抽奖.预约抽奖.etc.scrapyReserveJsonData import reserve_robot
from Service.GetOthersLotDyn import (
    get_others_lot_dyn as other_lot_class,
)
from Service.GrpcModule.GrpcSrc.getDynDetail import dyn_detail_scrapy
from Service.LiveLottery.crawler import live_lottery_crawler


def _proxy_block_fields(robot) -> dict:
    """从爬虫实例的熔断状态 / 池级失败计数推导「等待代理恢复」字段。

    观测口径放在接口层，爬虫内部只提供 ``proxy_blocked`` / ``pool_level_fail_count``：
    熔断开启说明代理池整体不可用，此时任务并没有失败，只是被挡住。
    """
    if robot is None:
        return {}
    breaker = getattr(robot, "_breaker", None)
    state = getattr(getattr(breaker, "state", None), "value", "")
    if not bool(getattr(robot, "proxy_blocked", False)):
        return {"waiting_for_proxy": False, "blocked_reason": ""}
    return {
        "waiting_for_proxy": True,
        "blocked_reason": (
            f"代理池不可用（熔断状态 {state}），池级失败 "
            f"{getattr(robot, 'pool_level_fail_count', 0)} 次"
        ),
    }


def _running_params(robot, counter) -> list[WorkerSummaryModel]:
    """运行中任务的状态摘要（与 StatsPlugin.running_params_set 同构）。

    other_space / other_dyn 三个阶段共用同一个 StatsPlugin，running_params_set
    在每次 run() 开始时重置。这里用对应阶段计数器的 is_running 做闸门，
    避免 phase3 的动态判定任务混进空间参数（反之亦然）。
    """
    plugin = getattr(robot, "stats_plugin", None)
    if plugin is None or not getattr(counter, "is_running", False):
        return []
    return plugin.running_params_set


def get_scrapy_status(
    scrapy_type: Literal[
        "dyn",
        "topic",
        "reserve",
        "other_space",
        "other_dyn",
        "refresh_bili_official",
        "refresh_bili_reserve",
        "live_lottery",
    ],
) -> TypeScrapyStatus:
    match scrapy_type:
        case "dyn":
            return dyn_detail_scrapy.status_plugin or ProgressStatusResp()
        case "topic":
            return topic_robot.stats_plugin or ProgressStatusResp()
        case "reserve":
            return reserve_robot.stats_plugin or ProgressStatusResp()
        case "other_space":
            if other_lot_class and other_lot_class.robot:
                return ProgressStatusResp(
                    succ_count=other_lot_class.robot.space_succ_counter.succ_count,
                    start_ts=other_lot_class.robot.space_succ_counter.start_ts,
                    total_num=other_lot_class.robot.space_succ_counter.total_num,
                    progress=other_lot_class.robot.space_succ_counter.show_pace(),
                    is_running=other_lot_class.robot.space_succ_counter.is_running,
                    update_ts=other_lot_class.robot.space_succ_counter.update_ts,
                    running_params=_running_params(
                        other_lot_class.robot,
                        other_lot_class.robot.space_succ_counter,
                    ),
                    **_proxy_block_fields(other_lot_class.robot),
                )
            else:
                return ProgressStatusResp()
        case "other_dyn":
            if other_lot_class and other_lot_class.robot:
                return ProgressStatusResp(
                    succ_count=other_lot_class.robot.dyn_succ_counter.succ_count,
                    start_ts=other_lot_class.robot.dyn_succ_counter.start_ts,
                    total_num=other_lot_class.robot.dyn_succ_counter.total_num,
                    progress=other_lot_class.robot.dyn_succ_counter.show_pace(),
                    is_running=other_lot_class.robot.dyn_succ_counter.is_running,
                    update_ts=other_lot_class.robot.dyn_succ_counter.update_ts,
                    running_params=_running_params(
                        other_lot_class.robot,
                        other_lot_class.robot.dyn_succ_counter,
                    ),
                    **_proxy_block_fields(other_lot_class.robot),
                )
            else:
                # 状态对象缺失时返回默认状态，避免 data 为 None 被 response_model_exclude_none 剔除
                return ProgressStatusResp()
        case "refresh_bili_official":
            if (
                refresh_bili_lot_database_crawler.extract_official_lottery
                and refresh_bili_lot_database_crawler.extract_official_lottery.refresh_official_lot_progress
            ):
                _progress = refresh_bili_lot_database_crawler.extract_official_lottery.refresh_official_lot_progress
                return ProgressStatusResp(
                    succ_count=_progress.succ_count,
                    start_ts=_progress.start_ts,
                    total_num=_progress.total_num,
                    progress=_progress.show_pace(),
                    is_running=_progress.is_running,
                    update_ts=_progress.update_ts,
                )
            else:
                # refresh_official_lot_progress 仅在 get_all_lots(is_api_update=True) 中才被创建，
                # 爬虫尚未跑过时为 None；此处返回默认状态，避免 data 为 None 被 response_model_exclude_none 剔除
                return ProgressStatusResp()
        case "refresh_bili_reserve":
            if (
                refresh_bili_lot_database_crawler.reserve_robot
                and refresh_bili_lot_database_crawler.reserve_robot.refresh_progress_counter
            ):
                _progress = refresh_bili_lot_database_crawler.reserve_robot.refresh_progress_counter
                return ProgressStatusResp(
                    succ_count=_progress.succ_count,
                    start_ts=_progress.start_ts,
                    total_num=_progress.total_num,
                    progress=_progress.show_pace(),
                    is_running=_progress.is_running,
                    update_ts=_progress.update_ts,
                )
            else:
                # 同上：进度计数器未初始化时返回默认状态，保证 data 字段存在
                return ProgressStatusResp()
        case "live_lottery":
            # 直播抽奖走通用 StatsPlugin，字段结构与动态 / 话题 / 预约爬虫一致
            return live_lottery_crawler.stats_plugin or ProgressStatusResp()
