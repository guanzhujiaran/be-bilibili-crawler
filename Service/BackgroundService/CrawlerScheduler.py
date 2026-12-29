from log.base_log import reserve_lot_logger, official_lot_logger
from scripts.database.clean_backup_outdated_dynamic import cleaner
from Service.DataArchive.tablespace_maintenance import run_monthly_maintenance
from Service.BaseCrawler.launcher.scheduler_launcher import (
    GenericCrawlerScheduler,
    BaseScheduler,
)
from Service.GrpcModule.GrpcSrc.获取取关对象.GetRmFollowingListV2 import gmflv2
from Service.opus新版官方抽奖.bili_lottery_api.scrapyLotteryDataFromBapi import (
    LotteryApiRobot,
)
from Service.samsclub.main import sams_club_crawler, sams_club_SPU_detail_crawler
from Utils.代理.redisProxyRequest.GetProxyFromNet import get_proxy_methods
from Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver import SQLHelper
from Service.opus新版官方抽奖.活动抽奖.话题抽奖.robot import topic_robot
from Service.opus新版官方抽奖.预约抽奖.etc.scrapyReserveJsonData import reserve_robot
from Service.GrpcModule.GrpcSrc.getDynDetail import dyn_detail_scrapy
from Service.GetOthersLotDyn.core.robot import get_others_lot_dyn_robot
from Service.opus新版官方抽奖.bili_lottery_api.refresh_bili_lot_database import (
    refresh_bili_lot_database_crawler,
)
from Service.LiveLottery.crawler import live_lottery_crawler
from Service.BackgroundService.DailyReportCrawler import crawler_stuck_checker
from Models.v1.background_service.background_service_model import BackgroundServiceName
from CONFIG import settings


async def get_others_lot_dyn_incremental() -> None:
    """第三方抽奖增量轮入口。

    只跑阶段一（源池账号空间）最新页，且只判定最近 ``incremental_pub_hours``
    小时发布的动态：目的是把「当天发布 → 当天收录」的滞后压下来。
    与全量轮共用 ``get_others_lot_dyn_robot`` 单例，串行由机器人内部锁保证。
    """
    await get_others_lot_dyn_robot.main(incremental=True)


async def run_weekly_data_report() -> None:
    """数据周报：聚合上一自然周的抽奖 / 中奖 / 第三方动态数据并落库。

    延迟导入：`Service.DataReport.generator` 会拉起抽奖库与第三方动态库的会话工厂，
    放在函数内避免 crawler 启动阶段就把两套连接池建起来。
    """
    from Service.DataReport.generator import generate_weekly_report

    report_id = await generate_weekly_report()
    myfastapi_logger.info(f"event=data_report_generated type=week report_id={report_id}")


async def run_monthly_data_report() -> None:
    """数据月报：聚合上一自然月的数据并落库（与周报同一张表，靠 period_type 区分）。"""
    from Service.DataReport.generator import generate_monthly_report

    report_id = await generate_monthly_report()
    myfastapi_logger.info(
        f"event=data_report_generated type=month report_id={report_id}"
    )


async def run_yearly_data_report() -> None:
    """数据年报：聚合上一个完整自然年的数据并落库。"""
    from Service.DataReport.generator import generate_yearly_report

    report_id = await generate_yearly_report()
    myfastapi_logger.info(
        f"event=data_report_generated type=year report_id={report_id}"
    )


async def get_dyn_retry_sweep() -> None:
    """GET_DYN 定时补跑 / 追平 sweep（每 15 分钟）。

    两种职责：
    1. 主轮空闲且扫描游标仍落后最新动态水位（出口恢复后需要继续追平）：触发
       ``GET_DYN`` 主轮继续扫描——主轮内部会先 ``load_retry_params`` 补 pending，
       再按追平条件扫描直到水位，避免「只补 pending、游标永远不前进」；
    2. 已追平（或无法判定水位）：只把 ``crawl_failed_task`` 里到期的 pending 重跑一遍，
       不发散新一轮抓取。

    并发保护：主轮（或另一次 sweep 启动的主轮）仍在运行时直接让路——同一
    ``business_id`` 不能被两个轮次同时执行（``run_pending_retry_batch`` 内部还会
    按轮次归属再校验）。
    """
    main_job = background_service.GET_DYN
    if main_job is not None:
        task = main_job.crawler_asyncio_task
        if task is not None and not task.done():
            dyn_detail_scrapy.log.info(
                dyn_detail_scrapy.format_log("GET_DYN 主轮仍在运行，本次重试补跑跳过")
            )
            return
        catchup_hook = getattr(main_job, "crawler_needs_catchup", None)
        if callable(catchup_hook) and await catchup_hook():
            # 未追平最新动态水位：触发主轮继续扫描（主轮会先补 pending 再推进扫描）。
            # 使用 scheduler.run_now(force=True) 复用其任务登记/节流/优雅收尾重开语义。
            if getattr(main_job, "run_now", None) is not None:
                dyn_detail_scrapy.log.info(
                    dyn_detail_scrapy.format_log(
                        "GET_DYN 主轮空闲且尚未追平最新动态水位，触发主轮继续扫描"
                    )
                )
                await main_job.run_now(force=True)
                return
    await dyn_detail_scrapy.run_pending_retry_batch()


class BackgroundService:
    STUCK_CHECK_SCHEDULER: BaseScheduler | None = None
    DYN_DETAIL_DATABASE_CLEANER: BaseScheduler | None = None
    LOT_DYN_INFO_EXPORT: BaseScheduler | None = None
    TABLESPACE_MAINTENANCE: BaseScheduler | None = None
    PROXY_POOL_CLEANER: BaseScheduler | None = None
    GET_PROXY_METHODS_SCHEDULER: GenericCrawlerScheduler | None = None
    SAMSCCLUB_SCHEDULER: GenericCrawlerScheduler | None = None
    SAMSCCLUB_SPU_DETAIL_SCHEDULER: GenericCrawlerScheduler | None = None
    GET_RESERVE_INFO: GenericCrawlerScheduler | None = None
    GET_DYN: GenericCrawlerScheduler | None = None
    # GET_DYN 到期 pending 的定时补跑（非爬虫轮次：只入队 crawl_failed_task 的任务）
    GET_DYN_RETRY_SWEEP: BaseScheduler | None = None
    GET_TOPIC: GenericCrawlerScheduler | None = None
    GET_OTHERS_LOT_DYN: GenericCrawlerScheduler | None = None
    GET_OTHERS_LOT_DYN_INCREMENTAL: BaseScheduler | None = None
    # 数据报告（周报 / 月报）：按数据自动生成，无个人作者（2.73.0）
    DATA_REPORT_WEEKLY: BaseScheduler | None = None
    DATA_REPORT_MONTHLY: BaseScheduler | None = None
    REFRESH_BILI_LOTDATA_DATABASE: GenericCrawlerScheduler | None = None
    LOTTERY_API_ROBOT_DYN_SCHEDULER: GenericCrawlerScheduler | None = None
    LOTTERY_API_ROBOT_RESERVE_SCHEDULER: GenericCrawlerScheduler | None = None
    LIVE_LOTTERY_SCHEDULER: GenericCrawlerScheduler | None = None
    GMFLV2_SCHEDULER: GenericCrawlerScheduler | None = None

    def __init__(self):
        # ===== 首跑策略（见 scheduler_launcher._should_run_on_startup_by_cron）=====
        # 自动判定只作「安全侧默认值」：高频（minute/hour 带 *）默认启动抖动，
        # 「某天某点」的日级/月级任务默认等 cron 下次触发。
        # - 重活（冷数据归档 / 表空间维护）：显式 False，绝不启动即跑；
        # - 日级数据爬取：必须显式 True，重启后仍在抖动窗内补跑一次，避免数据
        #   新鲜度最坏延迟近 24h。补跑仍走 run() → is_need_to_execute()，按 Redis
        #   last_exec_time + default_interval_seconds 节流，刚抓过会被跳过；
        # - 高频任务：不传，保持默认 high_freq_jitter。
        # 以后新增日级爬虫请照这里显式声明，否则会默认等 cron 而不补跑。
        self.STUCK_CHECK_SCHEDULER = BaseScheduler(
            func=crawler_stuck_checker.check_and_report_stuck,
            cron_expr="*/10 * * * *",  # 每10分钟检查一次爬虫是否卡住
            default_interval_seconds=600,  # 10分钟间隔
            crawler_name=BackgroundServiceName.STUCK_CHECK_SCHEDULER.value,
        )
        self.DYN_DETAIL_DATABASE_CLEANER = BaseScheduler(
            # **每日检查**（cron 可用 COLD_ARCHIVE_CRON 覆盖）：只处理已过完、且整月
            # 早于 now-keep_days 的月份；配合 coldarchiverunrecord 的每表 watermark
            # 确定扫描起点，不再从 2017 年空月重扫（2026-12-03 空跑 73 分钟）。
            # 抽奖信息导出已拆到独立调度 LOT_DYN_INFO_EXPORT，导出失败不再阻塞删库。
            # 不许「启动即跑」：2026-11-15 每次重启都被抖动提前触发，归档读回
            # 大 gzip 包同步占住事件循环 238.97s，HTTP 全部超时。
            func=cleaner.run_daily_archive_job,
            cron_expr=settings.COLD_ARCHIVE_CRON,
            crawler_name=BackgroundServiceName.DYN_DETAIL_DATABASE_CLEANER.value,
            default_interval_seconds=20 * 3600,
            run_on_startup=False,
        )
        self.LOT_DYN_INFO_EXPORT = BaseScheduler(
            # 抽奖信息导出（月度，只读不删库）：与归档各自独立调度、互不阻塞；
            # 默认每月 1 号 04:00（COLD_ARCHIVE_EXPORT_CRON 覆盖），不启动即跑。
            func=cleaner.run_lot_dyn_info_export_job,
            cron_expr=settings.COLD_ARCHIVE_EXPORT_CRON,
            crawler_name=BackgroundServiceName.LOT_DYN_INFO_EXPORT.value,
            default_interval_seconds=27 * 86400,
            run_on_startup=False,
        )
        self.TABLESPACE_MAINTENANCE = BaseScheduler(
            # 每日检查（cron 可用 TABLESPACE_MAINTENANCE_CRON 覆盖）：判据不再是
            # 「同一天归档成功」，而是「最近一次归档成功时间 > 上一次维护/重建时间」
            # （见 run_monthly_maintenance / is_archive_finished_today）。
            # 整表重建（ALTER TABLE ... FORCE）需要接近表大小的临时磁盘，归档仍在跑
            # / 失败时 tablespace_maintenance 会跳过，避免与归档抢盘。
            func=run_monthly_maintenance,
            cron_expr=settings.TABLESPACE_MAINTENANCE_CRON,
            crawler_name=BackgroundServiceName.TABLESPACE_MAINTENANCE.value,
            default_interval_seconds=20 * 3600,
            run_on_startup=False,
        )
        self.PROXY_POOL_CLEANER = BaseScheduler(
            # 每天 05:00（业务低峰）按「失败原因 + 时间窗口」分批清理僵尸代理。
            # 只在清理任务里判定，不影响取用；risk_control 永不删除。
            # 单轮上限 / 批大小 / 批间 sleep 见 ProxyHealthConfig.clean_*。
            func=SQLHelper.clear_unusable_proxy,
            cron_expr="0 5 * * *",
            crawler_name=BackgroundServiceName.PROXY_POOL_CLEANER.value,
            default_interval_seconds=24 * 3600,
            run_on_startup=False,
        )
        self.GET_PROXY_METHODS_SCHEDULER = GenericCrawlerScheduler(
            crawler=get_proxy_methods,
            cron_expr="0 */5 * * *",
            default_interval_seconds=12 * 3600,
            crawler_name=BackgroundServiceName.GET_PROXY_METHODS_SCHEDULER.value,
        )
        # ===== 日级数据爬取：显式 run_on_startup=True（重启后补跑，受节流）=====
        self.SAMSCCLUB_SCHEDULER = GenericCrawlerScheduler(
            crawler=sams_club_crawler,
            cron_expr="0 3 * * *",
            default_interval_seconds=15 * 3600,
            crawler_name=BackgroundServiceName.SAMSCCLUB_SCHEDULER.value,
            run_on_startup=True,
        )
        self.SAMSCCLUB_SPU_DETAIL_SCHEDULER = GenericCrawlerScheduler(
            crawler=sams_club_SPU_detail_crawler,
            cron_expr="0 4 * * *",
            default_interval_seconds=15 * 3600,
            crawler_name=BackgroundServiceName.SAMSCCLUB_SPU_DETAIL_SCHEDULER.value,
            run_on_startup=True,
        )
        self.GET_RESERVE_INFO = GenericCrawlerScheduler(
            crawler=reserve_robot,
            cron_expr="0 1 * * *",
            default_interval_seconds=15 * 3600,
            crawler_name=BackgroundServiceName.GET_RESERVE_INFO.value,
            run_on_startup=True,
        )
        self.GET_DYN = GenericCrawlerScheduler(
            crawler=dyn_detail_scrapy,
            cron_expr="0 2 * * *",
            default_interval_seconds=15 * 3600,
            crawler_name=BackgroundServiceName.GET_DYN.value,
            run_on_startup=True,
            # 追平型轮次：退出条件是扫描游标追上最新动态水位，不按上一轮结束后的
            # 日级短间隔跳过（否则长轮次收尾后次日 cron 会被顺延，重新变慢）。
            min_round_gap_seconds=0,
        )
        # 重试补跑 sweep：每 15 分钟一次，只跑到期 pending（不发散全量轮次）。
        # - 分钟错开主轮（0 2 * * *）：不挑整点/半点，避免与 02:00 主轮同时起跑；
        # - run_on_startup=False：启动时的残留任务由 GET_DYN 主轮在
        #   load_retry_params() 里写回并当轮补跑，sweep 只在主轮空闲时接续；
        # - 沿用 GLOBAL_SCHEDULER 的 max_instances=1 / 进度评估点（不杀健康旧轮）；
        # - 与主轮的互斥由 run_pending_retry_batch 的轮次归属校验保证。
        self.GET_DYN_RETRY_SWEEP = BaseScheduler(
            func=get_dyn_retry_sweep,
            cron_expr="7,22,37,52 * * * *",
            default_interval_seconds=15 * 60,
            crawler_name=BackgroundServiceName.GET_DYN_RETRY_SWEEP.value,
            run_on_startup=False,
        )
        self.GET_TOPIC = GenericCrawlerScheduler(
            crawler=topic_robot,
            cron_expr="0 3 * * *",
            default_interval_seconds=15 * 3600,
            crawler_name=BackgroundServiceName.GET_TOPIC.value,
            run_on_startup=True,
        )
        # 全量轮：cron 来自配置（默认 08:00），可用 GET_OTHERS_LOT__CRON_FULL 覆盖
        self.GET_OTHERS_LOT_DYN = GenericCrawlerScheduler(
            crawler=get_others_lot_dyn_robot,
            cron_expr=settings.get_others_lot.cron_full,
            default_interval_seconds=15 * 3600,
            crawler_name=BackgroundServiceName.GET_OTHERS_LOT_DYN.value,
            run_on_startup=True,
        )
        # 增量轮：默认 16:00-24:00 每 2h（GET_OTHERS_LOT__CRON_INCREMENTAL）。
        # 用 BaseScheduler 而不是 GenericCrawlerScheduler：
        # ① GenericCrawlerScheduler 会把 crawler_name 回写到共享的机器人单例，
        #    两个调度器互相覆盖名字，导致日志 / 告警无法区分；
        # ② 两个 job_id / 节流键必须独立（同名单例只会互相 reschedule）。
        self.GET_OTHERS_LOT_DYN_INCREMENTAL = BaseScheduler(
            func=get_others_lot_dyn_incremental,
            cron_expr=settings.get_others_lot.cron_incremental,
            default_interval_seconds=settings.get_others_lot.incremental_interval_seconds,
            crawler_name=BackgroundServiceName.GET_OTHERS_LOT_DYN_INCREMENTAL.value,
            run_on_startup=False,
        )
        self.REFRESH_BILI_LOTDATA_DATABASE = GenericCrawlerScheduler(
            crawler=refresh_bili_lot_database_crawler,
            cron_expr="0 4 * * *",
            default_interval_seconds=15 * 3600,
            crawler_name=BackgroundServiceName.REFRESH_BILI_LOTDATA_DATABASE.value,
            run_on_startup=True,
        )
        self.LOTTERY_API_ROBOT_DYN_SCHEDULER = GenericCrawlerScheduler(
            crawler=LotteryApiRobot(log=official_lot_logger, business_type=2),
            cron_expr="0 5 * * *",
            default_interval_seconds=15 * 3600,
            crawler_name=BackgroundServiceName.LOTTERY_API_ROBOT_DYN_SCHEDULER.value,
            run_on_startup=True,
        )
        self.LOTTERY_API_ROBOT_RESERVE_SCHEDULER = GenericCrawlerScheduler(
            crawler=LotteryApiRobot(log=reserve_lot_logger, business_type=10),
            cron_expr="0 6 * * *",
            default_interval_seconds=15 * 3600,
            crawler_name=BackgroundServiceName.LOTTERY_API_ROBOT_RESERVE_SCHEDULER.value,
            run_on_startup=True,
        )
        # 直播抽奖（金宝箱 / 天选时刻 / 红包）：房间号来自 LIVE_LOTTERY__ROOM_IDS，
        # 空列表时不产生任务；复用 B 站 Cookie 池与代理池。
        self.LIVE_LOTTERY_SCHEDULER = GenericCrawlerScheduler(
            crawler=live_lottery_crawler,
            cron_expr=settings.live_lottery.cron,
            default_interval_seconds=settings.live_lottery.interval_seconds,
            crawler_name=BackgroundServiceName.LIVE_LOTTERY_SCHEDULER.value,
            run_on_startup=True,
        )
        # 日级 cron（0 7 * * *）：default_interval_seconds 同时回填为
        # crawler.round_interval_seconds（轮次截止依据），不能填 1 秒哨兵——
        # 那会让轮次在 0.9s 后收尾，而取关接口按请求入队消费，导致永久等待。
        # 这里给真实日级轮次时长，留出与次日 cron 的优雅收尾余量。
        self.GMFLV2_SCHEDULER = GenericCrawlerScheduler(
            crawler=gmflv2,
            cron_expr="0 7 * * *",
            default_interval_seconds=24 * 3600,
            crawler_name=BackgroundServiceName.GMFLV2_SCHEDULER.value,
            run_on_startup=True,
        )
        # ===== 数据报告（周报 / 月报，2.73.0）=====
        # 只跑聚合与写库（dyndetail.data_report），不抓取；同一期幂等覆盖。
        # - 周报：每周一 09:00，统计上一个完整自然周；
        # - 月报：每月 1 号 09:00，统计上一个完整自然月；
        # - run_on_startup=False：报告是周期内容，重启不补跑，避免启动期与爬虫抢库。
        self.DATA_REPORT_WEEKLY = BaseScheduler(
            func=run_weekly_data_report,
            cron_expr="0 9 * * 1",
            default_interval_seconds=6 * 86400,
            crawler_name=BackgroundServiceName.DATA_REPORT_WEEKLY.value,
            run_on_startup=False,
        )
        self.DATA_REPORT_MONTHLY = BaseScheduler(
            func=run_monthly_data_report,
            cron_expr="0 9 1 * *",
            default_interval_seconds=27 * 86400,
            crawler_name=BackgroundServiceName.DATA_REPORT_MONTHLY.value,
            run_on_startup=False,
        )
        # 年报：每年 1 月 1 日 10:00，统计上一个完整自然年
        self.DATA_REPORT_YEARLY = BaseScheduler(
            func=run_yearly_data_report,
            cron_expr="0 10 1 1 *",
            default_interval_seconds=365 * 86400,
            crawler_name=BackgroundServiceName.DATA_REPORT_YEARLY.value,
            run_on_startup=False,
        )


background_service = BackgroundService()

__all__ = ["background_service", "BackgroundService"]
