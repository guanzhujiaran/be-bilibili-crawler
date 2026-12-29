from fastapi import Query
import asyncio
import inspect
from typing import Union, Any
from bili_common.models.response import StandardResponse as CommonResponseModel
from log.base_log import myfastapi_logger
from Models.v1.background_service.background_service_model import (
    BackgroundServiceName,
    ProxyStatusResp,
)
from Models.v1.background_service.scheduler_status_model import (
    GlobalSchedulerStatusModel,
    SchedulerInfoModel,
    JobInfoModel,
    SchedulerJobDetailModel,
    ExecutionInfoModel,
)
from Models.v1.background_service.crawler_push_model import (
    CrawlerPushState,
    CrawlerPushStateResp,
)
from Utils.推送 import push_switch
from CONFIG import settings
from Service.BackgroundService.CrawlerScheduler import background_service

from Service.BackgroundServiceStatus.GetScrapyStaus import get_scrapy_status
from Service.BaseCrawler.launcher.scheduler_launcher import (
    BaseScheduler,
    GenericCrawlerScheduler,
)
from Service.BaseCrawler.plugin.statusPlugin import StatsPlugin
from Utils.通用.Common import GLOBAL_SCHEDULER
from Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver import SQLHelper
from ApiRoutes import RouterPaths, RouterNames
from .base import new_router

router = new_router()


#: 控制面强制触发的后台任务引用（避免任务被 GC；完成后自动移除）
_control_tasks: set[asyncio.Task] = set()


def _run_scheduler_now(scheduler: BaseScheduler) -> None:
    """控制面异步触发一轮执行：不阻塞接口返回。

    ``run_now(force=True)`` 会绕过 ``is_need_to_execute`` 间隔节流；
    若旧轮仍在运行，会先请求优雅收尾（队列 + 延迟重入队写回 pending）再开新轮，
    不再硬 cancel。异常已由 ``run()`` 的推送装饰器记录 / 告警，这里只兜底留一条 WARNING。
    """
    task = asyncio.create_task(scheduler.run_now(force=True))
    _control_tasks.add(task)

    def _on_done(done_task: asyncio.Task) -> None:
        _control_tasks.discard(done_task)
        if done_task.cancelled():
            return
        error = done_task.exception()
        if error is not None:
            myfastapi_logger.warning(
                f"event=crawler_run_now_failed job={scheduler.job_id} err={error!r}"
            )

    task.add_done_callback(_on_done)


@router.get(
    RouterPaths.GET_PROXY_STATUS,
    name=RouterNames.GET_PROXY_STATUS,
    description="获取代理状态",
    response_model=CommonResponseModel[Union[ProxyStatusResp, None]],
)
async def get_proxy_status():
    return CommonResponseModel(data=await SQLHelper.get_proxy_database_redis())


@router.get(
    RouterPaths.GET_GLOBAL_JOBS,
    name=RouterNames.GET_GLOBAL_JOBS,
    description="全局定时任务",
    response_model=CommonResponseModel[Any],
)
def global_schedule():
    ret = []
    for job in GLOBAL_SCHEDULER.get_jobs():
        ret.append(str(job))
    return CommonResponseModel(data=ret)


@router.get(
    RouterPaths.GET_ALL_STAT,
    name=RouterNames.GET_ALL_STAT,
    description="后台服务状态",
    response_model=CommonResponseModel[Any],
    response_model_exclude_none=True,
)
def background_service_status():
    ret_list = []
    members = inspect.getmembers(background_service)
    for name, value in members:
        if isinstance(value, GenericCrawlerScheduler):
            # 代理抓取器（GetProxyMethods）已不再继承 UnlimitedCrawler，
            # 因此没有 plugins 属性；没有插件（也就没有 StatsPlugin）的服务直接跳过，
            # 不能因为一个可选属性缺失就让整个接口 500。
            for plugin in getattr(value.crawler, "plugins", None) or []:
                if isinstance(plugin, StatsPlugin):
                    ret_list.append(
                        {
                            f"{name}": {
                                StatsPlugin.__name__: plugin,
                                "exec_info": value.exec_info.info,
                            }
                        }
                    )
    return CommonResponseModel(data=ret_list)


@router.post(
    RouterPaths.START_SERVICE,
    name=RouterNames.START_SERVICE,
    description="启动特定的后台爬虫服务",
)
async def start_background_service(background_service_name: BackgroundServiceName):
    """
    启动指定的后台爬虫服务

    语义是「保证 job 在排期 + 立即强制跑一轮（绕过间隔节流）」：job 只负责排到
    cron 的下一次触发时间，立即执行由 run_now(force=True) 触发。
    「是否在运行」以 ``scheduler.is_round_running()``（当前是否有轮次正在执行）
    为准，而不是 APScheduler 的 job 是否在排期表里——带 cron 的服务常驻排期，
    空闲时也应允许 Start。杀旧重跑属于 Restart，Start 不 cancel 正在跑的轮次。
    :param background_service_name: 服务名称枚举，必须是 BackgroundServiceName 枚举值
    :return: 操作结果
    """
    members = inspect.getmembers(background_service)
    scheduler = None
    for name, value in members:
        if name == background_service_name.value and isinstance(value, BaseScheduler):
            scheduler = value
            break

    if scheduler is None:
        return CommonResponseModel(
            code=404, msg=f"未找到名为 {background_service_name.value} 的后台服务"
        )

    try:
        if scheduler.is_round_running():
            return CommonResponseModel(
                code=400,
                msg=(
                    f"服务 {background_service_name.value} 正在运行中，"
                    f"如需强制重跑请用 Restart"
                ),
            )

        next_fire = scheduler.reschedule_cron_next()
        _run_scheduler_now(scheduler)
        return CommonResponseModel(
            code=0,
            msg=(
                f"成功启动服务 {background_service_name.value}："
                f"已强制触发一轮执行（绕过间隔节流），"
                f"下次定时触发 {next_fire:%Y-%m-%d %H:%M:%S}"
            ),
        )
    except Exception as e:
        return CommonResponseModel(code=500, msg=f"启动服务失败: {str(e)}")


@router.post(
    RouterPaths.STOP_SERVICE,
    name=RouterNames.STOP_SERVICE,
    description="停止特定的后台爬虫服务",
)
def stop_background_service(background_service_name: BackgroundServiceName):
    """
    停止指定的后台爬虫服务
    :param background_service_name: 服务名称枚举，必须是 BackgroundServiceName 枚举值
    :return: 操作结果
    """
    members = inspect.getmembers(background_service)
    scheduler = None
    for name, value in members:
        if name == background_service_name.value and isinstance(value, BaseScheduler):
            scheduler = value
            break

    if scheduler is None:
        return CommonResponseModel(
            code=404, msg=f"未找到名为 {background_service_name.value} 的后台服务"
        )

    try:
        if GLOBAL_SCHEDULER.get_job(scheduler.job_id) is None:
            return CommonResponseModel(
                code=400, msg=f"服务 {background_service_name.value} 未在运行"
            )

        scheduler.remove()
        return CommonResponseModel(
            code=0, msg=f"成功停止服务 {background_service_name.value}"
        )
    except Exception as e:
        return CommonResponseModel(code=500, msg=f"停止服务失败: {str(e)}")


@router.post(
    RouterPaths.RESTART_SERVICE,
    name=RouterNames.RESTART_SERVICE,
    description="重启特定的后台爬虫服务",
)
async def restart_background_service(background_service_name: BackgroundServiceName):
    """
    重启指定的后台爬虫服务

    语义是「优雅收尾旧轮后立即强制跑一轮」：先移除旧排期，再由 run_now(force=True)
    请求旧轮协作式优雅收尾（队列 + 延迟重入队写回 pending，超时才兜底落盘后取消），
    然后立即重跑并绕过 is_need_to_execute 的间隔节流；稍后重新排到 cron 的下一次触发时间。
    :param background_service_name: 服务名称枚举，必须是 BackgroundServiceName 枚举值
    :return: 操作结果
    """
    members = inspect.getmembers(background_service)
    scheduler = None
    for name, value in members:
        if name == background_service_name.value and isinstance(value, BaseScheduler):
            scheduler = value
            break

    if scheduler is None:
        return CommonResponseModel(
            code=404, msg=f"未找到名为 {background_service_name.value} 的后台服务"
        )

    try:
        # 先移除旧排期（对正在执行的任务无影响，kill 由 run_now 负责）
        if GLOBAL_SCHEDULER.get_job(scheduler.job_id) is not None:
            scheduler.remove()

        next_fire = scheduler.reschedule_cron_next()
        _run_scheduler_now(scheduler)
        return CommonResponseModel(
            code=0,
            msg=(
                f"成功重启服务 {background_service_name.value}："
                f"已强制触发一轮执行（旧任务会先优雅收尾落盘后重跑，绕过间隔节流），"
                f"下次定时触发 {next_fire:%Y-%m-%d %H:%M:%S}"
            ),
        )
    except Exception as e:
        return CommonResponseModel(code=500, msg=f"重启服务失败: {str(e)}")


@router.get(
    RouterPaths.GET_GLOBAL_SCHEDULER_STATUS,
    name=RouterNames.GET_GLOBAL_SCHEDULER_STATUS,
    description="全局定时任务详细状态",
    response_model=CommonResponseModel[GlobalSchedulerStatusModel],
    response_model_exclude_none=True,
)
def global_scheduler_status():
    """
    获取全局调度器的详细状态信息
    包括调度器自身状态和所有任务的详细信息
    """
    # 获取调度器基本信息
    scheduler_info = SchedulerInfoModel(
        running=GLOBAL_SCHEDULER.running,
        timezone=str(GLOBAL_SCHEDULER.timezone),
        executor_count=(
            len(GLOBAL_SCHEDULER._executors)
            if hasattr(GLOBAL_SCHEDULER, "_executors")
            else 0
        ),
        job_count=len(GLOBAL_SCHEDULER.get_jobs()),
    )

    # 收集所有任务信息
    jobs_details = []
    for job in GLOBAL_SCHEDULER.get_jobs():
        # 基本任务信息
        job_info = JobInfoModel(
            id=job.id,
            name=job.name,
            func_ref=str(job.func_ref),
            trigger=str(job.trigger),
            next_run_time=job.next_run_time.timestamp() if job.next_run_time else None,
        )

        # 尝试获取任务关联的执行信息（如果是爬虫任务）
        execution_info = None
        # 检查是否可以通过BackgroundService访问到更详细的执行信息
        members = inspect.getmembers(background_service)
        for name, value in members:
            if isinstance(value, GenericCrawlerScheduler) and value.job_id == job.id:
                # 从CrawlerExecutionInfoModel转换为ExecutionInfoModel
                crawler_info = value.exec_info.info
                last_exec_time = crawler_info.last_exec_time
                execution_info = ExecutionInfoModel(
                    crawler_name=crawler_info.crawler_name,
                    default_interval_seconds=crawler_info.default_interval_seconds,
                    last_exec_time=(
                        last_exec_time.timestamp() if last_exec_time else None
                    ),
                )
                break

        jobs_details.append(
            SchedulerJobDetailModel(job_info=job_info, execution_info=execution_info)
        )

    # 构造完整状态模型
    result = GlobalSchedulerStatusModel(
        scheduler_info=scheduler_info, jobs=jobs_details
    )

    return CommonResponseModel(data=result)


@router.get(
    RouterPaths.GET_CRAWLER_PUSH_SWITCH,
    name=RouterNames.GET_CRAWLER_PUSH_SWITCH,
    description="查询爬虫「开始 / 结束」推送开关（本地文件 + 环境变量合并后的生效状态）",
    response_model=CommonResponseModel[CrawlerPushStateResp],
)
def get_crawler_push_switch():
    state = push_switch.load_state()
    effective = [
        push_switch.resolve(name.value) for name in BackgroundServiceName
    ]
    return CommonResponseModel(
        data=CrawlerPushStateResp(
            state=state,
            env_start=settings.CRAWLER_PUSH_START,
            env_end=settings.CRAWLER_PUSH_END,
            state_file=str(push_switch.state_file_path()),
            effective=effective,
        )
    )


@router.post(
    RouterPaths.SET_CRAWLER_PUSH_SWITCH,
    name=RouterNames.SET_CRAWLER_PUSH_SWITCH,
    description="修改爬虫「开始 / 结束」推送开关（写入本地文件，立即生效，重启后保留）",
    response_model=CommonResponseModel[CrawlerPushState],
)
def set_crawler_push_switch(body: CrawlerPushState):
    """
    按 crawler_name 覆盖写入；未出现在 items 里的爬虫保持原配置。
    想恢复成「跟随环境变量」，请调用 Delete 接口删掉该爬虫的文件配置。
    """
    return CommonResponseModel(data=push_switch.upsert_items(body.items))


@router.post(
    RouterPaths.DELETE_CRAWLER_PUSH_SWITCH,
    name=RouterNames.DELETE_CRAWLER_PUSH_SWITCH,
    description="删除某个爬虫的推送开关文件配置（回退到环境变量）",
    response_model=CommonResponseModel[CrawlerPushState],
)
def delete_crawler_push_switch(crawler_name: BackgroundServiceName):
    return CommonResponseModel(data=push_switch.delete_item(crawler_name.value))

