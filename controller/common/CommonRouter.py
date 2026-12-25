import asyncio
import gc
import importlib.util
import time
import traceback
import tracemalloc
from datetime import datetime
from typing import Literal

from fastapi import Body, HTTPException, Path, Query
from bili_common.models.response import StandardResponse as CommonResponseModel
from ApiRoutes import RouterPaths, RouterNames, RouterTags
from Utils.代理.数据库操作.ProxyHealth import (
    PrefixCoolingClearRequest,
    PrefixCoolingClearResult,
    PrefixCoolingSnapshot,
    proxy_health_store,
)
from Utils.FastAPI import memory_probe
from controller.common.base import new_router
from log.base_log import myfastapi_logger
from Models.lottery_database.bili.LotteryDataModels import reserveInfo
from Service.GetOthersLotDyn import get_others_lot_dyn
from Service.prerender_config_store import (
    PrerenderConfig,
    load_persisted as load_prerender_config,
    save_persisted as save_prerender_config,
)
from Service.llm_service import (
    create_llm_api,
    delete_llm_api,
    get_llm_config,
    get_llm_configs,
    get_llm_configs_export,
    get_llm_stats,
    patch_llm_api,
    restore_llm_apis_from_env,
    set_llm_apis,
    update_llm_api,
)
from Service.llm_service.models import (
    LLMApiModelsRequest,
    LLMApiModelsResult,
    list_llm_models,
    resolve_models_config,
)
from Service.llm_service.probe import (
    LLMApiTestRequest,
    LLMProbeResult,
    probe_llm_api,
    resolve_probe_config,
)
from Service.GrpcModule.GrpcSrc.SQLObject.DynDetailSqlHelperMysqlVer import (
    grpc_sql_helper,
)
from Service.GrpcModule.GrpcSrc.获取取关对象.GetRmFollowingListV2 import gmflv2
from Service.MQ.message.message_pub import publish_message
from Service.toutiao.src.FastApiReturns.SpaceFeedLotService.ToutiaoSpaceFeedLot import (
    toutiaoSpaceFeedLotService,
)
from Service.zhihu.获取知乎抽奖想法.根据用户空间获取想法.GetMomentsByUser import (
    zhihu_lotScrapy,
)
from CONFIG import CONFIG, LLMApiConfig, LLMApiConfigPatch, settings
from Utils.推送.PushMe import a_pushme, server_label

router = new_router()


@router.get(
    RouterPaths.GET_LIVE_LOTS,
    name=RouterNames.GET_LIVE_LOTS,
    description="获取redis中的所有直播相关抽奖信息",
)
async def v1_get_live_lots(get_all: bool = False):
    return []


# region 测试类


@router.get(RouterPaths.TEST, name=RouterNames.TEST)
async def app_avaliable_api():
    await asyncio.sleep(1)
    return "Service is running!"


@router.get(RouterPaths.GC, name=RouterNames.GC)
async def app_avaliable_api():
    await asyncio.to_thread(gc.collect)
    return "gc完成！"


# region 进程内存观测（内部接口：路径不在网关白名单内，故不对外公开）
# 读取层抽到 Utils/FastAPI/memory_probe.py：周期采样（memory_sampler）与本接口
# 必须用同一套口径，否则「采样曲线」和「手工 curl 的结果」对不上。
_read_proc_status = memory_probe.read_proc_status
_read_cgroup_memory = memory_probe.read_cgroup_memory
_gc_type_counts = memory_probe.gc_type_counts


def _tracemalloc_report(limit: int = 20) -> dict:
    """返回当前/峰值追踪内存与按「文件:行号」聚合的 top-N 分配点。"""
    current, peak = tracemalloc.get_traced_memory()
    stats: list[dict] = []
    for stat in tracemalloc.take_snapshot().statistics("lineno")[:limit]:
        frame = stat.traceback[0]
        stats.append(
            {
                "file": frame.filename,
                "line": frame.lineno,
                "size_kb": round(stat.size / 1024, 1),
                "count": stat.count,
            }
        )
    return {
        "current_bytes": current,
        "peak_bytes": peak,
        "top": stats,
    }


def _memory_dump_report(limit: int, top_types: int) -> dict:
    """开发期定量转储：GC 类型 topN + 永久代基线 + tracemalloc 分配点。

    tracemalloc 未启动时临时开启并立即取快照后关闭（避免常驻开销）；
    此时分配点只覆盖快照开启后的新分配，启动期对象需在开发期用
    ``MEMORY_DUMP__TRACEMALLOC_ON_STARTUP=true`` 启动即追踪。
    """
    from Utils.FastAPI.FastapiLifespan import _GC_FREEZE_BASELINE

    total_frozen = gc.get_freeze_count()
    baseline = (
        _GC_FREEZE_BASELINE
        if _GC_FREEZE_BASELINE is not None
        else total_frozen
    )
    started_here = False
    if not tracemalloc.is_tracing():
        tracemalloc.start(25)
        started_here = True
        # tracemalloc 只记录 start() 之后的分配：留 0.1s 窗口让在途协程产生
        # 可聚合的分配样本，否则快照里 top 分配点恒为空。
        time.sleep(0.1)
    try:
        report = _tracemalloc_report(limit)
    finally:
        if started_here:
            tracemalloc.stop()
    return {
        "gc_freeze_count": total_frozen,
        "gc_freeze_baseline": baseline,
        "frozen_growth": total_frozen - baseline,
        "gc_scan_set_approx": max(0, len(gc.get_objects()) - total_frozen),
        "gc_top_types": _gc_type_counts(top_types),
        "tracemalloc": report,
        "tracemalloc_started_for_dump": started_here,
        "memray_installed": importlib.util.find_spec("memray") is not None,
    }


@router.get(
    RouterPaths.DEBUG_MEMORY,
    name=RouterNames.DEBUG_MEMORY,
    description="【内部接口】进程内存观测：RSS / VmHWM / cgroup anon 拆分、GC 类型 top20、"
    "可选 tracemalloc 分配点 top20（?trace=on|off）、开发期定量转储（?dump=1）。"
    "只读、不阻塞事件循环；路径不在网关白名单内，不对外公开。",
)
async def api_debug_memory(
    trace: Literal["on", "off"] | None = Query(
        default=None, description="on=启动 tracemalloc（有性能开销，记得 off）；off=关闭"
    ),
    dump: bool = Query(
        default=False,
        description="true=开发期定量转储（GC 类型 top40 / 永久代基线 / tracemalloc 分配点）",
    ),
):
    note: list[str] = []
    if trace == "on" and not tracemalloc.is_tracing():
        tracemalloc.start(25)
        note.append("tracemalloc 已开启（25 帧），会产生额外内存与 CPU 开销，排查后请 ?trace=off")
    elif trace == "off" and tracemalloc.is_tracing():
        tracemalloc.stop()
        note.append("tracemalloc 已关闭")
    elif trace is None:
        note.append("未指定 ?trace，仅返回 RSS / cgroup / GC 统计；需要分配点请加 ?trace=on")

    result: dict = {
        "trace_enabled": tracemalloc.is_tracing(),
        "note": note,
        "proc_status": _read_proc_status(),
        "cgroup_memory": _read_cgroup_memory(),
        "gc": {
            "collections": gc.get_count(),
            "stats": gc.get_stats(),
            "total_frozen": gc.get_freeze_count(),
            "top_types": await asyncio.to_thread(
                _gc_type_counts,
                CONFIG.memory_dump.dump_top_types if dump else 20,
            ),
        },
    }
    if dump:
        result["dump"] = await asyncio.to_thread(
            _memory_dump_report,
            CONFIG.memory_dump.dump_top_traces,
            CONFIG.memory_dump.dump_top_types,
        )
        note.append(
            "dump=1 仅开发期使用；tracemalloc 不覆盖永久代与原生分配，"
            "如需定位 memray 可安装后在开发/预发环境单独采样"
        )
    if tracemalloc.is_tracing():
        result["tracemalloc"] = await asyncio.to_thread(_tracemalloc_report)
    return result


# endregion


@router.get(
    RouterPaths.GET_LLM_STATS,
    name=RouterNames.GET_LLM_STATS,
    response_model=list[dict],
    description="获取所有云端 LLM 实例的使用统计：调用次数、成功/失败次数、是否可用、"
    "速率（最近60秒调用数/平均耗时）、最后使用时间戳、token 消耗量等",
)
async def api_get_llm_stats():
    return get_llm_stats()


# region 云端 LLM 配置 CRUD（内部接口：路径不在网关白名单内，故不对外公开）
_LLM_CONFIG_DESC = (
    "【内部接口】云端 LLM 配置在线 CRUD，修改立即生效、无需重启服务；"
    "写操作会持久化到 runtime/llm_apis.json（事实来源：文件 > .env），重启后仍然生效；"
    "不写回 .env；token 一律脱敏返回，路径不在网关转发白名单内，不对外公开。"
)


def _run_llm_config_op(op):
    """统一把服务层的 IndexError/ValueError 转成 404/400 响应（纯内存读路径）"""
    try:
        return op()
    except IndexError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


async def _run_llm_config_write_op(op):
    """写路径：``set_llm_apis`` 已是 async（文件 IO 走线程池），必须 await。"""
    try:
        return await op()
    except IndexError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get(
    RouterPaths.LLM_CONFIG,
    name=RouterNames.GET_LLM_CONFIG,
    response_model=list[dict],
    description=f"{_LLM_CONFIG_DESC} 读取全部配置（列表）。",
)
async def api_list_llm_config():
    return _run_llm_config_op(get_llm_configs)


# ===== 前端预渲染配置（与 LLM 配置同目录持久化，内部接口，网关不转发）=====


@router.get(
    RouterPaths.PRERENDER_CONFIG,
    name=RouterNames.GET_PRERENDER_CONFIG,
    response_model=dict,
    description="读取前端构建期 SSR 取数目标（runtime/prerender_config.json）。",
)
async def api_get_prerender_config():
    return load_prerender_config().model_dump()


@router.put(
    RouterPaths.PRERENDER_CONFIG,
    name=RouterNames.SET_PRERENDER_CONFIG,
    response_model=dict,
    description="保存前端构建期 SSR 取数目标（空串表示使用构建默认值）。",
)
async def api_set_prerender_config(config: PrerenderConfig = Body(...)):
    try:
        save_prerender_config(config)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return load_prerender_config().model_dump()


@router.get(
    RouterPaths.LLM_CONFIG_EXPORT,
    name=RouterNames.EXPORT_LLM_CONFIG,
    response_model=list[dict],
    description=f"{_LLM_CONFIG_DESC} 导出完整配置（token 为明文），仅供管理端「导出 JSON」；"
    "本路径不在网关转发白名单内，不对外公开。",
)
async def api_export_llm_config():
    """导出可备份 / 迁移的完整配置：token 不脱敏，调用方负责保管文件。"""
    return _run_llm_config_op(get_llm_configs_export)


@router.post(
    RouterPaths.LLM_CONFIG_TEST,
    name=RouterNames.TEST_LLM_CONFIG,
    response_model=dict,
    description=f"{_LLM_CONFIG_DESC} 用裸 ChatOpenAI 真实问一句 1+1=? 探测单条配置（管理端「测试」按钮）。"
    "token 为空或脱敏时按 index 沿用原密钥；探测不参与健康状态机、不改统计、不落盘。",
)
async def api_test_llm_config(req: LLMApiTestRequest = Body(...)):
    """一次性诊断：拿到模型回复即成功，失败返回状态码 + 错误摘要（不含 token）。"""
    cfg, invalid = resolve_probe_config(req)
    if invalid is not None:
        # 未提供密钥 / 地址非法等：直接判定失败，不发请求（避免白打一次上游）
        return LLMProbeResult(
            ok=False,
            base_url=cfg.base_url,
            model_name=cfg.model_name,
            error=invalid,
        ).model_dump()
    return (await probe_llm_api(cfg)).model_dump()


@router.post(
    RouterPaths.LLM_MODELS,
    name=RouterNames.GET_LLM_MODELS,
    response_model=dict,
    description=f"{_LLM_CONFIG_DESC} 拉取上游 `GET {{base_url}}/models` 的模型列表"
    "（管理端「获取模型列表」按钮）：token 为空或脱敏时按 index 沿用原密钥；"
    "查询不参与健康状态机、不改统计、不落盘。",
)
async def api_list_llm_models(req: LLMApiModelsRequest = Body(...)):
    """一次性查询：成功返回模型 id 列表，失败返回状态码 + 错误摘要（不含 token）。"""
    cfg, invalid = resolve_models_config(req)
    if invalid is not None:
        # 未提供密钥 / 地址非法等：直接判定失败，不发请求（避免白打一次上游）
        return LLMApiModelsResult(
            ok=False,
            base_url=cfg.base_url,
            error=invalid,
        ).model_dump()
    return (await list_llm_models(cfg)).model_dump()


@router.delete(
    RouterPaths.LLM_CONFIG_OVERRIDE,
    name=RouterNames.DELETE_LLM_CONFIG_OVERRIDE,
    response_model=dict,
    description=f"{_LLM_CONFIG_DESC} 撤销人工保存：删除持久化文件并热切回环境变量（.env）配置，"
    "返回切换后的脱敏列表与当前生效来源。",
)
async def api_delete_llm_config_override():
    """回退入口：文件删掉 → 配置切回 .env 快照 → 重建实例池。

    ``configs`` 里的 token 同样脱敏；``source`` 固定为 ``env``（表示已切回环境变量）。
    """
    # 文件删除在线程池里做；settings / 实例池缓存仍只在事件循环里改
    configs = await _run_llm_config_write_op(restore_llm_apis_from_env)
    return {"source": "env", "configs": configs}


@router.get(
    RouterPaths.LLM_CONFIG_ITEM,
    name=RouterNames.GET_LLM_CONFIG_ITEM,
    response_model=dict,
    description=f"{_LLM_CONFIG_DESC} 按索引读取单条配置。",
)
async def api_get_llm_config(
    index: int = Path(..., ge=0, description="配置索引（从 0 开始）"),
):
    return _run_llm_config_op(lambda: get_llm_config(index))


@router.post(
    RouterPaths.LLM_CONFIG,
    name=RouterNames.CREATE_LLM_CONFIG,
    response_model=list[dict],
    description=f"{_LLM_CONFIG_DESC} 新增一条配置（追加到列表末尾）。",
)
async def api_create_llm_config(cfg: LLMApiConfig = Body(...)):
    return await _run_llm_config_write_op(lambda: create_llm_api(cfg))


@router.put(
    RouterPaths.LLM_CONFIG,
    name=RouterNames.REPLACE_LLM_CONFIG,
    response_model=list[dict],
    description=f"{_LLM_CONFIG_DESC} 整体替换全部配置（传空列表 [] 表示清空）。",
)
async def api_replace_llm_config(apis: list[LLMApiConfig] = Body(...)):
    return await _run_llm_config_write_op(lambda: set_llm_apis(apis))


@router.put(
    RouterPaths.LLM_CONFIG_ITEM,
    name=RouterNames.UPDATE_LLM_CONFIG,
    response_model=list[dict],
    description=f"{_LLM_CONFIG_DESC} 整体更新指定索引的单条配置（需提供完整字段）。",
)
async def api_update_llm_config(
    index: int = Path(..., ge=0, description="配置索引（从 0 开始）"),
    cfg: LLMApiConfig = Body(...),
):
    return await _run_llm_config_write_op(lambda: update_llm_api(index, cfg))


@router.patch(
    RouterPaths.LLM_CONFIG_ITEM,
    name=RouterNames.PATCH_LLM_CONFIG,
    response_model=list[dict],
    description=f"{_LLM_CONFIG_DESC} 部分更新指定索引的单条配置（仅传需要修改的字段）。",
)
async def api_patch_llm_config(
    index: int = Path(..., ge=0, description="配置索引（从 0 开始）"),
    patch: LLMApiConfigPatch = Body(...),
):
    return await _run_llm_config_write_op(lambda: patch_llm_api(index, patch))


@router.delete(
    RouterPaths.LLM_CONFIG_ITEM,
    name=RouterNames.DELETE_LLM_CONFIG,
    response_model=list[dict],
    description=f"{_LLM_CONFIG_DESC} 删除指定索引的单条配置。",
)
async def api_delete_llm_config(
    index: int = Path(..., ge=0, description="配置索引（从 0 开始）"),
):
    return await _run_llm_config_write_op(lambda: delete_llm_api(index))


# endregion


@router.get(
    RouterPaths.TEST_PUSH_ERROR,
    name=RouterNames.TEST_PUSH_ERROR,
    tags=[RouterTags.MESSAGE_SERVICE],
    description="测试接口：故意抛错，并向消息推送微服务(message-service)发送一条测试告警，"
    "用于验证「异常 -> RabbitMQ(message 队列) -> message-service -> PushMe/PushPlus」推送链路是否正常",
)
async def test_push_error():
    """故意抛错，把测试告警直接发布到 message-service，验证消息推送微服务是否正常工作。

    说明：
    - 直接调用 publish_message 发布到 message 队列（message-service 消费者监听该队列并分发），
      绕过 PushMe 的 60s 限流/去重，保证每次调用都能可靠地触发 message-service；
      这样即便服务近期已有其它推送，也不会因限流而让本次测试告警被丢弃。
    - 发布完成后重新抛出 RuntimeError，模拟未捕获异常，接口返回 500（与线上异常一致）。
    - 全局异常处理器(@app.exception_handler)会再次尝试 a_push_error，但受 60s 限流保护，不会重复推送。
    """
    err_time = datetime.now()
    try:
        raise RuntimeError(
            f"Ciallo～(∠・ω< )⌒★ 这是一条用于测试消息推送微服务(message-service)的故意抛错喵~ "
            f"时间【{err_time}】"
        )
    except RuntimeError as e:
        tb = traceback.format_exc()
        # 直接发布到 message 队列，绕过 PushMe 限流，每次调用必触发 message-service
        await publish_message(
            title=f"{server_label()} 测试抛错(消息推送微服务)",
            content=(
                "这是一条测试告警，用于验证 message-service 推送链路是否正常。\n"
                f"触发时间: {err_time}\n"
                f"错误信息: {e}\n"
                f"堆栈:\n{tb}"
            ),
            push_type="text",
            config=settings.message_config,
        )
        raise  # 重新抛出，模拟线上未捕获异常（接口返回 500）


# endregion


# region 基于Grpc api的功能实现
@router.post(
    RouterPaths.POST_RM_FOLLOWING_LIST,
    name=RouterNames.POST_RM_FOLLOWING_LIST,
    response_model=list,
    description="获取需要取关的up主列表",
)
async def v1_post_rm_following_list(data: list[int | str] = Body()):
    """
    取关接口 调用的是b站appp端的grpc协议接口，没那么容易被风控
    :param data: list[int] 关注列表 直接传列表即可
    :return:
    """
    return await gmflv2.get_rm_following_list(data)


# endregion


# region 获取抽奖内容接口
@router.post(RouterPaths.UPSERT_LOT_DETAIL, name=RouterNames.UPSERT_LOT_DETAIL)
async def upsert_lot_detail(request_body: dict):
    result = await grpc_sql_helper.upsert_lot_detail(request_body)
    return result


@router.get(RouterPaths.GET_OTHERS_LOT_DYN, name=RouterNames.GET_OTHERS_LOT_DYN)
async def api_get_others_lot_dyn():
    myfastapi_logger.error("GetOthersLotDyn 开始获取B站其他用户的动态抽奖！")
    result = await get_others_lot_dyn.get_new_dyn()
    return result


@router.get(
    RouterPaths.GET_OTHERS_OFFICIAL_LOT_DYN,
    name=RouterNames.GET_OTHERS_OFFICIAL_LOT_DYN,
)
async def api_get_others_official_lot_dyn():
    myfastapi_logger.error("GetOthersLotDyn 开始获取别人的官方动态抽奖！")
    return await get_others_lot_dyn.get_official_lot_dyn()


@router.get(RouterPaths.GET_OTHERS_BIG_LOT, name=RouterNames.GET_OTHERS_BIG_LOT)
async def api_get_others_big_lot():
    myfastapi_logger.error("GetOthersLotDyn 开始获取别人的大奖！")
    return await get_others_lot_dyn.get_unignore_Big_lot_dyn()


@router.get(RouterPaths.GET_OTHERS_BIG_RESERVE, name=RouterNames.GET_OTHERS_BIG_RESERVE)
async def api_get_others_big_reserve() -> list[reserveInfo]:
    myfastapi_logger.error("GetOthersLotDyn 开始获取重要的预约抽奖！")
    result = await get_others_lot_dyn.get_unignore_reserve_lot_space()
    reserveInfos = []
    for i in result:  # 对df的每一行数据访问
        reserve_info = reserveInfo(
            reserve_url=f"https://space.bilibili.com/{str(i.upmid)}/dynamic",
            etime=i.etime,
            lottery_prize_info=i.text,
            jump_url=i.jumpUrl,
            reserve_sid=i.sid,
            available=True,
        )
        reserveInfos.append(reserve_info)
    return reserveInfos


@router.get(
    RouterPaths.ZHIHU_GET_OTHERS_LOT_PINS,
    name=RouterNames.ZHIHU_GET_OTHERS_LOT_PINS,
    description="获取知乎抽奖内容，返回url列表，直接访问即可",
)
async def zhuhu_avaliable_api():
    myfastapi_logger.info("开始获取zhihu抽奖内容")
    resp = await zhihu_lotScrapy.api_get_all_pins()
    await a_pushme(f"获取到知乎抽奖{len(resp)}条", "\n".join(resp))
    return resp


@router.get(
    RouterPaths.TOUTIAO_GET_OTHERS_LOT_IDS, name=RouterNames.TOUTIAO_GET_OTHERS_LOT_IDS
)
async def toutiao_get_others_lot_ids():
    myfastapi_logger.info("开始获取toutiao抽奖内容")
    result = await toutiaoSpaceFeedLotService.main()
    result = result if result else []
    await a_pushme(f"获取到头条抽奖{len(result)}条", "\n".join(result))
    return result


# region 前缀风控隔离的运维入口（只读查看 + 受控清除，不自动绕过）
@router.get(
    "/api/v1/proxy_health/prefix_cooling",
    name="GetPrefixCooling",
    summary="查看指定风控域下仍被风控隔离的出口前缀（只读）",
    response_model=CommonResponseModel[PrefixCoolingSnapshot],
)
async def get_prefix_cooling(
    scope: str | None = Query(default=None, description="风控域；空 = 全局桶 *"),
    limit: int = Query(default=200, ge=1, le=1000),
):
    return CommonResponseModel(
        data=await proxy_health_store.describe_prefix_cooling(scope=scope, limit=limit)
    )


@router.post(
    "/api/v1/proxy_health/prefix_cooling/clear",
    name="ClearPrefixCooling",
    summary="受控清除指定前缀的风控隔离（必须填写操作人与理由，写审计日志）",
    response_model=CommonResponseModel[PrefixCoolingClearResult],
)
async def clear_prefix_cooling(payload: PrefixCoolingClearRequest):
    # 只清冷却闸门；不提供批量 / 自动绕过。请求模型已要求 operator / reason 非空。
    return CommonResponseModel(
        data=await proxy_health_store.clear_prefix_cooling(
            payload.prefix.strip(),
            payload.scope,
            operator=payload.operator.strip(),
            reason=payload.reason.strip(),
        )
    )


# endregion
