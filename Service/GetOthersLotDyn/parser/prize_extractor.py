"""基于云端 LLM + LangChain 的抽奖信息提取器

使用 ChatOpenAI.with_structured_output() 进行结构化信息提取，LLM 直接返回 Pydantic 模型。

提供两个入口函数，分别对应 biliopusdb 和 dyndetail 两个数据库的 t_lot_extra_info 需求:
- extract_prize_info_for_biliopusdb() → 适用于普通/预约抽奖 (ref_id + lot_type)
- extract_prize_info_for_lotdata()     → 适用于官方/充电抽奖 (lottery_id)

核心特性：
- with_structured_output 驱动 LLM 调用，无需 agent 层
- 仅使用云端 LLM（get_all_free_llms），不再使用本地大模型进行抽奖判断
- 仅尝试「可用」(healthy) 的槽位；冷却中的槽位按健康状态机的自动恢复时间等待：
  限流/瞬时故障 → 等一会儿；今日额度耗尽 → 等次日；欠费 → 等充值；
  鉴权失败/模型下线等不可恢复错误 → 该条配置被直接删除
- 无回退：不进行任何正则/本地回退；由调用方跳过保存（留空），等待手动脚本
  judge_grand_prize 回填大奖判断结果
"""

from typing import TypeVar, Generic
from dataclasses import dataclass

from langchain_openai import ChatOpenAI
import asyncio
import json
import time
import re
import traceback
from datetime import datetime
import opencc
from loguru import logger
from pydantic import BaseModel, Field, ValidationError
from Models.MQ.PrizeExtractResult import PrizeExtractResult, OfficialPrizeExtractResult
from Service.llm_service import (
    AllLLMsCoolingError,
    AllLLMsDisabledError,
    SamplingPreset,
    TrackedChatOpenAI,
    get_all_free_llms,
    get_llm_stats,
    get_removed_llm_records,
)
from Utils.推送.PushMe import a_push_error
from Utils.推送.push_log import log_push_failure
from bili_common.core.log_mask import mask_text

T = TypeVar("T")
# _do_extract 的结果模型类型：随调用入口在两种结果模型间切换
_TResult = TypeVar("_TResult", bound=PrizeExtractResult | OfficialPrizeExtractResult)
# 繁体转简体转换器（线程安全，可全局复用）
_t2s_converter = opencc.OpenCC("t2s.json")

# 全部 LLM 均失败时的等比退避重试参数
# 等待时间按等比数列（公比 _RETRY_DELAY_FACTOR）递增，到 _RETRY_MAX_DELAY 后维持上限。
# **不再无限重试**：单次提取最多 _MAX_RETRY_ROUNDS 轮，超过后把异常交给 MQ 消费侧
# 交还队列，避免 N 个消费者在死配置上各自 while True 空转、把事件循环打满。
_RETRY_BASE_DELAY = 10  # 首次重试等待（秒）
_RETRY_DELAY_FACTOR = 2  # 等比数列公比
_RETRY_MAX_DELAY = 600  # 重试等待上限（秒）
_MAX_RETRY_ROUNDS = 5  # 单次提取内「全部实例失败」的最大轮数

# 同一进程内允许同时进入「取实例 / 等冷却 / 调 LLM」主循环的协程数上限。
# MQ 侧有 3 个消费者 × channel 级 prefetch（几十条在途），若全部同时抢 LLM，
# 冷却到点会一起醒来、一起刷日志、一起打上游；这里按进程收敛并发。
_MAX_CONCURRENT_EXTRACTIONS = 16
# 全局状态类日志 / 告警的最小间隔（秒），按进程节流，避免「每秒多条刷屏」。
_GLOBAL_STATE_LOG_INTERVAL = 30.0
_DISABLED_PUSH_INTERVAL = 300.0

_extract_semaphore: asyncio.Semaphore | None = None
_extract_semaphore_loop: asyncio.AbstractEventLoop | None = None


def _get_extract_semaphore() -> asyncio.Semaphore:
    """按事件循环惰性建 Semaphore（测试 / 多 loop 下不会串用）。"""
    global _extract_semaphore, _extract_semaphore_loop
    loop = asyncio.get_running_loop()
    if _extract_semaphore is None or _extract_semaphore_loop is not loop:
        _extract_semaphore = asyncio.Semaphore(_MAX_CONCURRENT_EXTRACTIONS)
        _extract_semaphore_loop = loop
    return _extract_semaphore


@dataclass
class _LogThrottle:
    """进程级日志 / 推送节流器（多个消费者共享同一实例）。"""

    interval: float
    last_at: float = 0.0

    def allow(self) -> bool:
        now = time.monotonic()
        if now - self.last_at < self.interval:
            return False
        self.last_at = now
        return True


_cooling_log_throttle = _LogThrottle(_GLOBAL_STATE_LOG_INTERVAL)
_all_failed_log_throttle = _LogThrottle(_GLOBAL_STATE_LOG_INTERVAL)
_disabled_push_throttle = _LogThrottle(_DISABLED_PUSH_INTERVAL)
_no_config_push_throttle = _LogThrottle(_DISABLED_PUSH_INTERVAL)


def _llm_error_brief(err: BaseException) -> str:
    """把一次槽位失败压成「类型 + 状态码/业务码 + 截断文案」，用于合并日志。

    只保留排查所需的错误码：完整响应体不落 WARNING（故障期一条几十 KB）。
    """
    status = getattr(err, "status_code", None)
    if not isinstance(status, int):
        status = getattr(getattr(err, "response", None), "status_code", None)
    code = getattr(err, "code", None)
    parts = [type(err).__name__]
    if isinstance(status, int):
        parts.append(f"status={status}")
    if isinstance(code, str) and code:
        parts.append(f"code={code}")
    message = " ".join(str(err).split())[:120]
    if message:
        parts.append(f"msg={message}")
    return " ".join(parts)


class PrizeExtractResp(BaseModel, Generic[T]):
    """抽奖信息提取返回内容（result 的类型随目标数据库不同而不同）"""

    dyn_content: str = Field(description="原始文本内容")
    consume_time: float = Field(description="处理耗时，单位秒")
    result: T = Field(description="抽奖信息提取结果")

    def __post_init__(self):
        self.dyn_content = json.dumps(self.dyn_content)


# ============ System Prompt ============

_COMMON_LOTTERY_SYSTEM_PROMPT = """从文本中提取抽奖信息。
规则：
1. prize_names: 奖品名称列表，没有则为空列表
2. lottery_time: 开奖时间，格式YYYY-MM-DD，没有则为null
3. is_lot: 是否是「正在征集参与、尚未开奖」的抽奖活动，true/false
   判定标准：必须同时满足
   - 正文在邀请用户参与（关注/转发/评论/点赞/预约/投稿/带话题发布等任一方式）；
   - 奖品尚未开出（处于征集期，或正文明确写了开奖时间/开奖条件但还没到开奖）。
   以下情况一律为 false（即使正文出现「抽奖」「奖品」「中奖」「获得」「恭喜」等词）：
   - 开奖动态：开奖公示、开奖结果、中奖名单、中奖通知，例如
     「恭喜@某人 获得奖品」「3天内私我地址」「逾期自动放弃奖品」「奖品已发出/已寄出」「请私信领奖」；
   - 活动已结束、活动回顾、中奖感言、晒奖品、转卖奖品；
   - 只是提到抽奖、转述别人的抽奖、或只有奖品名称但没有参与方式。
   示例：
   - 「关注+转发，抽3人送蓝牙耳机，10月30日开奖」→ true
   - 「恭喜@小明 获得蓝牙耳机，3天内私我地址，逾期视为放弃」→ false（开奖动态）
   - 「本次抽奖活动已结束，感谢参与，中奖名单见下图」→ false（开奖动态）
4. need_repost: 是否需要转发，true/false
5. required_topic_text: 需要携带的话题文本，如 #抽奖#，无则为空字符串
6. is_grand_prize: 是否大奖，奖品价值高/数量多/知名品牌即为大奖，true/false"""


# 官方/充电抽奖专用：抽奖方式已由 lottery_type 固定，无需判断 is_lot / need_comment /
# need_repost，也无需落库，故只让大模型判断大奖标记，并输出可回溯的判定理由。
# 输入由 Models.MQ.PrizeExtractMQModel.build_official_lottery_text 统一拼装：
# 抽奖类型 + 参与人数 + 一/二/三等奖的奖品名与数量（不再只有三个奖品名）。
_OFFICIAL_SYSTEM_PROMPT = """你是 B 站官方/充电抽奖的「大奖」判定器。输入是一场抽奖活动的结构化摘要，
包含抽奖类型、参与人数，以及一/二/三等奖的奖品名称与数量（没有的档位会省略）。
只判断 is_grand_prize，并给出可回溯的 judge_reason。

判定为大奖（true），满足任意一条即可：
1. 任一奖品单价 ≥ 2000 元；
2. 全部奖品按「单价 × 数量」累计的总价值 ≥ 5000 元；
3. 明确为高价值知名品牌商品，即使未标价也按市场价估算（如 RTX 40/50 系显卡、iPhone、
   MacBook、游戏本、单反/微单、金条、整机等）；
4. 高价值虚拟权益总价值 ≥ 5000 元（Q 币、现金红包、京东卡等按面值估算，1 Q 币≈1 元）。

判定为非大奖（false），满足任意一条即为 false：
1. 只有周边类奖品（徽章、立牌、钥匙扣、鼠标垫、贴纸、明信片等），且单价 < 500 元；
2. 只有小额虚拟奖品（Q 币、点券、会员卡、优惠券、体验卡等），且总价值 < 5000 元；
3. 奖品信息过少、无法估算价值，且不属于第 3 条中的高价值知名品牌；
4. 只有参与奖/安慰奖/阳光普照奖等低价值奖品。

注意：
- 数量不单独构成大奖：低价奖品即使数量很多，也只按总价值判断；
- 参与人数只作活动规模参考，不直接影响判定；
- 只使用输入中出现的奖品，不要臆造；
- 「100 Q币 ×10」按总面值 1000 元估算；「RTX 5070 显卡 ×1」按市场价约 4500 元估算。

输出要求：
- is_grand_prize: true / false
- judge_reason: 一句中文理由，必须包含估算依据（引用单价、总价值、数量，或明确写「信息不足」）。

正例：
输入：
抽奖类型：官方/转发抽奖（business_type=1）
参与人数：2474
一等奖：七彩虹 RTX 5070显卡 ×1
二等奖：雷蛇 毒蝰V4Pro 鼠标 ×2
三等奖：100 Q币 ×10
输出：is_grand_prize=true，judge_reason="一等奖 RTX 5070 显卡单价约 4500 元 ≥ 2000 元，总价值约 7500 元 ≥ 5000 元"

反例：
输入：
一等奖：亚克力立牌 ×5
二等奖：徽章 ×10
三等奖：5 Q币 ×20
输出：is_grand_prize=false，judge_reason="均为低价周边与小额 Q 币，总价值约 300 元 < 5000 元\""""


def _build_system_prompt(pub_time: datetime | None) -> str:
    """构建系统提示词，可选附加动态发布时间作为时间参考"""
    if pub_time:
        return (
            _COMMON_LOTTERY_SYSTEM_PROMPT
            + f"\n\n发布时间：{pub_time.strftime('%Y-%m-%d')}，开奖时间应不早于此时间。"
        )
    return _COMMON_LOTTERY_SYSTEM_PROMPT


def _preprocess_text(dyn_content: str) -> str:
    """文本预处理：去除链接、繁体转简体"""
    text = re.sub(r"https?://[^\s\u4e00-\u9fff]*", "", dyn_content)
    return _t2s_converter.convert(text)


# ================================================================
# 结构化输出容错解析
# ================================================================
# 背景：模型（尤其是不支持 json_schema/tool-calling 的免费上游）经常返回
# 「非标准 JSON」，被 langchain 反序列化后由 pydantic 抛 ValidationError，
# 导致一次本可挽救的调用被整体判失败。生产日志中出现过的形态：
#   1. ```json {...} ``` 代码围栏包裹的合法 JSON
#   2. 直接返回裸布尔（false / **false**），而不是对象
#   3. thinking 模型的 <think>...</think> 思考过程与 JSON 混排
#   4. 纯自然语言（无法修复，仍交由上层切换下一个 LLM）
# 这里只做「本地文本修复」，不额外消耗 token，也不改变原有调用方式。

# 完整的思考块（含 closing tag）
_THINK_BLOCK_RE = re.compile(r"<think(?:ing)?>.*?</think(?:ing)?>", re.S | re.I)
# 只有 closing tag 的截断形态（开头的思考内容整体丢弃）
_OPEN_THINK_RE = re.compile(r"^.*?</think(?:ing)?>", re.S | re.I)
# Markdown 代码围栏
_CODE_FENCE_RE = re.compile(r"```(?:json)?\s*(.*?)\s*```", re.S | re.I)
# 强调形态的布尔（如 **false** / `true` / *false*）
_EMPH_BOOL_RE = re.compile(r"(?:\*\*|__|`)\s*(true|false)\s*(?:\*\*|__|`)", re.I)
# 整段就是一个布尔（允许前后有引号/标点等装饰）
_STRICT_BOOL_RE = re.compile(
    r'^[\s"`*_.。，,!！?？]*(true|false)[\s"`*_.。，,!！?？]*$', re.I
)


def _extract_json_object(text: str) -> str | None:
    """截取文本中第一个花括号配对的 JSON 对象片段（跳过字符串内的花括号）"""
    start = text.find("{")
    if start < 0:
        return None
    depth = 0
    in_str = False
    escaped = False
    for idx in range(start, len(text)):
        char = text[idx]
        if in_str:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_str = False
            continue
        if char == '"':
            in_str = True
        elif char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return text[start : idx + 1]
    return None


def _build_model_from_scalar_bool(value: bool, result_model: type[_TResult]):
    """把裸布尔映射到模型里唯一的布尔字段。

    允许模型额外带「有默认值」的非布尔字段（如官方判定结果的 judge_reason），
    仅当恰有一个布尔字段且其余字段都有默认值时才映射；
    多布尔字段模型（如 PrizeExtractResult）直接放弃，避免猜错语义。
    """
    fields = result_model.model_fields
    bool_fields = [
        (name, info) for name, info in fields.items() if info.annotation is bool
    ]
    if len(bool_fields) != 1:
        return None
    name, _ = bool_fields[0]
    if any(
        info.is_required()
        for info in fields.values()
        if info.annotation is not bool
    ):
        return None
    try:
        return result_model.model_validate({name: value})
    except ValidationError:
        return None


def _strip_llm_wrappers(raw: str) -> str:
    """解析前剥离 thinking 模型的思考块与 Markdown 代码围栏。

    部分免费上游即使传了 ``enable_thinking=False``，仍返回
    ``<think>…</think>\\n```json\\n{…}\\n``` `` 这类文本；直接 ``json.loads``
    会抛 ``JSONDecodeError``（不是 ``ValidationError``），一条消息会串行试完
    所有 LLM 再退避重试，吞吐因此塌陷。这里统一在解析**之前**做文本清洗：
    先去掉完整/截断的 think 块，再取代码围栏内的内容。
    """
    text = _THINK_BLOCK_RE.sub(" ", raw)
    # 只剩 closing tag 的截断形态：开头整段思考内容丢弃
    if "</think" in text.lower():
        text = _OPEN_THINK_RE.sub(" ", text)
    fenced = _CODE_FENCE_RE.search(text)
    if fenced:
        text = fenced.group(1)
    return text.strip()


def _parse_llm_result_text(
    raw: str, result_model: type[_TResult]
) -> _TResult | None:
    """把模型返回文本「先清洗、再 json 解析、再按 pydantic 校验」。

    兼容四种形态：围栏/思考块包裹的 JSON 对象、混排文本里的第一个 JSON 对象、
    裸布尔（含 ``**false**`` 等强调形态）、单布尔字段模型的结果。
    无法解析返回 None，由调用方换下一个 LLM。
    """
    text = _strip_llm_wrappers(raw)
    if not text:
        return None

    for candidate in (text, _extract_json_object(text)):
        if not candidate:
            continue
        try:
            payload = json.loads(candidate)
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(payload, bool):
            return _build_model_from_scalar_bool(payload, result_model)
        if isinstance(payload, dict):
            # 防止把无关的 JSON（如 ``{}`` / ``{"error": ...}``）当成
            # 「全字段默认值」结果悄悄写库；至少要命中一个目标模型字段。
            if not any(key in result_model.model_fields for key in payload):
                continue
            try:
                return result_model.model_validate(payload)
            except ValidationError:
                continue

    # 裸布尔的变体：模型以强调/独立成句的方式给出（如 **false**）。
    # 刻意不做「全文扫描 true/false」的宽松兜底：自然语言/代码里的
    # true/false 未必是判定结论，宽松匹配可能悄悄写入错误结论。
    for pattern in (_EMPH_BOOL_RE, _STRICT_BOOL_RE):
        bool_match = pattern.search(text)
        if bool_match:
            return _build_model_from_scalar_bool(
                bool_match.group(1).lower() == "true", result_model
            )
    return None


def _raw_text_candidates(
    raw_msg: object, parsing_error: BaseException | None
) -> list[str]:
    """从 langchain 的 ``raw`` 返回里收集可能携带 JSON 的文本片段。

    ``include_raw=True`` 时解析失败返回 ``{raw, parsed=None, parsing_error}``：
    JSON 可能在 ``AIMessage.content``（str / 多模态块）、``additional_kwargs``
    里未解析的 tool_calls 参数、或解析异常的文本里。
    """
    candidates: list[str] = []
    content = getattr(raw_msg, "content", None)
    if isinstance(content, str):
        candidates.append(content)
    elif isinstance(content, list):
        for block in content:
            if isinstance(block, str):
                candidates.append(block)
            elif isinstance(block, dict):
                block_text = block.get("text")
                if isinstance(block_text, str):
                    candidates.append(block_text)
    additional_kwargs = getattr(raw_msg, "additional_kwargs", None)
    if isinstance(additional_kwargs, dict):
        for tool_call in additional_kwargs.get("tool_calls") or []:
            if not isinstance(tool_call, dict):
                continue
            function = tool_call.get("function") or {}
            args = function.get("arguments") if isinstance(function, dict) else None
            if isinstance(args, str):
                candidates.append(args)
    if parsing_error is not None:
        candidates.append(str(parsing_error))
    return [candidate for candidate in candidates if candidate and candidate.strip()]


def _json_invalid_retry(
    exc: ValidationError, result_model: type[_TResult]
) -> _TResult | None:
    """``json_invalid`` 专用的一次重试：从原始输出里**提取 JSON 片段**再解析。

    线上 54 次/天的 ``Invalid JSON: expected value at line 1 column 1`` 有两类：

    1. 「JSON 外面包了说明文字 / 代码围栏 / 思考块」——本地抠出 ``{...}`` 就能救回来；
    2. 「模型直接答了一段自然语言」（如 ``'虎炮抱枕目前市面...好帮你精准找。'``）——
       没有可提取的片段，这里只记一行 warning 并返回 None，由上层换下一个模型，
       **不再对同一个模型重复问一遍**（那只会白白多一次请求）。

    返回 None 表示「无法本地修复」。
    """
    errors = exc.errors()
    if not errors:
        return None
    first = errors[0]
    if first.get("type") != "json_invalid":
        return None
    raw = first.get("input")
    if not isinstance(raw, str) or not raw.strip():
        return None
    fragment = _extract_json_object(raw)
    if fragment is None:
        # 自然语言输出：没有 JSON 片段可提取，交给上层换模型
        logger.warning(
            f"event=llm_output_not_json model={result_model.__name__} "
            f"input_len={len(raw)} input={mask_text(raw)[:120]!r}（无 JSON 片段，换下一个模型）"
        )
        return None
    repaired = _parse_llm_result_text(fragment, result_model)
    if repaired is not None:
        logger.warning(
            f"event=llm_json_fragment_recovered model={result_model.__name__} "
            f"（从混排文本中提取 JSON 片段后解析成功）"
        )
    return repaired


def _repair_structured_output(
    exc: BaseException, result_model: type[_TResult]
) -> _TResult | None:
    """尽力把模型返回的非标准输出修复成 result_model 实例；无法修复返回 None。

    仅处理 ValidationError，且只处理作用在模型根上的校验错误（loc 为空），
    因为这类错误才携带「模型原始返回」本身；解析逻辑与解析前置清洗共用。
    """
    if not isinstance(exc, ValidationError):
        return None
    # json_invalid（结构化输出直接不是 JSON）先走「提取片段重试」这条明确路径
    json_repaired = _json_invalid_retry(exc, result_model)
    if json_repaired is not None:
        return json_repaired
    errors = exc.errors()
    if not errors or errors[0].get("loc"):
        return None
    raw = errors[0].get("input")

    # 模型直接把单布尔字段的结果返回成 true/false
    if isinstance(raw, bool):
        return _build_model_from_scalar_bool(raw, result_model)
    if not isinstance(raw, str):
        return None
    return _parse_llm_result_text(raw, result_model)


# ================================================================
# 核心提取逻辑（共享）
# ================================================================


async def _push_no_llm_configured_error(exc: Exception) -> None:
    """未配置任何云端 LLM 时推送告警（「全都不能用」的终态之一）。

    只有两种「全都不能用了」才推送（见计划书第 10 节）：
    1. 全部槽位因不可恢复错误被删除（``_push_all_llms_disabled_error``）；
    2. 未配置任何云端 LLM（本函数）。

    单轮失败、部分不可用、以及冷却期（cooling / quota_wait / suspended）
    **一律不推送**，避免对「会自己好」的情况刷告警。
    另外按进程节流：N 个消费者同时撞上「没配置」时只推一次，避免告警风暴。
    """
    if not _no_config_push_throttle.allow():
        return
    try:
        await a_push_error(
            subject="云端LLM未配置（抽奖判断已中断）",
            content=(
                "当前未配置任何云端 LLM（llm_apis 为空），抽奖判断（含大奖判断）已中断，"
                "不会跳过保存，需补回 llm_apis 配置后才能恢复。\n"
                f"错误类型：{type(exc).__name__}\n"
                f"错误信息：{exc}\n"
                f"错误堆栈：\n{traceback.format_exc()}"
            ),
        )
    except Exception as push_err:
        log_push_failure(
            logger,
            channel="message-service",
            msg_id="-",
            title="云端LLM未配置（抽奖判断已中断）",
            err=push_err,
        )


def _describe_disabled_llms() -> str:
    """列出当前不可用/已删除的模型清单（模型名 + 状态 + 原因），用于告警内容"""
    try:
        stats = get_llm_stats()
    except Exception as e:  # 统计不可用不应影响告警本身
        return f"（获取槽位明细失败：{type(e).__name__}: {e}）"
    unavailable = [item for item in stats if not item.get("available")]
    if not unavailable:
        return "（当前未记录到不可用实例）"
    lines = [
        f"- {item.get('model')} @ {item.get('base_url')}："
        f"{item.get('state')}（{item.get('reason')}）"
        for item in unavailable
    ]
    return "不可用槽位：\n" + "\n".join(lines)


def _describe_removed_llms() -> str:
    """列出已被删除的槽位（不可恢复错误的处置痕迹）"""
    removed = get_removed_llm_records()
    if not removed:
        return "（本次运行未删除任何槽位）"
    lines = [
        f"- {record.model_name} @ {record.base_url}：{record.reason}"
        for record in removed
    ]
    return "本次运行已删除的槽位（不可恢复错误）：\n" + "\n".join(lines)


def _resume_wait(resume_at: float | None) -> float:
    """按「最近自动恢复时间」算出本机应等待多久（封顶 _RETRY_MAX_DELAY）"""
    if resume_at is None:
        return float(_RETRY_BASE_DELAY)
    return min(max(1.0, resume_at - time.time()), float(_RETRY_MAX_DELAY))


async def _await_slot_available(llm: ChatOpenAI, max_wait: float | None) -> None:
    """调用方指定的 LLM 不可用时按健康状态处理，保证返回时它可用（或抛出让上层处理）。

    仅在调用方显式传入 ``chat_openai_client``（如手搓客户端的脚本）时用到；
    MQ 消费路径不传，由 ``get_all_free_llms`` 内部逐个尝试可用实例。

    - 已删除（不可恢复错误）→ 立刻抛 :class:`AllLLMsDisabledError`，必须换一个；
    - 冷却中且剩余冷却时间在 ``max_wait`` 预算内 → 就地睡到冷却结束（「休息一会儿再用」）；
    - 冷却中但等不起（超预算，例如「今日额度」要等次日）→ 抛
      :class:`AllLLMsCoolingError`，由上层换一个 / 把消息交还队列重投。

    非 :class:`TrackedChatOpenAI`（例如脚本里手搓的 ChatOpenAI）没有健康状态，视为可用。
    """
    if not isinstance(llm, TrackedChatOpenAI):
        return
    health = llm.stats.health
    if health.available:
        return
    if health.removed:
        raise AllLLMsDisabledError(
            f"指定的 LLM 槽位已因不可恢复错误被删除（{health.reason}），需要换一个槽位重试"
        )
    delay = health.resume_delay()
    if delay is not None and (max_wait is None or delay <= max_wait):
        logger.warning(
            f"锁定的 LLM 槽位处于 {health.state.value} 状态，"
            f"{delay:.0f}s 后自动恢复，就地等待再试（原因：{health.reason}）"
        )
        # +1s 抵消时间流逝带来的边界误差，确保醒来时冷却确实已到期
        await asyncio.sleep(delay + 1.0)
        if llm.available:
            return
    raise AllLLMsCoolingError(
        f"指定的 LLM 槽位处于 {health.state.value} 状态（{health.reason}），"
        f"需等待 {0.0 if delay is None else delay:.0f}s 超出本轮预算，需要换槽位或稍后重试",
        resume_at=health.resume_at,
    )


async def _push_all_llms_disabled_error(exc: Exception) -> None:
    """全部云端 LLM 均已删除时推送告警（经 message-service 推到 pushplus）。

    这是「全都不能用」的不可恢复终态：不可恢复错误（鉴权失败 / 模型下线 / 模型不存在）
    会让该条配置被**直接删除**，本次不会再重试，只能在补回 llm_apis 配置后恢复，
    因此单独告警。与之相对，冷却中的槽位会自己好，**不推送**。
    按进程节流：所有消费者同时撞上「全部 REMOVED」时只推一次，避免告警风暴。
    """
    if not _disabled_push_throttle.allow():
        return
    try:
        await a_push_error(
            subject="云端LLM全部不可用（抽奖判断已中断）",
            content=(
                "所有云端 LLM 均已因不可恢复错误（鉴权失败 / 模型下线 / 模型不存在）"
                "被删除配置，抽奖判断（含大奖判断）本次不再重试，"
                "需补回 llm_apis 配置后才能恢复。\n"
                f"{_describe_removed_llms()}\n"
                f"{_describe_disabled_llms()}\n"
                f"错误信息：{exc}"
            ),
        )
    except Exception as push_err:
        log_push_failure(
            logger,
            channel="message-service",
            msg_id="-",
            title="云端LLM全部不可用（抽奖判断已中断）",
            err=push_err,
        )


async def _do_extract(
    *,
    dyn_content: str,
    dyn_publish_time: datetime | None = None,
    chat_openai_client: ChatOpenAI | None = None,
    result_model: type[_TResult],
    system_prompt: str | None = None,
    max_wait: float | None = None,
) -> PrizeExtractResp[_TResult]:
    """一次性提取抽奖相关信息（内部共享实现）

    仅使用云端 LLM 进行抽奖判断，不再使用本地大模型，也不做任何回退（正则/SVM 等）。
    槽位不可用时按健康状态分流：

    - 全部已删除（不可恢复错误）→ ``AllLLMsDisabledError``（不可恢复）；
    - 全部冷却中（限流 / 今日额度 / 欠费 / 连续失败）→ ``AllLLMsCoolingError``，
      睡到最近一个槽位的自动恢复时间再继续；
    - 未配置任何 LLM → ``RuntimeError``。

    三种都是 RuntimeError 子类，调用方按类型决定「继续等」还是「放弃并告警」。

    推送策略（计划书第 10 节）：**只有「全都不能用了」才推送** ——
    全部槽位被删除（不可恢复）与未配置任何 LLM；冷却期（cooling / quota_wait /
    suspended）与「单轮失败但槽位仍健康」都不推送（会自己好，只记本地日志）。

    result_model / system_prompt 由调用方决定：
      - 普通/预约抽奖 → PrizeExtractResult + 完整提示词
      - 官方/充电抽奖 → OfficialPrizeExtractResult + 仅大奖提示词

    Args:
        max_wait: 本次调用允许阻塞的最长等待（秒），来自 MQ 消费侧的「消息确认超时预算」。
            冷却等待超过它时不睡掉预算，直接抛出交给上层换槽位 / 把消息交还队列重投；
            ``None`` 表示不设上界（脚本等非 MQ 场景）。
    """
    start_ts = time.time()
    if not dyn_content or not dyn_content.strip():
        return PrizeExtractResp(
            dyn_content=dyn_content,
            consume_time=time.time() - start_ts,
            result=result_model(),
        )

    text = _preprocess_text(dyn_content)
    if not text:
        return PrizeExtractResp(
            dyn_content=text,
            consume_time=time.time() - start_ts,
            result=result_model(),
        )
    # 全部 LLM 均失败时采用等比退避重试：等待时间按等比数列递增，
    # 到 _RETRY_MAX_DELAY 后维持上限；最多 _MAX_RETRY_ROUNDS 轮，
    # 超过后抛错把消息交还队列（不“放弃并跳过保存”，也不无限空转）。
    # （示例序列：10s → 20s → 40s → ... → 300s）
    last_err: Exception | None = None
    retry_delay = _RETRY_BASE_DELAY
    retry_round = 0
    while True:
        if retry_round >= _MAX_RETRY_ROUNDS:
            # 不再无限重试：让 MQ 消费侧释放锁并把消息交还队列，
            # 由下一个消费者以新预算重新开始（ack/nack 不丢消息语义不变）。
            raise AllLLMsCoolingError(
                f"连续 {retry_round} 轮未取得可用 LLM 或提取失败，"
                f"交还消息稍后重试（最近错误：{type(last_err).__name__}: {last_err}）",
                resume_at=None,
            )
        retry_round += 1
        if chat_openai_client:
            # 调用方显式指定了客户端：只用它，不再遍历其他实例。
            # 它不可用时按状态处理，让上层换一个 / 等冷却结束：
            #   - removed（不可恢复，配置已删除）→ AllLLMsDisabledError
            #   - cooling / quota_wait / suspended 且冷却在预算内 → 就地等到恢复
            #   - 冷却超出预算 → AllLLMsCoolingError（交给上层换一个 / 交还消息重投）
            await _await_slot_available(chat_openai_client, max_wait)
            all_llms = [chat_openai_client]
        else:
            try:
                # 每轮都重新取实例列表：已删除与冷却中的槽位都不会返回，
                # 不会拿着旧快照对死槽位无限退避重试。
                all_llms = get_all_free_llms()
            except AllLLMsDisabledError as e:
                # 全部槽位已删除：不可恢复，发送告警（pushplus）后直接抛出
                await _push_all_llms_disabled_error(e)
                raise
            except AllLLMsCoolingError as e:
                # 全部槽位在冷却中（限流 / 今日额度 / 欠费）：可自动恢复。
                # 冷却期内**不推送告警**（只是「等一等」，不是「坏了」），只留日志。
                wait = _resume_wait(e.resume_at)
                if max_wait is not None and wait > max_wait:
                    # 需要的等待超过本轮预算：不在这里把预算睡掉，
                    # 抛出交给上层（MQ 消费者会释放锁并把消息交还队列重投）
                    if _cooling_log_throttle.allow():
                        logger.warning(
                            f"全部云端 LLM 均在冷却中，需等待 {wait:.0f}s "
                            f"超出本轮剩余预算 {max_wait:.0f}s，交还消息稍后重试：{e}"
                        )
                    raise
                if _cooling_log_throttle.allow():
                    logger.warning(
                        f"全部云端 LLM 均在冷却中，{wait:.0f}s 后"
                        f"（最近自动恢复时间）继续重试：{e}"
                    )
                await asyncio.sleep(wait)
                continue
            except RuntimeError as e:
                # 未配置任何云端 LLM：全都不能用，推送后直接抛错（不回退）
                await _push_no_llm_configured_error(e)
                raise
        # 本轮各槽位的失败摘要（合并成 1 条 WARNING，不逐槽位打 ERROR）
        slot_errors: list[str] = []
        for idx, llm in enumerate(all_llms):
            # 统计层实例：bind() 之后拿到的是 RunnableBinding，但最终仍会委托到它
            tracked_llm = llm if isinstance(llm, TrackedChatOpenAI) else None
            llm = llm.bind(
                **SamplingPreset.TEXT_NON_THINKING.to_kwargs(num_predict=256)
            )
            try:
                msg_content = system_prompt or _build_system_prompt(dyn_publish_time)
                # include_raw=True：解析失败时仍能拿到模型原始文本，由
                # _parse_llm_result_text 先剥离 <think> / ```json 围栏再解析。
                # 否则 thinking 模型的一次格式问题会串行试完全部 LLM，
                # 再进入等比退避，整条队列的吞吐被拖垮。
                structured_llm = llm.with_structured_output(
                    result_model, include_raw=True
                )
                messages = [
                    {"role": "system", "content": msg_content},
                    {"role": "user", "content": text},
                ]
                llm_resp = await structured_llm.ainvoke(
                    messages,
                    extra_body={
                        "chat_template_kwargs": {"enable_thinking": False},
                        "thinking": {"type": "disabled"},
                    },
                )
                parsed = (
                    llm_resp.get("parsed") if isinstance(llm_resp, dict) else llm_resp
                )
                if isinstance(parsed, result_model):
                    result = parsed
                else:
                    raw_msg = (
                        llm_resp.get("raw") if isinstance(llm_resp, dict) else None
                    )
                    parsing_error = (
                        llm_resp.get("parsing_error")
                        if isinstance(llm_resp, dict)
                        else None
                    )
                    repaired: _TResult | None = None
                    for candidate in _raw_text_candidates(raw_msg, parsing_error):
                        repaired = _parse_llm_result_text(candidate, result_model)
                        if repaired is not None:
                            break
                    if repaired is None:
                        if isinstance(parsing_error, BaseException):
                            raise parsing_error
                        raise ValueError(
                            f"LLM 返回无法解析为 {result_model.__name__}: {llm_resp!r}"
                        )
                    # 模型其实有返回、只是格式不合规：统计层若按失败记过则回滚，
                    # 避免 consecutive_failures 只增不减把槽位推进冷却。
                    recovered = (
                        tracked_llm.stats.record_recovered()
                        if tracked_llm is not None
                        else False
                    )
                    logger.warning(
                        f"免费 LLM [{idx + 1}/{len(all_llms)}] 输出含思考块/代码围栏，"
                        f"剥离后已解析采用"
                        f"{'（该次失败已回滚为成功）' if recovered else ''}: {repaired}"
                    )
                    result = repaired
                logger.info(
                    f"免费 LLM [{idx + 1}/{len(all_llms)}] 提取抽奖信息结果: {result}"
                )
                return PrizeExtractResp(
                    dyn_content=text,
                    consume_time=time.time() - start_ts,
                    result=result,
                )
            except Exception as e:
                # 结构化解析失败时先尝试本地修复（围栏 / 裸布尔 / 思考块等），
                # 修复成功则直接采用，避免一次本可挽救的调用被整体判失败
                repaired = _repair_structured_output(e, result_model)
                if repaired is not None:
                    # 这次调用其实成功了：模型有返回、只是格式不合规。统计层却已经按
                    # 失败记了一笔（解析异常穿过它的 ainvoke），必须回滚 —— 否则
                    # consecutive_failures 只增不减，连续几次就把它推进冷却，
                    # 成功率还永远停在 0。解析发生在统计埋点之外时回滚返回 False，
                    # 那次调用本来就被记成成功，不会重复计数。
                    recovered = (
                        tracked_llm.stats.record_recovered()
                        if tracked_llm is not None
                        else False
                    )
                    logger.warning(
                        f"免费 LLM [{idx + 1}/{len(all_llms)}] 输出格式不合规"
                        f"（{type(e).__name__}），已本地修复后采用"
                        f"{'（该次失败已回滚为成功）' if recovered else ''}: {repaired}"
                    )
                    return PrizeExtractResp(
                        dyn_content=text,
                        consume_time=time.time() - start_ts,
                        result=repaired,
                    )
                # 明细降 debug：6 个槽位各打一条 ERROR，故障期会按「动态数 × 槽位数」
                # 线性放大（2026-12-03 日志洪峰）。整轮失败后合并成 1 条 WARNING。
                slot_errors.append(f"[{idx + 1}] {_llm_error_brief(e)}")
                logger.debug(
                    f"免费 LLM [{idx + 1}/{len(all_llms)}] 抽奖判断失败"
                    f"（{type(e).__name__}: {e}），尝试下一个"
                )
                last_err = e
                continue

        # 本轮所有 LLM 均失败：
        # - 调用方指定的客户端本轮失败后被状态机判为「不可用」→ 立刻抛出，交给上层
        #   换一个 / 等冷却，不再对着一个正在冷却的实例按等比退避空转；
        # - 槽位仍健康（只是单次瞬时失败，未达冷却阈值）→ 按等比退避重试。
        # 两种都**不推送告警**：槽位没坏（未达冷却阈值）或冷却会自己好，
        # 只有「全都不能用了」（全部删除 / 未配置）才推送（见计划书第 10 节）。
        if chat_openai_client is not None:
            await _await_slot_available(chat_openai_client, max_wait)
        # 一条动态的 N 次槽位失败合并成 1 条 WARNING（含各槽位错误码汇总）：
        # 逐槽位 ERROR 在故障期等于「动态数 × 槽位数」条日志。
        if slot_errors:
            logger.warning(
                f"本轮 {len(all_llms)} 个免费 LLM 均失败（第 {retry_round}/"
                f"{_MAX_RETRY_ROUNDS} 轮，{retry_delay}s 后按等比退避重试）："
                + "; ".join(slot_errors)
            )
            slot_errors = []
        await asyncio.sleep(retry_delay)
        retry_delay = min(retry_delay * _RETRY_DELAY_FACTOR, _RETRY_MAX_DELAY)


# ================================================================
# 公开入口 — 分别对应 biliopusdb / dyndetail 的 t_lot_extra_info 需求
# ================================================================


async def extract_prize_info_for_biliopusdb(
    *,
    dyn_content: str,
    dyn_publish_time: datetime | None = None,
    chat_openai_client: ChatOpenAI | None = None,
    max_wait: float | None = None,
) -> PrizeExtractResp[PrizeExtractResult]:
    """
    面向 biliopusdb (普通抽奖动态) 的抽奖信息提取。

    返回的 PrizeExtractResult 包含完整字段:
      - prize_names, lottery_time → 用于 t_lot_extra_info 表缓存
      - is_lot, need_repost, required_topic_text → 用于抽奖判断
      - is_grand_prize → 用于 t_lot_extra_info (ref_id + lot_type='common')
      - chat_openai_client -> 支持传入自定义的客户端来执行操作
      - max_wait -> 允许阻塞的最长等待（秒），MQ 消费侧传入「消息确认超时预算」的剩余时间
    调用方通常进一步通过 SqlHelper.save_extra_info() 统一入库（含 prize_names / lottery_time）。
    仅使用云端 LLM；当所有云端 LLM 均失败时直接抛出 RuntimeError，
    不提供回退，由调用方跳过保存（留空待手动脚本 judge_grand_prize 回填）。
    """
    # 全局并发闸：冷却等待也圈在里面，避免 N 个在途消息同时醒来抢 LLM / 刷日志
    async with _get_extract_semaphore():
        return await _do_extract(
            dyn_content=dyn_content,
            dyn_publish_time=dyn_publish_time,
            chat_openai_client=chat_openai_client,
            result_model=PrizeExtractResult,
            max_wait=max_wait,
        )


async def extract_prize_info_for_lotdata(
    *,
    dyn_content: str,
    chat_openai_client: ChatOpenAI | None = None,
    max_wait: float | None = None,
) -> PrizeExtractResp[OfficialPrizeExtractResult]:
    """
    面向 dyndetail (官方/充电抽奖) 的抽奖信息提取。

    官方抽奖的抽奖方式已由 lottery_type 固定，无需用大模型提取 is_lot /
    need_comment / need_repost，也无需落库，因此 result 仅含 is_grand_prize
    与 judge_reason（判定理由），用于 t_lot_extra_info (lottery_id 关联 lotdata)。

    dyn_content 应为 build_official_lottery_text() 拼装的完整输入
    （抽奖类型 + 参与人数 + 各档奖品名与数量），不要只传三个奖品名。

    调用方通常通过 grpc_sql_helper.save_extra_info() 入库，并同时写入
    judge_version / input_hash，供「prompt 或输入升级后自动重判」使用。
    仅使用云端 LLM；当所有云端 LLM 均失败时直接抛出 RuntimeError，
    不提供回退，由调用方跳过保存（留空待手动脚本 judge_grand_prize 回填）。
    """
    # 与普通抽奖共用同一把进程级并发闸（两条 MQ 队列一起限流）
    async with _get_extract_semaphore():
        return await _do_extract(
            dyn_content=dyn_content,
            dyn_publish_time=None,  # 官方抽奖不传发布时间
            chat_openai_client=chat_openai_client,
            result_model=OfficialPrizeExtractResult,
            system_prompt=_OFFICIAL_SYSTEM_PROMPT,
            max_wait=max_wait,
        )


if __name__ == "__main__":

    async def _test():
        text = """准备开韩国文学的坑了！大家有没有好看的韩国小说推荐？视频来源：
书：《明亮的夜晚》（译者：叶蕾；出版社：台海出版社；出品方: 磨铁·大鱼读品）；《对我无害之人》（译者：徐丽红；出版社：中国友谊出版公司；出品方: 磨铁·大鱼读品）；《福柯读本》（作者/译者：米歇尔·福柯 / 汪民安；出版社：北京大学出版社；丛书: 培文读本丛书）；《第二性》（译者：郑克鲁；出版社：上海译文出版社；丛书: 西蒙娜·德·波伏瓦系列）。部分文案由译林出版社编辑老师提供；图片来自于网络，部分图片来自于上述参考书目。

电影：《82年生的金智英 82년생 김지영 (2019)》、《悲伤崔恩荣：消解父权，如何祛魅、僭越、割裂观念歧视？自我存在感与可能性，痛苦与新生…《明亮的夜晚》（首先我没看过这边书）观看时脑子里一直是歌德曾经说过的那句“我可以确保正直，但不能保证没有偏见。”文中主人公的遭遇是否就是正直的离席导致偏见的过度纵横。从三代人的视角来看，作为受害者的女性始终受到社会偏见的影响，都处在一种不正直的权力约束下，也即因社会关系网中每一个人的“失智”导致了受害者的人生悲剧。up于视频3min左右处抛出的一系列性别疑惑，主观上我认为是对“正直”问题的思索以及随后对自我存在意义和自性的探寻。4min处则是up认为的本文对“正直”作出的两大呼唤（另一个在下面）：对男性祛魅，对人际关系祛魅。只有祛魅之后才有正直可言，而正直的指引能将所谓偏见归束在一个不那么僭越乃至伤害他人的位置。
    让我意想不到的是，在最后还有一组更深的向内探寻自性的过程，更多地从羞耻感着笔，从对自己的欺瞒着笔，把自己的天真和幻象剖开，认真地和自己的困厄相联系。这一点和《没有人给他写信的上校》中那个上校完全不同，然而最开始的欺骗是相通的：一个选择抓住缥缈的斗鸡大赛作为活下去的新希望，一个选择投奔本就不是真实的爱着的新家庭。欺骗引发的必然结果是二者同样惨淡的终局：“那我们这些天吃什么呢？”“吃屎！”；“他对我来说真的是有意义又有分量的人吗？”“在知道他有外遇之前，我眞的像一直以来坚信的那样没有那么痛苦，也没有那么病态吗? 我想通过和他结婚逃避自己存在的问题和具有的可能性。”
    “不能保证没有偏见”，就是个人对自己的部分行为没有正确认知，或者已经意识到问题所在却有意逃避，都将在随后引发“欺瞒”，因此不能保证个人无偏见。无论是意识到还是没意识到，无意义的希望本身就是一种欺瞒，两个人都因为羞耻感，因为面子，失去了方方面面而言都更加重要的东西。这一点上，“正直”不能解决羞耻感的问题，因为正直能解决是更加广泛的社会性问题，而不能处理好自性这一更加内化的问题。而作者给出了自己的答复：对羞耻感除魅。在最后以一种托马斯泰式的自我心理剖析，直接点出韩国人在自性方面，尤其是羞耻感方面的问题，解决正直无法解决的问题。
    而根据韩国情况，“正直”能做到的东西需要更大的力量，需要政府能力的全方位进步，这除了（）基本难以实现。然而本文重在提供了一种新出路，完善自性，自我接纳，独立成长，在更加小处，抚青萍而后起微澜，我认为这才是这本书好的地方（第一部分）

非常感谢小伙伴的长评，很棒很棒！！！这期视频会因为你的长评而更有意义（更重要的是你看到了视频最后，发现了我提出羞耻感祛魅这个观点，而不是只看到了视频里性别处境、男女地位等浮于表面的话题）。对了，先说一下《明亮的夜晚》这本书在豆瓣上的评分：9.0，超过2万5千人的给出了评价，还能有9分这样的高分，相当了不起，所以你说你还没看这本书——可以看一下，很值得！

不得不说，你看完你的评论我就知道你基本理解了本期视频及文案想要表达的内容，那么就就着视频尾部的“羞耻感祛魅”这个话题延伸再分享一下看完《明亮的夜晚》时，为什么突然有了这个理解，崔恩荣在小说里几乎没有提到“羞耻感”，但那一段——“我不想经历真心实意地深爱一个人的那种撕心裂肺的痛苦。我想远离这种感情上的可能性，在不冷不热的关系中安全地生活。还有比欺骗自己更容易的事吗？离婚后我经历的痛苦时光不只是因为丈夫的欺骗，也是我欺骗自己的结果。扪心自问，其中更让我痛苦的正是我对自己的欺骗。”要留意这一段，明明女主经历了那么多不公平的事情，读者的情绪和同理心也都站到了女主那边去，这一段的出现却着实在引导读者思考女主的问题，跟着她的内心一同回顾结婚动机，也就是造成离婚局面的最初决定，然后得出“不只是丈夫的欺骗，也是我欺骗自己的结果”，这个“自省”的逻辑是很有深意的，崔恩荣为什么要这么做？为什么女主会有一个这样的表态？"""
        result = await extract_prize_info_for_biliopusdb(dyn_content=text)
        print(f"biliopusdb 提取结果: {result}")

        result2 = await extract_prize_info_for_lotdata(dyn_content=text)
        print(f"lotdata 提取结果: {result2}")

    async def _to_csv():
        import csv
        from Service.GetOthersLotDyn.Sql.sql_helper import SqlHelper
        from Service.GetOthersLotDyn.Sql.models import TLotdyninfo
        from pandas import DataFrame
        from sqlalchemy import select, func

        async with SqlHelper.async_session() as session:
            sql = (
                select(TLotdyninfo)
                .where(TLotdyninfo.officialLotType.isnot(None))
                .order_by(func.char_length(TLotdyninfo.dynContent).desc())
                .limit(10)
            )
            res = await session.execute(sql)
            da: list[TLotdyninfo] = res.scalars().all()
        prize_extract_results = []
        for d in da:
            result = await extract_prize_info_for_biliopusdb(
                dyn_content=d.dynContent,
                dyn_publish_time=d.pubTime,
            )
            prize_extract_results.append(result)
        pd = DataFrame([r.model_dump() for r in prize_extract_results])
        pd.to_csv(
            "dyn_content_result.csv",
            index=False,
            encoding="utf-8",
            quoting=csv.QUOTE_NONNUMERIC,
        )

    asyncio.run(_test())
