import hashlib
import time
import urllib.parse
import uuid
from typing import Callable

from CONFIG import CONFIG
from log.base_log import bapi_log
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    CaptchaServiceUnavailableError,
    CaptchaUnresolvableError,
    ProxyRetryBudgetExhausted,
    Request352Error,
    Request412Error,
    RequestKnownError,
    RequestProxyDeadError,
    RequestProxyResponseError,
    RequestProxyUnavailableError,
)
from Service.GrpcModule.Grpc.Bapi.Constants import APP_KEY, APP_SEC
from Utils.通用.LogAggregator import LogAggregator, LogDecision
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.RequestConf import RequestConf, RequestRetryPolicy
from Utils.代理.mdoel.request_context import (
    begin_retry_round,
    bind_request_budget,
    report_pool_failure,
    reset_request_budget,
    resolve_tier,
    retry_sleep,
    set_proxy_tier,
)


def appsign(params: dict, appkey=APP_KEY, appsec=APP_SEC) -> dict:
    """
    为请求参数进行 APP 签名
    """
    params.update({"appkey": appkey})
    params = dict(sorted(params.items()))
    query = urllib.parse.urlencode(params)
    sign = hashlib.md5((query + appsec).encode()).hexdigest()
    params.update({"sign": sign})
    return params


def gen_trace_id() -> str:
    """
    生成 Bilibili 请求追踪 ID

    抓包格式：``<32位hex>:<后16位hex>:0:0``
    例：``18f5d24115f33f049b447e0e096abdf6:9b447e0e096abdf6:0:0``
    """
    trace_id_uid = uuid.uuid4().hex
    return f"{trace_id_uid}:{trace_id_uid[-16:]}:0:0"


#: 「已知可忽略错误」——代理 / 风控 / 上游返回体错误，按档位预算重试。
#: ``RequestProxyUnavailableError``（取不到代理）与 ``ProxyRetryBudgetExhausted``
#: 都是 ``RequestKnownError`` 的子类，这里显式列出以锁定「池级错误必须能被兜住」：
#: 池空时走本分支 → fast 耗尽降档 slow 等池子恢复；slow 也耗尽才抛出预算异常
#: （``except ProxyRetryBudgetExhausted`` 优先命中，不会在本 wrapper 内二次重试）。
_KNOWN_ERRORS = (
    RequestKnownError,
    RequestProxyUnavailableError,
    ProxyRetryBudgetExhausted,
    Request412Error,
    Request352Error,
    RequestProxyResponseError,
)

#: 普通异常（接口 -500 等业务错误）的重试次数
_DEFAULT_MAX_ERROR_RETRIES = 3

#: 故障态日志聚合：代理池抖动 / 死代理 / 验证码不可用时同一原因每个窗口只打 1 条，
#: 被抑制条数带 suppressed 输出，明细降 debug（与 grpc_api._aggregated 同口径）。
_LOG_AGG = LogAggregator()


def _aggregated(*parts: str) -> LogDecision:
    """按 ``(scope, reason...)`` 聚合的一次判定（间隔取 ``CONFIG.grpc_device``）。"""
    _LOG_AGG.interval = max(1.0, float(CONFIG.grpc_device.log_aggregate_interval_seconds))
    return _LOG_AGG.hit(*parts)


def _extract_request_conf(*args, **kwargs) -> RequestConf | None:
    """从调用参数里找 ``RequestConf``（位置参数或关键字参数均可）。"""
    conf = kwargs.get("request_conf")
    if isinstance(conf, RequestConf):
        return conf
    for arg in args:
        if isinstance(arg, RequestConf):
            return arg
    return None


def _resolve_policy(
    args: tuple, kwargs: dict, tier: ProxyTier | None
) -> tuple[ProxyTier, RequestRetryPolicy]:
    conf = _extract_request_conf(*args, **kwargs)
    effective_tier = tier or resolve_tier(conf)
    policy = conf.retry_policy if conf and conf.retry_policy else None
    if policy is None:
        policy = CONFIG.proxy_retry.policy_for(effective_tier)
    return effective_tier, policy


def _describe(err: BaseException) -> str:
    return f"{type(err).__name__}: {err}"


def request_wrapper(
    func: Callable | None = None,
    max_error_retries: int = _DEFAULT_MAX_ERROR_RETRIES,
    *,
    tier: ProxyTier | None = None,
):
    """通用请求重试装饰器（按档位分级，重试期间不占 worker 并发额度）。

    - **死代理**（代理返回非 JSON / 空 body，``RequestProxyDeadError``）：**不计入**
      档位预算、不 sleep，立即换下一条代理；连续换满
      ``PROXY_RETRY__DEAD_SWITCH_MAX_ATTEMPTS`` 条仍不可用才按池级失败收敛
      （2026-12-02：以前这类错误和慢档预算共用，单任务要等 180~250s 才失败）；
    - **已知可忽略错误**（代理失败 / 412 / 352 / 取不到代理）按 ``tier`` 的预算重试：
      * ``fast``：换 2 轮代理、每轮 3 次（共 6 次），退避 0.2~1s。预算耗尽后
        **自动降档 slow 再走一轮完整预算**（只降一次，日志打一条 ``fast→slow``），
        slow 也耗尽才抛 ``ProxyRetryBudgetExhausted`` 交回队列延迟重入队
        （历史 bug：坏代理让 20 个 worker 长期空转）；
      * ``slow``：大预算 + 指数退避封顶 60s（``PROXY_RETRY__SLOW__*``），
        允许慢慢等代理池恢复，但同样不阻塞并发。
      其中 ``RequestProxyUnavailableError.retry_after_ts > 0`` 表示「通道已知要到该时刻
      才恢复」（如专线风控冷却）：直接 fail-fast 抛预算异常并带上到期时间，
      不再用重试预算空等；
    - **其它异常**（接口返回 -500 等业务错误）最多重试 ``max_error_retries`` 次，
      仍然失败则抛出，由上层标记任务失败并跳过。

    关键：所有 sleep 都通过 ``retry_sleep`` 走「让出并发额度」的钩子
    （由爬虫 worker 注入），**不会在信号量作用域内 sleep**。
    """

    def decorator(fn: Callable) -> Callable:
        async def wrapper(*args, **kwargs):
            error_retry_count = 0
            known_error_retry_count = 0
            waited_seconds = 0.0
            # 墙钟起点：``waited_seconds`` 只累计 sleep，代理 30s 超时 × N 次不会被它挡住，
            # 所以额外用「从进入 wrapper 起的真实耗时」兜一层（与 gRPC 侧的
            # request_budget_seconds 同口径）。
            started_monotonic = time.monotonic()
            # 「代理已死 → 立即换号」的次数：独立于档位预算，不产生等待
            dead_switch_count = 0
            max_dead_switches = max(1, int(CONFIG.proxy_retry.dead_switch_max_attempts))
            # 是否发生过 fast→slow 降档：只降一次，slow 也耗尽才抛预算异常
            downgraded_from_fast = False
            effective_tier, policy = _resolve_policy(args, kwargs, tier)
            log_interval = max(1, policy.log_interval)

            while True:
                # 墙钟前置校验：必须在**发起下一次尝试之前**判断剩余预算。
                # 旧逻辑只在失败后检查 elapsed：单次请求自身耗时 30s 已经越过
                # 10s 预算时，仍会再发一次请求（日志里出现「预算 10s，已耗时 31.2s」）。
                elapsed_before = time.monotonic() - started_monotonic
                if (
                    policy.max_elapsed_seconds is not None
                    and elapsed_before >= policy.max_elapsed_seconds
                ):
                    exhausted = ProxyRetryBudgetExhausted(
                        f"{fn.__name__} 墙钟预算耗尽（{policy.max_elapsed_seconds:.1f}s），"
                        f"发起第 {known_error_retry_count + 1} 次尝试前已耗时 "
                        f"{elapsed_before:.1f}s，不再发起请求",
                        attempts=known_error_retry_count,
                    )
                    await report_pool_failure("墙钟预算耗尽（尝试前）", exhausted)
                    decision = _aggregated("bapi_budget", "exhausted_before_attempt", fn.__name__)
                    if decision.allowed:
                        bapi_log.warning(f"{exhausted} suppressed={decision.suppressed}")
                    else:
                        bapi_log.debug(f"{exhausted}（已在窗口内聚合）")
                    raise exhausted
                # 把本次尝试的剩余预算传给请求层：单次请求超时按它封顶，
                # 避免 15s 的 curl 超时把 10s 的总预算整个吃掉。
                remaining_budget = (
                    None
                    if policy.max_elapsed_seconds is None
                    else policy.max_elapsed_seconds - elapsed_before
                )
                budget_token = bind_request_budget(remaining_budget)
                try:
                    resp_dict = await fn(*args, **kwargs)
                    if known_error_retry_count:
                        decision = _aggregated("bapi_retry", "success_after_retry", fn.__name__)
                        line = (
                            f"方法：【{fn.__name__}】 在 {known_error_retry_count} 次可忽略错误重试后成功"
                            f"（tier={effective_tier.value}，累计等待 {waited_seconds:.1f}s）"
                        )
                        if decision.allowed:
                            bapi_log.warning(f"{line} suppressed={decision.suppressed}")
                        else:
                            bapi_log.debug(f"{line}（已在窗口内聚合）")
                    return resp_dict
                except CaptchaUnresolvableError:
                    # captcha 硬拒绝（code=0 但不下发 geetest）：重试同一 voucher /
                    # 同一出口没有任何意义，只会增加「恶意重试」特征，直接交回调用方。
                    raise
                except CaptchaServiceUnavailableError:
                    # 验证码服务不可用（挑战根本做不完）：在本 wrapper 里重试没有意义，
                    # 直接抛给调用方按失败处理（落失败队列 / 交回队列延迟重入队），
                    # 不消耗档位预算、也不触发代理池熔断（这不是代理的问题）。
                    raise
                except ProxyRetryBudgetExhausted:
                    # 已经在本 wrapper 内部判定过预算，绝不能再套一层无限重试
                    raise
                except RequestProxyDeadError as dead_err:
                    # 代理返回非 JSON / 空 body：**该代理已死**，立即换下一条。
                    # 不累加 known_error_retry_count / waited_seconds，也不 sleep ——
                    # 这类失败不是「等一等就好」，让慢档预算去等纯属浪费 180~250s。
                    dead_switch_count += 1
                    if dead_switch_count % log_interval == 1:
                        decision = _aggregated("bapi_retry", "dead_proxy", fn.__name__)
                        line = (
                            f"方法：【{fn.__name__}】 代理返回不可用响应体，已摘除并换代理"
                            f"（第 {dead_switch_count}/{max_dead_switches} 次，"
                            f"tier={effective_tier.value}）：{_describe(dead_err)}"
                        )
                        if decision.allowed:
                            bapi_log.warning(f"{line} suppressed={decision.suppressed}")
                        else:
                            bapi_log.debug(f"{line}（已在窗口内聚合）")
                    if dead_switch_count > max_dead_switches:
                        # 连续换满 N 条都是非 JSON：不是个别坏代理，而是池子整体不可用，
                        # 按池级失败收敛（触发熔断计数），避免继续空转
                        exhausted = ProxyRetryBudgetExhausted(
                            f"{fn.__name__} 连续 {dead_switch_count} 条代理返回不可用响应体"
                            f"（非 JSON / 空 body），判定代理池整体不可用："
                            f"{_describe(dead_err)}",
                            attempts=dead_switch_count,
                        )
                        await report_pool_failure(
                            f"连续 {dead_switch_count} 条死代理", exhausted
                        )
                        decision = _aggregated(
                            "bapi_budget", "dead_proxy_exhausted", fn.__name__
                        )
                        if decision.allowed:
                            bapi_log.warning(f"{exhausted} suppressed={decision.suppressed}")
                        else:
                            bapi_log.debug(f"{exhausted}（已在窗口内聚合）")
                        raise exhausted from dead_err
                    continue
                except _KNOWN_ERRORS as known_err:
                    # 「通道已知要到 retry_after_ts 才恢复」（如专线风控冷却）：
                    # 立即 fail-fast，把到期时间交给调用方，不再用预算空等
                    retry_after_ts = int(getattr(known_err, "retry_after_ts", 0) or 0)
                    if retry_after_ts > time.time():
                        fail_fast_ts = time.strftime(
                            "%Y-%m-%d %H:%M:%S", time.localtime(retry_after_ts)
                        )
                        remain = retry_after_ts - int(time.time())
                        exhausted = ProxyRetryBudgetExhausted(
                            f"{fn.__name__} fail-fast（tier={effective_tier.value}）："
                            f"{_describe(known_err)}；已知最早恢复时间 "
                            f"{fail_fast_ts}（剩余 {remain}s），不再消耗重试预算",
                            attempts=known_error_retry_count,
                            retry_after_ts=retry_after_ts,
                        )
                        await report_pool_failure(
                            f"fail-fast：通道冷却中（剩余 {remain}s）", exhausted
                        )
                        decision = _aggregated(
                            "bapi_retry", "fail_fast", fn.__name__
                        )
                        if decision.allowed:
                            bapi_log.warning(f"{exhausted} suppressed={decision.suppressed}")
                        else:
                            bapi_log.debug(f"{exhausted}（已在窗口内聚合）")
                        raise exhausted from known_err
                    known_error_retry_count += 1
                    delay = policy.delay_for(known_error_retry_count)
                    elapsed_seconds = time.monotonic() - started_monotonic
                    if known_error_retry_count % log_interval == 1:
                        decision = _aggregated(
                            "bapi_retry",
                            "known_error",
                            fn.__name__,
                            type(known_err).__name__,
                        )
                        line = (
                            f"方法：【{fn.__name__}】 遇到可忽略错误"
                            f"（{_describe(known_err)}），tier={effective_tier.value}，"
                            f"已重试 {known_error_retry_count} 次"
                            f"（次数预算 "
                            f"{policy.max_total_attempts or policy.max_attempts or '不限'}，"
                            f"时间预算 {policy.max_total_seconds or '不限'}s，"
                            f"墙钟 {policy.max_elapsed_seconds or '不限'}s，"
                            f"已等待 {waited_seconds:.1f}s / 已耗时 {elapsed_seconds:.1f}s）"
                        )
                        if decision.allowed:
                            bapi_log.warning(f"{line} suppressed={decision.suppressed}")
                        else:
                            bapi_log.debug(f"{line}（已在窗口内聚合）")
                    # 三条预算：次数（fast 2 轮 × 3 次 / slow 总次数上限）、
                    # 累计等待、以及从进入 wrapper 起算的墙钟
                    if policy.is_exhausted(
                        known_error_retry_count, waited_seconds, elapsed_seconds
                    ):
                        if effective_tier is ProxyTier.FAST:
                            # fast 预算耗尽 → slow 兜底：让同一请求继续等代理池恢复。
                            # 只降一次（effective_tier 置 slow 后不会再进本分支），
                            # 禁止 fast↔slow 来回切。
                            decision = _aggregated(
                                "bapi_retry", "downgrade_slow", fn.__name__
                            )
                            line = (
                                f"方法：【{fn.__name__}】 fast 档重试预算耗尽"
                                f"（共 {known_error_retry_count} 次、累计等待 "
                                f"{waited_seconds:.1f}s，最后一次错误：{_describe(known_err)}），"
                                f"降档到 slow 继续重试（fast→slow）"
                            )
                            if decision.allowed:
                                bapi_log.warning(f"{line} suppressed={decision.suppressed}")
                            else:
                                bapi_log.debug(f"{line}（已在窗口内聚合）")
                            effective_tier = ProxyTier.SLOW
                            policy = CONFIG.proxy_retry.policy_for(ProxyTier.SLOW)
                            log_interval = max(1, policy.log_interval)
                            downgraded_from_fast = True
                            # resolve_tier 里 RequestConf.tier 优先级最高，必须同步改；
                            # 没有 RequestConf 的老接口靠上下文兜底
                            conf = _extract_request_conf(*args, **kwargs)
                            if conf is not None:
                                conf.tier = ProxyTier.SLOW
                            set_proxy_tier(ProxyTier.SLOW)
                            # slow 是新一轮完整预算：计数 / 累计等待 / 本轮排除的代理全部复位
                            known_error_retry_count = 0
                            waited_seconds = 0.0
                            begin_retry_round()
                            continue
                        decision = _aggregated(
                            "bapi_budget",
                            "exhausted",
                            fn.__name__,
                            type(known_err).__name__,
                        )
                        line = (
                            f"接口请求失败(可恢复/外部通道) "
                            f"方法：【{fn.__name__}】 重试预算耗尽"
                            f"（tier={effective_tier.value}，共 {known_error_retry_count} 次、"
                            f"累计等待 {waited_seconds:.1f}s、墙钟 "
                            f"{time.monotonic() - started_monotonic:.1f}s），"
                            f"交回队列延迟重入队。最后一次错误：{_describe(known_err)}"
                        )
                        if decision.allowed:
                            bapi_log.warning(f"{line} suppressed={decision.suppressed}")
                        else:
                            bapi_log.debug(f"{line}（已在窗口内聚合）")
                        exhausted_note = "（fast→slow 均耗尽）" if downgraded_from_fast else ""
                        exhausted = ProxyRetryBudgetExhausted(
                            f"{fn.__name__} 重试预算耗尽{exhausted_note}："
                            f"{_describe(known_err)}",
                            attempts=known_error_retry_count,
                        )
                        # 预算耗尽 = 池级失败：必须上报熔断器（含「爬虫吞掉异常」的场景，
                        # 否则 913 次池级失败会像 2026-12-02 那样一次都进不了计数）
                        await report_pool_failure(
                            f"重试预算耗尽：{type(known_err).__name__}", exhausted
                        )
                        raise exhausted from known_err
                    # 每跨一轮清空已排除的代理：fast 档的「换 2 轮代理」靠这里生效
                    if policy.attempts_per_round > 0 and (
                        known_error_retry_count % policy.attempts_per_round == 0
                    ):
                        begin_retry_round()
                    waited_seconds += delay
                    await retry_sleep(delay)
                    continue
                except TypeError as type_err:
                    raise type_err
                except Exception as e:
                    error_retry_count += 1
                    # 统一成「函数 + 第几次 + 异常类型 + 异常内容」，避免 e 和 type(e) 重复打印。
                    err_desc = _describe(e)
                    decision = _aggregated(
                        "bapi_request", "exception", fn.__name__, type(e).__name__
                    )
                    line = (
                        f"方法：【{fn.__name__}】 请求失败！"
                        f"(第{error_retry_count}/{max_error_retries}次) {err_desc}"
                    )
                    if decision.allowed:
                        bapi_log.exception(f"{line} suppressed={decision.suppressed}")
                    else:
                        bapi_log.debug(f"{line}（已在窗口内聚合）")
                    if error_retry_count >= max_error_retries:
                        fail_decision = _aggregated(
                            "bapi_request", "failed", fn.__name__, type(e).__name__
                        )
                        fail_line = (
                            f"方法：【{fn.__name__}】 连续失败 {max_error_retries} 次，跳过该任务！"
                            f"最后一次错误：{err_desc}"
                        )
                        if fail_decision.allowed:
                            bapi_log.error(
                                f"{fail_line} suppressed={fail_decision.suppressed}"
                            )
                        else:
                            bapi_log.debug(f"{fail_line}（已在窗口内聚合）")
                        raise
                    # 同样让出并发额度，避免普通重试也把 worker 挂住
                    await retry_sleep(10)
                finally:
                    # 每次尝试结束都恢复上下文：下一轮会按新档位预算重新绑定
                    reset_request_budget(budget_token)

        return wrapper

    # 支持 @request_wrapper 与 @request_wrapper(...) 两种写法
    if func is not None:
        return decorator(func)
    return decorator
