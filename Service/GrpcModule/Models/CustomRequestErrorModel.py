class RequestKnownError(Exception):
    def __init__(self, message="", code=-2):
        super().__init__(message)  # 👈 调用父类 Exception，便于 traceback 等工具识别
        self.code = code
        self.message = message

    def __str__(self):
        return f"{self.code}: {self.message}"


class RequestUnknownError(Exception):
    """未知错误，继承自 RequestKnownError（或你也可以让它直接继承 Exception）"""

    pass  # 不需要重写，直接继承父类行为


class Request412Error(RequestKnownError):
    def __init__(self, message="", code=-412):  # 👈 默认 code 改为 -412 更合理
        super().__init__(message, code)


class Request352Error(RequestKnownError):
    """-352（风控挑战）。

    ``token_acquired`` 用来区分两类完全不同的失败（调用方据此决定是否记设备风险）：

    - True：本次已经拿到 ``x-bili-gaia-vtoken`` 重试，仍被 -352 → 设备/出口本身被标记；
    - False：极验环节就没拿到 token（服务不可用 / 验证码获取失败）→ 只是挑战没做完，
      不能据此判定设备有问题（否则验证码服务抖动会把设备池整批清空）。
    """

    def __init__(self, message="", code=-352, token_acquired: bool = False):
        super().__init__(message, code)
        self.token_acquired = token_acquired


class RequestProxyResponseError(RequestKnownError):
    def __init__(self, message="", code=-1):
        super().__init__(message, code)


class RequestProxyNetworkError(RequestProxyResponseError):
    """网络层代理失败（curl 28/7/35、407、连接失败、超时）。

    继承 ``RequestProxyResponseError`` 是为了让现有 ``except`` 分支继续生效；
    额外携带 ``proxy_key`` / ``curl_code`` 便于错误分流与日志排查。
    """

    def __init__(
        self,
        message="",
        code=-1,
        proxy_key: str | None = None,
        curl_code: int | None = None,
    ):
        super().__init__(message, code)
        self.proxy_key = proxy_key
        self.curl_code = curl_code


class RequestProxyDeadError(RequestProxyNetworkError):
    """代理返回体不可用（非 JSON / 空 body）——判定「该代理已死」，立即摘除换代理。

    为什么单独成类：这类失败与「代理连通但上游返回业务错误」完全不同。
    以前它和普通网络错误共用同一份重试预算，结果是每个任务都要把 slow 档
    8~9 次重试（累计 180~250s）走满才抛 ``ProxyRetryBudgetExhausted``。
    现在 ``request_wrapper`` 对它的处理是：**不计入已知错误预算**、立即换下一条代理，
    只在连续换够 ``dead_switch_max_attempts`` 条仍然非 JSON 时才按池级失败收敛。

    ``body_brief`` 只保留响应体开头一小段，便于排查「代理返回了什么」而不刷屏。
    """

    def __init__(
        self,
        message="",
        code=-1,
        proxy_key: str | None = None,
        curl_code: int | None = None,
        body_brief: str = "",
    ):
        super().__init__(message, code, proxy_key=proxy_key, curl_code=curl_code)
        self.body_brief = body_brief


class RequestProxyUnavailableError(RequestKnownError):
    """当前档位取不到可用代理（全部冷却 / fast 池为空）。

    单独成类是为了让调用方区分「代理坏了」和「没有代理可换」：
    前者要扣分换代理，后者应尽快把任务交回队列延迟重试。

    ``reason`` 把两类完全不同的故障分开（历史上合并成一句
    「没有可用代理：自建出口冷却中且代理池无合格代理」，无法判断该修哪边）：

    - ``local_exit``：自建出口（专线）冷却 / 超配额，代理池本身可能有货；
    - ``local_exit_only``：请求声明了「专线独占」，而自建出口不可用 ——
      此时**不走代理池**（也不直连），由上层重建 / 重试；
    - ``pool_empty``：代理池没有合格候选（网段冷却 / 在途打满 / EWMA 不达标）；
    - ``both``：两边都不可用。
    """

    #: 自建出口不可用
    REASON_LOCAL_EXIT = "local_exit"
    #: 专线独占请求，且自建出口不可用（未降级到代理池）
    REASON_LOCAL_EXIT_ONLY = "local_exit_only"
    #: 代理池无合格候选
    REASON_POOL_EMPTY = "pool_empty"
    #: 两条通道都不可用
    REASON_BOTH = "both"

    def __init__(
        self,
        message="",
        code=-4,
        tier: str = "",
        reason: str = "",
        retry_after_ts: int = 0,
    ):
        super().__init__(message, code)
        self.tier = tier
        self.reason = reason or self.REASON_BOTH
        #: 已知的「什么时候才会有可用出口」（专线风控冷却到期 unix 秒；0 = 未知）。
        #: 带上它，``request_wrapper`` 就能立即 fail-fast（毫秒级失败），
        #: 而不是用 180s 的慢档重试预算去等一个已知不会恢复的通道。
        self.retry_after_ts = int(retry_after_ts or 0)


class ProxyRetryBudgetExhausted(RequestKnownError):
    """重试预算耗尽（fast 档 2 轮 × 3 次后快速失败）。

    **不可再被 request_wrapper 重试**：它在 wrapper 内部抛出，
    用途是把「坏代理无限重试」截断成一次失败，交给队列延迟重入队。

    ``retry_after_ts`` 非 0 时表示「这次失败是 fail-fast 决策」：调用方已知
    通道要到该 unix 秒才可能恢复（如专线风控冷却），不要再用重试预算空转。
    """

    def __init__(
        self, message="", code=-5, attempts: int = 0, retry_after_ts: int = 0
    ):
        super().__init__(message, code)
        self.attempts = attempts
        self.retry_after_ts = int(retry_after_ts or 0)
