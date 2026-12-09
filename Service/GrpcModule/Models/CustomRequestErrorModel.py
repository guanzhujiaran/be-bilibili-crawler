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


class CaptchaServiceUnavailableError(Request352Error):
    """验证码（极验）链路连续失败，判定「验证码服务不可用」。

    为什么单独成类：``code=100000 验证码获取失败`` 是**上游验证码服务**的问题
    （unidbg 侧日志干净、本地链路正常），此时重建设备 / 换出口都没有意义 ——
    2026-12-03 生产事故里每条 -352 都走「重建设备 → 重试」，5 小时里把设备池
    与内存一起耗空（RSS 3.x G，5GiB 限额）。

    继承 ``Request352Error`` 的目的：调用方（爬虫 worker / 轮次收尾）现有的
    「风控类失败」分类与重试策略无需改动即可接住它；需要区分「验证码服务故障」
    与「设备被风控」的调用方再按本类型判断。
    """

    def __init__(self, message="", code=-352, streak: int = 0, limit: int = 0):
        super().__init__(message, code, token_acquired=False)
        self.streak = streak
        self.limit = limit


class CaptchaUnresolvableError(Request352Error):
    """captcha **硬拒绝**：``code=0`` 但服务端不下发 ``data.geetest``。

    与 ``CaptchaServiceUnavailableError``（验证码服务抖动 / 获取失败）严格分开：

    - 这是服务端对该（出口 + 设备 + 请求指纹）的明确判定，
      **不可通过 captcha 解除**；继续换 voucher / 反复 register 没有意义，
      还会增加「恶意重试」特征；
    - 处置是「立即快速失败 + 冷却出口前缀（按命中次数阶梯）+ 多前缀命中才动设备」，
      不做 captcha failover、不重试同一 voucher；
    - 仍继承 ``Request352Error``：上层现有「风控类失败」分类可以接住它，
      需要区分硬拒绝的调用方按本类型判断。
    """

    def __init__(
        self,
        message="",
        code=-352,
        *,
        exit_key: str = "",
        buvid: str = "",
    ):
        super().__init__(message, code, token_acquired=False)
        self.exit_key = exit_key
        self.buvid = buvid
        #: 明确标记「不可重试」：request_wrapper / 调用方不得再循环 register
        self.unresolvable = True


class GrpcRequestBudgetExhausted(RequestKnownError):
    """单次 gRPC 请求的尝试次数 / 总时长预算耗尽（快速失败）。

    **不可再被上层无限重试**：它的语义是「这条请求在本轮已经救不回来了」，
    由调用方按失败处理（落 crawl_failed_task / 交回队列延迟重入队），
    而不是在同一个调用栈里继续 while 1。
    """

    def __init__(
        self,
        message="",
        code=-6,
        attempts: int = 0,
        elapsed_seconds: float = 0.0,
        reason: str = "",
    ):
        super().__init__(message, code)
        self.attempts = attempts
        self.elapsed_seconds = elapsed_seconds
        self.reason = reason or "budget"


class MetadataUnavailableError(RequestKnownError):
    """取不到可用的 metadata（设备 / buvid / ticket）：池等待超时或建链失败。

    以前这两种情况都是 ``while 1 + sleep`` 永久挂住（配额还可能已经漏掉），
    请求既不成功也不失败，worker 并发额度被慢慢吃光。现在明确抛错，
    由调用方按「环境不可用」处理。
    """

    def __init__(self, message="", code=-7, reason: str = "", waited_seconds: float = 0.0):
        super().__init__(message, code)
        self.reason = reason
        self.waited_seconds = waited_seconds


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
