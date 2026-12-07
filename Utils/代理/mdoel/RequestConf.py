import random

from pydantic import Field

from Models.base.custom_pydantic import CustomBaseModel
from Utils.代理.mdoel.ProxyTier import ProxyTier


class RequestRetryPolicy(CustomBaseModel):
    """单次业务请求的「已知错误」重试预算（与具体站点无关的通用机制）。

    语义：
    - ``max_rounds`` × ``attempts_per_round`` 是**已知可忽略错误**（代理失败 / 412 / 352 等）
      允许的总尝试次数；``max_rounds=None`` 表示不限次数（由调用方超时兜底）。
      每跨过一轮会清空「本轮已排除的代理」，即换一轮代理重新试（fast 档就是「换 2 轮代理」）；
    - 每次重试的等待时间按 ``backoff_base`` 指数增长、``backoff_max`` 封顶，
      等待期间**必须让出 worker 并发额度**（由调用方的 yield hook 实现，不在信号量内 sleep）。
    """

    tier: ProxyTier = Field(default=ProxyTier.FAST, description="该预算所属档位")
    max_rounds: int | None = Field(
        default=2, description="最多几轮代理；None 表示不限轮数"
    )
    attempts_per_round: int = Field(
        default=3, description="每轮（同一个代理轮次内）最多尝试几次"
    )
    backoff_base: float = Field(default=0.2, description="首次退避基准秒数")
    backoff_max: float = Field(default=1.0, description="单次退避上限秒数")
    backoff_jitter: float = Field(
        default=0.2, description="退避抖幅（±比例），避免同一时刻集中重试"
    )
    max_total_seconds: float | None = Field(
        default=None,
        description="单次请求的累计重试等待上限（秒），None = 不限。"
        "即使 max_rounds=None（slow 大预算），也不能让单个任务重试数小时",
    )
    max_total_attempts: int | None = Field(
        default=None,
        description="总尝试次数上限（与轮数 × 每轮次数并行生效）；None = 不限。"
        "slow 档 max_rounds=None 时必须给它一个值，否则故障态下单个请求会无限重试",
    )
    max_elapsed_seconds: float | None = Field(
        default=None,
        description="单次请求的墙钟上限（秒，从进入 wrapper 起算、含每次请求本身耗时）；"
        "``max_total_seconds`` 只累计 sleep，代理 30s 超时 × N 次并不会被它挡住",
    )
    log_interval: int = Field(
        default=50, description="每累计多少次重试打一条告警（0 表示不打）"
    )

    @property
    def max_attempts(self) -> int | None:
        """「轮数 × 每轮次数」的尝试上限；``None`` 表示按轮数不限。"""
        if self.max_rounds is None:
            return None
        return max(1, self.max_rounds) * max(1, self.attempts_per_round)

    def is_exhausted(
        self,
        attempts: int,
        waited_seconds: float = 0.0,
        elapsed_seconds: float = 0.0,
    ) -> bool:
        """三条预算任一到点即耗尽：次数 / 累计等待 / 墙钟。"""
        total = self.max_attempts
        if total is not None and attempts >= total:
            return True
        if self.max_total_attempts is not None and attempts >= self.max_total_attempts:
            return True
        if (
            self.max_total_seconds is not None
            and waited_seconds >= self.max_total_seconds
        ):
            return True
        return (
            self.max_elapsed_seconds is not None
            and elapsed_seconds >= self.max_elapsed_seconds
        )

    def delay_for(self, attempts: int) -> float:
        """第 ``attempts`` 次失败后的等待秒数（指数 + 抖动 + 封顶）。"""
        exponent = min(max(attempts - 1, 0), 16)
        base = max(self.backoff_base, 0.0) * (2**exponent)
        capped = min(base, max(self.backoff_max, self.backoff_base))
        if self.backoff_jitter <= 0:
            return capped
        low = capped * (1 - self.backoff_jitter)
        high = capped * (1 + self.backoff_jitter)
        return random.uniform(max(low, 0.0), max(high, capped))


class RequestConf(CustomBaseModel):
    is_use_cookie: bool = Field(False)
    is_use_available_proxy: bool = Field(
        False,
        description="历史参数：仅用于兼容旧调用。True 等价于「探测档」"
        "（tier=slow，可用未验证代理），实际取代理档位请用 tier",
    )
    is_use_custom_proxy: bool = Field(False)
    pinned_proxy: str | None = Field(
        default=None,
        description="固定走这条出口（代理串，如 ``http://1.2.3.4:8080``），"
        "跳过按档位选出口的流程，也不参与池健康 / 前缀冷却记账。"
        "用于「必须与触发风控的那个请求同出口」的后续请求（如 -352 之后的极验 register）："
        "换出口等于换了个身份去领挑战，服务端会直接判失败。"
        "这是「通道选择语义」，与站点 / 业务无关；None = 按档位正常选出口",
    )
    local_exit_only: bool = Field(
        default=False,
        description="专线独占：本次请求只允许走自建出口（CONFIG.custom_proxy），"
        "自建出口不可用时直接快速失败，禁止降级到公共代理池、也禁止回落成直连。"
        "这是「通道选择语义」（走哪条出口），不是站点 / 业务专属判断，"
        "任何需要固定来源 IP 的请求都可以打开它",
    )
    pool_only: bool = Field(
        default=False,
        description="只从公共代理池取（按 tier 取 hot/warm 或 slow 探测），"
        "不走自建出口、也不在池空时回落自建出口。"
        "适合「必须换 IP、不希望固定出口」的批量任务。"
        "与 local_exit_only / is_use_custom_proxy 同时开启时，后者优先",
    )
    allow_cold_probe: bool = Field(
        default=False,
        description="显式探活：允许本次请求取用 cold（无健康记录 = 未验证）代理。"
        "默认关闭 —— 池内 99.6% 的行从未成功过，业务流量不该替代理池做验证；"
        "只有专门的探活 / 播种链路才打开它（与站点无关的通用通道语义）",
    )
    ignore_risk_cooldown: bool = Field(
        default=False,
        description="本次请求不因「自建出口前缀风控冷却」被拒（自建出口的闸门语义，"
        "与站点 / 业务无关）：cookie / metadata 这类激活类请求按业务判断不受 B 站风控影响，"
        "冷却不适用于它们，但本任务内失败去重与 QPS 限流仍然保留",
    )
    is_return_raw_response: bool = Field(False)
    session_key: str | None = Field(
        default=None,
        description="本次请求所属的 Web 会话键（cookie 的 _uuid / buvid3），"
        "用于固定 TLS 指纹与 UA。None = 自动从 cookie_data / Cookie 头推导，"
        "没有 cookie 时退回匿名会话键",
    )
    skip_throttle: bool = Field(
        default=False,
        description="跳过业务请求随机节流（浏览路径模拟）。探测 / 对时延敏感的调用显式打开；"
        "local_exit_only 本身就是豁免的，不需要重复设置",
    )
    tier: ProxyTier | None = Field(
        default=None,
        description="代理取用档位。None = 跟随当前爬虫上下文（无上下文时默认 slow，"
        "与爬虫侧「随机取一条 status 可用的就用」口径一致）；显式赋值优先级最高，"
        "需要快速失败的调用方显式写 tier=fast",
    )
    retry_policy: RequestRetryPolicy | None = Field(
        default=None, description="显式覆盖重试预算；None = 按 tier 取 CONFIG.proxy_retry"
    )
    risk_scope: str | None = Field(
        default=None,
        description="本次请求的风控域（如 web:topic / grpc:dynamic）。None = 按 url 自动推导；"
        "显式 '*' 表示沿用历史全局桶。scope 只影响风控冷却维度，"
        "网络层冷却 / 在途并发 / EWMA 仍按出口前缀与地址维度",
    )
