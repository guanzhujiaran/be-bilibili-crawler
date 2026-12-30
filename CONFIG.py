from bili_common.models import StrEnumAutoDoc
import math
import os
from dataclasses import dataclass
from typing import Literal
from fake_useragent import UserAgent
from pydantic import BaseModel, Field, computed_field
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import AsyncAdaptedQueuePool

# 「推送 / 服务标识」配置片段与推送渠道配置模型统一来自 bili-common（单一来源）
from bili_common.core.push_settings import PushNotifySettingsMixin
from bili_common.models.push import PushChannelConfig

from Service.BaseCrawler.config import CrawlerConfig, get_crawler_config
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.RequestConf import RequestRetryPolicy

_current_dir = os.path.dirname(os.path.abspath(__file__))


class ConcurrencyConfig(BaseModel):
    """**所有并发数的统一入口**——每个爬虫一项，另有代理抓取与分阶段采集的项。

    各爬虫的 ``CrawlerConfig`` 不再写并发数字，只用 ``concurrency_key`` 指向这里的字段：
        class ReserveScrapyRobotConfig(CrawlerConfig):
            concurrency_key: str = "reserve"

    部署时改这里，或用环境变量覆盖（嵌套模型用双下划线，见 Settings 的
    ``env_nested_delimiter="__"``）：
      CONCURRENCY__RESERVE=2
      CONCURRENCY__SPACE_DYN=6
      CONCURRENCY__DYN_DETAIL=20

    调参注意：服务启动后所有调度器的**首次运行时间都是「现在」**，
    即首次部署 / 重启时全部爬虫会同时开跑；把某一项的并发调大前，
    先确认单核 CPU 与接口 P95 还有余量（dyn_detail 曾设 100 把单核打满）。
    """

    # ---- 各爬虫 worker 池并发（一个爬虫一项）----
    crawler_workers: int = 50  # 兜底：爬虫未声明 concurrency_key 时用这个
    # 动态详情：**默认 20（沿用旧版 DynDetailScrapyConfig.max_sem = 20，生产长期验证过的值）**。
    # 本次把并发集中到 ConcurrencyConfig 时一度写成 100，后果很明确：生产重启后所有调度器
    # 「首次运行时间=现在」同时开跑，dyn_detail 一个爬虫就把单核 CPU 打满，
    # HTTP 接口劣化到 5~25s（数分钟后首批任务消化完才恢复）。
    # 调优建议：
    #   - 20~40 是安全区间；超过 40 需要同时看容器 CPU（单核容器尤其危险）与接口 P95；
    #   - 该爬虫是「gRPC 拉取 + 大 JSON 解析 + MySQL upsert」的混合负载，
    #     并发上去先打满的是 CPU 而不是带宽，所以不要按「网络 IO 型爬虫」调大；
    #   - 不要和其它爬虫同时调大：所有调度器共享同一个进程与同一次「首次立即执行」。
    dyn_detail: int = 20
    rm_following: int = 40  # 取关对象
    reserve: int = 1  # 预约抽奖（串行：接口要求顺序执行）
    topic: int = 1  # 话题抽奖（串行）
    lottery_api: int = 1  # 抽奖 API（LotteryApiRobot 的 DYN/RESERVE 两个实例共用）
    live_lottery: int = 1  # 直播抽奖（按房间串行，降低风控压力）
    refresh_lot_db: int = 1  # 刷新抽奖库（串行，避免与采集抢 DB）
    sams_club: int = 1  # 山姆分类
    sams_club_spu: int = 1  # 山姆 SPU 详情
    get_others_lot_dyn: int = 1  # 第三方抽奖动态（初始 1，运行时按阶段切到下面两项）

    # ---- 第三方抽奖采集：按阶段切换（GetOthersLotDynRobot._set_concurrency）----
    space_dyn: int = 40
    judge_dyn: int = 40

    # ---- 代理抓取：同时流式读取的源数量 / 入库并发 / 补充源内部并发 ----
    # 16 而不是 32：代理源是「边下边解析」的大文件（单源可达 50 万行 / 5MB），
    # 32 路同时流式读取会持续占满网络 I/O 循环的 socket 回调，和业务抓取抢同一条
    # 网络线程。抓取是 45 分钟一轮的后台任务，串行度提高只让单轮变长，不影响业务吞吐。
    proxy_source_fetch: int = 16
    proxy_source_ingest: int = 10
    proxy_source_supplement: int = 12


class CrawlerRuntimeConfig(BaseModel):
    """**所有爬虫的运行行为**统一入口（原先在每个 ``CrawlerConfig`` 子类里重复抄一遍）。

    各爬虫的 Config 子类只需在「与这里不同」时显式覆盖，未声明的字段跟随本配置。
    env 覆盖（嵌套双下划线）：``CRAWLER_RUNTIME__MAX_RETRIES=3``
    """

    # 单个任务最大超时（秒），None = 不限制。
    # 默认不限制：多数爬虫的单任务时长不可预估（刷新抽奖库 / 直播监控 / 分页抓取），
    # 强行给 300s 会把原本跑得通的长任务打断。需要限制的爬虫在自己的 Config 里写值。
    worker_max_timeout: int | None = None
    # 抓取失败 / 超时是否重新入队（两者独立）
    requeue_on_fetch_fail: bool = False
    requeue_on_timeout: bool = True
    # 失败任务最大重试次数，-1 = 无限重试
    max_retries: int = -1
    # 是否打印超时 / 抓取异常日志（默认只记超时以外的异常，减少噪音）
    log_timeout_error: bool = False
    log_error: bool = True
    # ===== 接口报错日志分级 / 聚合（避免频繁报错不重要内容）=====
    # 抓取失败按原因（no_proxy / budget_exhausted / risk_control / network /
    # timeout / unknown）分级：默认只有 unknown 按 ERROR + 堆栈记录；其余属
    # 可恢复的外部/通道失败，按 WARNING 单行记录，并在窗口内去重聚合。
    # env 覆盖：CRAWLER_RUNTIME__FAILURE_LOG_ERROR_REASONS='["unknown"]'
    failure_log_error_reasons: list[str] = Field(
        default_factory=lambda: ["unknown"],
        description="抓取失败哪些 reason 按 ERROR + 堆栈记录（其余 reason 按 WARNING 单行聚合）："
        "默认仅 unknown（疑似代码/未知异常）；可加入 risk_control 等调整口径",
    )
    failure_log_aggregate_interval_seconds: float = Field(
        default=60.0,
        description="同一爬虫同一失败原因 + 异常类型的日志聚合间隔（秒）：窗口内只打 1 条，"
        "其余降 debug 并带 suppressed；0 = 不聚合（每条都按对应等级记录）",
    )
    # 任务失败后的等待时间（秒）
    worker_error_delay: int = 300
    # ===== 失败任务的「延迟重入队」=====
    # 默认 0：池级失败后任务立即插回队首，不做队列层指数退避 + 抖动。
    # 请求层已经承担了退避（fast 6 次 / slow 最长 180s、单次封顶 60s），
    # 队列层再叠 5~300s 只是纯等待；slow 池量大，换一条代理立刻重试收益更高。
    # 需要队列层退避的爬虫可在自己的 Config 里显式覆盖 requeue_delay_base/max。
    requeue_delay_base: float = 0.0
    requeue_delay_max: float = 0.0
    # ===== 重入队上限（重试预算耗尽之后的处置）=====
    # 重试预算（fast 2 轮 × 3 次 / slow 累计等待）只约束「一次 handle_fetch 内部」，
    # 预算耗尽后任务会被打回队列 —— 若代理池整体不可用，这一步会无限循环：
    # attempts 与 requeued_count 线性增长、有效数据为 0、日志按 26 条/分钟刷屏。
    # 因此对「同一个 params」再加两道兜底上限，达到上限即记为**最终失败**并停止重入队。
    max_requeue_per_task: int = Field(
        default=3,
        description="同一个任务（同一 params）最多重入队次数；0 = 不重入队，-1 = 不限"
        "（与 max_retries 取更严格的一条：任一上限先到就终止）",
    )
    requeue_max_task_seconds: float = Field(
        default=1800.0,
        description="同一个任务从创建到最终失败的累计时长上限（秒）；<=0 表示不限",
    )
    # ===== 启动抖动 =====
    # 所有调度器原先都是「首次运行时间 = 现在」，重启瞬间 N 个爬虫 + 代理健康播种 +
    # cookie 预热同时开跑，把单核 CPU 打满、事件循环被饿死（HTTP 4.5 分钟无响应）。
    # 这里给每个调度器的首次运行加 0~N 秒随机偏移，把启动风暴摊平。
    startup_jitter_seconds: float = 60.0
    # ===== 日级 / 月级任务的「最小轮次间隔」=====
    # 上一轮**成功结束**到本次 cron 触发的间隔小于该值时，本轮直接跳过，
    # 顺延到下一次 cron（跳到下下轮）。
    # 场景：上一轮一直追到下一轮启动前几个小时才结束，下一轮只剩几个小时的新数据，
    # 启动一轮会很快结束（甚至凑不够停止条数而空转），不如等下一次攒够再跑。
    # <=0 关闭；单个调度器可在构造时显式覆盖（见 BaseScheduler.min_round_gap_seconds）。
    # env 覆盖：CRAWLER_RUNTIME__MIN_ROUND_GAP_SECONDS
    min_round_gap_seconds: float = 6 * 3600
    # ===== 「调度触发 = 进度评估点」的卡死判定阈值（见 round_lifecycle.py）=====
    # 全部参数化、只依据内容 / 活动进展与任务泄漏判定，避免退化成单纯时间硬截止。
    # 任意可观测进展停滞超过该秒数（且已过轮龄宽限）判定卡死 -> 优雅收尾后重开。
    round_stuck_no_progress_seconds: float = 1800.0
    # 轮次最少跑多久才参与卡死判定（刚启动的慢请求不被误杀）
    round_stuck_grace_seconds: float = 300.0
    # 内容/活动进展完全停滞多久才把「连续失败 / 代理熔断」判为持续异常
    round_stuck_content_stale_seconds: float = 7200.0
    # 连续失败达到该次数且内容停滞 -> 持续异常卡死（<=0 关闭该子项）
    round_stuck_consecutive_failures: int = 200
    # 代理池熔断持续该秒数且内容停滞 -> 无出口且无恢复迹象（<=0 关闭）
    round_stuck_proxy_blocked_seconds: float = 7200.0
    # 协作式优雅停止等待上限（秒）；超时才兜底落盘后强制取消
    round_graceful_stop_timeout_seconds: float = 60.0
    # 内部 task 泄漏阈值：active_workers > max(capacity * ratio, capacity + margin)
    round_worker_leak_ratio: float = 2.0
    round_worker_leak_margin: int = 10


class CrawlerBreakerConfig(BaseModel):
    """代理池整体不可用时的**爬虫级熔断**（见 ``Service/BaseCrawler/resilience.py``）。

    背景：专线被风控冷却后业务请求静默落到免费代理池，池子整体不可用时每个任务
    都会走满重试预算再打回队列，形成「26 条/分钟 ERROR + 队列空转」的失败风暴。
    熔断的作用是**暂停取数与重试**（``await asyncio.sleep`` 退避），而不是继续打。

    两个触发条件（任一满足即熔断）：

    1. 连续 ``consecutive_proxy_failures`` 次「代理池级」失败
       （``ProxyRetryBudgetExhausted`` / ``RequestProxyUnavailableError``）；
    2. 成功率窗口 ``window_seconds`` 内样本数 >= ``min_samples`` 且成功率
       低于 ``min_success_rate``（计入网络错误 / 超时 / 风控，不含 412/352 的绕行）。

    恢复：退避到期后进入半开（HALF_OPEN），只放 ``probe_limit`` 个探测请求；
    连续 ``probe_successes`` 次成功即关闭熔断并打 WARNING，失败则按倍数重新熔断
    （上限 ``open_seconds_max``）。

    env 覆盖（嵌套双下划线）：``CRAWLER_BREAKER__CONSECUTIVE_PROXY_FAILURES=5``
    """

    enabled: bool = Field(default=True, description="是否启用爬虫级代理池熔断")
    consecutive_proxy_failures: int = Field(
        default=8, description="连续多少次「代理池级」失败后熔断（<=0 表示不按连续次数触发）"
    )
    window_seconds: float = Field(
        default=300.0, description="成功率统计的滑动窗口（秒）"
    )
    min_samples: int = Field(
        default=20, description="成功率窗口内的最少样本数，样本不足不按成功率熔断"
    )
    pool_failure_window_seconds: float = Field(
        default=300.0,
        description="池级失败计数的滑动窗口（秒）。**与连续计数并行的第二道触发条件**："
        "窗口内池级失败达到 consecutive_proxy_failures 条同样熔断 —— "
        "多 worker 并发时一次成功就会把「连续计数」清零（2026-12-02 事故："
        "913 次池级失败、零次熔断），按窗口计数才能保证坏池子必定被挡住",
    )
    min_success_rate: float = Field(
        default=0.2, description="成功率低于该值即熔断（0~1）"
    )
    open_seconds_min: float = Field(
        default=300.0, description="首次熔断的退避时长（秒），建议 5~15 分钟"
    )
    open_seconds_max: float = Field(
        default=900.0, description="熔断退避的上限（秒），连续失败按倍数逼近该值"
    )
    probe_limit: int = Field(
        default=2, description="半开状态允许的并发探测数（探测成功前不再放大并发）"
    )
    probe_successes: int = Field(
        default=2, description="半开状态需要连续多少次成功才解除熔断"
    )
    probe_lease_seconds: float = Field(
        default=120.0,
        description="半开探测名额的租约（秒）：协程被取消时不会回到记账分支，"
        "租约到期后强制归还名额，避免熔断器被永久卡在半开",
    )
    window_max_samples: int = Field(
        default=2000,
        description="成功率窗口的硬上限（条）。稳态高 QPS 下窗口内样本可能远超时间窗口，"
        "不设上限会让 snapshot 的成功率统计退化成 O(n²)（2026-11-17 事件循环卡顿 15s）",
    )
    log_interval: float = Field(
        default=60.0, description="熔断期间进度日志的最小间隔（秒）"
    )


class CrawlerAlertConfig(BaseModel):
    """``_execute_fetch`` 失败告警的聚合 / 节流窗口（按爬虫维度生效）。

    背景：失败风暴期间每个失败任务都会 ``a_push_error(subject="运行异常")``，
    一次风暴就能把推送通道打爆（且 message-service 侧只能看到互不相同的条目）。
    这里改成「首条立即推送 + 窗口内聚合，窗口滚动时补一条汇总」。

    env 覆盖：``CRAWLER_ALERT__WINDOW_SECONDS=600``
    """

    enabled: bool = Field(default=True, description="是否启用失败告警聚合（False = 逐条推送）")
    window_seconds: float = Field(
        default=300.0, description="聚合窗口（秒）：窗口滚动时把积压的失败补一条汇总"
    )
    min_interval_seconds: float = Field(
        default=60.0, description="两次推送之间的最小间隔（秒），防止首条之外连续刷屏"
    )
    max_push_per_window: int = Field(
        default=1, description="单个窗口内最多推送多少条（其余全部并入汇总）"
    )


class GetOthersLotDynConfig(BaseModel):
    """第三方抽奖动态获取配置 —— 作为 Settings 的嵌套子模型，
    部署时可整个对象填 JSON，也可逐字段用双下划线覆盖。
    例如：get_others_lot='{"dyn_time_limit":864000}'
    或：  get_others_lot__dyn_time_limit=864000

    注意：**并发数不在这里**，统一由 ``ConcurrencyConfig``（CONFIG.concurrency）控制。
    """

    spare_time: int = 86400 * 7  # 多久以前的动态不再获取(秒)，默认7天
    get_dyn_interval: int = 86400 * 2  # 两次完整采集的最小间隔(秒)，默认2天
    dyn_time_limit: int = 1728000  # 返回数据的时间范围(秒)，默认20天
    max_user_list_size: int = 120  # 用户列表最大长度（硬上限，超出会被裁剪）
    remove_check_days: int = 7  # 剔除用户时检查最近N天内抓到的抽奖数
    # 统计口径：用户自己空间里转发的原动态命中抽奖数，<= 此值即剔除（N天内抓不到才会命中 0）
    min_valid_lot_threshold: int = 1
    # 单轮最多补充的新用户数，不得超过 max_user_list_size，避免语义不一致
    supplement_max_per_round: int = 30
    hot_lot_dyn_count: int = 5  # 从评论区 / 转发列表挖掘用户时选取的高互动动态数量
    hot_lot_dyn_days: int = 7  # 高互动动态的时间范围(天)
    # 连续多少轮「本轮抓到 0 条动态」才剔除；首轮 total==0 仍豁免，避免误杀
    # 新补用户 / 抓取失败（可用 GET_OTHERS_LOT__ZERO_OUTPUT_CULL_ROUNDS 覆盖）
    zero_output_cull_rounds: int = 3
    # 补充用户时优先从转发列表挖人（转发用户才是真实参与者），失败回退评论区。
    # 转发者是「还在参与」的活水，不开启候选只剩评论区。
    repost_user_fetch: bool = True
    # 转发列表分页上限（1 = 只取首页，历史行为）：源池封闭时单页 20 条转发者远远不够；
    # 清理存量发布者后缺口可能上百，3 页 × 5 条高互动动态才能补满
    repost_page_limit: int = 3

    # ===== 源池新鲜度指标（30 天目标：dup_ratio<=0.5、当天发布占比>=0.5）=====
    # 每轮固定探索配额占比：池子满容量时也要「换血」，按容量 × 本比例替换尾部用户。
    # 0.2 = 120 人池子每天换 24 人（约 5 天轮一遍）；提到 0.3 会让账号寿命缩到 3 天，
    # 而剔除口径需要 3 轮统计才能判断，太快等于「没评估就被换」。
    exploration_ratio: float = 0.2
    # 探索配额下限（容量很小时 ratio 可能取整为 0）
    min_exploration_users: int = 1
    # 剔除口径改成「新增原动态数 / 重复率」后，连续多少轮 new_orig=0 就下线。
    # 剔除只在全量轮跑（每天 1 次），3 轮 = 3 天，避开隔天才有产出的账号。
    zero_new_orig_cull_rounds: int = 3
    # 重复率上限：dup_ratio 高于该值连续 high_dup_cull_rounds 轮即下线。
    # 不要再调低（0.8 会误杀「某轮集中在 2-3 个 UP」的正常账号）。
    high_dup_ratio_threshold: float = 0.9
    high_dup_cull_rounds: int = 3
    # ===== 抽奖覆盖冗余剔除（仅转发号；发布者口径不变）=====
    overlap_cull_enabled: bool = True
    # 统计窗口（天）：只统计近 N 天 is_lot=1 的抽奖原动态
    overlap_window_days: int = 7
    # 窗口内抽奖数低于该值时不做重叠剔除，避免样本过少误杀
    overlap_min_lots: int = 4
    # 仅当「独有抽奖数」<= 该阈值时才允许剔除
    overlap_max_unique_lots: int = 10
    # 单轮最多因覆盖冗余剔除的转发号数量
    overlap_cull_max_per_round: int = 5
    # 只处理转发号（is_lot_up=False）；发布者不参与重叠剔除
    overlap_only_forwarders: bool = True
    # 超容量裁剪时的 Jaccard 多样性惩罚权重（0 = 关闭，仅按 new_orig 降序）。
    # 1.0 会让「覆盖完全重合」的账号得分归零，池子容易被极端打散；0.5 = 明显后排而非判死。
    diversity_penalty: float = 0.5
    # 计算「UP 覆盖集合」的时间窗口（轮），用于 Jaccard 惩罚。
    # 窗口太短（3 轮）覆盖集合几乎总是新的，罚不动。
    up_coverage_days: int = 7
    # 新增用户（t_lotuserinfo 首次创建）的回溯窗口（小时）：
    # 用 spare_time 全量回溯会让每轮新增用户都翻完整个空间，代价高且大多是老动态
    cold_start_hours: int = 48
    # 全量轮：连续多少条 orig 已入库就停止翻页（0 = 关闭，历史行为翻到时间窗口为止）
    early_stop_known: int = 5

    # ===== 增量轮（当天发布 → 当天收录）=====
    # 只跑阶段一最新页 + 只判定最近 N 小时发布的动态
    incremental_max_pages: int = 1
    incremental_early_stop_known: int = 3
    incremental_pub_hours: int = 24
    # 增量调度的最小间隔（秒）：cron 每 2h 触发，留出余量避免被 is_need_to_execute 判掉
    incremental_interval_seconds: int = 6600

    # ===== 调度 cron（环境变量 GET_OTHERS_LOT__CRON_FULL / GET_OTHERS_LOT__CRON_INCREMENTAL）=====
    # 全量轮提前到 07:00：给长轮次留出时间，避免撞掉上午的增量轮
    cron_full: str = "0 7 * * *"
    # 09:00-24:00 每 2h：只在 16:00 起跑的话，08:00-16:00 发布的抽奖要等次日全量轮，
    # 最坏滞后 24h，「当天发布占比 >=50%」很难达标。
    cron_incremental: str = "0 9-23/2 * * *"

    # ===== 候选来源：有效抽奖动态的 up_uid（已废弃）=====
    # 第三方抽奖源池只收「转发抽奖的用户」：抽奖发布者只是被转发对象，不是采集账号
    # （其空间最新页基本都是几个月前的老动态），禁止再把 up_uid 作为源池来源。
    # 字段仅为兼容旧 env / 序列化保留，默认关闭且实现不再读取。
    lot_up_source_enabled: bool = False
    lot_up_source_count: int = 0
    lot_up_source_days: int = 0
    # 已废弃：池内账号不再按发布者口径解析空间（阶段二 pub_lot_users 不写入 Redis 池）
    lot_up_source_as_pub: bool = False

    # ===== 过滤阈值（lottery_filter.is_need_lot）=====
    # 刚发布的最短时间内一律不过滤（历史上是 2h，但时间基准错用 get_dyn_ts 恒真）
    fast_publish_exempt_hours: int = 2
    # 发布 <= N 小时的新动态直接豁免互动阈值（当天发布 → 当天可入库）
    new_dyn_exempt_hours: int = 6
    # 发布超过 N 天的普通抽奖动态直接丢弃（不再靠互动量兜底）
    max_dyn_age_days: int = 7

    # ===== 大模型前的正则初筛（filter/lottery_regex_filter）=====
    # 普通动态先过一遍历史正则，命中才交给云端大模型细判。
    # 关掉即退化为「每条普通动态都打大模型」（历史行为，成本高、易被限流）。
    regex_prefilter_enabled: bool = True
    # 互动量超过阈值的热门动态跳过初筛、直接交大模型（历史「不是抽奖也凑个数」规则）
    hot_comment_threshold: int = 2000
    hot_forward_threshold: int = 1000
    # 用户列表为空且无法从评论区补充时使用的默认用户 uid 列表
    default_user_uids: list[int] = [
        319857159,
        14017844,
        1234306704,
        31497476,
        2147319744,
        410550169,
        646686238,
        71583520,
        279262754,
        275744172,
        332793152,
        1397970246,
        3493092200024392,
        386051299,
        381282283,
        20958956,
        1869690859,
        1183157743,
        4586734,
        1741486871,
        266223923,
        646327721,
        1803790683,
        8544035,
        1123570168,
        3494361237031878,
        223712517,
        480906586,
        1040677577,
        471565816,
        343104186,
        2204166,
        290089137,
        1855888816,
        691536906,
        6477408,
        1586295950,
        1369967146,
        40809204,
        1992326018,
        649407876,
        256316789,
        143412922,
        1278208248,
        499023056,
        565064296,
        693445761,
        7538278,
    ]


class LiveLotteryConfig(BaseModel):
    """直播抽奖爬虫配置（env: LIVE_LOTTERY__ROOM_IDS 等）。

    实测（2026-12-13）：
    - 全站房间可用 ``parent_area_id=0&area_id=0`` 分页枚举，``page_size<=99``；
    - ``Anchor/Check`` 无需登录即可稳定返回天选时刻；
    - Web 端 ``getLotteryInfoWeb`` 是金宝箱/红包的唯一来源，但会间歇 -352；
    - 默认出口策略 ``auto``：自建 IPv6 优先，失败降级直连，不碰公共代理池。
    """

    room_ids: list[int] = Field(
        default_factory=list,
        description="手工指定的直播间 room_id 列表，如 LIVE_LOTTERY__ROOM_IDS='[12345,67890]'",
    )
    need_guard: bool = Field(default=True, description="getLotteryInfo 的 need_guard 参数")
    redis_key_prefix: str = "live_lottery:snapshot:"
    cron: str = "*/30 * * * *"
    interval_seconds: int = 30 * 60
    # 房间来源：manual=仅手工 room_ids；site=全站房间分页（推荐）；area=按分区枚举
    room_source: Literal["manual", "site", "area"] = "site"
    max_rooms: int = Field(
        default=500,
        description="site 模式单轮最多扫描的房间数（按 online 排序取热门），0=不限制",
    )
    site_room_page_size: int = Field(
        default=99,
        ge=1,
        le=99,
        description="全站房间分页大小；实测 >99 会被服务端降级为 20",
    )
    egress_mode: Literal["auto", "ipv6", "direct", "pool"] = Field(
        default="auto",
        description=(
            "出口策略：auto=自建 IPv6 优先、失败降级直连（不碰公共代理池）；"
            "ipv6=仅自建 IPv6；direct=仅直连；pool=公共代理池（应急）"
        ),
    )
    max_pages_per_area: int = 5
    room_page_size: int = 30
    room_sort_type: str = "online"
    max_areas: int = 0  # 0 = 全部分区；>0 只扫前 N 个分区（灰度用）
    room_refresh_seconds: int = Field(
        default=900,
        ge=0,
        description="「当前在播房间」快照的刷新间隔（秒）。area/site 模式每爬到一个间隔"
        "就重新枚举一次房间列表：把已下播的房间从待爬队列里剔掉（不再为它们花请求），"
        "并把新开播的房间补进来。0 = 一轮只枚举一次（旧行为）。"
        "实测全量 area 枚举约 100 秒 / 9500 个在播房间，别设得太小。",
    )
    cursor_enabled: bool = Field(
        default=True,
        description="是否启用跨轮续爬游标：cron 杀旧开新后，下一轮从上次中断处继续，"
        "而不是从在播房间列表头部重来。",
    )
    cursor_key_prefix: str = Field(
        default="live_lottery:cursor:",
        description="跨轮续爬游标 Redis key 前缀，实际 key 为 {prefix}{room_source}",
    )
    cursor_ttl_seconds: int = Field(
        default=6 * 3600,
        ge=60,
        description="续爬游标 TTL（秒）；过期后视为新一轮，从快照头部重新开始。",
    )
    cursor_reset_ratio: float = Field(
        default=0.95,
        ge=0.0,
        le=1.0,
        description="游标对当前在播快照的覆盖率达到该比例时重置游标，开始新一轮。",
    )
    snapshot_ttl_seconds: int = Field(
        default=1800,
        ge=60,
        description="Redis 房间快照 key（live_lottery:snapshot:<room_id>）的 TTL（秒）。"
        "与 room_refresh_seconds 同量级；避免下播房间的快照永久残留（曾积累 10 万+ TTL=-1 的键）。",
    )
    anchor_check_interval_seconds: int = Field(
        default=600,
        ge=0,
        description="同一 room_id 的 Anchor/Check 最小请求间隔（秒）。412 的根因是请求太频繁："
        "在窗口内重复采集同一房间时跳过 Anchor/Check（Web 数据仍照常采集）；"
        "0 = 关闭节流。开奖回查不受此节流影响。",
    )
    anchor_check_key_prefix: str = Field(
        default="live_anchor_check:",
        description="每房间 Anchor/Check 节流的 Redis key 前缀（实际 key = 前缀 + room_id）。",
    )
    risk_cooldown_round_break_threshold: int = Field(
        default=3,
        ge=0,
        description="单轮内连续因自建出口风控隔离而跳过的房间数达到该值后熔断本轮，"
        "下一轮从跨轮游标继续；0=关闭熔断（仍逐房间快速跳过）。",
    )
    award_check_interval_seconds: int = Field(
        default=60,
        ge=10,
        description="天选时刻到点后回查 Anchor/Check 中奖用户的间隔（秒）。",
    )
    award_check_ttl_seconds: int = Field(
        default=600,
        ge=60,
        description="单个未开奖记录的回查节流 TTL（秒），避免每轮重复请求。",
    )
    award_check_batch_size: int = Field(
        default=30,
        ge=1,
        description="每次回查最多处理多少条待开奖记录。",
    )
    award_result_visible_seconds: int = Field(
        default=120,
        ge=30,
        description="开奖后记录在「进行中」视图保留的秒数，供前端展示结果（前端 30 秒后移除卡片）。",
    )
    log_aggregate_interval_seconds: float = Field(
        default=60.0,
        description="直播抽奖同类事件（-352 换出口 / slow 重试 / 房间采集失败）的日志聚合间隔（秒）："
        "同一事件每个窗口只打 1 条 WARNING 并带 suppressed，明细降 debug",
    )


class CrawlerPushConfig(BaseModel):
    """爬虫「开始 / 结束」推送开关，**默认全关**。

    两个触发点分别配置，值为逗号分隔的 ``crawler_name``（与
    ``BackgroundServiceName`` 枚举值一致），支持 ``*`` / ``all`` 通配全部爬虫。

    环境变量示例::

        CRAWLER_PUSH_START=GET_OTHERS_LOT_DYN,GET_DYN
        CRAWLER_PUSH_END=*

    留空（默认）表示不推送。推送只做通知，失败不影响爬虫任务本身。
    """

    start: str = ""
    end: str = ""

    @staticmethod
    def _parse(raw: str) -> set[str]:
        return {item.strip() for item in (raw or "").split(",") if item.strip()}

    @classmethod
    def _match(cls, raw: str, crawler_name: str) -> bool:
        names = cls._parse(raw)
        if not names:
            return False
        if "*" in names or "all" in names:
            return True
        return crawler_name in names

    def is_start_enabled(self, crawler_name: str) -> bool:
        """该爬虫开始执行时是否需要推送"""
        return self._match(self.start, crawler_name)

    def is_end_enabled(self, crawler_name: str) -> bool:
        """该爬虫结束（正常 / 终止 / 失败）时是否需要推送"""
        return self._match(self.end, crawler_name)


class LLMApiConfig(BaseModel):
    """OpenAI 兼容 API 配置 —— 作为 Settings 的嵌套子模型列表元素，
    部署时可整个列表填 JSON，也可逐字段用双下划线覆盖。
    例如：llm_apis='[{"base_url":"https://...","model_name":"gpt-3.5","token":"sk-xxx"}]'
    或：  llm_apis__0__base_url=https://...  llm_apis__0__model_name=gpt-3.5
    """

    base_url: str = ""
    model_name: str = ""
    token: str = ""
    # 每秒最大请求数（InMemoryRateLimiter），默认 0.5 即每 2 秒最多 1 次请求
    requests_per_second: float = 0.5


class LLMApiConfigPatch(BaseModel):
    """LLMApiConfig 的部分更新模型：仅传入需要修改的字段，未传字段保持原值。

    用于内部接口 PATCH /llm/config/{index}：因读取接口返回的 token 已脱敏，
    局部更新时可只提交需要变更的字段（如仅换 token / 仅调速率），无需回传明文 token。
    """

    base_url: str | None = None
    model_name: str | None = None
    token: str | None = None
    requests_per_second: float | None = None


class ProxyHealthConfig(BaseModel):
    """代理健康状态机参数（hot / warm / suspect / quarantine / dead）。

    状态与冷却的明细放在 Redis 热缓存（见 ``Utils/代理/数据库操作/ProxyHealth.py``），
    MySQL 只保留 ``proxy_tab`` 原有的 status / score / success_times 语义，
    因此这里**都是运行期参数**，不涉及任何 DDL。

    env 覆盖（嵌套双下划线）：``PROXY_HEALTH__WARM_AFTER_FAILS=3``
    """

    # ---- EWMA 成功率：越快反映近期表现，越不容易被历史净累计（success_times）掩盖 ----
    ewma_alpha: float = Field(
        default=0.3, description="EWMA 平滑系数，0~1，越大越看重最近一次结果"
    )
    # ---- 连续失败 → 降档阈值（指数冷却的档位边界）----
    warm_after_fails: int = 3
    suspect_after_fails: int = 6
    quarantine_after_fails: int = 12
    dead_after_fails: int = 18
    # ---- 网络层失败冷却（10~30 分钟）：600s×2^档位 后夹在 [600, 1800] ----
    network_cooldown_min: int = 600
    network_cooldown_max: int = 1800
    # ---- 风控层（412/352）冷却（2~6 小时）：期间 refresh_proxy 不得复位 ----
    risk_cooldown_min: int = 7200
    risk_cooldown_max: int = 21600
    dead_cooldown: int = 21600
    # ---- fast 档准入：ews_success 下限 / 单代理在途并发上限 ----
    fast_min_ewma: float = 0.9
    fast_max_in_flight: int = 2
    # ---- slow 档探测：按比例掺入 cold / suspect 代理 ----
    # 只在**显式探活**时生效（RequestConf.allow_cold_probe=True 或本开关打开）。
    # 业务请求默认不掺 cold：未验证代理占比 99.6% 时（2026-12-02 实测
    # usable=484098 / hot=22），随机掺入等于「让业务流量去验证垃圾代理」。
    cold_probe_ratio: float = 0.15
    cold_probe_enabled: bool = Field(
        default=False,
        description="是否允许业务请求随机掺入 cold（未验证）代理。"
        "False（默认）= cold 只能由显式探活（RequestConf.allow_cold_probe）进入；"
        "置 True 仅用于「池子刚建立、还没验证过任何代理」的过渡期",
    )
    cold_pick_per_minute: int = Field(
        default=60,
        description="每进程每分钟最多直接取用多少条 cold 代理（按 cold_probe_ratio 命中后计数）。"
        "它的作用是防止同一批坏代理把重试预算反复吃掉：冷池 58 万条时，"
        "不设上限等于按业务 QPS 全速消耗。<=0 表示不限制（开关仍由 cold_probe_enabled / "
        "cold_probe_ratio 控制）",
    )
    # ---- slow 档（免费池默认车道）取用闸门：整体对齐老版本 select_proxy("rand") ----
    # 老版本口径是「随机取一条 status 可用的就用」。健康状态机现在只做**记账与排序偏好**
    # （record_success / record_failure 照常写），下面三个开关决定它是否还要「挡人」：
    #
    # - ``slow_skip_cooled_address=True``（默认开）：412/352 冷却仍然生效 —— 刚被风控的
    #   出口不该立刻再用；但**冷却不能变成空池理由**，候选全在冷却时会回退（见
    #   ``async_proxy_op_alchemy_mysql_ver._pick_proxy_by_tier_detailed``）；
    # - 网段冷却 / 段级在途 / dead 默认**不挡**：2026-11-16 事故里 hot 集合 15727 条中
    #   随机 25 条有 22 条 ewma=0.0、73 个网段在冷却，这三道闸门叠加后 8 小时
    #   3877 次 ProxyRetryBudgetExhausted(-5)，而池子里明明有大量 status 可用的行。
    #
    # 需要更严格（网段冷却也挡）时打开对应开关即可，无需改代码。
    slow_skip_cooled_address: bool = Field(
        default=True,
        description="slow 档是否优先跳过「冷却中」的地址（默认跳，但全命中时回退）",
    )
    slow_skip_cooled_prefix: bool = Field(
        default=False, description="slow 档是否跳过「冷却中 / 段内在途打满」的网段（默认不跳）"
    )
    slow_skip_dead: bool = Field(
        default=False, description="slow 档是否跳过 dead 状态代理（默认不跳，冷却仍由上面两个开关控制）"
    )
    # ---- 选代理：一次随机主键起点最多取多少候选行（保持 O(1)，禁止 ORDER BY）----
    # 12 条 / 3 次 = 3 次 MySQL 往返（实测 80ms）；32 条 / 2 次 ≈ 34ms 且候选更多，
    # 单条查询的成本主要是往返而不是行数，所以宁可在一次查询里多取几条。
    candidate_batch: int = 32
    pick_attempts: int = 2
    # ---- fast 档兜底（避免「自建出口冷却 + 网段冷却」时整条车道停摆）----
    # 取不到「EWMA 达标」的代理时，按 warm → cold 逐级放宽，但**不放宽冷却闸门**：
    # 坏出口已经被健康状态扣分/冷却，这里放宽的只是历史成功率门槛。
    fast_fallback_to_warm: bool = Field(
        default=True, description="fast 取不到达标代理时，允许降级到 warm（已证明可用但 EWMA 略低）"
    )
    fast_fallback_to_cold: bool = Field(
        default=True, description="warm 也没有时，允许 fast 降级到 cold 探测（未验证代理）"
    )
    # ---- 自适应采样：前缀冷却占比高时扩大候选批 ----
    prefix_block_expand_ratio: float = Field(
        default=0.5,
        description="候选里被前缀冷却 / 在途打满挡掉的比例超过它时，扩大候选批后重抽",
    )
    candidate_batch_max: int = Field(
        default=128, description="扩大采样后的候选批上限（一次索引范围扫描，禁止再放大）"
    )
    # ---- 优先从「已验证分档集合」（hot→warm）取样，取不到才回退随机采样 ----
    verified_sample: int = 8
    # ---- 在途计数 TTL：进程崩溃后计数自动过期，不会永久占住代理 ----
    in_flight_ttl: int = 120
    # ---- Redis 热缓存 ----
    redis_timeout: float = 2.0
    count_cache_seconds: int = 10
    # ---- 冷却代理定期回写 MySQL（update_ts 心跳），使 refresh_proxy 不会提前复位 ----
    persist_interval: int = 60
    persist_batch: int = 2000
    persist_heartbeat_seconds: int = Field(
        default=1800,
        description="冷却代理的 update_ts 心跳间隔（秒）：每轮只重写「比这更旧」的行。"
        "必须远小于 refresh_proxy 的 2h 复位窗口；调大能显著减少行锁数量",
    )
    persist_pipeline_chunk: int = Field(
        default=100,
        description="心跳读快照时每批 pipeline 的命令数上限：避免 redis-py 在事件循环线程上"
        "一次性同步解析上千条响应造成 >1s 的卡顿（拆分后每段同步耗时约几十毫秒）",
    )
    # ---- proxy_tab 批量写的建议锁（Redis）：refresh_proxy 与 flush_proxy_health 互斥 ----
    # 两个批量 UPDATE 顺着不同索引（status / computed_proxy_str）加锁，
    # 并发时会去改同一批行的二级索引条目，形成 AB-BA 循环等待 → MySQL 1213 死锁。
    batch_write_lock_ttl: int = Field(
        default=600, description="批量写建议锁 TTL（秒）：持有者崩溃后自动释放"
    )
    batch_write_lock_wait: float = Field(
        default=2.0, description="抢批量写建议锁的最长等待（秒）：等不到就跳过本轮"
    )
    # ---- 背压参数（**已停用**，2026-11-16 起不再按 hot/warm 收缩并发）----
    # 取免费池回退到「随机一条 status 可用的就用」后，hot/warm 不再代表「可用量」，
    # 按它收缩只会误伤正常抓取；老版本也没有这个机制。字段保留是为了 env 兼容
    # （``PROXY_HEALTH__HOT_LOW_WATERMARK`` 之类不需要再改，但也不再起作用）。
    hot_low_watermark: int = 200
    slow_shrink_min_ratio: float = 0.1
    backpressure_interval: int = 15
    # ---- 冷启动播种：Redis 无记录时按 MySQL 历史表现推断初始 EWMA ----
    seed_success_times: int = 3
    seed_min_score: int = 50
    # ================= 僵尸代理清理（按失败原因 + 时间窗口） =================
    # 见 async_proxy_op_alchemy_mysql_ver.clear_unusable_proxy：
    # 只删「窗口内失败次数达阈值且窗口内一次都没成功」的 network / unknown 代理；
    # response 只降权，risk_control（quarantine_times）永不进入删除候选。
    fail_network_delete_threshold: int = Field(
        default=5, description="近 zombie_window_days 天内 network 失败达到该次数才进删除候选"
    )
    fail_unknown_delete_threshold: int = Field(
        default=10, description="近 zombie_window_days 天内 unknown 失败达到该次数才进删除候选"
    )
    zombie_window_days: int = Field(
        default=7,
        description="失败计数的统计窗口（天）：窗口外的失败不计入删除判定",
    )
    clean_batch_size: int = Field(
        default=5000, description="清理任务单批删除行数（按主键分批，批间 sleep）"
    )
    clean_max_rows_per_run: int = Field(
        default=50000, description="清理任务单轮最多删除的行数（防止一次删太多）"
    )
    clean_batch_sleep_seconds: float = Field(
        default=0.2, description="清理任务批间等待（秒），避免持续占用行锁 / IO"
    )
    slow_zombie_probe_ratio: float = Field(
        default=0.05,
        description="slow 档随机采样时，抽中 success_times<0 僵尸代理的比例（用于重新分类；"
        "0 = 不探活僵尸，fast 档永远不取僵尸）",
    )
    # ================= 前缀级（网段）判定 =================
    # 风控按网段聚合：IPv6 常见 /64、IPv4 常见 /24。同一段内换地址对服务端还是同一个来源，
    # 所以连续失败 / EWMA / 冷却 / 并发配额都按前缀算（地址级明细只留作日志）。
    # 见 Utils/代理/mdoel/ProxyPrefix.py 与 docs/be-bilibili-crawler-代理选取与获取策略计划书.md 第 8 节。
    prefix_v4_length: int = Field(default=24, description="IPv4 归并前缀长度")
    prefix_v6_length: int = Field(default=64, description="IPv6 归并前缀长度")
    allow_ipv6_pool: bool = Field(
        default=False,
        description="是否允许公共代理池采集 / 使用 IPv6 代理（默认关闭，保持历史行为）。"
        "仅在宿主机有原生 IPv6 出口时开启；否则 IPv6 代理会全部记为网络失败，"
        "可能被僵尸代理清理任务误删。关闭时 format_proxy 对 IPv6 串返回 None",
    )
    prefix_inflight_limit: int = Field(
        default=2, description="同一前缀允许的在途并发上限（打满会整段被封，宁可变慢）"
    )
    prefix_network_fail_threshold: int = Field(
        default=3,
        description="前缀级连续网络失败达到多少次才开始冷却（避免单个坏代理停掉整段）",
    )
    # 412/352 是段级风控信号：冷却记在前缀上，且阶梯 2h → 6h → 24h（可配，最后一级为上限）
    prefix_risk_cooldown_first: int = Field(
        default=7200, description="412/352 第 1 级前缀冷却（秒）"
    )
    prefix_risk_cooldown_second: int = Field(
        default=21600, description="412/352 第 2 级前缀冷却（秒）"
    )
    prefix_risk_cooldown_max: int = Field(
        default=86400, description="412/352 第 3 级及以后的前缀冷却上限（秒）"
    )
    prefix_risk_ladder_min_failures: int = Field(
        default=8,
        ge=1,
        description="风控阶梯升级所需的最小失败绝对量（按 scope 累计 fail_total）。"
        "低于该值只施加第一级冷却，避免低样本 scope 仅 4 次失败就跳到 24h。",
    )
    prefix_risk_decay_seconds: int = Field(
        default=6 * 3600,
        ge=0,
        description="风控阶梯按时间自动衰减的间隔（秒）：距最后一次更新超过该值时，"
        "下一次失败判定先把 risk_level 回落一级；0=关闭时间衰减。",
    )
    # ================= 风控域（risk scope）：前缀 × 接口维度 =================
    # B 站各接口风控相互独立（web / gRPC 分开、topic / dynamic 分开）。历史实现只按
    # 「出口前缀」记账，一个接口 -352 会把整条出口对所有接口一起冷却（2026-11-17 事故）。
    # 映射表在此声明（通用机制：不在 Utils/代理/** 里硬编码任何站点域名 / 业务接口）。
    # 匹配口径：对 url 的 path 做 fnmatch，命中即返回「通道:业务域」；顺序即优先级。
    risk_scope_rules: list[tuple[str, str]] = Field(
        default_factory=lambda: [
            ("/x/topic*", "topic"),
            ("/x/polymer/web-dynamic*", "dynamic"),
            ("/bilibili.app.dynamic.v2.Dynamic/DynDetail", "dynamic"),
            ("/bilibili.app.dynamic.v2.Dynamic/DynDetails", "dynamic"),
            ("/bilibili.app.dynamic.v2.Dynamic/DynSpace", "dynamic"),
        ],
        description="(url path 模式, 业务域) 列表：用于把请求归并到「通道:业务域」风控域",
    )
    risk_scope_enforce: bool = Field(
        default=True,
        description="是否按 scope 维度记账 / 判定风控冷却。False = 回退历史全局桶（灰度回滚开关），"
        "调用方未传 scope 时同样回退全局桶",
    )
    risk_scope_dual_write: bool = Field(
        default=False,
        description="双写开关：按 scope 记账时同时写一份全局桶，便于灰度关闭 enforce 后无缝回退",
    )
    risk_write_db_status: bool = Field(
        default=False,
        description="412 是否把 status=-412 写回 MySQL。False = 只写 Redis 健康度（与 gRPC -352 口径一致），"
        "避免候选查询 status==0 把该代理在所有接口上一并剔除",
    )
    # ================= 单轮抓取的跨源去重（Redis SET） =================
    # 58 万条去重集合整轮驻留进程内存 ≈ 90MB，并产生海量短命小对象撑大 pymalloc arena；
    # 改为每轮一个 Redis SET（与 ProxyHealth 同库），轮末 DEL + TTL 兜底。
    proxy_dedup_key_prefix: str = Field(
        default="proxy_dedup",
        description="单轮抓取去重 SET 的 key 前缀（实际 key = 前缀:轮次令牌）",
    )
    proxy_dedup_ttl_seconds: int = Field(
        default=7200,
        description="去重 SET 的 TTL（秒）：进程被杀时由 Redis 自动清理",
    )
    proxy_dedup_batch_size: int = Field(
        default=2000,
        description="写入去重 SET 的单批条数（pipeline 一次往返，禁止逐条 await）",
    )
    proxy_dedup_delete_batch: int = Field(
        default=5000,
        description="proxy_tab 去重时每个短事务最多删除的行数（分批 + LIMIT，避免长事务锁表）",
    )
    proxy_dedup_use_legacy_delete: bool = Field(
        default=False,
        description="是否使用旧的 ORM 全量去重实现（仅回滚对照；默认走 computed_proxy_str 分批删除）",
    )
    proxy_fetch_queue_batches: int = Field(
        default=8,
        description="抓取流水线队列最多缓存多少批（每批 proxy_dedup_batch_size 条）。"
        "源站解析快于入库时用背压把内存压在「队列批次 + 在途批」以内，避免无界积压",
    )
    # ================= 自建 IPv6 出口（专线） =================
    # 它是「一条固定出口」而不是「可轮换的 IP 池」：不再伪造 score/success_times=10000，
    # 也不豁免健康记账；独立通道 + 独立 QPS 配额，352 同样进入前缀冷却。
    local_ipv6_channel: str = Field(
        default="local-ipv6", description="自建出口的通道名（QPS 配额按通道独立计数）"
    )
    # 默认 0 = 业务通道不限速：2026-11-17 生产排查显示专线本身健康（直测 200 / 87~250ms），
    # 是 3 req/s 的通道配额把约一半请求挤进了公共池（会话池排队 → 空消息 TimeoutError）。
    # 字段保留作为回滚开关（``PROXY_HEALTH__LOCAL_IPV6_QPS=3``，改 env + 重启即可，不动代码）。
    # **风险**：去掉限速后单条固定出口只剩「前缀风控冷却」兜底 —— 412/352 会触发 /64
    # 冷却 2h / 6h / 24h；若风控命中明显上升，用上面的 env 把配额加回来。
    local_ipv6_qps: float = Field(
        default=0.0,
        description="自建出口**业务通道**的独立 QPS 配额（固定 1 秒窗口；<=0 表示不限）。"
        "默认不限速，单条固定出口仅靠前缀风控冷却兜底（412/352 → /64 冷却 2h/6h/24h）；"
        "需要限速时用 PROXY_HEALTH__LOCAL_IPV6_QPS=3 覆盖回滚",
    )
    # 仅在 local_ipv6_qps > 0 时才会走到等待分支；不限速时本字段不生效。
    local_ipv6_qps_wait: float = Field(
        default=1.0, description="自建出口超出配额时最多等待多久（秒），之后快速失败"
        "（仅 local_ipv6_qps > 0 时生效）"
    )
    local_ipv6_weight: int = Field(
        default=10, description="非强制场景下抽到自建出口的权重（相对 pool_weight）"
    )
    pool_weight: int = Field(
        default=1000, description="非强制场景下抽到代理池的权重（相对 local_ipv6_weight）"
    )
    local_ipv6_cooling_pool_fallback: bool = Field(
        default=True,
        description="专线冷却 / 超额时，强制专线的请求是否允许降级到代理池"
        "（False = 直接快速失败交回队列，等专线冷却结束）。"
        "**不作用于 local_exit_only 请求**：专线独占请求永远不降级",
    )
    # ---- 专线独占通道（RequestConf.local_exit_only）：独立 QPS，不与业务通道抢额度 ----
    local_exit_only_channel: str = Field(
        default="local-ipv6-cookie-meta",
        description="专线独占请求的通道名：QPS 配额按通道独立计数，"
        "与业务通道 local_ipv6_channel 完全分开（互不抢占）",
    )
    local_exit_only_qps: float = Field(
        default=10.0,
        description="专线独占通道的独立 QPS 配额（固定 1 秒窗口；<=0 表示不限）。"
        "它只约束 cookie / metadata 这类激活请求，不影响业务通道"
        "（业务通道 local_ipv6_qps 默认已不限速）",
    )
    local_exit_ignore_risk_cooldown: bool = Field(
        default=True,
        description="是否允许 RequestConf.ignore_risk_cooldown 生效（跳过自建出口前缀风控冷却）。"
        "关闭后所有请求都按冷却判定，用于风控异常时的全局回退开关",
    )
    local_exit_gate_report_interval: float = Field(
        default=300.0,
        description="自建出口（专线）用量占比的周期日志间隔（秒）："
        "说明业务请求当前有多少走专线、多少降级到代理池，冷却起止另各打一条 WARNING",
    )
    # ---- 健康记账合批（见 ProxyHealth._enqueue_write / _flush_writes）----
    health_write_batch_enabled: bool = Field(
        default=True,
        description="代理健康记账是否走内存队列 + 后台 flusher 合批写 Redis。"
        "关闭后恢复为每次 record_* 同步写 pipeline（回滚开关）",
    )
    health_write_batch_size: int = Field(
        default=100,
        ge=1,
        description="合批写：缓冲区达到多少条命令就立即 flush 一次 pipeline",
    )
    health_write_flush_interval: float = Field(
        default=1.0,
        gt=0,
        description="合批写：后台 flusher 的最大等待窗口（秒）。"
        "进程被杀/重启时未落盘的记账允许丢失（只影响健康度，不影响任务）",
    )
    health_write_max_buffer: int = Field(
        default=2000,
        ge=1,
        description="合批写：缓冲上限，超过则强制 flush（防止异常流量下内存无界增长）",
    )


class DnsCacheConfig(BaseModel):
    """DNS 解析缓存（TTL + 单飞 + 并发上限）。

    env 覆盖（嵌套双下划线）：``DNS_CACHE__TTL_SECONDS=600``、``DNS_CACHE__ENABLED=false``。
    只做通用机制，不含任何站点 / 业务专属逻辑。
    """

    enabled: bool = Field(
        default=True,
        description="是否启用 DNS 缓存。关闭后 resolve_host 直接走 loop.getaddrinfo（回滚开关）",
    )
    ttl_seconds: int = Field(
        default=300,
        ge=1,
        description="DNS 缓存 TTL（秒）。容器服务名在启动预热后，过期才重新解析",
    )
    max_concurrent: int = Field(
        default=8,
        ge=1,
        description="全局并发解析上限：同一事件循环内同时进行的 getaddrinfo 数量",
    )
    slow_threshold_seconds: float = Field(
        default=0.2,
        gt=0,
        description="getaddrinfo 耗时超过该阈值记 WARNING，其余 debug",
    )
    pin_proxy_hosts: bool = Field(
        default=True,
        description="启动时把自建出口代理 URL 的域名 host 一次性解析固化为 IP。"
        "关闭后代理 URL 原样交给 libcurl",
    )
    pin_service_hosts: bool = Field(
        default=True,
        description="导入期一次性解析 MySQL/Redis/RabbitMQ 的容器服务名为 IP 并固化到连接串。"
        "这样连接池重建时不再触发 getaddrinfo 风暴；关闭后保留服务名（回滚开关）",
    )
    reject_domain_proxies: bool = Field(
        default=True,
        description="代理入库/选号前是否拒绝域名代理（只允许 IP:port）。"
        "关闭后仅记 metric 不拦截",
    )
    warm_service_hosts: list[str] = Field(
        default_factory=list,
        description="除内置基础设施 host 外，启动期额外预热的 host 列表",
    )


class ProxyRetryTierConfig(BaseModel):
    """单个档位的重试预算（见 ``RequestRetryPolicy``）。"""

    max_rounds: int | None = 2
    attempts_per_round: int = 3
    backoff_base: float = 0.2
    backoff_max: float = 1.0
    backoff_jitter: float = 0.2
    # 单次请求累计重试等待上限（秒）：即使 max_rounds=None，也不会让单个任务重试数小时
    max_total_seconds: float | None = 10.0
    #: 总尝试次数上限（与「轮数 × 每轮次数」并行生效）：slow 档轮数不限，
    #: 靠这个把「单请求无限重试」截断（与 gRPC 侧的 request_max_attempts 同口径）
    max_total_attempts: int | None = None
    #: 单请求从进入 wrapper 起的**墙钟**上限（秒，含每次请求本身耗时）：
    #: ``max_total_seconds`` 只累计 sleep，代理 30s 超时 × N 次并不会被它挡住
    max_elapsed_seconds: float | None = None
    log_interval: int = 50


class ProxyRetryConfig(BaseModel):
    """已知错误的重试预算分级。

    - ``fast``：换 2 轮代理、每轮 3 次后快速失败（总 6 次）；
    - ``slow``：大预算 + 指数退避封顶 60s（等待期间让出 worker 并发额度）。

    env 覆盖：``PROXY_RETRY__SLOW__BACKOFF_MAX=90``

    ``dead_switch_max_attempts`` 是**独立于档位预算**的「死代理换号」额度：
    代理返回非 JSON / 空 body（``RequestProxyDeadError``）时立即摘除并换下一条，
    不消耗 fast / slow 的重试次数与等待预算（见 ``request_wrapper``）。
    """

    dead_switch_max_attempts: int = Field(
        default=4,
        description="单个请求内「代理返回非 JSON / 空 body → 立即换代理」的最大次数；"
        "超过后按池级失败收敛（触发熔断计数），env：PROXY_RETRY__DEAD_SWITCH_MAX_ATTEMPTS",
    )

    fast: ProxyRetryTierConfig = ProxyRetryTierConfig(
        max_rounds=2,
        attempts_per_round=3,
        backoff_base=0.2,
        backoff_max=1.0,
        backoff_jitter=0.2,
        max_total_seconds=10.0,
        log_interval=20,
    )
    slow: ProxyRetryTierConfig = ProxyRetryTierConfig(
        max_rounds=None,
        attempts_per_round=3,
        backoff_base=2.0,
        backoff_max=60.0,
        backoff_jitter=0.2,
        # 3 分钟：足够等到「后台补池 / 短暂网络抖动」恢复，又不会让单个 worker 挂几小时
        max_total_seconds=180.0,
        # 轮数不限（等池子恢复），但总次数与墙钟都要有上限：
        # 2026-12-03 极验不可用时，slow 档「次数不限」让单请求在故障期无限重试
        max_total_attempts=8,
        max_elapsed_seconds=600.0,
        log_interval=10,
    )

    def policy_for(self, tier: ProxyTier) -> RequestRetryPolicy:
        cfg = self.slow if tier is ProxyTier.SLOW else self.fast
        return RequestRetryPolicy(
            tier=tier,
            max_rounds=cfg.max_rounds,
            attempts_per_round=cfg.attempts_per_round,
            backoff_base=cfg.backoff_base,
            backoff_max=cfg.backoff_max,
            backoff_jitter=cfg.backoff_jitter,
            max_total_seconds=cfg.max_total_seconds,
            max_total_attempts=cfg.max_total_attempts,
            max_elapsed_seconds=cfg.max_elapsed_seconds,
            log_interval=cfg.log_interval,
        )


class BiliCookieConfig(BaseModel):
    """B 站 web cookie 池参数（见 Service/GrpcModule/Grpc/Bapi/BiliCookie.py）。

    env 覆盖（嵌套双下划线）：``BILI_COOKIE__WARMUP_COUNT=4``
    """

    # 池容量必须明显大于 warmup_count：``warmup_bili_cookie_pool`` 里有
    # ``min(target, pool_size)`` 截断，且内存池是 LRU —— 50:50 会顶满并互相挤掉。
    pool_size: int = Field(default=100, description="cookie 池最大容量（超过后挤掉最旧的）")
    ttl_seconds: int = Field(
        default=8 * 3600, description="单个 cookie 在池内的有效期（秒）"
    )
    # 默认 50：与生产并发（lottery_api=20 等）匹配，避免首批请求现场跑完整生成链路；
    # 预热按 3 路并发生成，单个失败重试 1 次后跳过，不会因为一个失败停在 0~1 个。
    warmup_count: int = Field(
        default=50,
        description="启动期预热的 cookie 个数：避免首个请求现场跑完整生成链路",
    )
    warmup_on_startup: bool = Field(
        default=True, description="是否在启动期后台预热 cookie 池（IS_DEV 下始终不预热）"
    )
    max_352_prefixes: int = Field(
        default=3,
        description="同一个 cookie 被多少个**不同出口前缀**报 -352 后判定不可用。"
        "按前缀去重而不是按次数，避免一个坏出口把整个 cookie 池废掉",
    )
    # ---- Redis 持久化（跨进程 / 重启复用，见 Models/AntiRisk/Bili/CookieRedisStore.py）----
    persist_to_redis: bool = Field(
        default=True,
        description="是否把 web cookie 池持久化到 Redis。关闭后回到原进程内存池",
    )
    redis_key_prefix: str = Field(
        default="bili:web_cookie:",
        description="Redis key 前缀：`<prefix><uuid>` 存 cookie，`<prefix>lru` 是淘汰用 zset",
    )
    redis_pool_size: int = Field(
        default=200,
        description="Redis 池最大条目数（LRU 淘汰）。与内存 pool_size 独立，"
        "内存池只承载本进程最近用到的那些",
    )
    redis_timeout: float = Field(
        default=2.0,
        description="Redis 读写超时（秒）：cookie 池是尽力而为，超时立即降级到内存池",
    )


class WebSessionConfig(BaseModel):
    """Web 会话复用 / 指纹绑定参数（见 Utils/代理/SessionPool.py）。

    env 覆盖（嵌套双下划线）：``WEB_SESSION__POOL_TTL_SECONDS=600``
    """

    pin_fingerprint: bool = Field(
        default=True,
        description="是否按会话键（buvid / _uuid）固定 TLS 指纹与 UA。"
        "关闭后回退到每请求随机 target（仅用于线上 -352 异常时的回滚开关）",
    )
    pool_enabled: bool = Field(
        default=True, description="是否启用 AsyncSession LRU/TTL 池（业务请求复用连接）"
    )
    # 50 个预热 cookie + 匿名 ``anon:web`` ≈ 51 个会话键，64 太紧：
    # LRU 会把仍在用的 cookie 会话挤掉重连（会话池意义消失）。
    pool_max_sessions: int = Field(
        default=128, description="池内最多保留多少个会话（按 LRU 淘汰）"
    )
    pool_ttl_seconds: float = Field(
        default=300.0, description="会话空闲超过该秒数后关闭并从池中移除"
    )
    # None = 按 ``Settings.web_session_pool_max_clients``（ConcurrencyConfig 汇总）自动计算；
    # 显式值优先，仍可用 ``WEB_SESSION__POOL_MAX_CLIENTS=20`` 覆盖。
    pool_max_clients: int | None = Field(
        default=None,
        description="单个 AsyncSession 的 curl 句柄并发上限；None = 按爬虫并发自动计算",
    )
    network_loop_enabled: bool = Field(
        default=True,
        description="把 curl_cffi 的请求执行（multi socket 回调 / 超时检查）隔离到"
        "独立的事件循环线程，主循环只 await future（见 Utils/代理/network_loop.py）。"
        "关闭 = 回滚到在 uvicorn 事件循环里直接执行，仅用于线上异常时紧急回滚",
    )


class CrawlerThrottleConfig(BaseModel):
    """业务请求随机节流 / 浏览路径模拟（见 Utils/代理/BrowsingPacer.py）。

    env 覆盖：``CRAWLER_THROTTLE__BUSINESS_THROTTLE_MIN_S=0.2``
    """

    business_throttle_enabled: bool = Field(
        default=True, description="是否在业务请求之间插入随机短等待"
    )
    business_throttle_min_s: float = Field(default=0.1, description="短等待下限（秒）")
    business_throttle_max_s: float = Field(default=0.5, description="短等待上限（秒）")
    path_simulation_enabled: bool = Field(
        default=True,
        description="是否按低概率插入一次「浏览路径」级别的较长停顿"
        "（模拟用户看完一条动态再点下一条）",
    )
    path_simulation_prob: float = Field(
        default=0.15, description="每次业务请求触发浏览路径停顿的概率（0~1）"
    )
    path_simulation_min_s: float = Field(
        default=0.8, description="浏览路径停顿下限（秒）"
    )
    path_simulation_max_s: float = Field(
        default=3.0, description="浏览路径停顿上限（秒）"
    )


class GrpcDeviceConfig(BaseModel):
    """gRPC 设备池（buvid / 指纹 / UA）的风控处理参数。

    -352 是出口风控：cookie / 设备 / 出口前缀三者耦合，不能一遇 -352 就剔除设备，
    否则一个坏网段会把设备池逐台清空（见 ``Utils/GrpcUtils/metadata/device_pool.py``）。
    """

    max_352_prefixes: int = Field(
        default=3,
        description="同一设备被多少个**不同出口前缀**报 -352 后才判定设备不可用并剔除",
    )
    risk_ttl_seconds: int = Field(
        default=6 * 3600, description="-352 前缀记账的保留时长（秒）"
    )
    max_352_times: int = Field(
        default=1,
        description="同一设备累计多少次 -352（已拿到极验 token 仍被拒）就重建 metadata"
        "（原硬编码 3：实测第一次被拒就是设备/出口已被标记，继续换 IP 只是白跑）",
    )
    recreate_device_on_352: bool = Field(
        default=True,
        description="-352 后是否立刻丢弃当前 metadata 并重建：352 的第一处置是**换设备**，"
        "而不是无限换 IP（同一设备换任何出口都会被拒）",
    )
    grpc_proxy_schemes: list[str] = Field(
        default=["http", "https"],
        description="gRPC 通道允许的代理协议：gRPC 是 HTTP/2 + TLS，只能走 http CONNECT 隧道，"
        "socks4 / socks5 / 无协议代理必然失败（取到就丢弃重取）",
    )
    grpc_base_uris: list[str] = Field(
        default=["https://app.bilibili.com", "https://grpc.biliapi.net"],
        description="gRPC 请求入口（按顺序优先、整条请求失败后回退）：真实客户端抓包走 "
        "app.bilibili.com（grpc.override_host），保留 grpc.biliapi.net 作为兜底入口；"
        "env GRPC_DEVICE__GRPC_BASE_URIS 可覆盖",
    )
    pool_fail_streak_to_local: int = Field(
        default=2,
        description="gRPC 池代理连续多少次**连接失败**后改走专线：免费池对 HTTP/2 经常整片不可用，"
        "按权重随机（1000:2）永远抽不回专线，每条请求都白等 30s 超时",
    )
    local_exit_fail_cooldown_seconds: int = Field(
        default=120,
        ge=0,
        description="专线（自建出口）网络层失败后的冷却时间（秒）：冷却期内快速失败并带剩余秒数，"
        "到期后自动恢复使用专线，不需要等新轮次或重启容器；0 = 关闭冷却，立即重试",
    )
    # ---- 单请求的重试上限（2026-12-03 事故：极验不可用 → 每条请求无限重试）----
    request_max_attempts: int = Field(
        default=5,
        description="单次 gRPC 请求的最大尝试次数（连接失败 / -352 / 未知错误都算一次）；"
        "超过直接抛错交给调用方按失败处理，不再 while 1 无限重试",
    )
    request_budget_seconds: float = Field(
        default=120.0,
        description="单次 gRPC 请求的总时长预算（秒）：到点即抛错，单次请求仍受 timeout 约束",
    )
    captcha_fail_streak_limit: int = Field(
        default=2,
        description="连续多少次「-352 且极验未取得 token」（验证码服务不可用 / 验证码获取失败）"
        "就判定验证码链路故障并快速失败：这时重建设备没有任何意义，只会把设备池与内存耗空",
    )
    captcha_failover_max_attempts: int = Field(
        default=1,
        description="极验链路连续失败达到 captcha_fail_streak_limit 后，先**换出口**再试几次"
        "（0 = 直接快速失败）。只换出口、不换设备：-352 是出口风控信号，"
        "换设备会把设备池逐台清空（见 _note_device_prefix_risk）",
    )
    captcha_unresolvable_cooldown_ladder: list[int] = Field(
        default=[30 * 60, 60 * 60, 120 * 60],
        description="captcha 硬拒绝（``code=0`` 但服务端不下发 geetest，"
        "``captcha_unresolvable``）对「出口前缀 + 当前 gRPC 风控域」施加的冷却阶梯（秒，"
        "按该前缀累计命中次数递增，超出末级按上限）：建议 30~120 分钟。"
        "这种出口无法通过 captcha 解除风控，继续重用只会增加「恶意重试」特征"
        "（2026-12-09：单一出口 61.52.131.172 占 4110/4471 次 no_geetest）",
    )
    captcha_unresolvable_device_prefix_limit: int = Field(
        default=2,
        description="同一设备在多少个**不同出口前缀**上收到 captcha 硬拒绝（no_geetest）"
        "才判定设备身份被咬死并从设备池剔除（重建）；单个前缀命中只冷却出口、不剔除设备，"
        "避免一个坏前缀把设备池清空",
    )
    prefer_local_352_window_seconds: float = Field(
        default=30 * 60.0,
        description="-352 之后「专线优先」的时间窗（秒，原硬编码 30 分钟）："
        "窗口内即使抽到代理池也改走专线。0 = 关闭该偏好（出口完全交给闸门 / 风控冷却决定），"
        "专线出口被 -352 标记时调小它即可避免长时间锁死专线",
    )
    # ---- metadata 池（配额 / 建链）----
    metadata_wait_timeout_seconds: float = Field(
        default=60.0,
        description="等 metadata 池空位的最长等待（秒）：超过抛错，不再 while 1 + sleep(1) 永久挂住",
    )
    metadata_build_max_attempts: int = Field(
        default=3,
        description="新建一台 metadata（buvid / ticket / abserver）的最大尝试次数："
        "bili-ticket 获取失败以前是 sleep 30s 后无限重试",
    )
    metadata_build_timeout_seconds: float = Field(
        default=120.0,
        description="新建一台 metadata 的总时长预算（秒）：防止建链卡死把队列耗空",
    )
    # ---- 故障态日志聚合 ----
    log_aggregate_interval_seconds: float = Field(
        default=60.0,
        description="同类事件（-352 / 专线降级 / 池无 http 代理 / 极验失败）的日志聚合间隔（秒）："
        "同一原因每个窗口只打 1 条 WARNING，明细降 debug",
    )


class GaiaRegisterConfig(BaseModel):
    """gaia-vgate register / validate 的请求构造参数（见
    ``Service/GrpcModule/Grpc/Bapi/GeetestHandler.py``）。

    2026-12-06 生产事故：register 固定返回 ``{"code":100000,"message":"验证码获取失败"}``
    （单次启动累计 8,184 条），-352 永远换不到 ``x-bili-gaia-vtoken``。排障结论是
    「请求自证的身份前后不一致 + 出口/会话与触发 -352 的请求漂移」，因此这里把
    「发哪些身份头」「版本取谁」做成可配项，线上不重启代码即可调整：

    env 覆盖（嵌套双下划线）：
      ``GAIA_REGISTER__SEND_DEVICE_IDENTITY_HEADERS=false``
      ``GAIA_REGISTER__REFERER=https://www.bilibili.com/h5/risk-captcha``
    """

    referer: str = Field(
        default="https://www.bilibili.com/h5/risk-captcha",
        description="register / validate 的 referer：留空表示不发该头（纯 App 请求不带 referer）",
    )
    send_device_identity_headers: bool = Field(
        default=True,
        description="是否携带设备身份头（buvid / fp_local / fp_remote / session_id / guestid / "
        "x-bili-ticket）：这些头与触发 -352 的 gRPC 请求同源，服务端据此判断「挑战的请求者"
        "是不是同一台设备」。关掉即退回「只带 buvid + ticket」的老口径（排障对比用）",
    )
    align_statistics_with_ua: bool = Field(
        default=True,
        description="statistics.version / build 是否以 **UA 里声明的版本**为准："
        "历史问题是 UA 写着 BiliApp/8130300（=8.13.0）而 statistics.version 传 9.20.0，"
        "同一请求自证两个版本号，register 直接回 100000",
    )
    send_build_param: bool = Field(
        default=True, description="是否在 register 表单里补 ``build`` / ``channel`` / ``c_locale``"
    )
    voucher_single_use: bool = Field(
        default=True,
        description="同一 v_voucher 只允许请求一次（官方文档：同一有效 v_voucher 只能请求一次）："
        "重复发送必然 100000，属于把「验证码获取失败」刷成日志噪音；"
        "打开后重复的 voucher 直接跳过、不再发请求",
    )
    voucher_max_attempts: int = Field(
        default=2,
        description="同一 v_voucher 允许发送的最大次数（默认 2 = 首次 + 网络层失败后重试一次）："
        "只有**没收到响应**的网络层失败才允许重试；一旦收到响应就按一次性消费标记，"
        "不再重发（避免「首次超时 → 重试被 skip → 必然拿不到 token」）",
    )
    captcha_stats_log_interval_seconds: float = Field(
        default=300.0,
        description="按出口的 captcha 统计（no_geetest / register / token 成功失败）"
        "输出 WARNING 汇总的最小间隔（秒，0 = 每个事件都输出）",
    )
    log_aggregate_interval_seconds: float = Field(
        default=60.0,
        description="gaia register / validate 同类告警的日志聚合间隔（秒）："
        "验证码风暴期间同一事件每个窗口只打 1 条 WARNING，被抑制条数带 suppressed 输出，"
        "明细降 debug（与 grpc 侧 log_aggregate_interval_seconds 同口径）",
    )
    voucher_log_prefix_len: int = Field(
        default=12, description="日志里 voucher 保留的前缀长度（完整值不落盘）"
    )


class LoopMonitorConfig(BaseModel):
    """事件循环卡顿监控 / 取证（见 ``Utils/FastAPI/loop_monitor.py``）。

    全程不打开 ``PYTHONASYNCIODEBUG``：loop 侧只维护一个纯内存心跳，
    另一个 daemon 线程在心跳停滞时取事件循环线程的同步调用栈落盘。

    env 覆盖（嵌套双下划线，例如彻底关掉噪音）：
      ``LOOP_MONITOR__ENABLED=false``
      ``LOOP_MONITOR__THRESHOLD=2.0``
      ``LOOP_MONITOR__ALERT_INTERVAL=1800``
    """

    enabled: bool = Field(
        default=True, description="是否启动卡顿监控（关掉后既不采样也不抓栈）"
    )
    threshold: float = Field(
        default=1.0, description="单次回调阻塞超过该秒数视为卡顿（历史默认值，勿轻易调大）"
    )
    interval: float = Field(default=0.5, description="loop 侧心跳采样间隔（秒）")
    alert_interval: float = Field(
        default=600.0,
        description="卡顿告警 / 抓栈的最小间隔（秒）：持续卡顿时只留着第一条 + 周期性续报",
    )
    capture_stack: bool = Field(
        default=True,
        description="卡顿时是否抓事件循环线程的同步调用栈（取证能力，默认开）",
    )
    stack_max_frames: int = Field(
        default=40, description="单条栈最多保留的帧数（只保留最靠近阻塞点的尾部）"
    )
    sample_interval: float = Field(
        default=0.1,
        description="卡顿期间取证线程连续采样事件循环栈的间隔（秒）：恢复后把重复出现的"
        "最内层帧聚合成 event=event_loop_stall_stack_sampled",
    )
    sample_max_samples: int = Field(
        default=60, description="单轮卡顿最多保留的连续采样数（防止长时间卡死时无限占内存）"
    )
    sample_top_frames: int = Field(
        default=3, description="采样聚合日志里最多列出的「最内层帧」条数（按重复次数降序）"
    )
    gc_observe: bool = Field(
        default=True,
        description="是否用 gc.callbacks 观测单次 GC 耗时（>gc_pause_threshold 记 "
        "event=event_loop_gc_pause），并在卡顿恢复日志里附带 gen2 collections 增量",
    )
    gc_pause_threshold: float = Field(
        default=0.1, description="单次 GC 超过该秒数才记 event=event_loop_gc_pause"
    )
    gc_freeze_on_startup: bool = Field(
        default=True,
        description="startup_done 后调用 gc.freeze()：把启动期创建的模块 / 类 / 函数等"
        "移出 GC 扫描集合，降低每次 gen2 全量回收的耗时",
    )
    gc_gen0_threshold: int = Field(
        default=0, description="GC gen0 阈值；<=0 保持解释器默认（700）"
    )
    gc_gen1_threshold: int = Field(
        default=0, description="GC gen1 阈值；<=0 保持解释器默认（10）"
    )
    gc_gen2_threshold: int = Field(
        default=200,
        description="GC gen2 阈值（默认 10 → 200，gen2 全量回收频率进一步降低）；"
        "<=0 保持解释器默认。配合启动 / 周期性 gc.freeze 使用，"
        "避免每次全量回收扫描长期存活对象（2026-12 治理：单次 gen2 停顿目标 <=0.2s）",
    )
    gc_periodic_maintenance_enabled: bool = Field(
        default=True,
        description="是否启动低频 GC 维护任务（见 FastapiLifespan._gc_maintenance_loop）："
        "周期性执行 gc.collect，默认不 freeze（避免永久代只增不减）；0 / false 可关闭回滚",
    )
    gc_maintenance_interval_seconds: float = Field(
        default=300.0,
        description="低频 GC 维护任务的间隔（秒）：默认 300s 一次",
    )
    gc_maintenance_collect_generation: int = Field(
        default=2,
        description="GC 维护任务手动 collect 的世代（2=全量回收，0/1=只回收年轻代；"
        "-1=不手动 collect）。",
    )
    gc_maintenance_freeze_enabled: bool = Field(
        default=False,
        description="周期维护是否额外 gc.freeze()：默认 false，只在启动后 freeze 一次，"
        "防止运行期长期存活对象不断进入永久代、total_frozen 线性增长",
    )
    gc_maintenance_freeze_max_objects: int = Field(
        default=50000,
        description="仅当 gc_maintenance_freeze_enabled=true 时生效：待 freeze 的扫描集合"
        "（gc.get_objects 中未在永久代的对象数）小于该值才允许 freeze，避免大批量冻结",
    )
    gc_frozen_growth_alert_threshold: int = Field(
        default=100000,
        description="total_frozen 相对启动基线的增量超过该值时打 WARNING "
        "event=gc_frozen_growth_alert（0 = 关闭告警）",
    )
    faulthandler_enabled: bool = Field(
        default=False,
        description="是否额外用 faulthandler.dump_traceback_later 兜底（输出到 stderr，"
        "连 GIL 被 C 扩展占住的场景也能尽力打印；默认关，避免与业务日志重复）",
    )
    faulthandler_timeout: float = Field(
        default=30.0, description="faulthandler 兜底抓栈的超时（秒），repeat=True 周期性重复"
    )
    startup_milestones: bool = Field(
        default=True,
        description="启动期是否按阶段打 WARNING 里程碑（LOG_LEVEL=WARNING 下也可见，带耗时），"
        "用于定位「卡在 lifespan 哪一步」",
    )


class MemorySamplerConfig(BaseModel):
    """周期内存采样（见 ``Utils/FastAPI/memory_sampler.py``）。

    2026-12-03 事故复盘：故障期间 RSS 从 663MB 涨到 3.x GB（5GiB 限额），重启才恢复；
    ``/debug/memory`` 只能事后手工 curl，抓不到「涨的那一刻」。本采样把同一份数据
    按固定间隔记进日志：``debug`` 每次全量，``WARNING`` 每小时 1 条摘要。

    env 覆盖（嵌套双下划线）：``MEMORY_SAMPLER__ENABLED=false``、
    ``MEMORY_SAMPLER__INTERVAL_SECONDS=30``
    """

    enabled: bool = Field(default=True, description="是否启动周期内存采样")
    interval_seconds: float = Field(
        default=60.0, description="采样间隔（秒）：读 /proc 与 cgroup，纯文件读取，不阻塞事件循环"
    )
    summary_interval_seconds: float = Field(
        default=3600.0, description="WARNING 摘要间隔（秒）：默认每小时 1 条，其余走 debug"
    )
    top_types: int = Field(
        default=10, description="摘要里列出的「GC 类型增量 topN」条数"
    )


class MemoryDumpConfig(BaseModel):
    """开发期内存定量诊断（`/debug/memory?dump=1`）。

    生产默认关闭 tracemalloc（有 CPU / 内存开销）；仅排查时通过
    ``MEMORY_DUMP__TRACEMALLOC_ON_STARTUP=true`` 在开发/预发环境开启。
    """

    tracemalloc_on_startup: bool = Field(
        default=False,
        description="启动时是否 tracemalloc.start(25)：仅开发期排查原生/永久代增长时开启",
    )
    dump_top_types: int = Field(
        default=40, description="?dump=1 时输出的 GC 类型 topN"
    )
    dump_top_traces: int = Field(
        default=20, description="?dump=1 时输出的 tracemalloc 分配点 topN"
    )


class BapiLotteryGuardConfig(BaseModel):
    """BAPI ``lottery_notice`` 空转限流 / 退避（见 scrapyLotteryDataFromBapi.py）。

    env 覆盖（嵌套双下划线）：``BAPI_LOTTERY_GUARD__MAX_QPS=0.5``。
    进程级全局生效：DYN / RESERVE 两个机器人实例共用同一份配额与连续 null 计数。
    """

    enabled: bool = Field(default=True, description="是否启用预筛 + QPS 上限 + 连续 null 退避")
    prefilter_enabled: bool = Field(
        default=True,
        description="调用 BAPI 前是否用动态详情（Lotdata / Bilidyndetail.dynData）的抽奖特征预筛",
    )
    max_qps: float = Field(
        default=1.0, description="进程级全局 BAPI 抽奖接口 QPS 上限（>0 生效）"
    )
    consecutive_null_threshold: int = Field(
        default=30,
        description="连续多少个 BAPI 返回 null 后进入退避/熔断（<=0 关闭）",
    )
    backoff_seconds: float = Field(
        default=60.0, description="首次退避时长（秒），之后指数增长至 max_backoff_seconds"
    )
    max_backoff_seconds: float = Field(
        default=900.0, description="退避时长上限（秒）"
    )


class ServiceRole(StrEnumAutoDoc):
    """同一份代码承担的服务角色（由环境变量 SERVICE_ROLE 指定）。

    - ``crawler``：爬虫 + 查询 + 控制面 + MQ 消费 + RPC 服务端，默认值（不设变量时
      完全等同改造前）。开发环境想「不自动爬」用 ``IS_DEV=1`` 关掉定时任务，**不要**换这个角色：
      生产也是它，MQ 消费者与 ``FastapiApp.rpc.*`` 服务端只在这个角色里存在；
    - ``query``：纯查询，只挂只读路由，且**不做** alembic 迁移 / 不启动调度器 /
      不做 MQ 投递重试 / 不执行任何写库动作，可安全指向只读账号或生产只读副本；
    - ``api``：历史遗留的「只提供接口、不爬取」角色。对外路由与 ``crawler`` 基本一致
      （含 ``*ScrapyStatus`` 等控制面），但**不做** alembic 迁移 / 不启动调度器 /
      **不消费 MQ（因此没有 RPC 服务端）** / 不初始化 Milvus。已不再被任何 compose 使用
      （曾有 dev 容器 ``be-bilibili-crawler-api``，会让 ``FastapiApp.rpc.*`` 一直超时，已废弃），
      保留仅为兼容旧启动方式。

    三个角色共用同一份源码与镜像层：``crawler`` / ``api`` 走同一个入口 ``main.py``
    （api 由环境变量在启动期分支），只有 ``query`` 用独立入口 ``query_main.py``；
    镜像 target 见 Dockerfile.mono 的 ``crawler`` / ``crawler-query``。
    """

    CRAWLER = "crawler"
    QUERY = "query"
    API = "api"


class Settings(PushNotifySettingsMixin, BaseSettings):
    # 服务角色，见 ServiceRole。查询容器在 compose 里设 SERVICE_ROLE=query
    SERVICE_ROLE: ServiceRole = ServiceRole.CRAWLER
    MYSQL_HOST: str
    MYSQL_PORT: str
    MYSQL_USER: str
    MYSQL_PASSWORD: str
    REDIS_HOST: str
    REDIS_PORT: int
    REDIS_PWD: str
    RABBITMQ_HOST: str
    RABBITMQ_PORT: str
    RABBITMQ_USER: str
    RABBITMQ_PASSWORD: str
    # 推送渠道配置（message_config）、服务标识（SERVER_NAME / SERVER_ADDRESS）、
    # 渠道默认端点（pushme_url / pushplus_url）等共用项由 PushNotifySettingsMixin 提供，
    # 此处只覆盖本服务有差异的默认值（服务名）。
    SERVER_NAME: str = "be-bilibili-crawler"
    UNIDBG_HOST: str
    UNIDBG_PORT: str
    V2RAY_HOST: str
    V2RAY_PORT: str
    LLAMA_HOST: str  # llama 开个网络服务
    LLAMA_PORT: str
    PROXY_SERVER: str
    MILVUS_HOST: str
    MILVUS_PORT: str
    # be-message-service 地址：**已不再用于启动探活 / 运行时调用**（2.70.1）。
    # crawler 与它只通过 RabbitMQ 弱耦合（推送走 message_exchange / message.push，
    # message-service 不在线时消息留在队列里等它消费），所以这两个键保留仅为兼容
    # 现有 .env / compose（删除会导致带这些键的环境变量校验失败），代码里请勿再使用。
    MESSAGE_SERVICE_HOST: str = "be-message-service"
    MESSAGE_SERVICE_PORT: str = "18739"
    SHOW_LOG: int = 0
    # SHOW_LOG=0 时 stdout sink 的日志级别（DEBUG/INFO/WARNING/ERROR/CRITICAL），
    # 语义与 be-message-service 的 LOG_LEVEL 一致，可用同名环境变量覆盖。
    # 默认 WARNING：只保留告警与错误，压住日志量；
    # 需要看轮次 / 阶段等业务节点时，临时设 LOG_LEVEL=INFO 即可
    # （这些节点已在代码中按语义定级，不再需要用 CRITICAL 假扮）。
    LOG_LEVEL: str = "WARNING"
    IS_DEV: int = 1  # 默认开发环境

    # ===== GitHub 系资源（raw.githubusercontent.com / cdn.jsdelivr.net）的镜像 =====
    # 通用设置：任何需要通过 GitHub 拉文件的模块都读这里，不要各自硬编码镜像域名。
    # 语义与 RPA-Browser 的 settings.github_proxy_urls 一致：
    # - None 表示直连原始 URL（可与镜像混用）；
    # - 其余元素作为前缀拼在原 URL 之前（如 "https://ghproxy.net/" + raw URL）；
    # - **顺序即尝试顺序**，列表会持续追加新镜像，失效的留在原位置即可。
    # 可用同名环境变量覆盖（JSON 数组），例如：
    #   GITHUB_PROXY_URLS='[null, "https://ghproxy.net/"]'
    github_proxy_urls: list[str | None] = Field(
        default_factory=lambda: [
            None,
            "https://gh-proxy.com/",
            "https://gh-proxy.org/",
            "https://ghproxy.net/",
            "https://gh.b52m.cn/",
            "https://github.xxlab.tech/",
            "https://ghproxy.053000.xyz/",
            "https://proxy.yaoyaoling.net/",
            "https://gh.aaa.team/",
            "https://g.blfrp.cn/",
            "https://github.chenc.dev/",
            "https://github.dpik.top/",
            "https://github.cnxiaobai.com/",
            "https://gh.padao.fun/",
            "https://ghproxy.sakuramoe.dev/",
            "https://30006000.xyz/",
            "https://gh.monlor.com/",
            "https://ghp.keleyaa.com/",
            "https://ghproxy.mirror.skybyte.me/",
            "https://fastgit.cc/",
            "https://xiaomo-station.top/",
            "https://github-proxy.lixxing.top/",
            "https://gh.shiina-rimo.cafe/",
            "https://gh.idayer.com/",
            "https://gh.996986.xyz/",
            "https://gitproxy.mrhjx.cn/",
            "https://getgit.love8yun.eu.org/",
            "https://ghm.078465.xyz/",
            "https://gh.ddlc.top/",
            "https://git.yylx.win/",
            "https://gh.198962.xyz/",
            "https://proxy.baguoyuyan.com/",
            "https://ghproxy.imciel.com/",
            "https://jiashu.1win.eu.org/",
            "https://git.820828.xyz/",
            "https://gh.1k.ink/",
            "https://github.ihnic.com/",
            "https://ghpxy.hwinzniej.top/",
            "https://github.mlmle.cn/",
            "https://gp.871201.xyz/",
            "https://github.zzrbk.xyz/",
            "https://ghproxy.cxkpro.top/",
            "https://gh.catmak.name/",
            "https://ghproxy.xzhouqd.com/",
            "https://hub.ddayh.com/",
            "https://kenyu.ggff.net/",
            "https://gh.halonice.com/",
            "https://gh.nxnow.top/",
            "https://github.boringhex.top/",
            "https://github.crdz.eu.org/",
            "https://github.lsdfxdk.nyc.mn/",
            "https://github.ednovas.xyz/",
            "https://tvv.tw/",
            "https://ggg.clwap.dpdns.org/",
            "https://github.788787.xyz/",
            "https://github.tianrld.top/",
            "https://gh.chjina.com/",
            "https://github.1ms.xx.kg/",
            "https://git.951959483.xyz/",
            "https://github.880824.xyz/",
            "https://gh.chalin.tk/",
            "https://gh.noki.icu/",
            "https://www.5555.cab/",
            "https://y.whereisdoge.work/",
            "https://gh.xxooo.cf/",
            "https://github-proxy.memory-echoes.cn/",
            "https://free.cn.eu.org/",
            "https://github.geekery.cn/",
            "https://ghps.cc/",
            "https://gitproxy.127731.xyz/",
            "https://gh.con.sh/",
            "https://down.npee.cn/",
            "https://git.669966.xyz/",
            "https://ghfile.geekertao.top/",
            "https://ghproxy.cn/",
            "https://git.40609891.xyz/",
            "https://ghproxy.monkeyray.net/",
            "https://gitproxy1.127731.xyz/",
            "https://hub.gitmirror.com/",
            "https://ghproxy.xiaopa.cc/",
            "https://ghproxy.cfd/",
            "https://github.tbedu.top/",
            "https://ghproxy.vansour.top/",
            "https://gh.wsmdn.dpdns.org/",
            "https://gh.bugdey.us.kg/",
            "https://github.bullb.net/",
            "https://github.ruojian.space/",
            "https://code-hub-hk.freexy.top/",
            "https://gitproxy.197545.xyz/",
            "https://ghproxy.mf-dust.dpdns.org/",
            "https://gh.jasonzeng.dev/",
            "https://j.1lin.dpdns.org/",
            "https://j.1win.ggff.net/",
            "https://git.zeas.cc/",
            "https://gh.echofree.xyz/",
            "https://github.kkproxy.dpdns.org/",
            "https://ghb.nilive.top/",
            "https://github.cn86.dev/",
            "https://github.oterea.top/",
            "https://ghproxy.fangkuai.fun/",
            "https://gh-proxy.net/",
            "https://gitproxy.click/",
            "https://ghproxy.cc/",
            "https://cf.ghproxy.cc/",
            "https://proxy.atoposs.com/",
            "https://github-proxy.com/",
            "https://github.zjzzy.cloudns.org/",
            "https://ghfast.top/",
            "https://gp.zkitefly.eu.org/",
            "https://gh.jdck.fun/",
            "https://git.tangbai.cc/",
            "https://ghproxy.1888866.xyz/",
            "https://github.limoruirui.com/",
            "https://gh.llkk.cc/",
            "https://gh.39.al/",
        ]
    )
    # 单个 GitHub 资源的镜像候选上限：列表有 100+ 项，逐个试会把一轮抓取拖死，
    # 按配置顺序最多尝试 N 个（含 None 直连），命中即停。
    github_proxy_max_attempts: int = 6
    # 单个镜像候选的请求超时上限（秒）。代理源里的「历史归档」分支单文件能到 5MB/50 万行，
    # 不再按行数截断后必须完整下载，12s 测下来只能下 1~1.5MB，故放宽到 45s。
    # 单源最坏 10s(V2Ray) + 6×45s = 280s，仍小于单源任务上限 300s。
    github_proxy_timeout: float = 45.0

    # ===== 并发统一配置（所有并发数都从这里取，见 ConcurrencyConfig）=====
    concurrency: ConcurrencyConfig = ConcurrencyConfig()
    # ===== 爬虫运行行为统一配置（超时 / 重试 / 退避 / 日志开关）=====
    crawler_runtime: CrawlerRuntimeConfig = CrawlerRuntimeConfig()
    # ===== 爬虫级熔断（代理池整体不可用时暂停取数与重试）=====
    crawler_breaker: CrawlerBreakerConfig = CrawlerBreakerConfig()
    # ===== 失败告警聚合 / 节流（避免失败风暴打爆推送通道）=====
    crawler_alert: CrawlerAlertConfig = CrawlerAlertConfig()
    # ===== 代理健康状态机（Redis 热缓存 + 定期回写 MySQL）=====
    proxy_health: ProxyHealthConfig = ProxyHealthConfig()
    # ===== DNS 解析缓存（TTL + 单飞 + 并发上限 + 耗时打点）=====
    dns_cache: DnsCacheConfig = DnsCacheConfig()
    # ===== 代理错误重试预算分级（fast / slow）=====
    proxy_retry: ProxyRetryConfig = ProxyRetryConfig()
    # ===== B 站 web cookie 池（预热 / 容量 / 352 判定 / Redis 持久化）=====
    bili_cookie: BiliCookieConfig = BiliCookieConfig()
    # ===== Web 会话复用（按 buvid 固定指纹 + AsyncSession LRU/TTL 池）=====
    web_session: WebSessionConfig = WebSessionConfig()

    @computed_field
    @property
    def web_session_pool_max_clients(self) -> int:
        """单个 AsyncSession 的 curl 句柄并发上限：显式值 > 按爬虫并发计算。

        ``WebSessionConfig`` 是嵌套模型，看不到兄弟字段 ``concurrency``，
        所以汇总只能放在 ``Settings`` 上（不要读全局单例，避免导入期循环依赖）。

        汇总口径：同一进程内所有爬虫的 worker 并发之和（``space_dyn`` / ``judge_dyn``
        按阶段切换，取较大者而不是相加），再按 1.2 倍留余量并夹在 **[8, 32]**。

        上限 32 而不是 128 的原因（2026-12 线上 ``event_loop_stall`` 治理）：单 session
        的句柄并发只是「同一会话键的在途上限」，它不决定总吞吐（总在途由 worker 并发
        决定），却决定峰值 curl 句柄数与 socket 回调密度 —— 代理大面积超时时，
        一个 session 同时挂 128 个失败连接会把 multi 回调压成风暴。cookie 池有
        100 条量级、每个 worker 取到的 buvid 基本不同，实测单会话很少超过个位数并发，
        32 已有足够余量。
        """
        explicit = self.web_session.pool_max_clients
        if explicit is not None:
            return max(1, int(explicit))
        c = self.concurrency
        total = (
            c.dyn_detail
            + c.rm_following
            + c.reserve
            + c.topic
            + c.lottery_api
            + c.refresh_lot_db
            + c.sams_club
            + c.sams_club_spu
            + c.get_others_lot_dyn
            + max(c.space_dyn, c.judge_dyn)
        )
        total = max(total, c.crawler_workers)
        return min(32, max(8, math.ceil(total * 1.2)))

    # ===== 业务请求随机节流 / 浏览路径模拟 =====
    crawler_throttle: CrawlerThrottleConfig = CrawlerThrottleConfig()
    # ===== gRPC 设备池（-352 按「出口前缀 + 设备」记账）=====
    grpc_device: GrpcDeviceConfig = GrpcDeviceConfig()
    # ===== gaia-vgate register / validate 请求构造（极验换 vtoken）=====
    gaia_register: GaiaRegisterConfig = GaiaRegisterConfig()
    # ===== 事件循环卡顿监控 / 取证（阈值 / 采样 / 抓栈节流）=====
    loop_monitor: LoopMonitorConfig = LoopMonitorConfig()
    # ===== 周期内存采样（RSS / cgroup anon / GC 类型增量 / task 数）=====
    memory_sampler: MemorySamplerConfig = MemorySamplerConfig()
    # ===== 开发期内存定量诊断（/debug/memory?dump=1）=====
    memory_dump: MemoryDumpConfig = MemoryDumpConfig()
    # ===== BAPI 抽奖接口空转限流 / 退避 =====
    bapi_lottery_guard: BapiLotteryGuardConfig = BapiLotteryGuardConfig()

    # ===== 第三方抽奖动态获取 =====
    get_others_lot: GetOthersLotDynConfig = GetOthersLotDynConfig()

    # ===== 直播抽奖（金宝箱 / 天选时刻 / 红包）=====
    live_lottery: LiveLotteryConfig = LiveLotteryConfig()

    # ===== 运行期可变状态目录（不入库，落本地文件）=====
    # 目前用于：
    # - 爬虫推送开关（crawler_push_switch.json）：接口改完立即生效、重启后保留；
    # - 云端 LLM 配置（llm_apis.json）：人工保存的列表重启后仍生效，
    #   事实来源「runtime 文件 > .env」，见 Service/llm_service/config_store.py。
    # 空值 = 代码根目录下的 runtime/；容器里由 compose 指向挂载出来的 /app/runtime。
    RUNTIME_DIR: str = ""

    # ===== 推送失败日志 =====
    # 默认只输出一行「event=push_failed channel=... msg_id=... title=... err=...」，
    # 需要堆栈时置 true（本地排查用），避免把异常栈按渠道降到 ERROR 里刷屏。
    push_failure_traceback: bool = False

    # ===== 爬虫开始 / 结束推送开关（默认全关，见 CrawlerPushConfig）=====
    # 直接用顶层环境变量，避免嵌套模型需要 env_nested_delimiter：
    #   CRAWLER_PUSH_START=GET_OTHERS_LOT_DYN,GET_DYN
    #   CRAWLER_PUSH_END=*
    CRAWLER_PUSH_START: str = ""
    CRAWLER_PUSH_END: str = ""

    # ===== 动态详情增量爬取（见 Service/GrpcModule/GrpcSrc/getDynDetail.py）=====
    # 库里的断点 rid 小于该值时的「兜底起始 rid」，从这条往后继续补。
    # 注意：它只用于「断点过小」的兜底，不用于「空库 / 断点过旧」——那两种情况下
    # 从几十万 rid 前开始补是重活且没意义，会改用抽奖动态反查 rid 重新定位。
    # 重定位的回补窗口（天），默认 0 = 跟随 COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL（180 天）：
    # - 库里本来只保留这么多天的热数据（更早的整月已被冷归档删库），
    #   所以「清空」等价于「最近 keep_days 天全丢」，回补整个窗口即可；
    # - 回补起点取「窗口内**最早**一条抽奖动态」反查的 rid，而不是最新动态的 rid，
    #   否则只会补最近几天，窗口内其余月份仍然缺失；
    # - 想只补近期（如 30 天）时单独调小，不会顺带改变归档删库窗口。
    DYN_DETAIL_BACKFILL_DAYS: int = 0
    DYN_DETAIL_START_RID: int = 339283794

    # 外部 LLM API 列表（按顺序优先使用，全部失败后回退到本地 lmstuidio）
    llm_apis: list[LLMApiConfig] = []
    # 管理端「测试」按钮的探测超时（秒）：裸 ChatOpenAI 真实问一句 1+1=?，不重试。
    # 偏大是因为部分推理模型首个 token 很慢（实测 deepseek-v4.1-flash 需 1~3 分钟）：
    # 45s 能覆盖多数 chat 模型，超时会如实返回「请求超时」而不误判为配置错误。
    llm_test_timeout: float = 45.0
    # 管理端「获取模型列表」拉上游 `GET {base_url}/models` 的超时（秒）。
    # 该接口只返回元数据、不跑推理，通常 1~3 秒内返回，20s 足够并避免页面长时间转圈。
    llm_models_timeout: float = 20.0

    sqlalchemy_logging: bool = False
    # 冷数据归档（导出 csv.gz + 可选删库）的统一落盘根目录。
    # 空值表示用代码根目录下的 scripts/database/dyn_backup（本地直跑时的默认）。
    # 容器部署时由 docker-compose.yml 指向挂载出来的宿主机目录，
    # 避免备份产物写进 bind mount 的源码树。
    # 目录结构：{DYN_BACKUP_DIR}/{表名}/{年}/{YYYY_MM}_{表名}.csv.gz
    # （最里层是标准 CSV，外层 gzip；与历史归档文件格式保持一致）
    DYN_BACKUP_DIR: str = ""
    # ===== 冷数据归档保留窗口（见 Service/DataArchive/cold_data_archiver.py）=====
    # 每个表只归档「整月都早于 now - keep_days」的数据，窗口内的热数据不导出、不删除。
    # 四张表是同一批动态原始 JSON 的多份存储，统一用同一套窗口（180 天）与产物格式：
    # - dyndetail 的 bilidyndetail（dynData）：动态详情，抽奖信息导出与查询都靠它；
    # - biliopusdb 的 t_lotdyninfo（rawJsonStr）：第三方抽奖动态，抽奖列表按时间范围查；
    # - biliopusdb 的 t_lotuserspaceresp（spaceRespJson）：用户空间分页响应，只服务
    #   本轮断点续爬，轮次结束后即死数据（体积最大）。
    # - biliopusdb 的 t_lotdyninfo_raw（rawJsonStr 垂直分表）：爬取去重 / 评论挖用户 /
    #   手工回补都读它，历史可回溯价值与主表一致，窗口**不再收窄**（曾设 30 天太短：
    #   主表还有半年数据时，raw 早被归档删掉，回补与评论挖掘会缺原始 JSON）。
    COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL: int = 180
    COLD_ARCHIVE_KEEP_DAYS_LOTDYNINFO: int = 180
    COLD_ARCHIVE_KEEP_DAYS_LOTDYNINFO_RAW: int = 180
    COLD_ARCHIVE_KEEP_DAYS_LOTUSERSPACERESP: int = 180
    # 直播抽奖（t_live_lottery）：按 lottery_type+lottery_id 保存的抽奖快照，
    # 与动态同一套 180 天窗口；按 first_seen_at 切月归档，归档校验通过后删库。
    COLD_ARCHIVE_KEEP_DAYS_LIVE_LOTTERY: int = 180
    # 归档文件校验通过后一律删库；不再提供「只归档不删」的配置开关，
    # 需要观察时用手动入口的 --dry-run（只统计、不落盘、不删除）。
    # 归档开跑前要求 DYN_BACKUP_DIR 所在磁盘的最小剩余空间（GB）。
    # 首次月度运行会一次性补十几个月（生产约 26GB 原始数据、压缩后 2~4GB），
    # 空间不足时宁可整轮不跑（ERROR + 告警），也不要写出半截大包把盘写满：
    # 盘满会连带影响 MySQL 临时文件 / 日志落盘。
    COLD_ARCHIVE_MIN_FREE_GB: float = 5.0
    # ===== 冷归档每日化 / 文件生命周期 / 写入守卫（磁盘空间自愈）=====
    # 归档调度总开关（False 时每日归档与抽奖信息导出入口直接跳过，便于紧急回滚）
    COLD_ARCHIVE_SCHEDULE_ENABLED: bool = True
    # 冷数据归档：每日检查一次（只处理已过完且整月早于 now-keep_days 的月份，
    # 配合 coldarchiverunrecord watermark 前进，不再从 2017 年空月重扫）
    COLD_ARCHIVE_CRON: str = "0 5 * * *"
    # 抽奖信息导出：独立月度调度（不再与归档串在一个任务里，互不阻塞）
    COLD_ARCHIVE_EXPORT_CRON: str = "0 4 1 * *"
    # 归档产物 .csv.gz 保留天数：每日扫描 DYN_BACKUP_DIR 删除超期文件（<=0 关闭）
    COLD_ARCHIVE_FILE_KEEP_DAYS: int = 365
    # 写入侧防回灌（先默认关闭，观察一周后再开）：dynamic_id 发布时间早于
    # now-keep_days 的动态详情直接跳过，不让已归档删除的旧动态再次回填
    COLD_ARCHIVE_WRITE_GUARD_ENABLED: bool = False
    # 守卫保留天数；0 = 跟随 COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL
    COLD_ARCHIVE_WRITE_GUARD_KEEP_DAYS: int = 0
    # 表空间维护：每日检查一次（判据 = 最近一次归档成功时间 > 上一次维护时间）
    TABLESPACE_MAINTENANCE_CRON: str = "0 8 * * *"
    # ===== 表空间维护（归档删库后的 InnoDB 空洞回收，见 Service/DataArchive/tablespace_maintenance.py）=====
    # DELETE 只把页标记可复用，.ibd 不会缩小；每月单独跑一次整表重建（ALTER TABLE ... FORCE）
    # 把空洞还给操作系统。两个阈值必须**同时**满足才重建，避免每天归档后都重写整表：
    # - 空洞占比：data_free / (data_length + data_free)；
    # - 空洞绝对值：小表占比高也不值得重建，避免频繁重写。
    TABLESPACE_MAINTENANCE_MIN_FREE_PCT: float = 20.0
    TABLESPACE_MAINTENANCE_MIN_FREE_GB: float = 1.0
    # ===== 抽奖信息导出（业务视图，见 Service/DataArchive/lot_dyn_info_export.py）=====
    # 和上面的「冷数据归档」是同一个每日任务里的两个独立步骤，职责不要混：
    # - 冷数据归档：导出**原始表行**（dynData / rawJsonStr / spaceRespJson 原文），
    #   归档包回读校验通过后按 COLD_ARCHIVE_KEEP_DAYS_* 删库，目的是回收磁盘；
    # - 抽奖信息导出：只读 bilidyndetail.dynData，解析成发布者 / 链接 / 抽奖类型
    #   等业务字段写成给人看、给词云用的 CSV，**全程不删任何数据**，也不参与
    #   「能不能删库」的判断（删库只看归档包自己的行数校验）。
    #   它是只读步骤，但会在归档之前执行：一旦它抛异常，当天就不会继续删库。
    # 本项只控制「每次跑往回重刷几个整月」（不影响文件切分粒度）：
    # - 只导**已过完的整月**（当月还在写入，导了也是半截），一个月一个文件：
    #   {DYN_BACKUP_DIR}/lot_dyn_info/{年}/{YYYY_MM}_lot_dyn_info.csv.gz
    # - 同月重跑是幂等覆盖，所以默认 2 个月用于漏跑 / 延迟入库的自愈；
    #   调大只增加整月 dynData 的解析耗时，不会多产出文件；调成 1 则漏跑超过
    #   一个月时需要用 --lot-dyn-months 手工回补。
    LOT_DYN_INFO_MONTHS: int = 2
    # FastStream（RabbitMQ 消费者 / 发布者）内部日志级别：DEBUG / INFO / WARNING / ERROR / CRITICAL，
    # 通过环境变量 FASTSTREAM_LOG_LEVEL 覆盖。仅影响 FastStream 框架自身的标准库日志，
    # 不影响本项目 loguru 业务日志（MQ_logger 等）。
    faststream_log_level: str = "WARNING"

    # ===== MQ 消费者「等待回退（backoff）」重试策略 =====
    # 见 Service/MQ/base/MQClient/consume_backoff.py 与 bili_common.core.backoff。
    # 背景：faststream 的 nack 默认 requeue=True，失败后消息被立即重投，
    # 无等待策略时会形成热循环（生产日志里曾把 curl 句柄 / 日志文件句柄打爆）。
    # 单条消息在进程内最多处理几次（含首次）；<=0 表示不限次数、由 max_time 兜底
    mq_consume_max_tries: int = 0
    # 单条消息最长处理时间（秒）；<=0 表示不限
    mq_consume_max_time: float = 600.0
    # 指数等待底数：第 n 次失败等待 = factor * base ** n
    mq_consume_backoff_base: float = 2.0
    mq_consume_backoff_factor: float = 3.0
    # 单次等待上限（秒），避免指数增长后等待过久
    mq_consume_backoff_max_wait: float = 300.0

    # ===== MQ 消费者「消息确认超时预算」=====
    # 见 Service/MQ/base/MQClient/consume_budget.py。
    # 背景：入库队列在「等槽位 / 等 LLM 冷却」期间刻意保持消息未确认，而 RabbitMQ 的
    # consumer_timeout（默认 30 分钟）会在超时后强制关闭 channel 并重投消息 ——
    # 表现为「莫名重投 + 重复消费」，且 channel 已关，ack 也失败。
    # 因此每条消息都带一个自「收到消息」起算的预算，耗尽时主动 nack(requeue=True) 交还队列。
    # 收到消息后允许占用未确认状态的最长时长（秒）；应与 broker 的 consumer_timeout 对齐
    mq_consume_ack_timeout: float = 1800.0
    # 留给「释放锁 + nack + 日志」的收尾余量（秒），实际预算 = ack_timeout - ack_reserve
    mq_consume_ack_reserve: float = 60.0

    # ===== 抽奖提取队列的并发消费 =====
    # 每条队列在本进程内的 subscriber 数：mq_controller 已注册 1 个，其余由
    # PrizeExtract.register_parallel_consumers 补齐，作为 competing consumers
    # 分散投递（global_qos=True 下共用 channel 级 prefetch 额度）。1 表示维持单消费者。
    mq_prize_extract_consumers: int = 3
    # 单进程内同时调用大模型提取的上限（在途 LLM 请求闸）；
    # 提高 prefetch / 消费者数后用它兜底，避免一次把大量请求打到上游。
    mq_prize_extract_concurrency: int = 32

    @property
    def is_query_only(self) -> bool:
        """当前进程是否为「纯查询」角色（不做 DDL / 调度 / 写库）。

        读写分离下它也决定 RPC 服务端的归属：query 角色只提供 READ 类 RPC
        （`FastapiApp.rpc.*` 的只读取数），见 controller/v1/mq/rpc_server.py。
        """
        return self.SERVICE_ROLE is ServiceRole.QUERY

    @property
    def is_crawler(self) -> bool:
        """当前进程是否为完整爬虫角色（可写库 / 消费 MQ / 提供 WRITE 类 RPC）。"""
        return self.SERVICE_ROLE is ServiceRole.CRAWLER

    @property
    def allow_active_fetch(self) -> bool:
        """读路径上是否允许「主动刷新 / 回写」（会真的访问 B 站等外部站点并写库）。

        只有 ``crawler`` 角色为 True；``query`` 与 ``api`` 都是 False ——
        api 角色虽然可以写库（``Add*`` 是显式写入），但**读接口不该顺带发起网络抓取**，
        否则本地只想要一个「有接口」的爬虫，却会因为翻列表而对外发请求。
        """
        return self.is_crawler

    @property
    def is_api_only(self) -> bool:
        """当前进程是否为「只提供接口、不爬取」角色（不做 DDL / 调度 / MQ / Milvus）。

        注意：本角色**允许写库**（与 ``query`` 不同），否则 Add* 系列接口在本地开发时没有意义；
        「不爬取」靠的是不启动调度器 / 不消费 MQ，而不是把写能力关掉。
        """
        return self.SERVICE_ROLE is ServiceRole.API

    model_config = SettingsConfigDict(
        env_file=(
            os.path.join(_current_dir, ".env.fastapi.prod"),
            os.path.join(_current_dir, ".env.fastapi.dev"),
        ),
        # 嵌套模型可用「双下划线」逐字段覆盖，例如：
        #   CONCURRENCY__SPACE_DYN=6
        #   GET_OTHERS_LOT__DYN_TIME_LIMIT=864000
        # 不加这个开关时，嵌套字段只能整体填 JSON，逐字段 env 会被忽略。
        env_nested_delimiter="__",
    )


settings = Settings()


#: 导入期解析出的 服务名 → IP 映射（供 DnsResolver / 运维查看）。
SERVICE_HOST_IPS: dict[str, str] = {}


def _pin_service_hosts() -> None:
    """导入期一次性把非 TLS 容器服务名解析为 IP 并固化到 settings。

    只处理 MySQL / Redis / RabbitMQ：这些连接串不带 TLS/SNI，换成 IP 不影响证书
    校验；HTTP(S) 服务（unidbg / llama.cpp / v2ray）保留域名，避免 SNI / Host 头出错。
    解析失败时保留原 host，行为与改造前完全一致。
    """
    if not settings.dns_cache.enabled or not settings.dns_cache.pin_service_hosts:
        return
    import ipaddress as _ipaddress
    import socket as _socket

    for name in ("MYSQL_HOST", "REDIS_HOST", "RABBITMQ_HOST"):
        host = getattr(settings, name, "")
        if not host:
            continue
        try:
            _ipaddress.ip_address(host)
            continue  # 已经是 IP 字面量
        except ValueError:
            pass
        try:
            infos = _socket.getaddrinfo(host, None, type=_socket.SOCK_STREAM)
        except OSError:
            continue
        ipv4: str | None = None
        ipv6: str | None = None
        for info in infos:
            address = str(info[4][0])
            if ":" in address:
                ipv6 = ipv6 or address
            else:
                ipv4 = ipv4 or address
        ip = ipv4 or ipv6
        if ip:
            SERVICE_HOST_IPS[host] = ip
            setattr(settings, name, ip)


_pin_service_hosts()


class ModelName(StrEnumAutoDoc):
    """模型名称枚举，集中管理所有使用的 LLM / 嵌入模型名"""

    #: llama.cpp 的 models.ini section 名（embedding 预设），走 `CONFIG.llama_url`
    TEXT_EMBEDDING_MULTILINGUAL_E5_BASE = "text-embedding-multilingual-e5-base"
    #: llama.cpp 的 models.ini section 名（对话模型，unsloth/Qwen3.5-0.8B-GGUF Q4_K_M）；
    #: 上游换了 GGUF 仓库后 section 名从 `Qwen3.5-0.8B-SpectralQuant-Q4_K_M` 改为现值，
    #: 必须与 `docker_vol/llama/models.ini` 完全一致，否则 `/v1/models` 里找不到该模型
    QWEN3_5_0_8_Q4_K_M_GGUF = "Qwen3.5-0.8B-Q4_K_M"


class PlaywrightUserDir(StrEnumAutoDoc):
    """
    枚举类，用于表示不同的用户数据目录
    """

    zhihu = "zhihu"


# region 基本配置
class PushMeChannel(BaseModel):
    """PushMe 推送渠道配置（pydantic）"""

    url: str = "https://push.i-i.me"
    token: str = ""


class PushPlusChannel(BaseModel):
    """PushPlus 推送渠道配置（pydantic）"""

    url: str = "http://www.pushplus.plus/send"
    token: str = ""


class PushNotifyConfig(BaseModel):
    """统一推送渠道配置（pydantic），数据全部从全局 message_config 提取。"""

    pushme: PushMeChannel = PushMeChannel()
    pushplus: PushPlusChannel = PushPlusChannel()

    @classmethod
    def from_message_config(cls, cfg: PushChannelConfig) -> "PushNotifyConfig":
        # 渠道端点缺省值单一来源：settings.pushme_url / pushplus_url
        # （由 bili_common 的 PushNotifySettingsMixin 提供，可被同名环境变量覆盖）
        return cls(
            pushme=PushMeChannel(
                url=cfg.pushme_url or settings.pushme_url,
                token=cfg.pushme_key,
            ),
            pushplus=PushPlusChannel(
                url=cfg.push_plus_url or settings.pushplus_url,
                token=cfg.push_plus_token,
            ),
        )


class DataBaseConfig:
    @dataclass
    class _MYSQL:
        # 字段默认值仅在 dataclass 装饰器应用时求值一次，为避免在模块导入时
        # 就把 settings 固化进 URI（导致运行时 CLI 覆盖无法生效），这里把 URI
        # 的拼装延迟到 __post_init__，每次实例化都重新读取当前 settings。
        _base_url: str = ""
        _pwd: str = ""
        _user: str = ""
        proxy_db_URI: str = ""
        bili_db_URI: str = ""
        bili_reserve_URI: str = ""
        get_other_lot_URI: str = ""
        dyn_detail_URI: str = ""
        sams_club_URI: str = ""
        # RPA-Browser 主库（BiliRPADB）：crawler 只写「冷数据归档执行记录」一张表，
        # 用于事后查「上次归档到底干了什么」（日志会随容器重启被覆盖）。
        # 表结构由 crawler 侧模型自带，写入前 checkfirst 建表，不改动 RPA 的其它表。
        rpa_db_URI: str = ""

        def __post_init__(self):
            self._base_url = f"{settings.MYSQL_HOST}:{settings.MYSQL_PORT}"
            self._pwd = settings.MYSQL_PASSWORD
            self._user = settings.MYSQL_USER
            self.proxy_db_URI = f"mysql+aiomysql://{self._user}:{self._pwd}@{self._base_url}/proxy_db?charset=utf8mb4&autocommit=true"
            self.bili_db_URI = (
                # 话题抽奖
                f"mysql+aiomysql://{self._user}:{self._pwd}@{self._base_url}/bilidb?charset=utf8mb4&autocommit=true"
            )
            self.bili_reserve_URI = f"mysql+aiomysql://{self._user}:{self._pwd}@{self._base_url}/bili_reserve?charset=utf8mb4&autocommit=true"
            self.get_other_lot_URI = f"mysql+aiomysql://{self._user}:{self._pwd}@{self._base_url}/biliopusdb?charset=utf8mb4&autocommit=true"
            self.dyn_detail_URI = f"mysql+aiomysql://{self._user}:{self._pwd}@{self._base_url}/dyndetail?charset=utf8mb4&autocommit=true"
            self.sams_club_URI = f"mysql+aiomysql://{self._user}:{self._pwd}@{self._base_url}/samsclub?charset=utf8mb4&autocommit=true"
            self.rpa_db_URI = f"mysql+aiomysql://{self._user}:{self._pwd}@{self._base_url}/BiliRPADB?charset=utf8mb4&autocommit=true"

    @dataclass
    class _REDISINFO:
        def __init__(self, db: int = 15):
            self.host: str = settings.REDIS_HOST
            self.port: int = settings.REDIS_PORT
            self.db: int = db
            self.pwd: str = settings.REDIS_PWD

        def toUrl(self):
            return f"redis://:{self.pwd}@{self.host}:{self.port}/{self.db}"

    MYSQL = _MYSQL()
    proxyRedis = _REDISINFO(15)
    proxySubRedis = _REDISINFO(6)
    lotDataRedisObj = _REDISINFO(2)
    ipInfoRedisObj = _REDISINFO(2)
    getOtherLotRedis = _REDISINFO(15)
    commStorageRedis = _REDISINFO(0)
    rabbitmqCacheRedis = _REDISINFO(0)


class SqlAlchemyConfig:
    """业务连接池配置 - 供 router/service 等业务使用。

    连接预算（务必与 MySQL 的 max_connections 对齐，否则会打满服务端连接数并报
    ``(1040, 'Too many connections')``）：
      本服务按 (dburl, is_crawler) 维度各建一个池，当前 6 个库 × 2 类池 = 12 个池，
      单池连接上限 = pool_size + max_overflow。
      业务池 6 × (10 + 5) = 90，爬虫池 6 × (20 + 10) = 180，
      合计上限 270，小于 MySQL 侧 max_connections=500
      （见 docker_vol/mysql_data/conf.d/custom_mysql.cnf），
      余量留给 alembic 迁移、其它服务与人工排查。
      原配置为单池 100 + 40，12 个池理论上限 1680，远超服务端上限，
      并发一上来必然触发 1040。
    核对方式：MySQL 侧执行 ``SHOW STATUS LIKE 'Threads_connected';``
      （稳态不应贴近 max_connections），必要时再按上面的公式等比调整。
    """

    engine_config = dict(
        echo=settings.sqlalchemy_logging,
        pool_size=10,
        max_overflow=5,
        # 池被占满时的最长等待时间（秒），超时抛 TimeoutError 交由重试包装处理，
        # 避免请求无限期挂起把上层并发槽位也拖住
        pool_timeout=30,
        pool_use_lifo=True,
        # 取出连接前先 ping 一下，避免拿到 MySQL 已关闭的陈旧连接（错误码 2013）
        pool_pre_ping=True,
        # 连接回收周期，应小于 MySQL 的 wait_timeout(600s)，防止空闲连接被服务端断开
        pool_recycle=300,
    )
    session_config = dict(
        expire_on_commit=False,
        autoflush=False,
    )


class CrawlerSqlAlchemyConfig:
    """
    爬虫专用连接池配置 - 与业务连接池完全隔离
    即使爬虫并发高占用大量连接，也不会影响业务请求

    单池上限 = pool_size + max_overflow。爬虫侧各爬虫 max_sem 多为 1~20
    （见 Service/BaseCrawler/config.py），单库 30 连接足够覆盖峰值，
    同时把「12 个池的总连接数」压在 MySQL max_connections 之内（见 SqlAlchemyConfig 说明）。
    """

    engine_config = dict(
        echo=settings.sqlalchemy_logging,
        pool_size=20,
        max_overflow=10,
        # 池被占满时的最长等待时间（秒），超时抛 TimeoutError 交由重试包装处理
        pool_timeout=30,
        pool_use_lifo=True,
        # 取出连接前先 ping 一下，避免拿到 MySQL 已关闭的陈旧连接（错误码 2013）
        pool_pre_ping=True,
        # 连接回收周期，应小于 MySQL 的 wait_timeout(600s)，防止空闲连接被服务端断开
        pool_recycle=300,
    )
    session_config = dict(
        expire_on_commit=False,
        autoflush=False,
    )


class RabbitMQConfig:
    class QueueName(StrEnumAutoDoc):
        ipv6_change = "ipv6_change"

    host = settings.RABBITMQ_HOST
    port = settings.RABBITMQ_PORT
    user = settings.RABBITMQ_USER
    pwd = settings.RABBITMQ_PASSWORD
    protocol = "amqp"
    queue_name_list = [x.value for x in QueueName]
    broker_url = f"{protocol}://{user}:{pwd}@{host}:{port}/?heartbeat=180"


# endregion


class _CONFIG:
    root_dir = os.path.dirname(os.path.abspath(__file__))  # 代码的根目录
    V2ray_proxy = f"http://{settings.V2RAY_HOST}:{settings.V2RAY_PORT}"
    llama_url = f"http://{settings.LLAMA_HOST}:{settings.LLAMA_PORT}/v1"
    pushnotify = PushNotifyConfig.from_message_config(
        settings.message_config
    )  # 推送设置
    database = DataBaseConfig()
    # 并发 / 爬虫运行行为的统一配置（CrawlerType、抓取模块都从这里读）
    concurrency = settings.concurrency
    crawler_runtime = settings.crawler_runtime
    crawler_breaker = settings.crawler_breaker
    crawler_alert = settings.crawler_alert
    # 代理健康状态机 / 重试预算分级（选代理、错误分流、背压都从这里读）
    proxy_health = settings.proxy_health
    dns_cache = settings.dns_cache
    service_host_ips = SERVICE_HOST_IPS
    proxy_retry = settings.proxy_retry
    # B 站 web cookie 池 / gRPC 设备池风控参数
    bili_cookie = settings.bili_cookie
    live_lottery = settings.live_lottery
    web_session = settings.web_session
    # 会话池单 session 并发上限：pool_max_clients 为 None 时按 concurrency 汇总计算
    # （见 Settings.web_session_pool_max_clients），SessionPool 优先读这里。
    web_session_max_clients = settings.web_session_pool_max_clients
    crawler_throttle = settings.crawler_throttle
    grpc_device = settings.grpc_device
    # gaia register / validate 的请求构造参数（极验换 vtoken 链路）
    gaia_register = settings.gaia_register
    # 事件循环卡顿监控 / 取证（Utils/FastAPI/loop_monitor.py 读这里）
    loop_monitor = settings.loop_monitor
    # 周期内存采样（Utils/FastAPI/memory_sampler.py 读这里）
    memory_sampler = settings.memory_sampler
    # 开发期内存定量诊断（/debug/memory?dump=1）
    memory_dump = settings.memory_dump
    # BAPI 抽奖接口限流 / 连续 null 退避
    bapi_lottery_guard = settings.bapi_lottery_guard
    my_ipv6_addr = settings.PROXY_SERVER
    unidbg_addr = f"http://{settings.UNIDBG_HOST}:{settings.UNIDBG_PORT}"
    RabbitMQConfig = RabbitMQConfig()
    sql_alchemy_config = SqlAlchemyConfig()
    crawler_sql_alchemy_config = CrawlerSqlAlchemyConfig()
    playwright_user_dir = PlaywrightUserDir
    _pc_ua = UserAgent(platforms=["desktop", "tablet"])
    _mobile_ua = UserAgent(platforms=["mobile"])

    # 爬虫配置注册表由 Service.BaseCrawler.config 模块自管理（不写入全局 Settings）。
    # 这里仅做转发，保持 CONFIG.get_crawler_config 作为统一入口。

    def get_crawler_config(self, config_cls: type[CrawlerConfig]) -> CrawlerConfig:
        """按爬虫的 ``Config`` 类返回集中管理的配置实例。

        配置实例来自 ``Service.BaseCrawler.config`` 的注册表，
        未知类（如测试用的临时子类）回退为默认实例。
        """
        return get_crawler_config(config_cls)

    @property
    def rand_ua(self):
        return self._pc_ua.random

    @property
    def rand_ua_mobile(self):
        return self._mobile_ua.random

    @property
    def custom_proxy(self):
        return {"http": self.my_ipv6_addr, "https": self.my_ipv6_addr}

    @property
    def custom_v2ray_proxy(self):
        return {"http": self.V2ray_proxy, "https": self.V2ray_proxy}


CONFIG = _CONFIG()

if __name__ == "__main__":
    print(settings)
