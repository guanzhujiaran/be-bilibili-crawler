import asyncio
import time
from datetime import datetime
from typing import Any, Set, AsyncGenerator
from pydantic import ConfigDict

from log.base_log import get_others_lot_logger as get_others_lot_log
from Models.get_other_lot_dyn.dyn_robot_model import RobotScrapyInfo
from Models.base.custom_pydantic import CustomBaseModelHashable
from Service.GetOthersLotDyn.core.bili_dynamic_item import (
    BiliDynamicItem,
    BiliDynamicItemJudgeLotteryResult,
)
from Service.GetOthersLotDyn.core.user_pool_service import lot_user_pool_service
from Service.GetOthersLotDyn.fetcher.space_dynamic_fetcher import BiliSpaceUserItem
from CONFIG import settings
from Models.lottery_database.bili.LotteryDataModels import OfficialLotType
from Service.GetOthersLotDyn.Sql.models import TLotmaininfo
from Service.GetOthersLotDyn.Sql.sql_helper import (
    RoundNoveltyStat,
    SqlHelper,
    get_other_lot_redis_manager,
)
from Service.opus新版官方抽奖.Model.BaseLotModel import ProgressCounter
from Utils.通用.Common import sem_gen
from Utils.通用.Tool import format_duration
from Utils.推送.PushMe import a_push_error
from Utils.数据库.SqlalchemyTool import sqlalchemy_model_2_dict

from Service.BaseCrawler.CrawlerType import UnlimitedCrawler
from Service.BaseCrawler.config import GetOthersLotDynRobotConfig
from Service.MQ.base.MQClient.BiliLotDataPublisher import BiliLotDataPublisher
from Service.BaseCrawler.model.base import WorkerModel, WorkerStatus
from pydantic import Field


class RobotTaskParams(CustomBaseModelHashable):
    """任务参数包装：直接持有领域对象引用，交由 UnlimitedCrawler 的 worker 池处理"""

    model_config = ConfigDict(arbitrary_types_allowed=True)
    obj: BiliSpaceUserItem | BiliDynamicItem = Field()

    def __hash__(self) -> int:
        return hash(id(self.obj))


class GetOthersLotDynRobot(UnlimitedCrawler[RobotTaskParams]):
    """
    获取其他人的抽奖动态
    """

    Config = GetOthersLotDynRobotConfig

    # 未完成轮次允许复用的最长时长（秒）：超过则强制收尾并新开一轮，
    # 避免僵死轮次被跨进程复用数天、把历史动态全挂在同一轮上。
    _ROUND_REUSE_MAX_AGE = 6 * 3600
    # 轮末新鲜度统计的最长等待（秒）：收尾不能被统计查询卡住
    _NOVELTY_STAT_TIMEOUT = 60.0

    def __init__(self):
        self.isPreviousRoundFinished = False  # 上一轮抽奖是否结束
        self.nowRound: TLotmaininfo = TLotmaininfo()
        # 本次 run 实际写入并经 addDynInfo 投递 MQ 的 dynId；每轮开头清空。
        # 轮次收尾只等这些动态，不再按「整轮」查库。
        self._run_dyn_ids: set[int] = set()
        self.username = ""
        self.nonLotteryWords = ["分享视频", "分享动态"]
        self.SpareTime = (
            settings.get_others_lot.spare_time
        )  # 多少时间以前的就不获取别人的动态了
        self.bili_space_user_items_set: Set[BiliSpaceUserItem] = set()
        self.bili_dynamic_items_set: Set[BiliDynamicItem] = set()
        self.scrapy_info = RobotScrapyInfo()
        self.space_succ_counter = ProgressCounter()
        self.dyn_succ_counter = ProgressCounter()
        self.goto_check_dynamic_item_set: Set[BiliDynamicItem] = set()
        # 当前阶段：1=第一阶段空间动态；2=第二阶段(发起抽奖用户)空间动态；3=判定是否为抽奖
        self._phase: int = 1
        # 本轮抓到 0 条动态的用户，用于轮次总结（避免逐条 warning 刷屏）
        self._low_active_uids: list[int] = []
        # 本轮因「代理池整体不可用」而取数失败的用户：这些人的 0 产出是环境问题，
        # 不是用户质量问题 —— 既不算「低活跃」，也不能参与用户池剔除（T3）。
        self._proxy_blocked_uids: set[int] = set()
        # 本轮各阶段的目标用户（按 uid 去重），用于计算「被代理挡住」的占比
        self._round_target_uids: set[int] = set()
        self._current_phase_objs: list[BiliSpaceUserItem | BiliDynamicItem] = []
        # ===== 增量轮 / 全量轮的差异开关（由 main(incremental=...) 设置）=====
        self._incremental: bool = False
        self._max_pages: int = 0
        self._early_stop_known: int = 0
        # 轮次互斥：全量轮与 16:00-24:00 的增量轮共用同一个机器人单例，
        # 状态（_current_phase_objs / nowRound / 计数器）不可并发，必须串行。
        self._round_lock = asyncio.Lock()
        # 配置（logger / 超时 / 重试 / 插件等）统一由 GetOthersLotDynRobotConfig 控制；
        # max_sem 由 main() 中的 _set_concurrency 按阶段动态调整，故此处无需传入
        super().__init__()

    def _set_concurrency(self, n: int) -> None:
        """不同阶段并发要求不同，按需调整 worker 数量与信号量"""
        self.max_sem = n
        self.sem = sem_gen(n)

    # region UnlimitedCrawler 抽象方法实现

    async def is_stop(self) -> bool:
        return False

    async def key_params_gen(
        self, params: RobotTaskParams | None = None
    ) -> AsyncGenerator[RobotTaskParams, None]:
        for obj in self._current_phase_objs:
            yield RobotTaskParams(obj=obj)

    async def handle_fetch(self, params: RobotTaskParams) -> WorkerStatus:
        if self._phase in (1, 2):
            obj: BiliSpaceUserItem = params.obj  # ty:ignore[invalid-assignment]
            # 阶段二固定按「发布抽奖用户」口径；阶段一里按 up_uid 直接入池的
            # 抽奖发布者（is_pub_lot）同样要按这个口径解析，否则其空间永远解析不出内容
            is_pub = self._phase == 2 or obj.is_pub_lot
            await obj.get_user_space_dynamic_id(
                isPubLotUser=is_pub,
                SpareTime=self.SpareTime,
                succ_counter=self.space_succ_counter,
                early_stop_known=self._early_stop_known,
                max_pages=self._max_pages,
                cold_start_hours=settings.get_others_lot.cold_start_hours,
                enable_second_round=not self._incremental,
            )
            self.space_succ_counter.succ_count += 1
        elif self._phase == 3:
            obj: BiliDynamicItem = params.obj  # ty:ignore[invalid-assignment]
            judge_result = await obj.judge_lottery(
                lotRound_id=self.nowRound.lotRound_id
            )
            self._collect_run_dyn_ids(judge_result)
            self.dyn_succ_counter.succ_count += 1
        return WorkerStatus.complete

    async def on_worker_end(self, worker_model: WorkerModel):
        """收集「本轮被代理池挡住」的用户 uid（T3 剔除豁免 + 轮末判定用）。

        只有阶段 1/2（抓用户空间动态）的失败与用户质量相关；阶段 3 是按动态判定，
        不参与用户池剔除。
        """
        if self._phase in (1, 2) and worker_model.params is not None:
            uid = getattr(getattr(worker_model.params, "obj", None), "uid", None)
            if uid is not None:
                uid = int(uid)
                if worker_model.pool_level_fail:
                    self._proxy_blocked_uids.add(uid)
                elif worker_model.fetchStatus in (
                    WorkerStatus.complete,
                    WorkerStatus.nullData,
                ):
                    # 后续重试成功：该用户已经正常取到数，不再算「被代理挡住」
                    self._proxy_blocked_uids.discard(uid)
        await super().on_worker_end(worker_model)

    def _collect_run_dyn_ids(
        self, judge_result: BiliDynamicItemJudgeLotteryResult
    ) -> None:
        """收集本次 run 实际写入（并已投递 MQ）的动态 id。

        ``addDynInfo`` 只在 ``dynContent`` 非空时发布 ``pub_prize_extract_from_dyn``，
        因此失效动态（空内容）不会进等待集合。原动态 / UGC 附加动态同样会写库发 MQ，
        一并由 ``judge_lottery`` 的结果对象带回来。
        """
        for dyn in (
            judge_result.cur_dynamic,
            judge_result.orig_dynamic,
            judge_result.attached_card,
        ):
            if dyn is None or not dyn.dynId or not dyn.dynContent:
                continue
            try:
                self._run_dyn_ids.add(int(dyn.dynId))
            except (TypeError, ValueError):
                get_others_lot_log.warning(
                    f"本轮动态 id 非法，跳过等待 extra_info: {dyn.dynId!r}"
                )

    # endregion

    async def __init(self):
        def _new_round(round_id: int) -> TLotmaininfo:
            return TLotmaininfo(
                lotRound_id=round_id,
                allNum=0,
                lotNum=0,
                uselessNum=0,
                isRoundFinished=False,
                newOrigNum=0,
                dupRatio=0.0,
                avgLagHours=0.0,
            )

        def _is_stale_unfinished_round(round_info: TLotmaininfo) -> bool:
            """未完成轮次是否已经陈旧到不该再复用。

            用 ``created_at`` 而不是 ``updated_at``：每次 ``init_round`` 的
            ``addLotMainInfo`` 都会刷新 ``updated_at``，僵死轮次看起来永远「刚更新过」。
            """
            created_at = round_info.created_at
            if created_at is None:
                return False
            try:
                age = (datetime.now() - created_at).total_seconds()
            except TypeError:
                return False
            return age > self._ROUND_REUSE_MAX_AGE

        async def init_round():
            self.isPreviousRoundFinished = False
            latest_round = await SqlHelper.getLatestRound()
            if not latest_round:
                latest_round = _new_round(1)
                self.isPreviousRoundFinished = True
            elif latest_round.isRoundFinished:
                latest_round = _new_round(latest_round.lotRound_id + 1)
                self.isPreviousRoundFinished = True
            elif _is_stale_unfinished_round(latest_round):
                # 僵死轮次（跨进程复用数天 / 上一轮进程被杀）：先强制收尾再新开一轮，
                # 避免历史动态继续被 merge 到同一个轮次 id 上。
                old_round_id = latest_round.lotRound_id
                latest_round.isRoundFinished = 1
                await SqlHelper.addLotMainInfo(latest_round)
                get_others_lot_log.warning(
                    f"轮次{old_round_id}未完成且创建时间已超过"
                    f"{self._ROUND_REUSE_MAX_AGE}s，强制收尾并新开轮次{old_round_id + 1}"
                )
                latest_round = _new_round(old_round_id + 1)
                self.isPreviousRoundFinished = True
            else:
                # 上一轮未完成（被代理池挡住而收尾，或进程被杀）：直接复用该轮次继续跑。
                # 用户的 isUserSpaceFinished=0 会让空间动态从上次 offset 断点续爬。
                get_others_lot_log.warning(
                    f"复用未完成轮次{latest_round.lotRound_id}继续抓取"
                    f"（isRoundFinished=0；上一轮可能被代理池挡住）"
                )
            self.nowRound = latest_round
            get_others_lot_log.info(
                f"当前抽奖获取轮次信息：{sqlalchemy_model_2_dict(latest_round)}"
            )
            await SqlHelper.addLotMainInfo(latest_round)

        async def init_bili_space_user():
            if redis_data := await get_other_lot_redis_manager.get_target_uid_list():
                self.bili_space_user_items_set.update(
                    [
                        BiliSpaceUserItem(
                            uid=x.uid,
                            lot_round_id=self.nowRound.lotRound_id,
                            # 档位统一来自 Config，抓取器内不再硬编码
                            proxy_tier=self.proxy_tier,
                            # 按 up_uid 直接入池的抽奖发布者：空间按发布者口径解析
                            is_pub_lot=(
                                x.is_lot_up
                                and settings.get_others_lot.lot_up_source_as_pub
                            ),
                        )
                        for x in redis_data
                    ]
                )
            else:
                get_others_lot_log.warning(
                    "从Redis获取抽奖用户列表失败，使用内置默认用户列表"
                )
                # 默认名单只有一个来源（CONFIG.get_others_lot.default_user_uids），
                # 不再在机器人里复制一份
                self.bili_space_user_items_set.update(
                    [
                        BiliSpaceUserItem(
                            uid=x,
                            lot_round_id=self.nowRound.lotRound_id,
                            proxy_tier=self.proxy_tier,
                        )
                        for x in settings.get_others_lot.default_user_uids
                    ]
                )

        await init_round()
        await init_bili_space_user()
        get_others_lot_log.info("机器人初始化完成")

    async def main(self, incremental: bool = False):
        """轮次入口。

        :param incremental: True = 增量轮（16:00-24:00 每 2h）：只跑阶段一最新页，
            且只判定最近 ``incremental_pub_hours`` 小时发布的动态，用来把
            「当天发布 → 当天收录」的滞后从 95.8 小时压下来；
            False = 全量轮（默认，每日一次）：阶段一 + 阶段二 + 阶段三。
        """
        async with self._round_lock:
            await self._run_round(incremental=incremental)

    def _release_round_items(self) -> None:
        """释放本轮持有的动态对象（响应体 / 解析结果）与集合引用。

        为什么需要：``goto_check_dynamic_item_set`` 里的 ``BiliDynamicItem`` 各自持有
        一条动态的完整 gRPC 响应与解析结果（``dynamic_raw_resp`` / ``dynamic_raw_detail``
        各几十 KB）。正常收尾时会随集合清空被回收，但**轮次异常终止**（异常 / 取消 /
        故障态）时这些对象会一直挂在机器人单例上：2026-12-03 生产实测
        ``BiliDynamicItem`` / ``DynamicDetailParsed`` 各有 613 个实例常驻，
        是 RSS 上涨的一部分。这里在轮次出口无条件兜底释放。
        """
        released = 0
        seen: set[int] = set()
        pending: list[BiliDynamicItem] = [
            obj
            for obj in self.goto_check_dynamic_item_set
            if isinstance(obj, BiliDynamicItem)
        ]
        pending.extend(
            obj
            for obj in self._current_phase_objs
            if isinstance(obj, BiliDynamicItem)
        )
        # 用户对象里也挂着整轮抓到的动态（pub_lot_users 是发起抽奖用户，同样含动态集合）：
        # 机器人是跨轮次复用的单例，这些引用会一直活到下一轮开头才被 clear()。
        for user in self.bili_space_user_items_set:
            pending.extend(
                obj
                for obj in user.dynamic_infos
                if isinstance(obj, BiliDynamicItem)
            )
            for pub_user in user.pub_lot_users:
                pending.extend(
                    obj
                    for obj in pub_user.dynamic_infos
                    if isinstance(obj, BiliDynamicItem)
                )
        for obj in pending:
            if id(obj) in seen:
                continue
            seen.add(id(obj))
            if obj.release_heavy_payload():
                released += 1
        self.goto_check_dynamic_item_set.clear()
        self._current_phase_objs = []
        if released:
            get_others_lot_log.info(
                f"轮次{self.nowRound.lotRound_id}收尾：释放 {released} 条动态的"
                f"响应体 / 解析结果（避免故障态常驻）"
            )

    async def _run_round(self, incremental: bool) -> None:
        """轮次入口：无论正常结束 / 异常 / 取消，都要释放本轮持有的动态对象。"""
        try:
            await self._run_round_inner(incremental)
        finally:
            self._release_round_items()

    async def _run_round_inner(self, incremental: bool) -> None:
        self._incremental = incremental
        if incremental:
            self._max_pages = max(0, int(settings.get_others_lot.incremental_max_pages))
            self._early_stop_known = max(
                0, int(settings.get_others_lot.incremental_early_stop_known)
            )
            self.SpareTime = min(
                settings.get_others_lot.spare_time,
                max(3600, int(settings.get_others_lot.incremental_pub_hours) * 3600),
            )
        else:
            self._max_pages = 0
            self._early_stop_known = max(
                0, int(settings.get_others_lot.early_stop_known)
            )
            self.SpareTime = settings.get_others_lot.spare_time
        # 全局单例跨轮次复用：清空上一轮残留，否则旧 BiliSpaceUserItem 的
        # dynamic_infos / pub_lot_users 会混进本轮待判定集合与等待集合。
        self._run_dyn_ids = set()
        self.bili_space_user_items_set.clear()
        self.bili_dynamic_items_set.clear()
        self.goto_check_dynamic_item_set.clear()
        self.scrapy_info = RobotScrapyInfo()
        # 池级失败统计按「业务轮次」累计：分三个阶段各跑一次 run()，
        # 统计只能在轮次入口复位（基类 run() 不复位）。
        self.reset_pool_level_stats()
        self._proxy_blocked_uids = set()
        self._round_target_uids = set()
        await self.__init()
        get_others_lot_log.info(
            f"开始{'增量' if incremental else '全量'}轮{self.nowRound.lotRound_id}：源池"
            f"{len(self.bili_space_user_items_set)}个用户，"
            f"回溯窗口{self.SpareTime // 3600}h，翻页上限{self._max_pages or '不限'}，"
            f"提前停止阈值{self._early_stop_known or '关闭'}"
        )
        # ---- 第一阶段：获取抽奖号的空间动态 ----
        self._phase = 1
        self._current_phase_objs: list[BiliSpaceUserItem] = list(
            self.bili_space_user_items_set
        )
        self._round_target_uids.update(int(x.uid) for x in self._current_phase_objs)
        self.space_succ_counter = ProgressCounter()
        self.space_succ_counter.total_num = len(self._current_phase_objs)
        self.space_succ_counter.is_running = True
        self._set_concurrency(settings.concurrency.space_dyn)
        await self.run(init_params=None)
        self.space_succ_counter.is_running = False

        # 本轮一条动态都没抓到的用户（低活跃号）：逐条打 warning 会刷屏，
        # 统一在这里汇总一条日志，并作为轮次总结的一部分推送。
        # 因代理池不可用而取数失败的用户不算「低活跃」：那是环境问题，不是用户质量。
        self._low_active_uids = sorted(
            int(x.uid)
            for x in self.bili_space_user_items_set
            if x.fetched_dyn_count == 0 and int(x.uid) not in self._proxy_blocked_uids
        )
        if self._low_active_uids:
            get_others_lot_log.info(
                f"第一阶段：{len(self._low_active_uids)}个用户本轮无新增动态（低活跃），"
                f"uid={self._low_active_uids[:50]}"
            )
        if self._proxy_blocked_uids:
            get_others_lot_log.warning(
                f"第一阶段：{len(self._proxy_blocked_uids)}个用户因代理池不可用未能取数"
                f"（不计入低活跃、不参与剔除）"
            )

        pub_lot_uid_set: Set[BiliSpaceUserItem] = set()
        for x in self.bili_space_user_items_set:
            pub_lot_uid_set.update(x.pub_lot_users)
        get_others_lot_log.info(
            f"第一阶段完成，{len(pub_lot_uid_set)}个发起抽奖用户待获取空间动态"
        )

        if incremental:
            # 增量轮不跑阶段二：源池账号最新页里的原动态才是「当天发布」的来源，
            # 发布者空间的二次展开交给全量轮（否则 2h 一轮跑不完）。
            get_others_lot_log.info(
                "增量轮：跳过阶段二（发起抽奖用户空间），只判定阶段一最新页的原动态"
            )
        else:
            # ---- 第二阶段：获取发起抽奖用户的空间动态 ----
            self._phase = 2
            self._current_phase_objs = list(pub_lot_uid_set)
            self._round_target_uids.update(
                int(x.uid) for x in self._current_phase_objs
            )
            self.space_succ_counter = ProgressCounter()
            self.space_succ_counter.total_num = len(self._current_phase_objs)
            self.space_succ_counter.is_running = True
            self._set_concurrency(settings.concurrency.space_dyn)
            await self.run(init_params=None)
            self.space_succ_counter.is_running = False
            get_others_lot_log.info(
                f"第二阶段完成，共获取了{len(pub_lot_uid_set)}个发起抽奖用户的空间动态"
            )

        total_lot_uid_set: Set[BiliSpaceUserItem] = set()
        total_lot_uid_set.update(self.bili_space_user_items_set)
        total_lot_uid_set.update(pub_lot_uid_set)
        self.goto_check_dynamic_item_set = set()
        for x in total_lot_uid_set:
            self.goto_check_dynamic_item_set.update(x.dynamic_infos)
            for y in x.pub_lot_users:
                self.goto_check_dynamic_item_set.update(y.dynamic_infos)

        if incremental:
            # 只判定最近 N 小时发布的动态：老动态已在库里，判定它们只会把
            # 轮次时长和代理额度耗在重复数据上
            before = len(self.goto_check_dynamic_item_set)
            pub_after_ts = int(time.time()) - max(
                1, int(settings.get_others_lot.incremental_pub_hours)
            ) * 3600
            self.goto_check_dynamic_item_set = {
                dyn
                for dyn in self.goto_check_dynamic_item_set
                if dyn.pub_ts >= pub_after_ts
            }
            get_others_lot_log.info(
                f"增量轮：待判定动态{before}条，按 pubTime>="
                f"{datetime.fromtimestamp(pub_after_ts):%Y-%m-%d %H:%M} 过滤后"
                f"{len(self.goto_check_dynamic_item_set)}条"
            )

        get_others_lot_log.info(
            f"共{len(self.goto_check_dynamic_item_set)}条动态待判断是否为抽奖"
        )
        # ---- 第三阶段：判断每条动态是否为抽奖 ----
        self._phase = 3
        self._current_phase_objs = list(self.goto_check_dynamic_item_set)
        self.dyn_succ_counter = ProgressCounter()
        self.dyn_succ_counter.total_num = len(self._current_phase_objs)
        self.dyn_succ_counter.is_running = True
        self._set_concurrency(settings.concurrency.judge_dyn)
        await self.run(init_params=None)
        self.dyn_succ_counter.is_running = False
        proxy_blocked = False
        novelty = RoundNoveltyStat(lot_round_id=self.nowRound.lotRound_id)
        try:
            await self._after_scrapy()
        finally:
            # 收尾判定「真跑完」还是「被代理池挡住」：
            # 被挡住时轮次必须保持未完成，下一轮复用该轮次继续抓；
            # 收尾等待异常 / 被调度器取消（且没有池级失败）时仍按老行为关闭轮次，
            # 否则下一轮（甚至跨进程）会一直复用这个未完成轮次。
            proxy_blocked = self._is_proxy_blocked_round()
            self.nowRound.isRoundFinished = 0 if proxy_blocked else 1
            novelty = await self._fill_round_novelty_stat()
            self._log_round_diff_stat(novelty)
            await SqlHelper.addLotMainInfo(self.nowRound)
        if proxy_blocked:
            # T3：代理故障轮不得触发用户池剔除（低产出是环境问题，不是用户质量问题），
            # 也不能按本轮的 partial 结果做「补充」。
            await self._push_proxy_blocked_summary()
            get_others_lot_log.warning(
                f"轮次{self.nowRound.lotRound_id}被代理池挡住：保持 isRoundFinished=0，"
                f"跳过用户池剔除 / 补充，下一轮复用该轮次继续抓"
            )
            return
        if incremental:
            # 增量轮只看了每个源账号的最新页：new_orig 天然偏低，用它剔除 / 换血
            # 等于按「部分采样」误杀，因此只有全量轮做用户池管理。
            get_others_lot_log.info(
                "增量轮：跳过用户池剔除 / 探索补充（增量轮样本不完整，避免误杀）"
            )
            return
        # 用户池管理（剔除低产出用户 + 探索换血）与总结推送。
        # 必须放在调度入口里执行：此前只在 HTTP 触发的 get_new_dyn() 中调用，
        # 定时任务走本方法时用户列表从不更新，池子长期停留在默认名单。
        pool_summary = await lot_user_pool_service.manage_user_list(
            low_active_uids=self._low_active_uids,
            exclude_from_cull=self._proxy_blocked_uids,
            round_new_orig=novelty.new_orig,
            round_dup_ratio=novelty.dup_ratio,
        )
        await lot_user_pool_service.push_round_summary(pool_summary)

    async def _fill_round_novelty_stat(self) -> RoundNoveltyStat:
        """把本轮的新鲜度指标写入 ``t_lotmaininfo``（newOrigNum / dupRatio / avgLagHours）。

        失败只记 warning：指标写不进去不能让轮次收尾失败（轮次状态本身更重要）。
        """
        try:
            # 收尾路径上的统计必须有时限：DB 抖动 / 重试不能把「关闭轮次」卡住，
            # 否则下一轮会一直复用这个未完成轮次（历史事故的成因之一）。
            novelty = await asyncio.wait_for(
                SqlHelper.getRoundNoveltyStats(self.nowRound.lotRound_id),
                timeout=self._NOVELTY_STAT_TIMEOUT,
            )
        except Exception as e:
            get_others_lot_log.warning(
                f"轮次{self.nowRound.lotRound_id}新鲜度统计失败，指标留空：{e!r}"
            )
            return RoundNoveltyStat(lot_round_id=self.nowRound.lotRound_id)
        self.nowRound.newOrigNum = novelty.new_orig
        self.nowRound.dupRatio = round(novelty.dup_ratio, 4)
        self.nowRound.avgLagHours = novelty.avg_lag_hours
        return novelty

    def _pub_time_buckets(self) -> dict[str, int]:
        """待判定动态的 pubTime 分布（对数档），用于判断源池还剩多少新鲜度。"""
        now_ts = int(time.time())
        buckets = {
            "<=6h": 0,
            "6-24h": 0,
            "1-3d": 0,
            "3-7d": 0,
            ">7d": 0,
        }
        for dyn in self.goto_check_dynamic_item_set:
            age = max(0, now_ts - int(dyn.pub_ts or 0))
            if age <= 6 * 3600:
                buckets["<=6h"] += 1
            elif age <= 24 * 3600:
                buckets["6-24h"] += 1
            elif age <= 3 * 86400:
                buckets["1-3d"] += 1
            elif age <= 7 * 86400:
                buckets["3-7d"] += 1
            else:
                buckets[">7d"] += 1
        return buckets

    def _log_round_diff_stat(self, novelty: RoundNoveltyStat) -> None:
        """打印轮次差异指标，便于和基线（1143/196/133/0）逐项对比。"""
        source_count = len(self.bili_space_user_items_set)
        repost_count = sum(x.fetched_dyn_count for x in self.bili_space_user_items_set)
        new_up_count = len(
            {int(y.uid) for x in self.bili_space_user_items_set for y in x.pub_lot_users}
        )
        buckets = self._pub_time_buckets()
        bucket_text = " ".join(f"{name}={count}" for name, count in buckets.items())
        get_others_lot_log.info(
            f"[轮次{self.nowRound.lotRound_id}指标] "
            f"源数={source_count} "
            f"转发数={repost_count} "
            f"去重orig={novelty.total_orig} "
            f"新orig={novelty.new_orig} "
            f"dup_ratio={novelty.dup_ratio:.1%} "
            f"覆盖UP={novelty.distinct_up} "
            f"新增UP={new_up_count} "
            f"avg_lag={novelty.avg_lag_hours:.1f}h "
            f"待判定={len(self.goto_check_dynamic_item_set)} "
            f"(有效抽奖={int(self.nowRound.lotNum or 0)}, "
            f"无效={int(self.nowRound.uselessNum or 0)}) "
            f"pubTime分布[{bucket_text}]"
        )

    def _is_proxy_blocked_round(self) -> bool:
        """本轮是否因「代理池整体不可用」而未真正跑完。

        判定口径（任一条成立即视为被挡住）：

        1. 本轮目标用户里「因池级失败取数失败」的占比 >=
           ``Config.proxy_blocked_ratio_threshold``（默认 0.5）。按 **uid 去重**
           而不是取数尝试次数：重入队会把同一用户的失败放大成几十次；
        2. 本轮一条动态都没抓到（``allNum == 0``）且存在池级失败 —— 兜底覆盖
           「阶段 2 才开始大面积失败」这类占比算不出来 / 分母偏小的场景。
        """
        if self.pool_level_fail_count <= 0:
            return False
        total = len(self._round_target_uids)
        blocked = len(self._proxy_blocked_uids & self._round_target_uids)
        ratio = blocked / total if total > 0 else 0.0
        threshold = float(self.config.proxy_blocked_ratio_threshold)
        if total > 0 and ratio >= threshold:
            get_others_lot_log.warning(
                f"轮次{self.nowRound.lotRound_id}池级失败占比 {blocked}/{total}"
                f"（{ratio:.0%}）>= 阈值 {threshold:.0%}，判定为被代理池挡住"
            )
            return True
        if int(self.nowRound.allNum or 0) == 0:
            get_others_lot_log.warning(
                f"轮次{self.nowRound.lotRound_id}本轮 0 条动态且存在 "
                f"{self.pool_level_fail_count} 次池级失败，判定为被代理池挡住"
            )
            return True
        return False

    async def _push_proxy_blocked_summary(self) -> None:
        """推送「代理不可用，轮次未完成」（带代理档位 / 失败原因分类 / 失败数）。"""
        await a_push_error(
            subject="代理不可用，轮次未完成",
            content=(
                f"爬虫[{self.crawler_name}] 轮次{self.nowRound.lotRound_id}被代理池挡住，"
                f"保持未完成，下一轮复用该轮次继续抓：\n"
                f"proxy_tier={self.proxy_tier.value}；"
                f"池级失败 {self.pool_level_fail_count} 次 / 取数尝试 "
                f"{self._fetch_attempt_count} 次（按尝试 {self.pool_level_fail_ratio:.0%}）；"
                f"受影响用户 {len(self._proxy_blocked_uids)}/{len(self._round_target_uids)}；"
                f"失败原因分类：{self.pool_level_error_kinds_text}；"
                f"熔断状态 {self._breaker.state.value}；"
                f"本轮动态数 allNum={int(self.nowRound.allNum or 0)}；"
                f"已跳过用户池剔除"
            ),
        )

    _MQ_POLL_INTERVAL = 30  # 秒：轮询 extra_info 间隔
    _MQ_POLL_MAX_IDLE = 360  # 秒：连续无新增记录时放弃等待
    _MQ_POLL_TOTAL_TIMEOUT = 900  # 秒：总超时（15 分钟）

    async def _retry_pending_extra_refs(self) -> None:
        """补偿重投上一轮 MQ 未处理完的动态。

        上一轮等待超时后，未写入 t_lot_extra_info 的 dynamic_id 会存进 Redis；
        本轮开始判定前先补投一次，避免这些动态永远被判成「非抽奖」。
        """
        pending_ids = await get_other_lot_redis_manager.get_pending_extra_refs()
        if not pending_ids:
            return
        dyns = await SqlHelper.getDynInfoByIds(pending_ids)
        if not dyns:
            get_others_lot_log.warning(
                f"上一轮待补偿的{len(pending_ids)}条动态在库中已不存在，清空待补偿列表"
            )
            await get_other_lot_redis_manager.set_pending_extra_refs([])
            return
        for x in dyns:
            try:
                await BiliLotDataPublisher.pub_prize_extract_from_dyn(
                    dyn_id=int(x.dynId),
                    dyn_content=x.dynContent or "",
                    dyn_publish_time=x.pubTime,
                    comment_count=x.commentCount,
                    forward_count=x.repostCount,
                    extra_routing_key="GetOthersLotDyn.retry_pending_extra",
                )
            except Exception as e:
                get_others_lot_log.error(
                    f"补偿重投动态失败，dyn_id={x.dynId}，error={e}"
                )
        get_others_lot_log.info(
            f"已补偿重投上一轮未处理的{len(dyns)}条动态到 MQ: "
            f"{[int(x.dynId) for x in dyns]}"
        )
        await get_other_lot_redis_manager.set_pending_extra_refs([])

    async def _after_scrapy(self):
        # 先补偿上一轮没等到 extra_info 的动态
        await self._retry_pending_extra_refs()
        # 只等本次 run 实际写入并投递 MQ 的 dynId，不再按整轮查库：
        # 僵死轮次上会挂着大量历史动态（其中一部分永远等不到 extra_info），
        # 整轮等待会被它们拖到总超时，把本轮新抓的动态全部推进待补偿列表。
        run_dyn_ids = sorted(self._run_dyn_ids)
        all_dyn_this_round = await SqlHelper.getDynInfoByIds(run_dyn_ids)
        self.nowRound.allNum = len(all_dyn_this_round)
        get_others_lot_log.info(
            f"轮次{self.nowRound.lotRound_id}收尾：本次 run 产生/更新"
            f"{len(run_dyn_ids)}条动态（库内命中{len(all_dyn_this_round)}条），"
            f"仅等待这些 dynId 的 extra_info"
        )

        if not all_dyn_this_round:
            self.nowRound.lotNum = 0
            self.nowRound.uselessNum = 0
            self.scrapy_info.all_lot_dyn_info_list = []
            self.scrapy_info.all_useless_info_list = []
            return

        # 官方/预约/充电抽奖不需要等 MQ，直接确认
        official_dyns = [
            x
            for x in all_dyn_this_round
            if x.officialLotType
            and x.officialLotType != OfficialLotType.lot_dyn_origin_dyn.value
        ]
        # 普通动态，需要等 MQ 消费者写入 t_lot_extra_info
        common_dyns = [
            x
            for x in all_dyn_this_round
            if not (
                x.officialLotType
                and x.officialLotType != OfficialLotType.lot_dyn_origin_dyn.value
            )
        ]

        # 轮询等待 MQ 消费者处理完成
        common_dyn_ids = [int(x.dynId) for x in common_dyns]
        pending: list[int] = []
        if common_dyn_ids:
            total_start = time.monotonic()
            last_pending = len(common_dyn_ids)
            idle_start = time.monotonic()
            while True:
                extra_map = await SqlHelper.get_extra_info_map_by_ref_ids(
                    common_dyn_ids, lot_type="common"
                )
                pending = [did for did in common_dyn_ids if did not in extra_map]
                elapsed = time.monotonic() - total_start

                if not pending:
                    get_others_lot_log.info(
                        f"MQ 消费者处理完成，全部 {len(common_dyn_ids)} 条已入库，耗时 {format_duration(elapsed)}"
                    )
                    break

                # 有进展则重置空闲计时
                if len(pending) < last_pending:
                    idle_start = time.monotonic()
                    last_pending = len(pending)

                idle = time.monotonic() - idle_start

                if elapsed > self._MQ_POLL_TOTAL_TIMEOUT:
                    get_others_lot_log.warning(
                        f"MQ 消费者处理超时（{elapsed:.0f}s > {self._MQ_POLL_TOTAL_TIMEOUT}s），"
                        f"仍有 {len(pending)}/{len(common_dyn_ids)} 条未处理，放弃等待"
                    )
                    break

                if idle > self._MQ_POLL_MAX_IDLE:
                    get_others_lot_log.warning(
                        f"MQ 消费者连续 {idle:.0f}s 无进展，"
                        f"仍有 {len(pending)}/{len(common_dyn_ids)} 条未处理，放弃等待"
                    )
                    break

                get_others_lot_log.info(
                    f"等待 MQ 消费者处理... ({len(extra_map)}/{len(common_dyn_ids)} 已入库，"
                    f"已等待 {elapsed:.0f}s，无进展 {idle:.0f}s)"
                )
                await asyncio.sleep(self._MQ_POLL_INTERVAL)
        else:
            extra_map = {}

        # 仍有未写入 extra_info 的动态：记录到 Redis，下一轮开始前补偿重投，
        # 避免这些动态被永久判为「非抽奖」（旧逻辑只打一行 warning 就丢弃）。
        if pending:
            await get_other_lot_redis_manager.set_pending_extra_refs(pending)
            get_others_lot_log.error(
                f"本轮有{len(pending)}条动态未等到 extra_info，已记入待补偿列表: {pending}"
            )
        else:
            await get_other_lot_redis_manager.set_pending_extra_refs([])

        # 分类统计
        all_t_lot_dyn_info = list(official_dyns)
        all_useless_dyn_info = []
        for x in common_dyns:
            ei = extra_map.get(int(x.dynId))
            if ei and ei.is_lot:
                all_t_lot_dyn_info.append(x)
            else:
                all_useless_dyn_info.append(x)

        self.nowRound.lotNum = len(all_t_lot_dyn_info)
        self.nowRound.uselessNum = len(all_useless_dyn_info)
        self.scrapy_info.all_lot_dyn_info_list = all_t_lot_dyn_info
        self.scrapy_info.all_useless_info_list = all_useless_dyn_info


# 全局单例：与其它爬虫保持一致，模块加载时构造一次，由调度器 / GetOthersLotDyn 复用。
# main() 内部会重新初始化轮次与用户列表等关键状态，故可安全跨轮次复用。
get_others_lot_dyn_robot = GetOthersLotDynRobot()

# obj 字段引用了 BiliSpaceUserItem / BiliDynamicItem 两个标准库 dataclass，
# 其前向引用需在 BiliDynamicItem 完成定义后重建模型，避免 "not fully defined" 错误。
RobotTaskParams.model_rebuild()
