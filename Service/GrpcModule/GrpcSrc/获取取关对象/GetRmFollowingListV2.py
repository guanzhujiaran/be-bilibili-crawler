import asyncio
import time
from datetime import datetime
from typing import Any, AsyncGenerator

from Models.base.custom_pydantic import CustomBaseModel
from Models.get_other_lot_dyn.dyn_robot_model import BiliSpaceUserParamsType
from Service.BaseCrawler.CrawlerType import UnlimitedCrawler
from Service.BaseCrawler.config import GetRmFollowingListV2Config
from Service.BaseCrawler.model.base import WorkerStatus, WorkerModel
from Service.GetOthersLotDyn.Sql.models import TLotmaininfo, TLotdyninfo
from Service.GetOthersLotDyn.Sql.sql_helper import SqlHelper
from Service.GetOthersLotDyn import BiliSpaceUserItem
from Utils.通用.Common import asyncio_gather
from Utils.通用.dynamic_id_caculate import dynamic_id_2_ts

running_uids = set()

#: 空队列单次等待上限（秒）与整轮空闲退出时长（秒）。
#: 旧实现 ``while 1: uid = await self.following_params_queue.get()`` 在空队列上永久 await，
#: 调度器取消后状态插件又未复位，导致 health=stuck / 假运行。
_EMPTY_QUEUE_WAIT_SECONDS = 30.0
_IDLE_ROUND_EXIT_SECONDS = 600.0


class LotUpInfo(CustomBaseModel):
    uid: int | str
    isLotUp: bool  # False表示不是抽奖up，True表示是抽奖up


class GetRmFollowingListV2(UnlimitedCrawler[BiliSpaceUserParamsType]):
    Config = GetRmFollowingListV2Config

    def __init__(self):
        # 配置（logger / 超时 / 重试 / 插件等）统一由 GetRmFollowingListV2Config 控制；
        # 其中的 StatsPlugin 会按 PluginConfig.plugin_name（"status"）自动绑定到 self
        super().__init__()
        self.following_params_queue = asyncio.Queue()
        self._lock = asyncio.Lock()
        # 等待「某批 uid 全部处理完」用条件变量，避免 10 秒轮询 running 集合。
        self._running_cond = asyncio.Condition()
        self.check_up_sep_days = (
            15  # 每个uid的检查间隔的天数，超过这个时间就重新访问b站api检查
        )
        self.round_id = 1
        self.max_gap_time = 86400 * 60  # 取关多少天未发抽奖动态的up主
        self._is_use_available_proxy = False
        # 最近一次有 uid 入队 / worker 结束的时间（单调时钟），用于空轮有界退出
        self._last_queue_activity = time.monotonic()
        # 正在等待取关结果的请求数：有等待者时空轮不能退出，否则入队的 uid 无人消费
        self._pending_requests: int = 0
        # 本轮 key_params_gen 已因空闲决定退出：新请求需另起一轮，不能复用收尾中的轮次
        self._round_exiting: bool = False

    async def is_stop(self) -> bool:
        return False

    def _should_exit_idle_round(self) -> bool:
        """空队列有界空闲退出条件（调用方需持有 ``_lock``）。

        有等待者 / 在途 uid / 待消费任务时绝不结束本轮，否则请求会挂在
        ``_running_cond`` 上且入队的 uid 无人消费。
        """
        return (
            not self._pending_requests
            and not running_uids
            and self.following_params_queue.empty()
            and time.monotonic() - self._last_queue_activity
            >= _IDLE_ROUND_EXIT_SECONDS
        )

    async def key_params_gen(
        self, _params: Any | None = None
    ) -> AsyncGenerator[BiliSpaceUserParamsType, None]:
        while True:
            try:
                uid = await asyncio.wait_for(
                    self.following_params_queue.get(),
                    timeout=_EMPTY_QUEUE_WAIT_SECONDS,
                )
            except TimeoutError:
                # 与 add_following_params 共用 _lock，避免「刚判定退出、又有 uid 入队」的竞态。
                async with self._lock:
                    if self._should_exit_idle_round():
                        self._round_exiting = True
                        self.log.info(
                            "[GetRmFollowingListV2] 空队列空闲超时，结束本轮等待后续调度"
                        )
                        return
                continue
            self._last_queue_activity = time.monotonic()
            yield BiliSpaceUserParamsType(uid=uid)

    async def handle_fetch(self, params: BiliSpaceUserParamsType) -> WorkerStatus | Any:
        if params is None:
            self.log.error(f"[GetRmFollowingListV2] params为None，跳过处理")
            return WorkerStatus.fail
        return await self.fetch_uid_space_dyn(params)

    async def fetch_uid_space_dyn(
        self, params: BiliSpaceUserParamsType
    ) -> WorkerStatus | Any:
        if not params or not params.uid:
            self.log.error(f"[GetRmFollowingListV2] params.uid为None: {params}")
            return WorkerStatus.fail
        uid_space_update_time = await SqlHelper.get_lot_user_info_updatetime_by_uid(
            params.uid
        )
        if (
            uid_space_update_time
            and (datetime.now() - uid_space_update_time).days < self.check_up_sep_days
        ):
            return WorkerStatus.complete
        bsu = BiliSpaceUserItem(
            lot_round_id=self.round_id,
            uid=params.uid,
            is_use_available_proxy=self._is_use_available_proxy,
            params=params,
        )
        await bsu.get_user_space_dynamic_id(
            secondRound=True,
            isPubLotUser=True,  # 需要检查这个uid发布的动态，不光是转发的动态
            isPreviousRoundFinished=True,
            SpareTime=7 * 86400,
        )
        dyn_set = set(bsu.dynamic_infos)
        await asyncio_gather(
            *[x.judge_lottery(lotRound_id=self.round_id) for x in dyn_set]
        )
        return WorkerStatus.complete

    async def _get_round_id(self) -> int:
        round_info = await SqlHelper.getLatestFinishedRound()
        if not round_info:
            latest_round = TLotmaininfo(
                lotRound_id=1,
                allNum=0,
                lotNum=0,
                uselessNum=0,
                isRoundFinished=False,
            )
            await SqlHelper.addLotMainInfo(latest_round)
            return 1
        return round_info.lotRound_id

    async def on_worker_end(self, worker_model: WorkerModel):
        running_uids.discard(worker_model.params.uid)
        self._last_queue_activity = time.monotonic()
        # 唤醒正在等待「这批 uid 全部处理完」的调用方
        async with self._running_cond:
            self._running_cond.notify_all()
        await super().on_worker_end(worker_model)

    def _judge_lot_up(self, uid: int, latest_lot_dyn: TLotdyninfo | None) -> LotUpInfo:
        if latest_lot_dyn:
            if (
                int(time.time()) - dynamic_id_2_ts(latest_lot_dyn.dynId)
                >= self.max_gap_time
            ):
                return LotUpInfo(isLotUp=False, uid=uid)
            return LotUpInfo(isLotUp=True, uid=uid)
        return LotUpInfo(isLotUp=False, uid=uid)

    async def check_lot_up_from_database(self, uid: int) -> LotUpInfo:
        """
        返回bool值，true表示这个uid是发起抽奖的up
        """
        latest_lot_dyn = await SqlHelper.getLatestLotDynInfoByUid(uid)
        return self._judge_lot_up(uid, latest_lot_dyn)

    async def check_lot_up_from_database_bulk(
        self, uid_list: list[int]
    ) -> list[LotUpInfo]:
        latest_lot_dyn_list = await SqlHelper.getLatestLotDynInfoByUidList(uid_list)
        judge_res = [self._judge_lot_up(x.up_uid, x) for x in latest_lot_dyn_list]
        judged_uid_set = set(x.uid for x in judge_res)
        res = []
        for uid in uid_list:
            if uid not in judged_uid_set:
                res.append(LotUpInfo(isLotUp=False, uid=uid))
        res.extend(judge_res)
        return res

    async def add_following_params(self, following_list: list[int]):
        async with self._lock:
            for uid in following_list:
                if uid in running_uids:
                    continue
                running_uids.add(uid)
                await self.following_params_queue.put(uid)
            if following_list:
                self._last_queue_activity = time.monotonic()

    def _ensure_round_task(self) -> None:
        """确保有活跃轮次消费 following_params_queue。

        调度器 cron 未触发、或空队列空闲 600s 退出后 ``_round_task`` 可能为空 / 已结束；
        此时只入队不启轮次会让 ``get_rm_following_list`` 永久挂住。
        """
        owner = getattr(self, "_round_task", None)
        if owner is not None and not owner.done() and not self._round_exiting:
            return
        self._round_exiting = False
        # 先占位再让出事件循环，避免同一轮并发请求重复创建轮次；
        # main() 识别 owner 为自身 task 时不会误判为「另一轮仍在运行」。
        self._round_task = asyncio.create_task(self.main())

    async def main(self, following_list: list[int] = None, *args, **kwargs):
        # 用真实 task 状态判活，而不是 StatsPlugin._is_running：
        # 后者在调度器 cancel 旧 run() 时不会复位，导致后续 main() 永远提前返回（假运行）。
        owner = getattr(self, "_round_task", None)
        current = asyncio.current_task()
        if owner is not None and owner is not current and not owner.done():
            return
        self._round_exiting = False
        if following_list is not None and type(following_list) is not list:
            return
        self.round_id = await self._get_round_id()
        try:
            await self.run()
        finally:
            # 正常结束或 cancel 都必须复位状态，保证 health 不再 stuck
            reset = getattr(self.status, "reset_status", None)
            if callable(reset):
                reset()
            else:
                self.status._is_running = False

    async def get_rm_following_list(self, following_list: list[int | str]):
        following_list = [int(x) for x in following_list]
        following_list = list(set(following_list))  # 去个重
        self._pending_requests += 1
        try:
            if following_list:
                self._ensure_round_task()
            await self.add_following_params(following_list)
            following_set = set(following_list)
            async with self._running_cond:
                await self._running_cond.wait_for(
                    lambda: not (following_set & running_uids)
                )
        finally:
            self._pending_requests -= 1
        result = await self.check_lot_up_from_database_bulk(following_list)
        self.log.info(f"需要取关up主:{result}")
        res = [x.uid for x in result if not x.isLotUp]
        return list(set(res))


gmflv2 = GetRmFollowingListV2()

if __name__ == "__main__":

    async def _mock_request():
        result = await gmflv2.get_rm_following_list([1])
        print(result)
        result = await gmflv2.get_rm_following_list([1])
        print(result)

    async def _test():
        task1 = asyncio.create_task(gmflv2.main([]))
        task2 = _mock_request()
        await asyncio.gather(task1, task2)

    asyncio.run(_test())
