import asyncio
import json
import time
from typing import Any, AsyncGenerator, Literal, Annotated

from pydantic import Field
from sqlalchemy import func, or_, select, text

from Models.base.custom_pydantic import CustomBaseModelHashable
from Models.v1.background_service.background_service_model import (
    BapiLotteryGuardStatus,
)
from CONFIG import CONFIG
from Service.BaseCrawler.CrawlerType import IncrementalIdCrawler
from Service.BaseCrawler.config import LotteryApiRobotConfig
from Service.BaseCrawler.model.base import WorkerModel, WorkerStatus
from Service.BaseCrawler.retry_queue import RetryTaskStatus, RetryTaskType

from Service.MQ.base.MQClient.BiliLotDataPublisher import BiliLotDataPublisher
from Service.GrpcModule.Grpc.Bapi.BiliApi import reserve_relation_info, get_lot_notice
from Service.GrpcModule.GrpcSrc.SQLObject.DynDetailSqlHelperMysqlVer import (
    grpc_sql_helper,
)
from Service.GrpcModule.GrpcSrc.SQLObject.models import (
    Bilidyndetail,
    CrawlFailedTask,
    Lotdata,
)
from Utils.通用.dynamic_id_caculate import dynamic_id_2_ts
from Utils.推送.PushMe import a_push_error
from Utils.redisTool.RedisManager import RedisManagerBase
from Service.GrpcModule.Grpc.Bapi.Constants import URL_RESERVE_RELATION_INFO
from Service.opus新版官方抽奖.预约抽奖.db.models import TUpReserveRelationInfo
from Service.opus新版官方抽奖.预约抽奖.db.sqlHelper import bili_reserve_sqlhelper
from dao.commStorageRedisObj import comm_storage_redis_obj
from log.base_log import myfastapi_logger

BusinessIdType = Annotated[int, Field(gt=0)]  # 正整数
#: DYN 已知水位来源中，失败任务表只取最近 N 天更新的 lottery_dyn（done + pending），
#: 避免历史脏 id 把水位抬高；RESERVE 不取 done（历史 done 有 6095795 这种远超真实头部的脏 id）。
_KNOWN_HEAD_TASK_DAYS = 30
#: 噪声来源（Lotdata / crawl_failed_task）相对可信锚点的最大允许超前量：
#: 防历史长轮空扫在失败任务表里留下远超真实头部的脏 id。约为数周的自然增长量。
_DYN_HEAD_MAX_DRIFT = 200_000
_RESERVE_HEAD_MAX_DRIFT = 20_000
BusinessType = Annotated[
    Literal[2, 10], Field(description="业务类型。2:官方抽奖；10：预约抽奖")
]


class BusinessParams(CustomBaseModelHashable):
    business_id: BusinessIdType
    business_type: BusinessType

    def __hash__(self):
        return hash((self.business_id, self.business_type))


def dyn_detail_has_lottery_feature(detail: Any) -> bool:
    """从动态详情 JSON 判定是否带有抽奖特征（与 getDynDetail.py 口径一致）。

    特征：
    - ``desc_type_lottery``：官方抽奖节点（含转发动态 ``extend.origDesc``）；
    - ``moduleAdditional.up.lotteryType``：预约抽奖；
    - ``moduleAdditional.up.cardType == 'upower_lottery'``：充电抽奖。
    """
    if not isinstance(detail, dict):
        return False
    extend = detail.get("extend") or {}
    if isinstance(extend, dict):
        for node in extend.get("origDesc") or []:
            if isinstance(node, dict) and node.get("type") == "desc_type_lottery":
                return True
    for module in detail.get("modules") or []:
        if not isinstance(module, dict):
            continue
        additional = module.get("moduleAdditional") or {}
        if isinstance(additional, dict):
            up = additional.get("up") or {}
            if isinstance(up, dict):
                if up.get("cardType") == "upower_lottery":
                    return True
                if up.get("lotteryType") is not None:
                    return True
        desc = module.get("moduleDesc") or {}
        if isinstance(desc, dict):
            for node in desc.get("desc") or []:
                if isinstance(node, dict) and node.get("type") == "desc_type_lottery":
                    return True
    return False


class BapiLotteryGuard:
    """进程级 BAPI 抽奖接口限流 / 连续 null 退避（DYN + RESERVE 两实例共享）。

    历史问题：按自增 business_id 盲扫 ``lottery_notice``，绝大多数返回 null，
    持续打穿出口并触发 ``budget_exhausted``。这里用三道闸门：
    1. 动态详情抽奖特征预筛（见 :func:`_has_lottery_feature`）；
    2. 全局 QPS 上限（单调时钟排队，asyncio.Lock 保证单飞节奏）；
    3. 连续 N 条 null 指数退避/熔断，退避期间直接跳过 BAPI 调用。
    """

    def __init__(self, config=None) -> None:
        self.config = config or CONFIG.bapi_lottery_guard
        self._lock = asyncio.Lock()
        self._next_slot_mono = 0.0
        self._backoff_until_mono = 0.0
        self._backoff_level = 0
        self.calls = 0
        self.hit_count = 0
        self.null_count = 0
        self.consecutive_nulls = 0
        self.prefilter_skipped = 0
        self.backoff_count = 0
        self.last_backoff_ts = 0
        self.last_call_ts = 0
        self._last_report_ts = 0.0

    @property
    def null_rate(self) -> float:
        return round(self.null_count / self.calls, 4) if self.calls else 0.0

    @property
    def backoff_active(self) -> bool:
        return self._backoff_until_mono > time.monotonic()

    async def acquire(self) -> bool:
        """尝试获取一次 BAPI 调用配额；退避中返回 False（不调用 BAPI）。"""
        if not self.config.enabled:
            return True
        if self.backoff_active:
            return False
        async with self._lock:
            now = time.monotonic()
            if self._backoff_until_mono > now:
                return False
            if self._backoff_until_mono > 0:
                # 退避窗口已结束，恢复调用
                self._backoff_until_mono = 0.0
                self._backoff_level = 0
            interval = 1.0 / max(0.01, float(self.config.max_qps))
            wait = self._next_slot_mono - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            now = time.monotonic()
            self._next_slot_mono = max(now, self._next_slot_mono) + interval
            return True

    def record_hit(self) -> None:
        # calls 只统计真正发出的 BAPI 请求（预筛跳过 / 退避跳过不计入 null 率分母）
        self.calls += 1
        self.last_call_ts = int(time.time())
        self.hit_count += 1
        self.consecutive_nulls = 0
        self._maybe_report()

    def record_null(self) -> None:
        self.calls += 1
        self.last_call_ts = int(time.time())
        self.null_count += 1
        self.consecutive_nulls += 1
        threshold = int(self.config.consecutive_null_threshold)
        if threshold > 0 and self.consecutive_nulls >= threshold:
            self._enter_backoff()
        else:
            self._maybe_report()

    def record_prefilter_skip(self) -> None:
        self.prefilter_skipped += 1

    def _enter_backoff(self) -> None:
        self._backoff_level += 1
        base = max(1.0, float(self.config.backoff_seconds))
        cap = max(base, float(self.config.max_backoff_seconds))
        duration = min(cap, base * (2 ** min(self._backoff_level - 1, 10)))
        self._backoff_until_mono = time.monotonic() + duration
        self.backoff_count += 1
        self.last_backoff_ts = int(time.time())
        # 清零：退避结束后重新累计，避免后续第一条 null 立刻再次触发指数退避
        self.consecutive_nulls = 0
        myfastapi_logger.warning(
            f"event=bapi_lottery_guard action=backoff duration={duration:.1f}s "
            f"calls={self.calls} hit_count={self.hit_count} "
            f"null_count={self.null_count} null_rate={self.null_rate} "
            f"prefilter_skipped={self.prefilter_skipped} "
            f"backoff_until={self.last_backoff_ts + int(duration)}"
        )

    def _maybe_report(self) -> None:
        """每 5 分钟一条 WARNING 汇总，便于 docker logs 直接看 null 率。"""
        now = time.monotonic()
        if now - self._last_report_ts < 300.0:
            return
        self._last_report_ts = now
        myfastapi_logger.warning(
            f"event=bapi_lottery_guard action=summary "
            f"calls={self.calls} hit_count={self.hit_count} "
            f"null_count={self.null_count} null_rate={self.null_rate} "
            f"prefilter_skipped={self.prefilter_skipped} "
            f"max_qps={self.config.max_qps}"
        )

    def snapshot(self) -> BapiLotteryGuardStatus:
        """秒级时间戳口径的状态快照（供 GetAllLotScrapyStatus 暴露 null 率）。"""
        remaining = max(0.0, self._backoff_until_mono - time.monotonic())
        return BapiLotteryGuardStatus(
            enabled=bool(self.config.enabled),
            max_qps=float(self.config.max_qps),
            calls=self.calls,
            hit_count=self.hit_count,
            null_count=self.null_count,
            null_rate=self.null_rate,
            consecutive_nulls=self.consecutive_nulls,
            prefilter_skipped=self.prefilter_skipped,
            backoff_count=self.backoff_count,
            backoff_active=remaining > 0,
            backoff_until_ts=int(time.time() + remaining) if remaining > 0 else 0,
            last_call_ts=self.last_call_ts,
        )


bapi_lottery_guard = BapiLotteryGuard()


# 动态详情表为空（如冷归档被清表）时，短时缓存「放行」结论，避免每条 id 都额外查询；
# 表恢复后最多 60 秒即重新走正常预筛。
_BILIDYNDETAIL_EMPTY_CACHE_SECONDS = 60.0
_BILIDYNDETAIL_EMPTY_WARN_SECONDS = 300.0
_bilidyndetail_empty_until = 0.0
_bilidyndetail_empty_warn_until = 0.0


async def _has_lottery_feature(business_type: int, business_id: int) -> bool:
    """预筛：用已落库的动态详情 / Lotdata 判断该 business_id 是否真的带抽奖特征。

    - ``business_type=10``（预约）：先查 ``Lotdata`` 的已知抽奖记录；
    - ``business_type=2``（官方动态抽奖）：落库是 ``business_type=1`` + 雪花 id，
      机器人扫的是 rid，Lotdata 查不到，改按 ``rid`` 查 ``Bilidyndetail.dynData``；
    - 动态详情表为空（冷归档等）时不能静默把所有 id 拦死：放行并打 WARNING，
      由 BAPI QPS / 退避闸门兜住出口；表恢复后自动回到正常预筛。
    """
    global _bilidyndetail_empty_until, _bilidyndetail_empty_warn_until
    if not CONFIG.bapi_lottery_guard.prefilter_enabled:
        return True
    now = time.monotonic()
    if now < _bilidyndetail_empty_until:
        return True
    async with grpc_sql_helper.async_session() as session:
        if business_type != 2:
            known = await session.execute(
                select(Lotdata.lottery_id)
                .where(
                    Lotdata.business_type == business_type,
                    Lotdata.business_id == business_id,
                )
                .limit(1)
            )
            if known.scalar_one_or_none() is not None:
                return True
        bid = str(business_id)
        row = await session.execute(
            select(Bilidyndetail.dynData)
            .where(
                or_(
                    Bilidyndetail.rid == bid,
                    Bilidyndetail.dynamic_id == bid,
                )
            )
            .limit(1)
        )
        raw = row.scalar_one_or_none()
        if not raw:
            # 区分「表整体为空（冷归档）」与「表有数据但该 id 尚无详情」
            any_row = await session.execute(select(Bilidyndetail.rid).limit(1))
            if any_row.scalar_one_or_none() is None:
                _bilidyndetail_empty_until = now + _BILIDYNDETAIL_EMPTY_CACHE_SECONDS
                if now >= _bilidyndetail_empty_warn_until:
                    _bilidyndetail_empty_warn_until = (
                        now + _BILIDYNDETAIL_EMPTY_WARN_SECONDS
                    )
                    myfastapi_logger.warning(
                        f"event=bapi_lottery_prefilter action=empty_dyn_detail "
                        f"Bilidyndetail 表为空，预筛临时放行（{int(_BILIDYNDETAIL_EMPTY_CACHE_SECONDS)}s）"
                        f"：business_type={business_type} business_id={business_id}"
                    )
                return True
            _bilidyndetail_empty_until = 0.0
            return False
    try:
        detail = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError):
        return False
    return dyn_detail_has_lottery_feature(detail)


class RedisHelper(RedisManagerBase):
    class RedisMap(RedisManagerBase.RedisMap):
        dyn_rid = "LotteryApiRobot:setting:dyn_rid"
        reserve_sid = "LotteryApiRobot:setting:reserve_sid"
        dyn_known_head = "LotteryApiRobot:setting:dyn_known_head"
        reserve_known_head = "LotteryApiRobot:setting:reserve_known_head"

    async def get_id(self, _type: RedisMap) -> int:
        if result := await self._get(_type.value):
            return int(result)
        else:
            return 0

    async def set_id(self, _type: RedisMap, value: int):
        await self._set(_type.value, value)


class LotteryApiRobot(IncrementalIdCrawler[BusinessParams]):
    Config = LotteryApiRobotConfig
    id_field = "business_id"
    # 历史语义：传入的是「上一轮游标」，本轮从 +1 开始，不重复产出 seed
    include_seed_in_key_params = False

    @property
    def _known_head_redis_map(self) -> RedisHelper.RedisMap:
        return (
            self.redis_helper.RedisMap.dyn_known_head
            if self.__business_type == 2
            else self.redis_helper.RedisMap.reserve_known_head
        )

    async def _resolve_seed_id(self) -> int:
        """本轮扫描起点（上一轮 Redis 游标 / 默认起点）。"""
        return await self.redis_helper.get_id(self._redis_cursor_map) or (
            self.default_dyn_rid
            if self.__business_type == 2
            else self.default_reserve_sid
        )

    async def _get_known_head(self, seed_id: int | None = None) -> int:
        """本轮开始前的可信已知水位，供 ``is_stop`` 追平停止使用。

        不同业务取各自可信头部：

        - ``business_type=2``（DYN）：``Bilidyndetail.rid_int`` max + 最近
          ``_KNOWN_HEAD_TASK_DAYS`` 天 ``crawl_failed_task.lottery_dyn``
          （done + pending）max + ``Lotdata(business_type=2)`` max + Redis 水位键。
          Bilidyndetail 为空（冷归档清表）时由失败任务 / Redis 水位兜底，绝不退化成 0。
        - ``business_type=10``（RESERVE）：跨库查 ``bili_reserve.t_up_reserve_relation_info``
          的 ``max(sid)``（真实预约头部）+ ``reserve_last_hit_id`` 水位 +
          ``Lotdata(business_type=10)`` max + pending 失败任务 max。
          **不取 done 失败任务**：历史 done 有 6095795 这种远超真实头部的脏 id。

        噪声来源（``Lotdata`` / ``crawl_failed_task``）超过可信锚点一定漂移量时判为脏 id 忽略；
        查询失败或来源全空时回退到「上一轮已知值 → 本轮 seed」并打 WARNING，
        不再返回 0 放行长扫。
        """
        try:
            seed = seed_id if seed_id is not None else await self._resolve_seed_id()
        except Exception as e:  # noqa: BLE001 游标读取失败不能拖垮水位判定
            self.log.warning(f"event=lottery_api_known_head action=seed_failed error={e!r}")
            seed = 0
        try:
            redis_head = await self.redis_helper.get_id(self._known_head_redis_map)
        except Exception as e:  # noqa: BLE001
            self.log.warning(
                f"event=lottery_api_known_head action=redis_read_failed error={e!r}"
            )
            redis_head = 0
        prev_head = max(self._last_known_head, redis_head)
        # 可信锚点：上一轮水位 / 动态详情头部 / 真实预约表头部；噪声来源不得大幅越过它
        anchor = prev_head
        candidates: list[tuple[str, int]] = []
        noisy_sources = {"lotdata", "failed_task"}
        query_errors: list[str] = []

        try:
            async with grpc_sql_helper.async_session() as session:
                lot_res = await session.execute(
                    select(func.max(Lotdata.business_id)).where(
                        Lotdata.business_type == self.__business_type
                    )
                )
                if lot_value := lot_res.scalar():
                    candidates.append(("lotdata", int(lot_value)))

                if self.__business_type == 2:
                    task_stmt = select(func.max(CrawlFailedTask.business_id)).where(
                        CrawlFailedTask.task_type == self.retry_task_type,
                        CrawlFailedTask.status.in_(
                            [
                                RetryTaskStatus.PENDING.value,
                                RetryTaskStatus.DONE.value,
                            ]
                        ),
                        CrawlFailedTask.updated_at
                        >= func.now() - text(f"INTERVAL {_KNOWN_HEAD_TASK_DAYS} DAY"),
                    )
                else:
                    task_stmt = select(func.max(CrawlFailedTask.business_id)).where(
                        CrawlFailedTask.task_type == self.retry_task_type,
                        CrawlFailedTask.status == RetryTaskStatus.PENDING.value,
                    )
                task_res = await session.execute(task_stmt)
                if task_value := task_res.scalar():
                    candidates.append(("failed_task", int(task_value)))

                if self.__business_type == 2:
                    dyn_res = await session.execute(
                        select(func.max(Bilidyndetail.rid_int))
                    )
                    if dyn_value := dyn_res.scalar():
                        dyn_value = int(dyn_value)
                        candidates.append(("bilidyndetail", dyn_value))
                        anchor = max(anchor, dyn_value)
        except Exception as e:  # noqa: BLE001
            query_errors.append(f"dyndetail:{type(e).__name__}:{e}")
            self.log.warning(
                f"event=lottery_api_known_head action=dyndetail_failed error={e!r}"
            )

        if self.__business_type == 10:
            try:
                async with bili_reserve_sqlhelper.async_session() as session:
                    sid_res = await session.execute(
                        select(func.max(TUpReserveRelationInfo.sid)).where(
                            TUpReserveRelationInfo.code == 0,
                            TUpReserveRelationInfo.sid.is_not(None),
                        )
                    )
                if sid_value := sid_res.scalar():
                    sid_value = int(sid_value)
                    candidates.append(("bili_reserve_sid", sid_value))
                    anchor = max(anchor, sid_value)
            except Exception as e:  # noqa: BLE001
                query_errors.append(f"bili_reserve:{type(e).__name__}:{e}")
                self.log.warning(
                    f"event=lottery_api_known_head action=bili_reserve_failed error={e!r}"
                )
            try:
                raw = await comm_storage_redis_obj.get_val(
                    comm_storage_redis_obj.RedisMap.reserve_last_hit_id
                )
                if raw and (hit_value := int(str(raw).strip())) > 0:
                    candidates.append(("reserve_last_hit_id", hit_value))
                    anchor = max(anchor, hit_value)
            except Exception as e:  # noqa: BLE001
                query_errors.append(f"reserve_last_hit_id:{type(e).__name__}:{e}")
                self.log.warning(
                    f"event=lottery_api_known_head action=reserve_watermark_failed "
                    f"error={e!r}"
                )

        drift = (
            _DYN_HEAD_MAX_DRIFT
            if self.__business_type == 2
            else _RESERVE_HEAD_MAX_DRIFT
        )
        head = prev_head
        for source, value in candidates:
            if (
                source in noisy_sources
                and anchor > 0
                and value > anchor + drift
            ):
                self.log.warning(
                    f"event=lottery_api_known_head action=ignore_outlier "
                    f"business_type={self.__business_type} source={source} "
                    f"value={value} anchor={anchor}"
                )
                continue
            head = max(head, value)

        if head <= 0:
            head = max(prev_head, seed)
            self.log.warning(
                f"event=lottery_api_known_head action=fallback "
                f"business_type={self.__business_type} seed={seed} "
                f"prev_head={prev_head} known_head={head} "
                f"reason={';'.join(query_errors) or 'empty_sources'}"
            )
        elif head > redis_head:
            try:
                await self.redis_helper.set_id(self._known_head_redis_map, head)
            except Exception as e:  # noqa: BLE001
                self.log.warning(
                    f"event=lottery_api_known_head action=persist_failed error={e!r}"
                )
        self._last_known_head = head
        return head

    async def key_params_gen(
        self, params: BusinessParams | None
    ) -> AsyncGenerator[BusinessParams, None]:
        """从游标逐条 +1 生成；记录扫描位供 is_stop 判断是否追平已知头部。"""
        if params is None:
            return
        current = self.business_id_of(params)
        if current is None:
            return
        while True:
            current += 1
            self._generated_business_id = current
            yield self.make_params(current)

    async def is_stop(self) -> bool:
        """停止生成新任务。

        除「近期命中 N 次」外，再加一道追平水位判据：扫描位已越过本轮开始前
        查到的已知头部，且之后连续 ``_catch_up_buffer`` 个 id 都没有命中，
        说明已追平真实头部，主动结束本轮（不再空扫到轮次截止）。
        """
        if (
            self._known_head > 0
            and self._generated_business_id > self._known_head
            and self._generated_business_id
            - max(self._known_head, self._last_hit_business_id)
            > self._catch_up_buffer
        ):
            self.log.warning(
                f"扫描位 {self._generated_business_id} 已越过已知水位 "
                f"{self._known_head} 并连续 {self._catch_up_buffer} 个 id 无命中，"
                "判定已追平头部，停止生成新任务。"
            )
            return True
        return self._cur_stop_times >= self.__max_stop_times

    def make_params(self, business_id: int) -> BusinessParams:
        """按本实例的业务类型还原参数（2=官方抽奖动态 id / 10=预约 sid）。"""
        return BusinessParams(
            business_type=self._LotteryApiRobot__business_type,
            business_id=business_id,
        )

    def freeze_cursor(self) -> None:
        """冻结游标推进（补数脚本用：重跑历史 id 时不能把生产游标拉回去）。"""
        self._cursor_frozen = True

    @property
    def _redis_cursor_map(self) -> RedisHelper.RedisMap:
        return (
            self.redis_helper.RedisMap.dyn_rid
            if self.__business_type == 2
            else self.redis_helper.RedisMap.reserve_sid
        )

    async def _advance_cursor(
        self, redis_map: RedisHelper.RedisMap, business_id: int
    ) -> bool:
        """只在「该 id 及之前没有 pending」时推进游标（连续水位，且单调不回退）。

        旧实现无条件 ``set_id``：失败 id 被后续成功越过，永远补不回来。
        """
        if self._cursor_frozen:
            return False
        async with self._cursor_lock:
            current = await self.redis_helper.get_id(redis_map)
            if business_id <= current:
                return False
            if not await self.can_advance_cursor(business_id):
                return False
            await self.redis_helper.set_id(redis_map, business_id)
            return True

    async def _flush_cursor(self) -> None:
        """把已确认的连续扫描位写回 Redis；异常只记日志，不影响 worker 池。"""
        target = self._scanned_up_to
        self._last_flush_attempt = target
        if target <= 0:
            return
        try:
            await self._advance_cursor(self._redis_cursor_map, target)
        except Exception as e:  # noqa: BLE001 on_worker_end 异常会打死 worker 协程
            self.log.exception(f"推进抽奖 BAPI 游标失败：{e!r}")

    async def on_worker_end(self, worker_model: WorkerModel):
        """所有任务（命中 / 空 id / 预筛跳过 / 限流跳过）统一推进连续扫描水位。

        按「每 N 个已确认 id」节流写 Redis，轮末由 ``on_run_end`` 补写最终扫描位；
        只累计连续前缀，避免并发下先完成的大 id 越过未完成的空洞。失败任务已由
        ``_settle_retry_task`` 落 pending，由 ``can_advance_cursor`` 压制推进。
        """
        await super().on_worker_end(worker_model)
        business_id = self.business_id_of(worker_model.params)
        if (
            business_id is None
            or self._cursor_frozen
            or business_id <= self._scanned_up_to
        ):
            return
        self._completed_ids.add(business_id)
        while (self._scanned_up_to + 1) in self._completed_ids:
            self._completed_ids.discard(self._scanned_up_to + 1)
            self._scanned_up_to += 1
        if (
            self._scanned_up_to - self._last_flush_attempt
            >= self._cursor_advance_interval
        ):
            await self._flush_cursor()

    async def on_run_end(self, end_param: WorkerModel):
        await super().on_run_end(end_param)
        await self._flush_cursor()
        # 只补跑轮次（only_pre_params）不设游标起点，复位避免复用上一轮的扫描位
        self._scanned_up_to = 0
        self._completed_ids.clear()
        self._last_flush_attempt = 0

    async def handle_fetch(self, params: BusinessParams) -> WorkerStatus:
        return await self.pipeline(params.business_type, params.business_id)

    def _load_config(self) -> LotteryApiRobotConfig:
        """运行时只注入 logger；并发统一由 CONFIG.concurrency.lottery_api 决定。"""
        return CONFIG.get_crawler_config(self.Config).model_copy(
            update={"logger": self._injected_log}
        )

    def __init__(self, log, business_type: BusinessType):
        self.__business_type: BusinessType = business_type
        # 同一类两个实例（2=官方抽奖动态 / 10=预约）用不同的 task_type 记账，
        # 游标与补跑互不干扰；补数脚本的 --task 用同一份字面量。
        self.retry_task_type = (
            RetryTaskType.LOTTERY_DYN.value
            if business_type == 2
            else RetryTaskType.LOTTERY_RESERVE.value
        )
        self._injected_log = log
        self.default_dyn_rid = 346492727
        self.default_reserve_sid = 4234284
        self.min_reserve_sep_ts = 8 * 3600  # 最小的间隔时间
        self.min_dyn_sep_ts = 12 * 3600
        self.__max_stop_times = 5  # 遇到超过时间的次数
        # 追平已知头部后连续多少个 id 无命中即停止本轮
        self._catch_up_buffer = 1000
        self._known_head = 0
        self._last_known_head = 0
        self._generated_business_id = 0
        self._last_hit_business_id = 0
        self.redis_helper = RedisHelper()
        # True = 不推进游标（补数脚本重跑历史 id 时用，见 freeze_cursor）
        self._cursor_frozen = False
        # 连续扫描水位：从本轮 Redis 游标（seed）起，只有前缀全部处理完才推进
        self._scanned_up_to = 0
        self._completed_ids: set[int] = set()
        self._last_flush_attempt = 0
        self._cursor_advance_interval = 100
        self._cursor_lock = asyncio.Lock()

        self._cur_stop_times = 0
        self.latest_ts = 0
        # 配置（logger / 超时 / 重试 / 插件等）统一由 LotteryApiRobotConfig 控制，
        # 其中 logger 由调用方通过 _load_config 注入，并发取自 ConcurrencyConfig
        super().__init__()

    async def solve_dyn_data(self, *, data: dict, rid: int) -> WorkerStatus:
        business_id = data.get("business_id")
        if business_id is not None and len(str(business_id)) >= 18:
            dynamic_ts = dynamic_id_2_ts(business_id)
            if int(time.time()) - dynamic_ts < self.min_dyn_sep_ts:
                self._cur_stop_times += 1
                self.latest_ts = dynamic_ts
            return WorkerStatus.complete
        else:
            self.log.warning(f"origin dyn data: {data} \n获取动态时间失败！")
            return WorkerStatus.nullData

    async def solve_reserve_data(
        self, *, data: dict, ipt_business_id, ipt_business_type
    ) -> WorkerStatus:
        reserve_sid: str | int | None = data.get("business_id")
        reserve_resp = await reserve_relation_info(ids=reserve_sid)
        da = reserve_resp.get("data")
        if reserve_sid is not None and da:
            stime = da.get("list", {}).get(str(reserve_sid), {}).get("stime")
            if isinstance(stime, int):
                if int(time.time()) - stime < self.min_reserve_sep_ts:
                    self._cur_stop_times += 1
                    self.latest_ts = stime
            else:
                self.log.warning(
                    f"business_id：{data} 获取预约时间失败：{reserve_resp}"
                )
            return WorkerStatus.complete
        else:
            self.log.warning(
                f"origin lottery_notice data：{data}"
                f"\nlottery notice api data: {reserve_resp}"
                f"\ninput params: {reserve_sid}"
                f"\nrequest url:{URL_RESERVE_RELATION_INFO}?ids={reserve_sid}"
                f"\nhttps://api.vc.bilibili.com/lottery_svr/v1/lottery_svr/lottery_notice?business_id={ipt_business_id}&business_type={ipt_business_type}\n获取响应失败！"
            )
            return WorkerStatus.nullData

    async def pipeline(
        self, business_type: BusinessType, business_id: BusinessIdType
    ) -> WorkerStatus:
        # 闸门 1：动态详情抽奖特征预筛（无抽奖特征的 id 不再打 BAPI，也不占 QPS 配额）
        if not await _has_lottery_feature(business_type, business_id):
            bapi_lottery_guard.record_prefilter_skip()
            return WorkerStatus.nullData
        # 闸门 2：连续 null 退避 / 全局 QPS 上限（只约束真实 BAPI 调用）
        if not await bapi_lottery_guard.acquire():
            self.log.debug(
                f"BAPI 限流/退避跳过：params 【{business_type},{business_id}】"
            )
            return WorkerStatus.nullData
        try:
            resp_dict = await get_lot_notice(business_type, business_id)
            self.log.debug(
                f"params 【{business_type},{business_id}】\n"
                f" {resp_dict} \n"
                f"latest_ts:{self.latest_ts}\n"
                f"{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(self.latest_ts))}"
            )
            if data := resp_dict.get("data"):
                bapi_lottery_guard.record_hit()
                self._last_hit_business_id = max(
                    self._last_hit_business_id, business_id
                )
                await BiliLotDataPublisher.pub_upsert_official_reserve_charge_lot(
                    da=data, extra_routing_key=self.crawler_name
                )
                # 获取抽奖数据后，异步触发大模型大奖判断链路（与落库解耦）
                await BiliLotDataPublisher.pub_prize_extract_from_lot_data(
                    lot_data_dict=data, extra_routing_key=self.crawler_name
                )
                match business_type:
                    case 2:
                        return await self.solve_dyn_data(data=data, rid=business_id)
                    case 10:
                        return await self.solve_reserve_data(
                            data=data,
                            ipt_business_id=business_id,
                            ipt_business_type=business_type,
                        )
            bapi_lottery_guard.record_null()
            return WorkerStatus.nullData
        except Exception as e:
            self.log.exception(e)
            raise e

    async def main(self):
        try:
            # 每轮重置停止计数与本轮结束判据状态，避免上一轮的计数让本轮 0 条空跑
            self._cur_stop_times = 0
            self._generated_business_id = 0
            self._last_hit_business_id = 0
            # 本轮连续扫描水位从上一轮 Redis 游标起步（生成器从 +1 开始）
            seed_id = await self._resolve_seed_id()
            self._known_head = await self._get_known_head(seed_id)
            self.log.info(
                f"抽奖 BAPI 本轮开始：business_type={self.__business_type} "
                f"seed_id={seed_id} known_head={self._known_head}"
            )
            # 历史长轮空扫可能把游标推过真实头部：复位到可信水位，避免每轮立刻空跑
            if (
                not self._cursor_frozen
                and self._known_head > 0
                and seed_id > self._known_head + self._catch_up_buffer
            ):
                try:
                    if await self.can_advance_cursor(self._known_head):
                        self.log.warning(
                            f"event=lottery_api_cursor action=repair_overshoot "
                            f"business_type={self.__business_type} seed_id={seed_id} "
                            f"known_head={self._known_head}（游标越过已知水位，复位）"
                        )
                        await self.redis_helper.set_id(
                            self._redis_cursor_map, self._known_head
                        )
                        seed_id = self._known_head
                except Exception as e:  # noqa: BLE001 复位失败只告警，不影响本轮追平停止
                    self.log.warning(
                        f"event=lottery_api_cursor action=repair_failed error={e!r}"
                    )
            self._scanned_up_to = seed_id
            self._completed_ids.clear()
            self._last_flush_attempt = seed_id
            # 先取「上一轮没写成功」的 business_id：它们在任务生成器之前入队，
            # 不依赖 Redis 游标位置（游标只在它之前没有 pending 时才会推进）
            retry_params = await self.load_retry_params()
            await self.run(
                BusinessParams(business_type=self.__business_type, business_id=seed_id),
                pre_params=retry_params,
            )
        except Exception as e:
            self.log.exception(f"[{__name__}] 发生异常！{e}")
            await a_push_error(
                subject="运行异常",
                content=f"爬取B站lottery异常\n{str(e)}",
            )


if __name__ == "__main__":

    async def _test():
        bp = BusinessParams(business_id=1, business_type=2)
        print(bp)
        # await asyncio.gather(lottery_api_robot_dyn.main(), lottery_api_robot_reserve.main())

    asyncio.run(_test())
