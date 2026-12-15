"""直播抽奖采集器（BaseCrawler 框架内）与 CLI 入口。

只读：不参与抽奖、不发红包。Cookie / 代理由微服务现有池提供，
快照写入 Redis 并输出结构化日志，不直接写 MySQL。
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from collections import deque
from collections.abc import AsyncGenerator, Sequence
from contextlib import suppress

from CONFIG import CONFIG
from dao.commStorageRedisObj import comm_storage_redis_obj
from Models.base.custom_pydantic import CustomBaseModelHashable
from Service.BaseCrawler.CrawlerType import UnlimitedCrawler
from Service.BaseCrawler.config import LiveLotteryCrawlerConfig
from Service.BaseCrawler.model.base import WorkerStatus
from Service.GrpcModule.Models.CustomRequestErrorModel import Request352Error
from Service.LiveLottery.client import (
    BiliApiError,
    BiliApiRiskError,
    LiveLotteryClient,
    LiveLotteryExitQuarantined,
)
from Service.LiveLottery.models import LotterySnapshot
from Service.LiveLottery.repository import live_lottery_sql_helper


class LiveLotteryParams(CustomBaseModelHashable):
    """单个直播间的采集任务参数。"""

    room_id: int

    def __hash__(self) -> int:
        return hash(self.room_id)


class LiveLotteryCrawler(UnlimitedCrawler[LiveLotteryParams]):
    """按房间轮询三类抽奖数据的爬虫（房间可手工配置或从分区自动发现）。

    房间来自「当前在播」的房间列表（``getRoomList`` 只返回在播房间）。这份列表以
    **快照** 的形式复用，超过 ``LIVE_LOTTERY__ROOM_REFRESH_SECONDS`` 就重新枚举：

    - 刷新时把**已经下播**的房间从待爬队列里剔除（不再为下播房间花两次请求）；
    - 刷新还可能带出**新开播**的房间，一并加入本轮的待爬队列；
    - 枚举失败（如单个分区 404「这个分区不存在啦」）不会清空快照，沿用上一份继续爬。
    """

    Config = LiveLotteryCrawlerConfig

    def __init__(self) -> None:
        super().__init__()
        self._client = LiveLotteryClient(
            proxy_tier=self.config.proxy_tier,
            egress_mode=CONFIG.live_lottery.egress_mode,
        )
        # 在播房间快照（跨轮次复用；爬虫实例是常驻单例，进程重启才会丢）
        self._live_rooms: tuple[int, ...] = ()
        self._live_rooms_at: float = 0.0
        # 快照对应的房间来源：运行时改 room_source（manual/site/area）必须让旧快照失效
        self._live_rooms_source: str = ""
        # 跨轮续爬游标（Redis SET，按 room_id 去重；进程重启后从 Redis 恢复）
        self._cursor_rooms: set[int] = set()
        self._cursor_source: str = ""
        self._cursor_loaded: bool = False
        # 本轮出口隔离熔断：专线被风控隔离时房间会被快速跳过，
        # 连续多个房间都跳过就没必要把整份在播快照逐个空转一遍。
        self._quarantine_skip_streak: int = 0
        self._round_quarantine_open: bool = False

    async def is_stop(self) -> bool:
        return False

    # region 在播房间快照（定期刷新，避免一直爬已下播的房间）
    def _snapshot_expired(self) -> bool:
        """快照是否需要重新枚举。

        - 还没有任何快照 → 需要（首次枚举）；
        - ``room_refresh_seconds<=0`` → 不中途刷新（由 ``key_params_gen`` 每轮开始时
          强制枚举一次，等价于旧行为）；
        - 否则按 TTL 判断。
        """
        if not self._live_rooms:
            return True
        ttl = max(0, int(CONFIG.live_lottery.room_refresh_seconds))
        if ttl <= 0:
            return False
        return time.time() - self._live_rooms_at >= ttl

    async def _live_room_snapshot(self, *, force: bool = False) -> tuple[int, ...]:
        """取当前在播房间快照；未过期直接复用，过期 / ``force`` 时重新枚举。

        枚举失败（网络 / 风控 / 分区接口异常）时**保留上一份快照**并记告警：
        用旧列表继续爬，比本轮一个房间都不爬要好；首次枚举失败则返回空（本轮无任务，
        下一轮重试）。``manual`` 模式不参与枚举。
        """
        cfg = CONFIG.live_lottery
        # 房间来源被改过（manual → area → site）：旧快照不再代表「当前在播」，直接作废
        if cfg.room_source != self._live_rooms_source:
            self._live_rooms = ()
            self._live_rooms_at = 0.0
            self._live_rooms_source = cfg.room_source
            # room_source 变化后旧游标不再适用（不同 key / 不同房间集合）
            self._cursor_loaded = False
            self._cursor_rooms = set()
        if not force and not self._snapshot_expired():
            return self._live_rooms
        try:
            if cfg.room_source == "area":
                rooms = await self._discover_room_ids()
            else:
                rooms = tuple([room async for room in self._discover_site_room_ids()])
        except Exception as error:  # 枚举失败不能把已有快照清空
            self.log.warning(
                self.format_log(
                    f"event=live_room_refresh_failed source={cfg.room_source} "
                    f"error={error}（沿用上一份快照 {len(self._live_rooms)} 个房间）"
                )
            )
            return self._live_rooms
        if not rooms:
            self.log.warning(
                self.format_log(
                    f"event=live_room_refresh_empty source={cfg.room_source} "
                    f"（沿用上一份快照 {len(self._live_rooms)} 个房间）"
                )
            )
            return self._live_rooms
        self._live_rooms = rooms
        self._live_rooms_at = time.time()
        self.log.info(
            self.format_log(
                f"event=live_room_snapshot source={cfg.room_source} "
                f"rooms={len(rooms)} refresh_seconds={cfg.room_refresh_seconds}"
            )
        )
        return rooms

    # endregion

    # region 跨轮续爬游标（cron 杀旧开新后从上次中断处继续）
    def _cursor_key(self) -> str:
        cfg = CONFIG.live_lottery
        return f"{cfg.cursor_key_prefix}{cfg.room_source}"

    async def _load_cursor(self) -> set[int]:
        """读取游标；失败 / 关闭时降级为空集合（本轮从头爬，不阻断采集）。"""
        cfg = CONFIG.live_lottery
        if not cfg.cursor_enabled:
            return set()
        if self._cursor_loaded and self._cursor_source == cfg.room_source:
            return self._cursor_rooms
        try:
            members = await comm_storage_redis_obj.smembers(self._cursor_key())
            self._cursor_rooms = {
                int(value) for value in members if str(value).lstrip("-").isdigit()
            }
        except Exception as error:
            self.log.warning(
                self.format_log(
                    f"event=live_cursor_load_failed source={cfg.room_source} "
                    f"error={error}（降级为本轮从头爬）"
                )
            )
            self._cursor_rooms = set()
        self._cursor_source = cfg.room_source
        self._cursor_loaded = True
        return self._cursor_rooms

    async def _mark_cursor(self, room_id: int) -> None:
        """把已采集房间写入游标；失败只告警，不影响采集。"""
        cfg = CONFIG.live_lottery
        if not cfg.cursor_enabled or room_id <= 0:
            return
        self._cursor_rooms.add(room_id)
        try:
            await comm_storage_redis_obj.sadd(self._cursor_key(), room_id)
            await comm_storage_redis_obj.expire(self._cursor_key(), cfg.cursor_ttl_seconds)
        except Exception as error:
            self.log.warning(
                self.format_log(
                    f"event=live_cursor_write_failed room={room_id} error={error}"
                )
            )

    async def _reset_cursor(self, reason: str) -> None:
        """重置游标（覆盖率达到阈值 / 一轮跑完 / room_source 变化）。"""
        cfg = CONFIG.live_lottery
        if not cfg.cursor_enabled:
            return
        try:
            await comm_storage_redis_obj.del_val(self._cursor_key())
        except Exception as error:
            self.log.warning(
                self.format_log(f"event=live_cursor_reset_failed reason={reason} error={error}")
            )
        self._cursor_rooms = set()

    def _cursor_coverage(self, snapshot: Sequence[int]) -> float:
        if not snapshot:
            return 0.0
        return len(self._cursor_rooms & set(snapshot)) / len(snapshot)
    # endregion

    async def key_params_gen(
        self, params: LiveLotteryParams | None = None
    ) -> AsyncGenerator[LiveLotteryParams, None]:
        """产出本轮要采集的房间：手工配置优先，再按「当前在播」快照顺序。

        与 worker 是「产一个、爬一个」的节奏（队列上限 = 并发数），所以这里可以
        在两次产出之间做**定期刷新**：每到 ``room_refresh_seconds`` 就重新枚举一次
        在播房间，把已经下播的房间从待爬队列里剔掉，顺带加入新开播的房间。
        """
        cfg = CONFIG.live_lottery
        # 新一轮：重置上一轮的出口隔离熔断状态（cron 每轮杀旧开新也会重建实例）
        self._quarantine_skip_streak = 0
        self._round_quarantine_open = False
        seen: set[int] = set()
        for room_id in cfg.room_ids:
            if room_id not in seen:
                seen.add(room_id)
                yield LiveLotteryParams(room_id=room_id)

        if cfg.room_source == "manual":
            return

        # 跨轮续爬：先恢复上一轮游标；被 cron 杀掉后下一轮从这里继续
        await self._load_cursor()

        # 每轮开始时：``room_refresh_seconds<=0`` 视为「一轮只枚举一次」，强制枚举；
        # 否则按快照 TTL 决定（上一轮刚枚举过就复用，省掉 ~100 秒的发现开销）。
        force_round_refresh = int(cfg.room_refresh_seconds) <= 0
        snapshot = await self._live_room_snapshot(force=force_round_refresh)

        # 游标已覆盖当前快照的绝大部分 → 开启新一轮，从头部重新枚举采集
        if cfg.cursor_enabled and snapshot:
            coverage = self._cursor_coverage(snapshot)
            if coverage >= cfg.cursor_reset_ratio:
                await self._reset_cursor("coverage")
                self.log.info(
                    self.format_log(
                        f"event=live_cursor_round_reset coverage={coverage:.3f} "
                        f"rooms={len(snapshot)}"
                    )
                )

        pending: deque[int] = deque(
            room_id
            for room_id in snapshot
            if room_id not in seen and room_id not in self._cursor_rooms
        )
        while pending:
            if self._round_quarantine_open:
                # 连续多个房间都因专线隔离被跳过：熔断本轮，剩余房间留在游标之外，
                # 下一轮 cron 从它们继续；不把 2 万房间逐个空转一遍。
                self.log.warning(
                    self.format_log(
                        f"event=live_lottery_round_circuit_open "
                        f"skipped={self._quarantine_skip_streak} pending={len(pending)}"
                        f"（自建出口风控隔离中，本轮提前结束）"
                    )
                )
                return
            if self._snapshot_expired():
                fresh = await self._live_room_snapshot(force=True)
                if fresh:
                    before = len(pending)
                    # 以新快照为准：下播的直接丢弃（不再浪费两次请求），新开播的补进来
                    pending = deque(
                        room_id
                        for room_id in fresh
                        if room_id not in seen and room_id not in self._cursor_rooms
                    )
                    dropped = before - len(pending)
                    if dropped > 0:
                        self.log.info(
                            self.format_log(
                                f"event=live_room_pruned offline={dropped} "
                                f"pending={len(pending)}"
                            )
                        )
            if not pending:
                # 一轮真正跑完：清空游标，下一轮从最新快照头部开始
                await self._reset_cursor("round_complete")
                self.log.info(
                    self.format_log(
                        f"event=live_cursor_round_complete source={cfg.room_source}"
                    )
                )
                return
            room_id = pending.popleft()
            if room_id in seen:
                continue
            seen.add(room_id)
            # 先落游标再交给 worker：即使本轮被取消，下一轮也不会重复这个房间
            await self._mark_cursor(room_id)
            yield LiveLotteryParams(room_id=room_id)

        # 队列自然耗尽 = 一轮真正跑完：清空游标，下一轮从最新快照头部开始
        await self._reset_cursor("round_complete")
        self.log.info(
            self.format_log(f"event=live_cursor_round_complete source={cfg.room_source}")
        )

    async def _discover_site_room_ids(self) -> AsyncGenerator[int, None]:
        """全站房间分页发现（``parent_area_id=0&area_id=0``，按 online 排序）。

        实测 page_size=99 时 page<=250 仍有数据，page>=280 为空；``max_rooms``
        用来限制单轮扫描量（0=不限制）。
        """
        cfg = CONFIG.live_lottery
        yielded = 0
        page = 1
        while page <= 250:
            try:
                room_ids = await self._client.list_site_rooms(
                    page=page, page_size=cfg.site_room_page_size
                )
            except BiliApiError as error:
                # 房间发现失败只影响本轮，下一轮 cron 会重新枚举
                self.log.warning(
                    self.format_log(
                        f"event=site_room_discovery_failed page={page} error={error}"
                    )
                )
                return
            if not room_ids:
                return
            for room_id in room_ids:
                if room_id > 0:
                    yield room_id
                    yielded += 1
                    if cfg.max_rooms > 0 and yielded >= cfg.max_rooms:
                        return
            page += 1

    async def _discover_room_ids(self) -> tuple[int, ...]:
        """抽奖接口没有全站 id 列表，退化为按分区分页发现房间号。

        单个分区失效（实测 ``301000~301004`` 返回 ``404 这个分区不存在啦``）**只跳过
        该分区**，不中断整轮枚举 —— 否则一次枚举会把已经拿到的房间里全部丢掉。
        """
        cfg = CONFIG.live_lottery
        areas = await self._client.list_areas()
        if cfg.max_areas > 0:
            areas = areas[: cfg.max_areas]
        result: list[int] = []
        seen: set[int] = set()
        failed_areas: list[int] = []
        for area in areas:
            for page in range(1, max(1, cfg.max_pages_per_area) + 1):
                try:
                    room_ids = await self._client.list_area_rooms(
                        area.parent_id,
                        area.id,
                        page=page,
                        page_size=cfg.room_page_size,
                        sort_type=cfg.room_sort_type,
                    )
                except (BiliApiError, Request352Error) as error:
                    # 分区不存在 / 风控 / 偶发业务错误：跳过该分区，继续其它分区。
                    # 如果整轮都失败，上层会沿用上一份快照（见 _live_room_snapshot）。
                    failed_areas.append(area.id)
                    self.log.debug(
                        self.format_log(
                            f"event=area_rooms_failed area={area.id} "
                            f"parent={area.parent_id} page={page} error={error}"
                        )
                    )
                    break
                if not room_ids:
                    break
                for room_id in room_ids:
                    if room_id not in seen:
                        seen.add(room_id)
                        result.append(room_id)
        if failed_areas:
            self.log.warning(
                self.format_log(
                    f"event=area_rooms_partial_failed areas={len(areas)} "
                    f"failed={len(failed_areas)} sample={failed_areas[:5]} "
                    f"rooms={len(result)}"
                )
            )
        return tuple(result)

    async def handle_fetch(self, params: LiveLotteryParams) -> WorkerStatus:
        try:
            snapshot = await self._client.collect_snapshot(
                params.room_id,
                need_guard=CONFIG.live_lottery.need_guard,
            )
        except LiveLotteryExitQuarantined as error:
            # 专线被风控隔离：直连必 412、重试只是把单房间挂满 600s。
            # 快速跳过本房间（不重试、不降级），连续多个则熔断本轮。
            self._quarantine_skip_streak += 1
            threshold = int(CONFIG.live_lottery.risk_cooldown_round_break_threshold)
            if threshold > 0 and self._quarantine_skip_streak >= threshold:
                self._round_quarantine_open = True
            if self._quarantine_skip_streak == 1 or self._quarantine_skip_streak % 50 == 0:
                self.log.warning(
                    self.format_log(
                        f"event=live_lottery_exit_quarantine_skip room={params.room_id} "
                        f"streak={self._quarantine_skip_streak} "
                        f"retry_after={error.retry_after_ts}（未降级直连、未绕过冷却）"
                    )
                )
            return WorkerStatus.nullData
        except BiliApiRiskError as error:
            # 让框架归类为 risk_control，参与退避 / 重入队
            raise Request352Error(str(error)) from error
        await self._save_snapshot(snapshot)
        # 采集成功后再落一次游标，避免「采到了但游标没落」导致下一轮重复
        await self._mark_cursor(params.room_id)
        return WorkerStatus.complete

    async def _save_snapshot(self, snapshot: LotterySnapshot) -> None:
        """按抽奖 id upsert 到 MySQL，同时保留 Redis 房间快照。"""
        saved_rows = await live_lottery_sql_helper.upsert_snapshot(snapshot)
        key = f"{CONFIG.live_lottery.redis_key_prefix}{snapshot.room_id}"
        # 快照必须带 TTL：下播 / 不再被采集的房间不能永久残留（历史上积累 10 万+ TTL=-1 的键）
        await comm_storage_redis_obj.set_val_with_ttl(
            key,
            snapshot.model_dump_json(),
            CONFIG.live_lottery.snapshot_ttl_seconds,
        )
        self.log.info(
            self.format_log(
                f"room={snapshot.room_id} captured_at={snapshot.captured_at} "
                f"kinds={','.join(snapshot.kinds) or 'none'} rows={saved_rows}"
            )
        )

    async def _enrich_award_levels(self, users: list[dict]) -> None:
        """给中奖用户补 B 站等级（LV），Redis 缓存 7 天；失败保持 0。"""
        for user in users:
            uid = int(user.get("uid") or 0)
            if uid <= 0:
                continue
            cache_key = f"live_user_level:{uid}"
            try:
                cached = await comm_storage_redis_obj.get_val(cache_key)
                if cached and int(cached) > 0:
                    user["level"] = int(cached)
                    continue
            except Exception:
                pass
            try:
                level = await self._client.get_user_level(uid)
            except Exception:
                level = 0
            if level > 0:
                user["level"] = level
                try:
                    await comm_storage_redis_obj.set_val_with_ttl(
                        cache_key, str(level), 7 * 86400
                    )
                except Exception:
                    pass
            else:
                # 查询失败不写 level，保留待补状态，下轮继续重试
                user.pop("level", None)

    async def _refresh_finished_awards(self) -> None:
        """到点回查 Anchor/Check，把中奖用户（award_users）写回 raw_json。"""
        cfg = CONFIG.live_lottery
        pending = await live_lottery_sql_helper.list_pending_award_checks(
            int(time.time()), cfg.award_check_batch_size
        )
        if not pending:
            await self._backfill_award_levels()
            return
        for item in pending:
            throttle_key = f"live_award_check:{item.lottery_id}"
            try:
                if await comm_storage_redis_obj.get_val(throttle_key):
                    continue
                await comm_storage_redis_obj.set_val_with_ttl(
                    throttle_key, "1", cfg.award_check_ttl_seconds
                )
            except Exception as error:
                # 节流失败不影响回查，只是可能重复请求
                self.log.warning(
                    self.format_log(
                        f"event=live_award_throttle_failed lottery={item.lottery_id} "
                        f"error={error}"
                    )
                )
            try:
                # 开奖回查必须绕过「每房间 600s」采集节流，否则中奖结果会延迟回写
                anchor = await self._client.check_anchor_lottery(
                    item.room_id, throttled=False
                )
            except (BiliApiError, BiliApiRiskError, Request352Error) as error:
                self.log.debug(
                    self.format_log(
                        f"event=live_award_check_failed lottery={item.lottery_id} "
                        f"room={item.room_id} error={error}"
                    )
                )
                continue
            if anchor is None or anchor.id != item.lottery_id:
                continue
            payload = anchor.model_dump(mode="json")
            award_users = payload.get("award_users") or []
            if award_users:
                await self._enrich_award_levels(award_users)
            has_winners = bool(award_users)
            if anchor.lot_status == 2 or has_winners:
                payload["awarded_at"] = int(time.time())
                await live_lottery_sql_helper.update_anchor_award(
                    item.lottery_id, 2, payload
                )
                self.log.info(
                    self.format_log(
                        f"event=live_award_recorded lottery={item.lottery_id} "
                        f"room={item.room_id} winners={len(payload.get('award_users') or [])}"
                    )
                )
        await self._backfill_award_levels()

    async def _backfill_award_levels(self) -> None:
        """给历史已开奖记录补用户等级（这些记录不会再走 Check 复查）。"""
        pending = await live_lottery_sql_helper.list_awarded_without_levels(5)
        for item in pending:
            users = item.payload.get("award_users") or []
            if not users:
                continue
            await self._enrich_award_levels(users)
            if any(int(user.get("level") or 0) > 0 for user in users):
                await live_lottery_sql_helper.update_anchor_award(
                    item.lottery_id, item.status, item.payload
                )

    async def _award_check_loop(self) -> None:
        """爬虫运行期间持续回查到点未开奖的天选时刻。"""
        cfg = CONFIG.live_lottery
        while True:
            try:
                await self._refresh_finished_awards()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.log.warning(
                    self.format_log(f"event=live_award_check_loop_failed error={error}")
                )
            await asyncio.sleep(max(10, int(cfg.award_check_interval_seconds)))

    async def main(self, *args, **kwargs) -> None:
        award_task = asyncio.create_task(self._award_check_loop())
        try:
            await self.run()
        finally:
            award_task.cancel()
            with suppress(asyncio.CancelledError):
                await award_task


live_lottery_crawler = LiveLotteryCrawler()


async def collect_snapshot(room_id: int) -> LotterySnapshot:
    """便捷入口：采集单个直播间（不走调度器）。"""
    return await live_lottery_crawler._client.collect_snapshot(
        room_id, need_guard=CONFIG.live_lottery.need_guard
    )


async def collect_room_ids(room_ids: Sequence[int]) -> list[LotterySnapshot]:
    """便捷入口：顺序采集多个直播间（不走调度器）。"""
    snapshots: list[LotterySnapshot] = []
    for room_id in room_ids:
        snapshots.append(await collect_snapshot(room_id))
    return snapshots


def main_cli(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="采集 B 站直播间抽奖数据（金宝箱/天选/红包）")
    parser.add_argument("--room-id", type=int, action="append", required=True, dest="room_ids")
    args = parser.parse_args(argv)
    try:
        snapshots = asyncio.run(collect_room_ids(args.room_ids))
    except Exception as error:
        print(f"采集失败: {error}", file=sys.stderr)
        return 1
    sys.stdout.write("[" + ",".join(item.model_dump_json() for item in snapshots) + "]\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main_cli())
