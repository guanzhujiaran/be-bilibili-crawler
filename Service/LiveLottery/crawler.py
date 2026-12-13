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

from CONFIG import CONFIG
from dao.commStorageRedisObj import comm_storage_redis_obj
from Models.base.custom_pydantic import CustomBaseModelHashable
from Service.BaseCrawler.CrawlerType import UnlimitedCrawler
from Service.BaseCrawler.config import LiveLotteryCrawlerConfig
from Service.BaseCrawler.model.base import WorkerStatus
from Service.GrpcModule.Models.CustomRequestErrorModel import Request352Error
from Service.LiveLottery.client import BiliApiError, BiliApiRiskError, LiveLotteryClient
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

    async def key_params_gen(
        self, params: LiveLotteryParams | None = None
    ) -> AsyncGenerator[LiveLotteryParams, None]:
        """产出本轮要采集的房间：手工配置优先，再按「当前在播」快照顺序。

        与 worker 是「产一个、爬一个」的节奏（队列上限 = 并发数），所以这里可以
        在两次产出之间做**定期刷新**：每到 ``room_refresh_seconds`` 就重新枚举一次
        在播房间，把已经下播的房间从待爬队列里剔掉，顺带加入新开播的房间。
        """
        cfg = CONFIG.live_lottery
        seen: set[int] = set()
        for room_id in cfg.room_ids:
            if room_id not in seen:
                seen.add(room_id)
                yield LiveLotteryParams(room_id=room_id)

        if cfg.room_source == "manual":
            return

        # 每轮开始时：``room_refresh_seconds<=0`` 视为「一轮只枚举一次」，强制枚举；
        # 否则按快照 TTL 决定（上一轮刚枚举过就复用，省掉 ~100 秒的发现开销）。
        force_round_refresh = int(cfg.room_refresh_seconds) <= 0
        pending: deque[int] = deque(
            room_id
            for room_id in await self._live_room_snapshot(force=force_round_refresh)
            if room_id not in seen
        )
        while pending:
            if self._snapshot_expired():
                fresh = await self._live_room_snapshot(force=True)
                if fresh:
                    before = len(pending)
                    # 以新快照为准：下播的直接丢弃（不再浪费两次请求），新开播的补进来
                    pending = deque(
                        room_id for room_id in fresh if room_id not in seen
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
                return
            room_id = pending.popleft()
            if room_id in seen:
                continue
            seen.add(room_id)
            yield LiveLotteryParams(room_id=room_id)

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
        except BiliApiRiskError as error:
            # 让框架归类为 risk_control，参与退避 / 重入队
            raise Request352Error(str(error)) from error
        await self._save_snapshot(snapshot)
        return WorkerStatus.complete

    async def _save_snapshot(self, snapshot: LotterySnapshot) -> None:
        """按抽奖 id upsert 到 MySQL，同时保留 Redis 房间快照。"""
        saved_rows = await live_lottery_sql_helper.upsert_snapshot(snapshot)
        key = f"{CONFIG.live_lottery.redis_key_prefix}{snapshot.room_id}"
        await comm_storage_redis_obj.set_val(key, snapshot.model_dump_json())
        self.log.info(
            self.format_log(
                f"room={snapshot.room_id} captured_at={snapshot.captured_at} "
                f"kinds={','.join(snapshot.kinds) or 'none'} rows={saved_rows}"
            )
        )

    async def main(self, *args, **kwargs) -> None:
        await self.run()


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
