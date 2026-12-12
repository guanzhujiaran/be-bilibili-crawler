"""直播抽奖采集器（BaseCrawler 框架内）与 CLI 入口。

只读：不参与抽奖、不发红包。Cookie / 代理由微服务现有池提供，
快照写入 Redis 并输出结构化日志，不直接写 MySQL。
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import AsyncGenerator, Sequence

from CONFIG import CONFIG
from dao.commStorageRedisObj import comm_storage_redis_obj
from Models.base.custom_pydantic import CustomBaseModelHashable
from Service.BaseCrawler.CrawlerType import UnlimitedCrawler
from Service.BaseCrawler.config import LiveLotteryCrawlerConfig
from Service.BaseCrawler.model.base import WorkerStatus
from Service.GrpcModule.Models.CustomRequestErrorModel import Request352Error
from Service.LiveLottery.client import BiliApiRiskError, LiveLotteryClient
from Service.LiveLottery.models import LotterySnapshot
from Service.LiveLottery.repository import live_lottery_sql_helper


class LiveLotteryParams(CustomBaseModelHashable):
    """单个直播间的采集任务参数。"""

    room_id: int

    def __hash__(self) -> int:
        return hash(self.room_id)


class LiveLotteryCrawler(UnlimitedCrawler[LiveLotteryParams]):
    """按房间轮询三类抽奖数据的爬虫（房间可手工配置或从分区自动发现）。"""

    Config = LiveLotteryCrawlerConfig

    def __init__(self) -> None:
        super().__init__()
        self._client = LiveLotteryClient(proxy_tier=self.config.proxy_tier)

    async def is_stop(self) -> bool:
        return False

    async def key_params_gen(
        self, params: LiveLotteryParams | None = None
    ) -> AsyncGenerator[LiveLotteryParams, None]:
        seen: set[int] = set()
        for room_id in CONFIG.live_lottery.room_ids:
            if room_id not in seen:
                seen.add(room_id)
                yield LiveLotteryParams(room_id=room_id)

        if CONFIG.live_lottery.room_source != "area":
            return
        for room_id in await self._discover_room_ids():
            if room_id not in seen:
                seen.add(room_id)
                yield LiveLotteryParams(room_id=room_id)

    async def _discover_room_ids(self) -> tuple[int, ...]:
        """抽奖接口没有全站 id 列表，退化为按分区分页发现房间号。"""
        cfg = CONFIG.live_lottery
        areas = await self._client.list_areas()
        if cfg.max_areas > 0:
            areas = areas[: cfg.max_areas]
        result: list[int] = []
        seen: set[int] = set()
        for area in areas:
            for page in range(1, max(1, cfg.max_pages_per_area) + 1):
                room_ids = await self._client.list_area_rooms(
                    area.parent_id,
                    area.id,
                    page=page,
                    page_size=cfg.room_page_size,
                    sort_type=cfg.room_sort_type,
                )
                if not room_ids:
                    break
                for room_id in room_ids:
                    if room_id not in seen:
                        seen.add(room_id)
                        result.append(room_id)
        return tuple(result)

    async def handle_fetch(self, params: LiveLotteryParams) -> WorkerStatus:
        try:
            snapshot = await self._client.get_lottery_info(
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
    return await live_lottery_crawler._client.get_lottery_info(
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
