"""IncrementalIdCrawler 的自增游标 / 重试参数还原语义。"""

import asyncio
import contextlib

import pytest

from Models.base.custom_pydantic import CustomBaseModelHashable
from Service.BaseCrawler.CrawlerType import IncrementalIdCrawler
from Service.BaseCrawler.config import CrawlerConfig
from Service.BaseCrawler.model.base import WorkerStatus
from Service.BaseCrawler.retry_queue import RetryTaskType


class _Params(CustomBaseModelHashable):
    id: int

    def __hash__(self) -> int:
        return hash(self.id)


class _WithSeedCrawler(IncrementalIdCrawler[_Params]):
    Config = CrawlerConfig
    id_field = "id"

    def make_params(self, business_id: int) -> _Params:
        return _Params(id=business_id)

    async def is_stop(self) -> bool:
        return False

    async def handle_fetch(self, params: _Params) -> WorkerStatus:
        return WorkerStatus.complete

    async def main(self):
        await self.run()


class _NoSeedCrawler(_WithSeedCrawler):
    include_seed_in_key_params = False


@pytest.mark.asyncio
async def test_key_params_gen_includes_seed_by_default():
    crawler = _WithSeedCrawler()
    gen = crawler.key_params_gen(_Params(id=5))
    got = [(await anext(gen)).id for _ in range(3)]
    await gen.aclose()
    assert got == [5, 6, 7]


@pytest.mark.asyncio
async def test_key_params_gen_can_skip_seed():
    crawler = _NoSeedCrawler()
    gen = crawler.key_params_gen(_Params(id=5))
    got = [(await anext(gen)).id for _ in range(3)]
    await gen.aclose()
    assert got == [6, 7, 8]


def test_retry_params_are_derived_from_make_params():
    crawler = _WithSeedCrawler()
    assert crawler.retry_business_id(_Params(id=9)) == 9
    assert crawler.retry_business_id(None) is None
    assert crawler.retry_params(9) == _Params(id=9)


class _FiniteCrawler(IncrementalIdCrawler[_Params]):
    """key_params_gen 只产出 5/6/7，便于验证「补跑批次 + 生成器」的去重。"""

    Config = CrawlerConfig
    id_field = "id"
    # 任意 task_type：DAO 在 conftest 里是内存 no-op
    retry_task_type = RetryTaskType.TOPIC.value

    def __init__(self):
        super().__init__()
        self.handled: list[int] = []

    def make_params(self, business_id: int) -> _Params:
        return _Params(id=business_id)

    async def handle_fetch(self, params: _Params) -> WorkerStatus:
        self.handled.append(params.id)
        return WorkerStatus.complete

    async def key_params_gen(self, params):  # type: ignore[override]
        for business_id in (5, 6, 7):
            yield _Params(id=business_id)

    async def is_stop(self) -> bool:
        return False

    async def main(self):
        await self.run()


@pytest.mark.asyncio
async def test_pre_params_not_duplicated_by_generator():
    """补跑批次里的 id 不能再被任务生成器产出一次（同一 business_id 只跑一次）。"""
    crawler = _FiniteCrawler()

    await crawler.run(init_params=_Params(id=1), pre_params=[_Params(id=7)])

    # 1 = 种子任务，7 = 补跑批次，5/6 = 生成器；生成器再产出的 7 必须被跳过
    assert sorted(crawler.handled) == [1, 5, 6, 7]
    assert crawler.handled.count(7) == 1


@pytest.mark.asyncio
async def test_seed_not_duplicated_by_generator():
    """种子任务与生成器首个产出相同时只执行一次（旧逻辑会跑两遍）。"""
    crawler = _FiniteCrawler()

    await crawler.run(init_params=_Params(id=5))

    assert sorted(crawler.handled) == [5, 6, 7]
    assert crawler.handled.count(5) == 1


@pytest.mark.asyncio
async def test_only_pre_params_skips_generator():
    """定时补跑轮：只执行补跑批次，不启动生成器发散新任务。"""
    crawler = _FiniteCrawler()

    await crawler.run(
        init_params=None,
        pre_params=[_Params(id=7), _Params(id=9)],
        only_pre_params=True,
    )

    assert sorted(crawler.handled) == [7, 9]


@pytest.mark.asyncio
async def test_duplicate_pre_params_enqueued_once():
    """补跑批次自身重复时也只入队一次。"""
    crawler = _FiniteCrawler()

    await crawler.run(
        init_params=None,
        pre_params=[_Params(id=7), _Params(id=7)],
        only_pre_params=True,
    )

    assert crawler.handled == [7]


@pytest.mark.asyncio
async def test_retry_sweep_skips_while_another_round_is_running():
    """主轮未结束时 sweep 必须让路：不能和正在跑的轮次抢同一批 business_id。"""
    crawler = _FiniteCrawler()
    other_round = asyncio.create_task(asyncio.sleep(30))
    crawler._round_task = other_round
    try:
        assert await crawler.run_pending_retry_batch() == 0
        assert crawler.handled == []
    finally:
        other_round.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await other_round


@pytest.mark.asyncio
async def test_retry_sweep_runs_due_pending(monkeypatch):
    """没有其他轮次时，sweep 只跑到期 pending（不发散生成器任务）。"""
    from Service.BaseCrawler.retry_queue import RetryTask, crawl_failed_task_dao

    async def _one_due(*_args, **_kwargs):
        return [RetryTask(id=1, business_id=7, attempts=2)]

    monkeypatch.setattr(crawl_failed_task_dao, "fetch_pending", _one_due)
    crawler = _FiniteCrawler()

    assert await crawler.run_pending_retry_batch() == 1
    assert crawler.handled == [7]
