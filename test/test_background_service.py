# -*- coding: utf-8 -*-
"""
后台服务接口测试

测试端点 (前缀: /api/v1/background_service):
    GET  /GetSingleScrapyStatus?scrapy_name=dyn   查询单个爬虫状态（按参数）
    GET  /GetAllLotScrapyStatus       （前缀 /api/v1/lottery_database/bili）

控制面端点 (前缀: /api/v1/background_service):
    GET  /GetProxyStatus
    GET  /GlobalSchedule/GetJobs
    GET  /GlobalScheduler/Status       /BackgroundService/AllStat
    POST /BackgroundService/Start      /BackgroundService/Stop
    POST /BackgroundService/Restart
"""

import asyncio

import pytest
from unittest import mock
from httpx import ASGITransport, AsyncClient

PREFIX = "/api/v1/background_service"
SCRAPY_PREFIX = "/api/v1/lottery_database/bili"


@pytest.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


# ============================================================================
# Scrapy Status GET 端点
# ============================================================================


class TestScrapyStatus:
    @pytest.mark.asyncio
    async def test_single_scrapy_status_valid(self, client):
        """遍历所有合法爬虫类型，确保单爬虫状态接口均可用"""
        valid_types = [
            "dyn",
            "topic",
            "reserve",
            "other_space",
            "other_dyn",
            "refresh_bili_official",
            "refresh_bili_reserve",
            "live_lottery",
        ]
        for scrapy_name in valid_types:
            response = await client.get(
                f"{SCRAPY_PREFIX}/GetSingleScrapyStatus",
                params={"scrapy_name": scrapy_name},
            )
            assert response.status_code == 200, f"{scrapy_name} 应返回 200"

    @pytest.mark.asyncio
    async def test_single_scrapy_status_invalid(self, client):
        """传入非法爬虫类型应被枚举校验拦截（422）"""
        response = await client.get(
            f"{SCRAPY_PREFIX}/GetSingleScrapyStatus",
            params={"scrapy_name": "not_exist"},
        )
        assert response.status_code == 422

    @pytest.mark.asyncio
    async def test_single_scrapy_status_missing(self, client):
        """缺少 scrapy_name 参数时应返回 422"""
        response = await client.get(f"{SCRAPY_PREFIX}/GetSingleScrapyStatus")
        assert response.status_code == 422

    @pytest.mark.asyncio
    async def test_all_scrapy_status(self, client):
        response = await client.get(f"{SCRAPY_PREFIX}/GetAllLotScrapyStatus")
        assert response.status_code == 200
        data = response.json()["data"]
        assert "dyn_scrapy_status" in data
        assert "topic_scrapy_status" in data
        assert "reserve_scrapy_status" in data

    @pytest.mark.asyncio
    async def test_proxy_status(self, client):
        with mock.patch(
            "controller.v1.background_service.BackgroundServiceController.SQLHelper"
        ) as mock_sql:
            mock_sql.get_proxy_database_redis = mock.AsyncMock(return_value=None)
            response = await client.get(f"{PREFIX}/GetProxyStatus")
        assert response.status_code == 200


# ============================================================================
# Scheduler 端点
# ============================================================================


class TestScheduler:
    @pytest.mark.asyncio
    async def test_global_jobs(self, client):
        response = await client.get(f"{PREFIX}/GlobalSchedule/GetJobs")
        assert response.status_code == 200

    @pytest.mark.asyncio
    async def test_global_scheduler_status(self, client):
        with mock.patch(
            "controller.v1.background_service.BackgroundServiceController.GLOBAL_SCHEDULER"
        ) as mock_sch:
            mock_sch.running = True
            mock_sch.timezone = "Asia/Shanghai"
            mock_sch.get_jobs.return_value = []
            mock_sch._executors = {}
            response = await client.get(f"{PREFIX}/GlobalScheduler/Status")
        assert response.status_code == 200


# ============================================================================
# BackgroundService/AllStat
# ============================================================================


class TestAllStat:
    @pytest.mark.asyncio
    async def test_all_stat(self, client):
        with mock.patch(
            "controller.v1.background_service.BackgroundServiceController.background_service"
        ) as mock_bg:
            response = await client.get(f"{PREFIX}/BackgroundService/AllStat")
        assert response.status_code == 200


# ============================================================================
# Service Control (Start/Stop/Restart)
# ============================================================================


@pytest.fixture
def get_dyn_scheduler():
    """隔离 GET_DYN 的轮次任务与排期状态，用例结束后还原。"""
    from Service.BackgroundService.CrawlerScheduler import background_service
    from Utils.通用.Common import GLOBAL_SCHEDULER

    scheduler = background_service.GET_DYN
    saved_task = scheduler.crawler_asyncio_task
    had_job = GLOBAL_SCHEDULER.get_job(scheduler.job_id) is not None
    scheduler.crawler_asyncio_task = None
    if had_job:
        GLOBAL_SCHEDULER.remove_job(scheduler.job_id)
    try:
        yield scheduler
    finally:
        current_task = scheduler.crawler_asyncio_task
        if current_task is not None and not current_task.done():
            current_task.cancel()
        scheduler.crawler_asyncio_task = saved_task
        if GLOBAL_SCHEDULER.get_job(scheduler.job_id):
            GLOBAL_SCHEDULER.remove_job(scheduler.job_id)
        if had_job:
            scheduler.reschedule_cron_next()


class TestServiceControl:
    @pytest.mark.asyncio
    async def test_start_invalid_enum(self, client):
        response = await client.post(
            f"{PREFIX}/BackgroundService/Start",
            json={"background_service_name": "NONEXISTENT"},
        )
        assert response.status_code == 422

    @pytest.mark.asyncio
    async def test_start_forces_one_round(self, client):
        """start = 排到 cron 下次触发 + 立即强制跑一轮（绕过间隔节流）。"""
        from Service.BackgroundService.CrawlerScheduler import background_service
        from Service.BaseCrawler.launcher.scheduler_launcher import BaseScheduler
        from Utils.通用.Common import GLOBAL_SCHEDULER

        scheduler = background_service.GET_DYN
        if GLOBAL_SCHEDULER.get_job(scheduler.job_id):
            GLOBAL_SCHEDULER.remove_job(scheduler.job_id)
        try:
            with mock.patch.object(
                BaseScheduler, "run_now", new=mock.AsyncMock()
            ) as run_now:
                response = await client.post(
                    f"{PREFIX}/BackgroundService/Start",
                    params={"background_service_name": "GET_DYN"},
                )
                # 强制触发是异步任务，让出一次事件循环再断言
                await asyncio.sleep(0)
            assert response.status_code == 200
            body = response.json()
            assert body["code"] == 0
            assert "已强制触发一轮执行" in body["msg"]
            assert "下次定时触发" in body["msg"]
            run_now.assert_awaited_once()
            job = GLOBAL_SCHEDULER.get_job(scheduler.job_id)
            assert job is not None
            assert job.next_run_time is not None
        finally:
            if GLOBAL_SCHEDULER.get_job(scheduler.job_id):
                GLOBAL_SCHEDULER.remove_job(scheduler.job_id)

    @pytest.mark.asyncio
    async def test_start_idle_with_job_scheduled(self, client, get_dyn_scheduler):
        """空闲 + cron job 已在排期：Start 应成功并强制跑一轮。"""
        from Service.BaseCrawler.launcher.scheduler_launcher import BaseScheduler
        from Utils.通用.Common import GLOBAL_SCHEDULER

        scheduler = get_dyn_scheduler
        scheduler.reschedule_cron_next()
        assert GLOBAL_SCHEDULER.get_job(scheduler.job_id) is not None
        assert not scheduler.is_round_running()

        with mock.patch.object(
            BaseScheduler, "run_now", new=mock.AsyncMock()
        ) as run_now:
            response = await client.post(
                f"{PREFIX}/BackgroundService/Start",
                params={"background_service_name": "GET_DYN"},
            )
            await asyncio.sleep(0)
        body = response.json()
        assert response.status_code == 200
        assert body["code"] == 0
        assert "已强制触发一轮执行" in body["msg"]
        assert "下次定时触发" in body["msg"]
        run_now.assert_awaited_once()
        assert GLOBAL_SCHEDULER.get_job(scheduler.job_id) is not None

    @pytest.mark.asyncio
    async def test_start_rejected_while_round_running(
        self, client, get_dyn_scheduler
    ):
        """轮次运行中：Start 返回 400，不 cancel、不重跑；done 的任务按空闲处理。"""
        from Service.BaseCrawler.launcher.scheduler_launcher import BaseScheduler

        scheduler = get_dyn_scheduler
        scheduler.reschedule_cron_next()
        fake_task = mock.Mock()
        fake_task.done.return_value = False
        scheduler.crawler_asyncio_task = fake_task
        assert scheduler.is_round_running()

        with mock.patch.object(
            BaseScheduler, "run_now", new=mock.AsyncMock()
        ) as run_now:
            response = await client.post(
                f"{PREFIX}/BackgroundService/Start",
                params={"background_service_name": "GET_DYN"},
            )
            await asyncio.sleep(0)
        body = response.json()
        assert response.status_code == 200
        assert body["code"] == 400
        assert "正在运行中" in body["msg"]
        assert "Restart" in body["msg"]
        run_now.assert_not_awaited()
        fake_task.cancel.assert_not_called()

        # 轮次刚好结束（done）后按空闲处理，Start 可以触发新一轮
        fake_task.done.return_value = True
        with mock.patch.object(
            BaseScheduler, "run_now", new=mock.AsyncMock()
        ) as run_now:
            response = await client.post(
                f"{PREFIX}/BackgroundService/Start",
                params={"background_service_name": "GET_DYN"},
            )
            await asyncio.sleep(0)
        assert response.json()["code"] == 0
        run_now.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_stop_then_start(self, client, get_dyn_scheduler):
        """Stop 移除排期后，Start 仍能重新排期并强制跑一轮。"""
        from Service.BaseCrawler.launcher.scheduler_launcher import BaseScheduler
        from Utils.通用.Common import GLOBAL_SCHEDULER

        scheduler = get_dyn_scheduler
        scheduler.reschedule_cron_next()
        with mock.patch.object(
            BaseScheduler, "run_now", new=mock.AsyncMock()
        ) as run_now:
            stop_resp = await client.post(
                f"{PREFIX}/BackgroundService/Stop",
                params={"background_service_name": "GET_DYN"},
            )
            assert stop_resp.json()["code"] == 0
            assert GLOBAL_SCHEDULER.get_job(scheduler.job_id) is None

            start_resp = await client.post(
                f"{PREFIX}/BackgroundService/Start",
                params={"background_service_name": "GET_DYN"},
            )
            await asyncio.sleep(0)
        assert start_resp.json()["code"] == 0
        run_now.assert_awaited_once()
        assert GLOBAL_SCHEDULER.get_job(scheduler.job_id) is not None

    @pytest.mark.asyncio
    async def test_restart_gracefully_stops_old_round(
        self, client, get_dyn_scheduler, monkeypatch
    ):
        """Restart 先优雅收尾旧轮（不硬 cancel）再开新轮。"""
        scheduler = get_dyn_scheduler
        stop_event = asyncio.Event()
        stop_reasons: list[str] = []

        async def old_round() -> None:
            await stop_event.wait()

        old_task = asyncio.create_task(old_round())
        scheduler.crawler_asyncio_task = old_task

        def fake_request_stop(reason: str) -> None:
            stop_reasons.append(reason)
            stop_event.set()

        monkeypatch.setattr(
            scheduler.crawler, "request_round_stop", fake_request_stop
        )

        with mock.patch.object(
            scheduler, "_run_and_save_exec_time", new=mock.AsyncMock()
        ) as run_and_save:
            response = await client.post(
                f"{PREFIX}/BackgroundService/Restart",
                params={"background_service_name": "GET_DYN"},
            )
            for _ in range(50):
                await asyncio.sleep(0)
                if (
                    scheduler.crawler_asyncio_task is not None
                    and scheduler.crawler_asyncio_task is not old_task
                ):
                    break
            new_task = scheduler.crawler_asyncio_task
            assert new_task is not None and new_task is not old_task
            await new_task
        assert response.json()["code"] == 0
        assert old_task.done() and not old_task.cancelled()
        assert stop_reasons == ["manual_force"]
        run_and_save.assert_awaited_once()
        assert new_task is not old_task

    @pytest.mark.asyncio
    async def test_stop_valid_enum(self, client):
        response = await client.post(
            f"{PREFIX}/BackgroundService/Stop",
            json={"background_service_name": "GET_DYN"},
        )
        assert response.status_code != 404

    @pytest.mark.asyncio
    async def test_restart_forces_one_round(self, client):
        """restart = 杀掉旧任务并立即强制重跑，文案要明确说明已触发。"""
        from Service.BackgroundService.CrawlerScheduler import background_service
        from Service.BaseCrawler.launcher.scheduler_launcher import BaseScheduler
        from Utils.通用.Common import GLOBAL_SCHEDULER

        scheduler = background_service.GET_DYN
        try:
            with mock.patch.object(
                BaseScheduler, "run_now", new=mock.AsyncMock()
            ) as run_now:
                response = await client.post(
                    f"{PREFIX}/BackgroundService/Restart",
                    params={"background_service_name": "GET_DYN"},
                )
                # 强制触发是异步任务，让出一次事件循环再断言
                await asyncio.sleep(0)
            assert response.status_code == 200
            body = response.json()
            assert body["code"] == 0
            assert "已强制触发一轮执行" in body["msg"]
            assert "下次定时触发" in body["msg"]
            run_now.assert_awaited_once()
            assert GLOBAL_SCHEDULER.get_job(scheduler.job_id) is not None
        finally:
            if GLOBAL_SCHEDULER.get_job(scheduler.job_id):
                GLOBAL_SCHEDULER.remove_job(scheduler.job_id)

    @pytest.mark.asyncio
    async def test_missing_field(self, client):
        response = await client.post(f"{PREFIX}/BackgroundService/Start", json={})
        assert response.status_code == 422
