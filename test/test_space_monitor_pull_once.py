# -*- coding: utf-8 -*-
"""up 主动态监控 ``_pull_once`` 对「空响应 {}」的处理。

线上每轮（约 3~6 分钟）刷一条 ``返回异常`` 告警，原因是 ``{}`` 与业务错误
（风控 / cookie 失效）走了同一个分支。这里固化新的口径：

- 已有基线 → ``{}`` 表示「本轮无动态」，返回 ``[]``，不推送也不改基线；
- 还没有基线 → 返回 ``None``（跳过本轮），且告警做限流，避免刷屏。
"""

import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

_project_root = Path(__file__).resolve().parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from Service.GrpcModule.GrpcSrc.监控up动态.bili_dynamic_monitor import BiliSpaceMonitor

_UID = "370877395"


def _make_monitor(resp, known_ids: list[str]) -> BiliSpaceMonitor:
    """绕过 ``__init__``（会写状态文件），只装配 _pull_once 需要的字段。"""
    monitor = BiliSpaceMonitor.__new__(BiliSpaceMonitor)
    monitor._empty_resp_warn_ts = {}
    monitor.monitor_uid_list = [
        {"uid": _UID, "latest_dynamic_id_list": list(known_ids)}
    ]
    monitor.grpc_api = SimpleNamespace(
        grpc_get_space_dyn_by_uid=AsyncMock(return_value=resp)
    )
    return monitor


async def test_empty_response_with_baseline_means_no_dynamics() -> None:
    monitor = _make_monitor({}, known_ids=["1001"])

    assert await monitor._pull_once(_UID) == []


async def test_empty_response_without_baseline_skips_round() -> None:
    monitor = _make_monitor({}, known_ids=[])

    assert await monitor._pull_once(_UID) is None


async def test_empty_response_warning_is_rate_limited() -> None:
    monitor = _make_monitor({}, known_ids=[])

    assert monitor._should_warn_empty_response(_UID) is True
    assert monitor._should_warn_empty_response(_UID) is False


async def test_business_error_still_skips_round() -> None:
    """有 code 的业务错误不能被当成「本轮无动态」。"""
    monitor = _make_monitor({"code": -352, "message": "risk"}, known_ids=["1001"])

    assert await monitor._pull_once(_UID) is None
