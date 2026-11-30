# -*- coding: utf-8 -*-
"""``metadata_productor`` 设备池回写单测（不连 Redis / 不发网络请求）。

线上故障：设备池取设备超时降级为「新建」后，回写仍拿 ``device``（此时是 ``None``）
去 ``save``，于是每一轮都刷一条
``设备池回写失败：AttributeError 'NoneType' object has no attribute 'buvid'``。

这里验证新口径：

- 取设备失败时回写的是「本次实际使用的那台设备」（``MetaDataBasicInfo.device``），
  而不是 ``None`` —— 设备仍然能进池，下一轮可复用；
- ``save`` 收到的永远是 ``DeviceEnv``，不会再出现 AttributeError。
"""

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

_project_root = Path(__file__).resolve().parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from Service.GrpcModule.Grpc import grpc_api as grpc_api_module
from Service.GrpcModule.Grpc.Bapi.models import LatestVersionBuild
from Service.GrpcModule.Grpc.grpc_api import BiliGrpc
from Service.GrpcModule.Models.GrpcApiBaseModel import MetaDataBasicInfo
from Utils.GrpcUtils.metadata.device_env import DEFAULT_DALVIK, DeviceEnv, new_device_env
from log.base_log import BiliGrpcApi_logger


class _FakePool:
    """只实现 ``metadata_productor`` 用到的 acquire / save。"""

    def __init__(self, acquire_error: Exception | None = None) -> None:
        self._acquire_error = acquire_error
        self.save = AsyncMock()

    async def acquire(self, **_kwargs) -> DeviceEnv:
        if self._acquire_error is not None:
            raise self._acquire_error
        raise AssertionError("本用例不应走到正常取设备分支")


def _make_api(pool: _FakePool, actual_device: DeviceEnv, monkeypatch) -> BiliGrpc:
    """绕过 ``BiliGrpc.__init__``（会拉版本号 / 读 Dalvik 文件），只装配本用例需要的字段。"""

    async def _fake_make_metadata(*_args, **_kwargs):
        # 模拟 make_metadata 在 device=None 时自己新建的那台设备
        info = MetaDataBasicInfo(
            buvid=actual_device.buvid,
            fp_local=actual_device.fp_local,
            fp_remote=actual_device.fp_remote,
            guestid=actual_device.guest_id,
            app_version_name=actual_device.version_name,
            model=actual_device.device_model,
            app_build=actual_device.build,
            channel=actual_device.channel,
            osver=actual_device.osver,
            ticket="ticket-value",
            brand=actual_device.brand,
            session_id=actual_device.session_id,
            device=actual_device,
        )
        md = (("x-bili-ticket", "ticket-value"),)
        return md, SimpleNamespace(created_at=0, ttl=3600), info

    monkeypatch.setattr(grpc_api_module, "make_metadata", _fake_make_metadata)
    monkeypatch.setattr(
        grpc_api_module, "resource_abtest_abserver", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(grpc_api_module, "get_pool", lambda: pool)

    api = BiliGrpc.__new__(BiliGrpc)
    api.metadata_pool_size = 1
    api.queue_num = 0
    api.metadata_list = []
    api.brand_list = ["OnePlus"]
    api.Dalvik_list = [DEFAULT_DALVIK]
    api.version_name_build_list = [
        LatestVersionBuild(build=9130500, version="9.13.0")
    ]
    api.channel_list = ["master"]
    api.grpc_api_any_log = BiliGrpcApi_logger
    return api


async def test_write_back_uses_actual_device_when_acquire_fails(monkeypatch) -> None:
    actual_device = new_device_env(Dalvik=DEFAULT_DALVIK, build=9130500)
    pool = _FakePool(acquire_error=TimeoutError("设备池取设备超时"))
    api = _make_api(pool, actual_device, monkeypatch)

    metadata = await asyncio.wait_for(api.metadata_productor(proxy=None), timeout=5)

    # 业务仍然拿到了 metadata（降级新建），并且回写的是实际使用的那台设备
    assert metadata.buvid == actual_device.buvid
    pool.save.assert_awaited_once()
    saved = pool.save.await_args.args[0]
    assert isinstance(saved, DeviceEnv)
    assert saved.buvid == actual_device.buvid


async def test_write_back_skips_when_no_device_available(monkeypatch) -> None:
    """极端情况下拿不到任何设备对象时也要短路，不能把 None 传给 save。"""
    placeholder = new_device_env(Dalvik=DEFAULT_DALVIK, build=9130500)

    async def _fake_make_metadata(*_args, **_kwargs):
        info = MetaDataBasicInfo(
            buvid=placeholder.buvid,
            fp_local="fp",
            fp_remote="fp",
            guestid="1",
            app_version_name="9.13.0",
            model="ONEPLUS A6000",
            app_build=9130500,
            channel="master",
            osver="11",
            ticket="ticket-value",
            brand="OnePlus",
            device=None,  # 没有设备对象
        )
        return (("x-bili-ticket", "t"),), SimpleNamespace(created_at=0, ttl=3600), info

    pool = _FakePool(acquire_error=TimeoutError("设备池取设备超时"))
    api = _make_api(pool, placeholder, monkeypatch)
    monkeypatch.setattr(grpc_api_module, "make_metadata", _fake_make_metadata)

    metadata = await asyncio.wait_for(api.metadata_productor(proxy=None), timeout=5)

    assert metadata.buvid == placeholder.buvid
    pool.save.assert_not_awaited()
