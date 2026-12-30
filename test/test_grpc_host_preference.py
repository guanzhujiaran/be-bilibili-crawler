# -*- coding: utf-8 -*-
"""gRPC 入口优先级（优先 app.bilibili.com、失败回退 grpc.biliapi.net）的单测。"""

import pytest

from CONFIG import CONFIG
from Service.GrpcModule.Grpc.grpc_api import BiliGrpc, bili_grpc
from Service.GetOthersLotDyn.core import user_pool_service as ups


def test_default_host_order_prefers_app():
    assert CONFIG.grpc_device.grpc_base_uris == [
        "https://app.bilibili.com",
        "https://grpc.biliapi.net",
    ]
    assert bili_grpc.base_uri == "https://app.bilibili.com"
    assert bili_grpc._grpc_urls("/bilibili.app.dynamic.v2.Dynamic/DynDetail") == [
        "https://app.bilibili.com/bilibili.app.dynamic.v2.Dynamic/DynDetail",
        "https://grpc.biliapi.net/bilibili.app.dynamic.v2.Dynamic/DynDetail",
    ]


def test_normalize_base_uris_dedup_and_strip():
    assert BiliGrpc._normalize_base_uris(
        [" https://a.com/ ", "", "https://a.com", "https://b.com"]
    ) == ["https://a.com", "https://b.com"]
    assert BiliGrpc._normalize_base_uris([]) == ["https://app.bilibili.com"]


async def test_primary_success_does_not_failover(monkeypatch):
    calls: list[str] = []

    async def _ok(url, *args, **kwargs):
        calls.append(url)
        return {"ok": True}

    monkeypatch.setattr(bili_grpc, "handle_grpc_request", _ok)
    result = await bili_grpc.grpc_get_dynamic_detail_by_dynamic_id("343543865")
    assert result == {"ok": True}
    assert calls == [
        "https://app.bilibili.com/bilibili.app.dynamic.v2.Dynamic/DynDetail"
    ]


async def test_primary_failure_falls_back_to_second_host(monkeypatch):
    calls: list[str] = []

    async def _flaky(url, *args, **kwargs):
        calls.append(url)
        if "app.bilibili.com" in url:
            raise RuntimeError("app 入口不可用")
        return {"ok": True}

    monkeypatch.setattr(bili_grpc, "handle_grpc_request", _flaky)
    result = await bili_grpc.grpc_get_dynamic_detail_by_dynamic_id("343543865")
    assert result == {"ok": True}
    assert calls == [
        "https://app.bilibili.com/bilibili.app.dynamic.v2.Dynamic/DynDetail",
        "https://grpc.biliapi.net/bilibili.app.dynamic.v2.Dynamic/DynDetail",
    ]


async def test_all_hosts_failure_raises(monkeypatch):
    calls: list[str] = []

    async def _fail(url, *args, **kwargs):
        calls.append(url)
        raise RuntimeError("down")

    monkeypatch.setattr(bili_grpc, "handle_grpc_request", _fail)
    with pytest.raises(RuntimeError, match="down"):
        await bili_grpc.grpc_get_dynamic_detail_by_dynamic_id("343543865")
    assert len(calls) == 2


async def test_repost_list_retry_rotates_hosts(monkeypatch):
    urls = [
        "https://app.bilibili.com/bilibili.app.dynamic.v2.Dynamic/RepostList",
        "https://grpc.biliapi.net/bilibili.app.dynamic.v2.Dynamic/RepostList",
    ]
    assert ups._repost_list_urls() == urls

    seen: list[str] = []
    service = ups.LotUserPoolService.__new__(ups.LotUserPoolService)

    async def _fail(dynamic_id, headers, request_conf, offset="", url=""):
        seen.append(url)
        raise RuntimeError("fail")

    monkeypatch.setattr(service, "_request_repost_list", _fail)
    result = await service._request_repost_list_with_retry(
        dynamic_id=1, headers={}, request_conf=None
    )
    assert result == {}
    assert seen == urls
