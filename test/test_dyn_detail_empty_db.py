"""`DynDetailScrapy` 断点解析（空库 / 断点过旧 / 断点过小）的行为单测。

背景（2026-11-12 dev 环境）：
`dyndetail.bilidyndetail` 被清空后，旧代码在空库时直接 `int(None)` 抛 TypeError，
后来改成「打 WARNING 跳过」——但表一旦真的是空的，GET_DYN 就每天跳过、永远不工作，
即使数据补回来也要人工确认。现在：

1. 空库 / 断点早于保留窗口（`COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL`）：
   从**窗口起点**那条抽奖动态（lotdata.business_id → gRPC → extend.businessId）
   反查 rid，把整个保留窗口重新回补，而不是只补最近几天；
2. 连锚点都拿不到：打 ERROR + 推送「运行异常」并跳过，明确提示先同步数据；
3. 断点还在窗口内：直接沿用，保证增量不断档；
4. 断点过小（< settings.DYN_DETAIL_START_RID）：用配置的起始 rid 兜底并补缺动态；
5. 重试队列里有 pending（甚至比断点更小）：**游标不回退**，仍从断点起跑；
   失败的 rid 只通过 `load_retry_params()` → `run(pre_params=...)` 的批次补跑
   （2026-12-11 生产事故：按最小 pending 回退游标导致每天重扫同一段）。

运行:
    uv run python -m pytest test/test_dyn_detail_empty_db.py -v
"""

import asyncio
import sys
import time
from pathlib import Path
from unittest import mock

import pytest

_project_root = Path(__file__).resolve().parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from CONFIG import settings
from Service.GrpcModule.GrpcSrc import getDynDetail as dyn_detail_module
from Service.GrpcModule.GrpcSrc.SQLObject.DynDetailSqlHelperMysqlVer import (
    DynDetailBreakpoint,
)

_ANCHOR_DYNAMIC_ID = 1051919215480537096
_ANCHOR_RID = 360_000_000


@pytest.fixture(autouse=True)
def _isolate_runtime_dir(tmp_path, monkeypatch):
    """每个用例使用独立 runtime 目录，避免持久化游标互相污染 / 写进仓库。"""
    monkeypatch.setattr(settings, "RUNTIME_DIR", str(tmp_path))


def _cursor_file() -> Path:
    return Path(settings.RUNTIME_DIR) / dyn_detail_module._CURSOR_FILE_NAME


def _write_cursor(rid: int, source: str = "cursor") -> None:
    import json

    path = _cursor_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {"rid": rid, "updated_at": int(time.time()), "source": source},
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )


def _read_cursor() -> dict:
    import json

    return json.loads(_cursor_file().read_text(encoding="utf-8"))


def _make_scrapy(
    breakpoint: DynDetailBreakpoint | None,
    *,
    anchor_ids: list[int] | None = None,
    anchor_resp: dict | None = None,
) -> dyn_detail_module.DynDetailScrapy:
    """构造一个只替换掉外部依赖的 DynDetailScrapy（不走 __init__ 里的重依赖）。"""
    scrapy = object.__new__(dyn_detail_module.DynDetailScrapy)
    scrapy.Sqlhelper = mock.Mock()
    scrapy.Sqlhelper.get_latest_rid_breakpoint = mock.AsyncMock(
        return_value=breakpoint
    )
    scrapy.Sqlhelper.get_earliest_lot_dynamic_ids_since = mock.AsyncMock(
        return_value=anchor_ids or []
    )
    scrapy.BiliGrpc = mock.Mock()
    scrapy.BiliGrpc.grpc_get_dynamic_detail_by_dynamic_id = mock.AsyncMock(
        return_value=anchor_resp or {}
    )
    scrapy.run = mock.AsyncMock(return_value=None)
    scrapy.log = mock.Mock()
    scrapy.succ_counter = mock.Mock()
    # main() → load_retry_params() 的「轮次入口」状态（真实实例由 __init__ 建好）
    scrapy._round_task = None
    scrapy._worker_tasks = set()
    scrapy._pending_requeues = set()
    scrapy._pending_requeue_models = {}
    scrapy.task_queue = asyncio.Queue()
    return scrapy


@pytest.mark.asyncio
async def test_empty_db_without_anchor_reports_and_skips(monkeypatch) -> None:
    """空库且拿不到锚点：不能静默跳过，要打 ERROR + 推送，并复位运行标志。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    scrapy = _make_scrapy(None)

    await scrapy.main()

    scrapy.run.assert_not_awaited()
    push_error.assert_awaited_once()
    error_text = scrapy.log.error.call_args.args[0]
    assert "空" in error_text
    assert "sync_lottery_from_prod" in error_text
    scrapy.log.exception.assert_not_called()

    # 审计：finally 仍会复位运行标志，提前 return 不能漏掉
    assert scrapy.succ_counter.is_running is False


@pytest.mark.asyncio
async def test_empty_db_uses_window_start_dynamic_as_anchor(monkeypatch) -> None:
    """空库（本地库被清过）：从保留窗口起点那条抽奖动态反查 rid，回补整窗口。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    scrapy = _make_scrapy(
        None,
        anchor_ids=[_ANCHOR_DYNAMIC_ID],
        anchor_resp={"item": {"extend": {"businessId": _ANCHOR_RID}}},
    )

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    assert scrapy.run.call_args.args[0].rid == _ANCHOR_RID
    # 锚点回补游标已落盘，且标记 source=backfill 供跨轮续跑
    cursor = _read_cursor()
    assert cursor["rid"] == _ANCHOR_RID
    assert cursor["source"] == "backfill"
    # 锚点窗口 = 冷归档保留窗口（默认 180 天），不是「最近几天」
    since_ts = scrapy.Sqlhelper.get_earliest_lot_dynamic_ids_since.call_args.kwargs[
        "since_ts"
    ]
    assert since_ts == pytest.approx(
        int(time.time()) - settings.COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL * 86400, abs=60
    )
    # 走了「自动重定位」分支，不应再打「跳过」类错误
    assert not any(
        "跳过" in str(call.args[0]) for call in scrapy.log.error.call_args_list
    )


@pytest.mark.asyncio
async def test_backfill_days_can_shrink_anchor_window(monkeypatch) -> None:
    """`DYN_DETAIL_BACKFILL_DAYS` 可单独调小回补窗口，不影响冷归档删库窗口。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    monkeypatch.setattr(settings, "DYN_DETAIL_BACKFILL_DAYS", 30)
    scrapy = _make_scrapy(
        None,
        anchor_ids=[_ANCHOR_DYNAMIC_ID],
        anchor_resp={"item": {"extend": {"businessId": _ANCHOR_RID}}},
    )

    await scrapy.main()

    since_ts = scrapy.Sqlhelper.get_earliest_lot_dynamic_ids_since.call_args.kwargs[
        "since_ts"
    ]
    assert since_ts == pytest.approx(int(time.time()) - 30 * 86400, abs=60)


@pytest.mark.asyncio
async def test_empty_db_skips_when_anchor_is_deleted(monkeypatch) -> None:
    """锚点动态已被删除（gRPC 无 item）：本轮仍要跳过并告警，而不是带着坏断点开跑。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    scrapy = _make_scrapy(None, anchor_ids=[_ANCHOR_DYNAMIC_ID], anchor_resp={})

    await scrapy.main()

    scrapy.run.assert_not_awaited()
    push_error.assert_awaited_once()


@pytest.mark.asyncio
async def test_fresh_breakpoint_is_reused(monkeypatch) -> None:
    """断点新鲜：直接用库里的断点，不去请求锚点。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    breakpoint = DynDetailBreakpoint(
        rid=_ANCHOR_RID + 1, latest_dynamic_ts=int(time.time()) - 3600
    )
    scrapy = _make_scrapy(breakpoint, anchor_ids=[_ANCHOR_DYNAMIC_ID])

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    assert scrapy.run.call_args.args[0].rid == breakpoint.rid
    scrapy.Sqlhelper.get_earliest_lot_dynamic_ids_since.assert_not_awaited()


@pytest.mark.asyncio
async def test_stale_db_breakpoint_is_not_invalidated_by_content_time(
    monkeypatch,
) -> None:
    """游标缺失时回退库内断点：内容时间落后只告警，不再回退到锚点重扫。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    breakpoint = DynDetailBreakpoint(
        rid=346_837_980,
        latest_dynamic_ts=int(time.time())
        - (settings.COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL + 30) * 86400,
    )
    scrapy = _make_scrapy(
        breakpoint,
        anchor_ids=[_ANCHOR_DYNAMIC_ID],
        anchor_resp={"item": {"extend": {"businessId": _ANCHOR_RID}}},
    )

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    assert scrapy.run.call_args.args[0].rid == breakpoint.rid
    scrapy.Sqlhelper.get_earliest_lot_dynamic_ids_since.assert_not_awaited()
    # 库内断点已落盘为持久化游标
    assert _read_cursor()["rid"] == breakpoint.rid
    assert _read_cursor()["source"] == "cursor"
    warning_text = scrapy.log.warning.call_args.args[0]
    assert "仅作告警" in warning_text
    assert "断点过旧" not in warning_text


@pytest.mark.asyncio
async def test_small_breakpoint_falls_back_to_configured_start_rid(
    monkeypatch,
) -> None:
    """断点很小但时间新鲜：沿用原有分支，用配置的起始 rid 兜底并补缺动态。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)

    async def _no_sleep(_seconds: float) -> None:
        return None

    # main() 在「断点过小」分支里会 sleep(30) 等待补缺任务先跑起来
    monkeypatch.setattr(dyn_detail_module.asyncio, "sleep", _no_sleep)

    scrapy = _make_scrapy(
        DynDetailBreakpoint(rid=1, latest_dynamic_ts=int(time.time()))
    )
    scrapy.get_discontious_dynamics_by_single_detail = mock.AsyncMock(return_value=None)
    scrapy.get_lost_lottery_notice = mock.AsyncMock(return_value=None)

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    started_params = scrapy.run.call_args.args[0]
    assert started_params.rid == settings.DYN_DETAIL_START_RID
    assert settings.DYN_DETAIL_START_RID > 1


@pytest.mark.asyncio
async def test_small_breakpoint_is_clamped_to_window_anchor(monkeypatch) -> None:
    """小断点重定位时用保留窗口起点锚点作为下限，避免重置到窗口外大批量回补。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)

    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr(dyn_detail_module.asyncio, "sleep", _no_sleep)

    window_anchor_rid = max(settings.DYN_DETAIL_START_RID, _ANCHOR_RID) + 1000
    scrapy = _make_scrapy(
        DynDetailBreakpoint(rid=1, latest_dynamic_ts=int(time.time())),
        anchor_ids=[_ANCHOR_DYNAMIC_ID],
        anchor_resp={"item": {"extend": {"businessId": window_anchor_rid}}},
    )
    scrapy.get_discontious_dynamics_by_single_detail = mock.AsyncMock(return_value=None)
    scrapy.get_lost_lottery_notice = mock.AsyncMock(return_value=None)

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    assert scrapy.run.call_args.args[0].rid == window_anchor_rid
    assert _read_cursor()["rid"] == window_anchor_rid
    assert any(
        "保留窗口起点" in str(call.args[0])
        for call in scrapy.log.warning.call_args_list
    )


@pytest.mark.asyncio
async def test_pending_backlog_does_not_rewind_cursor(monkeypatch) -> None:
    """重试队列有更小的 pending 时，游标仍按断点前进，不能回退重扫同一段。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    breakpoint = DynDetailBreakpoint(
        rid=_ANCHOR_RID + 1, latest_dynamic_ts=int(time.time()) - 3600
    )
    scrapy = _make_scrapy(breakpoint)
    # 旧逻辑会返回 pending_min - 1（这里远小于断点），把游标拉回去重扫
    scrapy.pending_min_business_id = mock.AsyncMock(return_value=_ANCHOR_RID - 1000)

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    assert scrapy.run.call_args.args[0].rid == breakpoint.rid
    # 不能再出现「从 rid=... 起重扫」这类回退日志
    assert not any(
        "重扫" in str(call.args[0]) for call in scrapy.log.warning.call_args_list
    )


@pytest.mark.asyncio
async def test_pending_rids_are_retried_via_pre_params(monkeypatch) -> None:
    """pending 的 rid 通过 `run(pre_params=...)` 补跑，不影响本轮起始 rid。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    breakpoint = DynDetailBreakpoint(
        rid=_ANCHOR_RID + 1, latest_dynamic_ts=int(time.time()) - 3600
    )
    scrapy = _make_scrapy(breakpoint)
    pending = dyn_detail_module.DynDetailParams(rid=_ANCHOR_RID - 500)
    scrapy.load_retry_params = mock.AsyncMock(return_value=[pending])
    scrapy.pending_min_business_id = mock.AsyncMock(return_value=pending.rid)

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    call = scrapy.run.call_args
    # 起始 rid 只由库内断点决定
    assert call.args[0].rid == breakpoint.rid
    # 失败 rid 仍进 pre_params 批次（保证「至少一次」）
    assert call.kwargs["pre_params"] == [pending]


@pytest.mark.asyncio
async def test_persisted_cursor_beats_stale_content_time(monkeypatch) -> None:
    """持久化游标存在时优先续爬；latest_dynamic_ts 落后只告警，不回退锚点。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    cursor_rid = 396_859_520
    _write_cursor(cursor_rid, "cursor")
    breakpoint = DynDetailBreakpoint(
        rid=396_859_520,
        latest_dynamic_ts=int(time.time())
        - (settings.COLD_ARCHIVE_KEEP_DAYS_DYNDETAIL + 30) * 86400,
    )
    scrapy = _make_scrapy(
        breakpoint,
        anchor_ids=[_ANCHOR_DYNAMIC_ID],
        anchor_resp={"item": {"extend": {"businessId": _ANCHOR_RID}}},
    )

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    assert scrapy.run.call_args.args[0].rid == cursor_rid
    scrapy.Sqlhelper.get_earliest_lot_dynamic_ids_since.assert_not_awaited()
    all_warnings = [
        str(call.args[0]) for call in scrapy.log.warning.call_args_list
    ]
    assert all("断点过旧" not in text for text in all_warnings)
    assert any("内容时间仅作告警" in text for text in all_warnings)


@pytest.mark.asyncio
async def test_empty_db_ignores_old_cursor_and_reanchors(monkeypatch) -> None:
    """库被清空后即使残留旧游标也要走锚点回补，并记录 backfill 进度。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    _write_cursor(396_859_520, "cursor")
    scrapy = _make_scrapy(
        None,
        anchor_ids=[_ANCHOR_DYNAMIC_ID],
        anchor_resp={"item": {"extend": {"businessId": _ANCHOR_RID}}},
    )

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    assert scrapy.run.call_args.args[0].rid == _ANCHOR_RID
    cursor = _read_cursor()
    assert cursor["rid"] == _ANCHOR_RID
    assert cursor["source"] == "backfill"


@pytest.mark.asyncio
async def test_backfill_cursor_resumes_across_rounds(monkeypatch) -> None:
    """回补进行到一半被中断：下一轮从 backfill 游标继续，不重新锚点。"""
    push_error = mock.AsyncMock()
    monkeypatch.setattr(dyn_detail_module, "a_push_error", push_error)
    resumed_rid = _ANCHOR_RID + 12_345
    _write_cursor(resumed_rid, "backfill")
    breakpoint = DynDetailBreakpoint(
        rid=resumed_rid, latest_dynamic_ts=int(time.time()) - 3600
    )
    scrapy = _make_scrapy(breakpoint, anchor_ids=[_ANCHOR_DYNAMIC_ID])

    await scrapy.main()

    push_error.assert_not_awaited()
    scrapy.run.assert_awaited_once()
    assert scrapy.run.call_args.args[0].rid == resumed_rid
    scrapy.Sqlhelper.get_earliest_lot_dynamic_ids_since.assert_not_awaited()
    assert _read_cursor()["source"] == "backfill"


@pytest.mark.asyncio
async def test_key_params_gen_persists_cursor_progress(monkeypatch) -> None:
    """key_params_gen 按阈值推进游标，关闭生成器时刷出最新进度。"""
    monkeypatch.setattr(dyn_detail_module, "_CURSOR_PERSIST_EVERY_RIDS", 2)
    monkeypatch.setattr(
        dyn_detail_module, "_CURSOR_PERSIST_INTERVAL_SECONDS", 3600.0
    )
    scrapy = _make_scrapy(None)
    scrapy._adopt_cursor(
        dyn_detail_module.DynDetailCursor(
            rid=100, updated_at=int(time.time()), source="cursor"
        )
    )
    gen = scrapy.key_params_gen(dyn_detail_module.DynDetailParams(rid=100))

    yielded = []
    for _ in range(4):
        param = await anext(gen)
        yielded.append(param.rid)
    await gen.aclose()

    assert yielded == [100, 101, 102, 103]
    # 第 2 条推进时触发落盘（102），关闭时刷出最后一条已消费的下一 rid（103）
    cursor = _read_cursor()
    assert cursor["rid"] == 103
    assert cursor["source"] == "cursor"
    assert cursor["updated_at"] > 0
