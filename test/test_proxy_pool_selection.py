# -*- coding: utf-8 -*-
"""取代理策略的单测（不连 MySQL / Redis）。

覆盖：
1. `select_random_proxy`：随机主键起点 + 空结果回退 + 过滤条件（status=0 且非僵尸）；
2. `select_proxy("rand")` 走 MySQL 随机，不再碰 Redis；
3. 档位筛选：fast 只取「未冷却 + EWMA 达标 + 在途未满」的代理，slow 才会掺 cold 探测；
4. 僵尸口径 `success_times < 0`。
"""

from sqlalchemy.dialects import mysql as mysql_dialect

from CONFIG import CONFIG
from Utils.代理.数据库操作.ProxyHealth import (
    ProxyHealthMap,
    ProxyHealthRecord,
    ProxyHealthState,
    ProxyInFlightMap,
    ProxyPrefixMap,
    ProxyPrefixRecord,
    ProxySelectionState,
    proxy_health_store,
    proxy_prefix_of,
)
from Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver import (
    ZOMBIE_SUCCESS_TIMES_MAX,
    SQLHelper,
    is_zombie_success_times,
)
from Utils.代理.mdoel.ProxyTier import ProxyTier


class _FakeResult:
    def __init__(self, rows: list):
        self._rows = rows

    def scalars(self):
        return self

    def first(self):
        return self._rows[0] if self._rows else None

    def all(self):
        return self._rows


class _FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False


class _FakeSession:
    """按顺序返回预设结果，并记录执行过的语句。"""

    def __init__(self, results: list[list], statements: list | None = None):
        self._results = list(results)
        self.statements = statements if statements is not None else []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False

    def begin(self):
        return _FakeTransaction()

    async def execute(self, stmt):
        self.statements.append(stmt)
        rows = self._results.pop(0) if self._results else []
        return _FakeResult(rows)


class _FakeProxyRow:
    """最小可用的代理行（只带筛选会用到的字段）。"""

    def __init__(
        self,
        key: str = "http://1.1.1.1:80",
        success_times: int = 5,
        score: int = 100,
    ):
        self.computed_proxy_str = key
        self.proxy = {"http": key, "https": key}
        self.status = 0
        self.success_times = success_times
        self.score = score


def _stub_health(
    monkeypatch,
    mapping=None,
    in_flight=None,
    verified=None,
    prefix_records=None,
    prefix_in_flight=None,
):
    """把健康缓存替换成内存桩，单测不依赖 Redis。

    :param verified: 「已验证分档取样」返回的代理串（默认空 = 走随机采样兜底）
    :param prefix_records: 前缀级明细（field=前缀串），用于验证「整段冷却」语义
    :param prefix_in_flight: 前缀在途并发数（field=前缀串）
    """
    health_map = ProxyHealthMap(records=mapping or {})
    flight_map = ProxyInFlightMap(counts=in_flight or {})
    prefix_map = ProxyPrefixMap(records=prefix_records or {})
    prefix_flight = ProxyInFlightMap(counts=prefix_in_flight or {})
    verified_keys = list(verified or [])

    async def _read_selection_state(keys, prefixes, excluded_prefixes=frozenset()):
        return ProxySelectionState(
            address=health_map,
            address_in_flight=flight_map,
            prefixes=prefix_map,
            prefix_in_flight=prefix_flight,
            excluded_prefixes=frozenset(excluded_prefixes),
        )

    async def _sample_keys(states, count):
        return verified_keys[:count]

    async def _forget(key):
        return None

    # 实例属性会遮蔽同名方法；桩函数不带 self
    monkeypatch.setattr(
        proxy_health_store, "read_selection_state", _read_selection_state, raising=False
    )
    monkeypatch.setattr(
        proxy_health_store, "sample_state_keys", _sample_keys, raising=False
    )
    monkeypatch.setattr(proxy_health_store, "forget_state", _forget, raising=False)


def _stub_db_rows(monkeypatch, rows_by_key: dict | None = None):
    """替换「按代理串批量取整行」，单测不连 MySQL。"""
    mapping = dict(rows_by_key or {})

    async def _get_by_keys(self, keys):
        return {k: mapping[k] for k in keys if k in mapping}

    monkeypatch.setattr(type(SQLHelper), "get_proxies_by_keys", _get_by_keys)


# ---------------------------------------------------------------------------
# MySQL 随机取代理
# ---------------------------------------------------------------------------


async def test_fast_expands_sampling_when_candidates_hit_task_exclusion(monkeypatch):
    """任务级排除必须参与扩样判定：不能因为「候选全被本任务排除」而永远不扩样。"""
    _stub_health(monkeypatch, mapping={}, verified=[])
    calls: list[int] = []

    async def _range(self):
        return 1, 10_000

    async def _cand(self, start_id: int, limit: int, probe_zombie: bool = False):
        calls.append(limit)
        # 候选全部落在「本任务已失败」名单里：blocked_ratio=100%
        return [_FakeProxyRow(f"http://10.9.{i // 250}.{i % 250}:80") for i in range(limit)]

    monkeypatch.setattr(type(SQLHelper), "_get_proxy_id_range", _range)
    monkeypatch.setattr(type(SQLHelper), "_select_candidate_rows", _cand)
    excluded = frozenset(
        f"http://10.9.{i // 250}.{i % 250}:80" for i in range(200)
    )

    proxy, stats = await SQLHelper.select_random_proxy_detailed(
        tier=ProxyTier.FAST, exclude=excluded
    )

    assert proxy is None
    assert stats.task_excluded > 0
    # 第一次 32 条被全排除后扩到 64 / 128（candidate_batch_max）
    assert max(calls) > calls[0], f"未触发扩样，采样序列={calls}"


async def test_select_random_proxy_uses_random_id_start(monkeypatch):
    """第一次随机起点就命中：只查一次库。"""
    row = _FakeProxyRow()
    session = _FakeSession([[row]])
    _stub_health(monkeypatch)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 2000000))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    proxy = await SQLHelper.select_random_proxy()

    assert proxy is row
    assert len(session.statements) == 1


async def test_select_random_proxy_falls_back_to_head(monkeypatch):
    """随机起点落在尾部空洞（取空）时，后面几次尝试要能取到，不能直接返回 None。"""
    row = _FakeProxyRow()
    session = _FakeSession([[], [row]])
    _stub_health(monkeypatch)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 2000000))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    proxy = await SQLHelper.select_random_proxy()

    assert proxy is row
    assert len(session.statements) == 2


async def test_select_random_proxy_empty_pool(monkeypatch):
    _stub_health(monkeypatch)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(0, 0))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: _FakeSession([[]]))

    assert await SQLHelper.select_random_proxy() is None


async def test_select_random_proxy_filters_dead(monkeypatch):
    """筛选条件必须排除 status!=0 与僵尸（success_times<0），不能全表随机。"""
    session = _FakeSession([[None]])
    _stub_health(monkeypatch)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW)

    compiled = str(
        session.statements[0].compile(
            dialect=mysql_dialect.dialect(), compile_kwargs={"literal_binds": True}
        )
    )
    assert "status" in compiled
    assert "success_times" in compiled
    # 必须是「随机起点 + 主键升序取一批」，不能是 ORDER BY RAND()
    assert "ORDER BY proxy_tab.proxy_id" in compiled
    assert "RAND" not in compiled.upper()
    # 候选批要有上限（否则随机起点后可能扫很多行）
    assert "LIMIT" in compiled.upper()


async def test_select_proxy_rand_delegates_to_mysql(monkeypatch):
    """`select_proxy("rand")` 必须走 MySQL 随机，并把档位 / 排除名单透传下去。"""
    captured = {}

    async def _fake_random(self, tier=ProxyTier.FAST, exclude=None):
        captured["tier"] = tier
        captured["exclude"] = exclude
        return _FakeProxyRow()

    monkeypatch.setattr(type(SQLHelper), "select_random_proxy", _fake_random)

    proxy = await SQLHelper.select_proxy(
        "rand", tier=ProxyTier.SLOW, exclude=frozenset({"http://x"})
    )

    assert isinstance(proxy, _FakeProxyRow)
    assert captured["tier"] is ProxyTier.SLOW
    assert captured["exclude"] == frozenset({"http://x"})


def _fake_id_range(min_id: int, max_id: int):
    async def _range() -> tuple[int, int]:
        return min_id, max_id

    return _range


# ---------------------------------------------------------------------------
# 档位筛选
# ---------------------------------------------------------------------------


async def test_fast_tier_degrades_to_cold_proxy(monkeypatch):
    """fast 档没有达标代理时**降级到 cold 探测**（线上 fast 长期空池的直接修复）。

    背景：自建出口 -352 冷却 + 网段前缀冷却时，fast 档一条都挑不到，
    24h 内 176 次「没有可用代理」把整条车道拖死。现在按 warm → cold 分级降级，
    放宽的只是 EWMA 门槛，冷却闸门仍在（见下一个用例）。
    """
    from CONFIG import CONFIG

    assert CONFIG.proxy_health.fast_fallback_to_cold
    row = _FakeProxyRow(key="http://cold:1", success_times=0, score=10)
    attempts = CONFIG.proxy_health.pick_attempts
    session = _FakeSession([[row] for _ in range(attempts)])
    _stub_health(monkeypatch)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.FAST) is row
    assert len(session.statements) >= 1


async def test_fast_tier_strict_when_fallback_disabled(monkeypatch):
    """关掉兜底开关后恢复严格语义：fast 不接受未验证代理（可部署时回退）。"""
    from CONFIG import CONFIG

    monkeypatch.setattr(CONFIG.proxy_health, "fast_fallback_to_warm", False)
    monkeypatch.setattr(CONFIG.proxy_health, "fast_fallback_to_cold", False)
    row = _FakeProxyRow(key="http://cold:2", success_times=0, score=10)
    attempts = CONFIG.proxy_health.pick_attempts
    session = _FakeSession([[row] for _ in range(attempts)])
    _stub_health(monkeypatch)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.FAST) is None


async def test_fast_tier_accepts_hot_proxy(monkeypatch):
    row = _FakeProxyRow(key="http://hot:1")
    session = _FakeSession([[row]])
    _stub_health(
        monkeypatch,
        mapping={
            "http://hot:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=0.95
            )
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.FAST) is row


async def test_fast_tier_rejects_cooling_and_busy(monkeypatch):
    """冷却中 / 在途并发打满的代理不能进 fast 档（fast 仍是严格准入，爬虫默认不用它）。"""
    cooling = _FakeProxyRow(key="http://cooling:1")
    busy = _FakeProxyRow(key="http://busy:1")
    session = _FakeSession([[cooling, busy], [cooling, busy], [cooling, busy]])
    _stub_health(
        monkeypatch,
        mapping={
            "http://cooling:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT,
                ewma_success=1.0,
                cooldown_until=10**12,
            ),
            "http://busy:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            ),
        },
        in_flight={"http://busy:1": 2},
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.FAST) is None


async def test_slow_tier_accepts_cold_proxy(monkeypatch):
    """slow 档允许用 cold 代理做探测（这是把新代理养进 hot 池的唯一入口）。"""
    row = _FakeProxyRow(key="http://cold:2", success_times=0, score=10)
    session = _FakeSession([[row]])
    _stub_health(monkeypatch)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW) is row


async def test_slow_tier_dead_state_is_not_a_gate(monkeypatch):
    """slow 档默认口径（对齐老版本）：``dead`` 只记账不挡人，仍然可取。

    ``dead`` 是健康状态机里的档位（连续失败 18 次），不是 MySQL 的 status；
    老版本只要 ``proxy_tab.status=0`` 就会用。需要严格时开
    ``proxy_health.slow_skip_dead`` / ``slow_skip_cooled_address``。
    """
    row = _FakeProxyRow(key="http://dead:1")
    session = _FakeSession([[row] for _ in range(8)])
    _stub_health(
        monkeypatch,
        mapping={
            "http://dead:1": ProxyHealthRecord(state=ProxyHealthState.DEAD)
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW) is row


async def test_slow_tier_prefers_non_cooling_proxy(monkeypatch):
    """slow 档默认优先规避地址冷却（412/352 保护）：有未冷却候选就不选冷却中的。"""
    cooling = _FakeProxyRow(key="http://cooling:1")
    fresh = _FakeProxyRow(key="http://fresh:1", success_times=0, score=10)
    session = _FakeSession([[cooling, fresh] for _ in range(8)])
    _stub_health(
        monkeypatch,
        mapping={
            "http://cooling:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT,
                ewma_success=1.0,
                cooldown_until=10**12,
            ),
            "http://fresh:1": ProxyHealthRecord(
                state=ProxyHealthState.COLD, ewma_success=0.0
            ),
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW) is fresh


async def test_slow_tier_falls_back_when_all_candidates_cooling(monkeypatch):
    """候选全在冷却时**不能空池**：回退到最快解冻的冷却候选（至少一次优先）。"""
    cooling_a = _FakeProxyRow(key="http://cooling-a:1")
    cooling_b = _FakeProxyRow(key="http://cooling-b:1")
    session = _FakeSession([[cooling_a, cooling_b] for _ in range(8)])
    _stub_health(
        monkeypatch,
        mapping={
            "http://cooling-a:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT,
                ewma_success=1.0,
                cooldown_until=10**12,
            ),
            "http://cooling-b:1": ProxyHealthRecord(
                state=ProxyHealthState.WARM,
                ewma_success=0.5,
                cooldown_until=10**12 - 1,
            ),
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    proxy = await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW)

    assert proxy in (cooling_a, cooling_b)


async def test_slow_tier_prefers_hot_then_warm_then_suspect(monkeypatch):
    """slow 档状态优先序：有 hot 就不取 warm / suspect（2026-12-02 候选排序口径）。"""
    hot = _FakeProxyRow(key="http://hot:1")
    warm = _FakeProxyRow(key="http://warm:1")
    suspect = _FakeProxyRow(key="http://suspect:1")
    session = _FakeSession([[hot, warm, suspect]])
    _stub_health(
        monkeypatch,
        mapping={
            "http://hot:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            ),
            "http://warm:1": ProxyHealthRecord(
                state=ProxyHealthState.WARM, ewma_success=0.5
            ),
            "http://suspect:1": ProxyHealthRecord(
                state=ProxyHealthState.SUSPECT, ewma_success=0.2
            ),
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)
    # 关掉「探活抽签」：本用例只验证严格优先序
    monkeypatch.setattr(CONFIG.proxy_health, "cold_probe_ratio", 0.0)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW) is hot


async def test_slow_tier_refuses_cold_without_explicit_probe(monkeypatch):
    """cold（未验证）默认不进入业务请求：已播种分档集合时直接判空，不再扫描。"""
    cold = _FakeProxyRow(key="http://cold:1", success_times=0, score=10)
    session = _FakeSession([[cold]])
    _stub_health(
        monkeypatch,
        mapping={"http://cold:1": ProxyHealthRecord(state=ProxyHealthState.COLD)},
        # 分档集合里有成员（说明 Redis 已播种），只是该成员已过期
        verified=["http://stale:1"],
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW) is None
    assert session.statements == [], "未开显式探活时不该再去随机扫描 cold 行"


async def test_slow_tier_accepts_cold_when_explicit_probe(monkeypatch):
    """显式探活（allow_cold_probe=True）才允许把 cold 代理带进请求。"""
    cold = _FakeProxyRow(key="http://cold:2", success_times=0, score=10)
    session = _FakeSession([[cold]])
    _stub_health(
        monkeypatch,
        mapping={"http://cold:2": ProxyHealthRecord(state=ProxyHealthState.COLD)},
        verified=["http://stale:1"],
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    proxy = await SQLHelper.select_random_proxy(
        tier=ProxyTier.SLOW, allow_cold_probe=True
    )
    assert proxy is cold


async def test_fast_uses_verified_pool_without_sql_scan(monkeypatch):
    """fast 档优先从已验证分档取样：命中时不走「随机主键起点采样」，省掉两次 MySQL 往返。"""
    row = _FakeProxyRow(key="http://good:1")
    _stub_health(
        monkeypatch,
        mapping={
            "http://good:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=0.99
            )
        },
        verified=["http://good:1"],
    )
    _stub_db_rows(monkeypatch, {"http://good:1": row})
    session = _FakeSession([])
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    proxy = await SQLHelper.select_random_proxy(tier=ProxyTier.FAST)

    assert proxy is row
    assert session.statements == []


async def test_slow_prefers_verified_pool(monkeypatch):
    """slow 档默认（非探测轮）也优先用已验证代理，而不是随机撞冷代理。"""
    import Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver as sql_mod

    row = _FakeProxyRow(key="http://warm:1", success_times=9, score=80)
    _stub_health(
        monkeypatch,
        mapping={
            "http://warm:1": ProxyHealthRecord(
                state=ProxyHealthState.WARM, ewma_success=0.9
            )
        },
        verified=["http://warm:1"],
    )
    _stub_db_rows(monkeypatch, {"http://warm:1": row})
    session = _FakeSession([])
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)
    # 固定抽签结果，避免 15% 的探测概率让用例随机失败
    monkeypatch.setattr(sql_mod.random, "random", lambda: 0.99)

    proxy = await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW)

    assert proxy is row
    assert session.statements == []


async def test_slow_tier_falls_to_warm_when_only_hot_is_excluded(monkeypatch):
    """hot 唯一成员被排除后必须落到 warm（而不是判「无代理」）。

    2026-12-10 现场：hot 只剩 1 条，前缀在 ``grpc:dynamic`` 冷却，gRPC 取代理把它
    排除后，池子必须换 warm 候选；否则同一 key 被取 5 次，GET_DYN 批量 no_exit。
    """
    hot = "http://175.215.148.39:65003"
    warm = "http://8.8.4.4:8080"
    hot_row = _FakeProxyRow(key=hot, success_times=10, score=100)
    warm_row = _FakeProxyRow(key=warm, success_times=9, score=80)
    _stub_health(
        monkeypatch,
        mapping={
            hot: ProxyHealthRecord(state=ProxyHealthState.HOT, ewma_success=1.0),
            warm: ProxyHealthRecord(state=ProxyHealthState.WARM, ewma_success=0.9),
        },
        verified=[hot, warm],
    )
    _stub_db_rows(monkeypatch, {hot: hot_row, warm: warm_row})
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: _FakeSession([]))

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW) is hot_row

    proxy = await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW, exclude={hot})
    assert proxy is warm_row


async def test_verified_pool_stale_member_is_forgotten(monkeypatch):
    """分档集合里有、明细已过期 → 清掉该成员，并回退到随机采样。"""
    forgotten: list[str] = []

    async def _forget(key):
        forgotten.append(key)

    row = _FakeProxyRow(key="http://fallback:1")
    _stub_health(
        monkeypatch,
        mapping={
            "http://fallback:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            )
        },
        verified=["http://stale:1"],
    )
    _stub_db_rows(monkeypatch, {"http://fallback:1": row})
    monkeypatch.setattr(proxy_health_store, "forget_state", _forget, raising=False)
    session = _FakeSession([[row]])
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    proxy = await SQLHelper.select_random_proxy(tier=ProxyTier.FAST)

    # 残留成员会被清掉；分档集合全是残留时会重抽（同一成员多次 SREM 是幂等的）
    assert forgotten and set(forgotten) == {"http://stale:1"}
    assert proxy is row  # 回退到采样后仍能拿到可用代理


async def test_verified_pool_row_gone_in_mysql_is_forgotten(monkeypatch):
    """Redis 说它好、MySQL 里却已不可用（被删 / 被置黑）→ 摘掉，不能返回死代理。

    摘掉后按 ``_resample_left`` 预算重抽；分档集合里只剩这一条脏成员时，
    重抽若干轮后仍为空才判「无候选」。
    """
    forgotten: list[str] = []

    async def _forget(key):
        forgotten.append(key)

    _stub_health(
        monkeypatch,
        mapping={
            "http://gone:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            )
        },
        verified=["http://gone:1"],
    )
    _stub_db_rows(monkeypatch, {})  # 查库查不到
    monkeypatch.setattr(proxy_health_store, "forget_state", _forget, raising=False)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: _FakeSession([]))

    proxy, stats = await SQLHelper.select_random_proxy_detailed(tier=ProxyTier.FAST)

    assert proxy is None
    assert set(forgotten) == {"http://gone:1"}
    assert len(forgotten) > 1, "脏成员应触发重抽（而不是第一次就判无代理）"
    assert stats.stale_member >= 1


async def test_verified_pool_dirty_member_falls_back_to_next_candidate(monkeypatch):
    """Redis 有 / MySQL 无的脏成员 → forget 后换下一条候选，绝不能判「没有可用代理」。

    2026-12-07 现场：hot 集合里唯一成员是自建出口（proxy_tab 里没有这行），
    slow 档每次取代理都在点查处 ``return None``，GET_OTHERS_LOT_DYN 整轮池级失败。
    """
    dirty = "http://host.docker.internal:3128"
    good = _FakeProxyRow(key="http://warm:1")
    forgotten: list[str] = []

    async def _forget(key):
        forgotten.append(key)

    _stub_health(
        monkeypatch,
        mapping={
            dirty: ProxyHealthRecord(state=ProxyHealthState.HOT, ewma_success=1.0),
            "http://warm:1": ProxyHealthRecord(
                state=ProxyHealthState.WARM, ewma_success=0.9
            ),
        },
        verified=[dirty, "http://warm:1"],
    )
    _stub_db_rows(monkeypatch, {"http://warm:1": good})
    monkeypatch.setattr(proxy_health_store, "forget_state", _forget, raising=False)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: _FakeSession([]))

    proxy, stats = await SQLHelper.select_random_proxy_detailed(tier=ProxyTier.SLOW)

    assert proxy is good
    assert forgotten == [dirty]
    assert stats.stale_member == 1
    assert stats.task_excluded == 0


async def test_exclude_skips_failed_proxy(monkeypatch):
    """上次失败的代理必须被排除（fast 档「换代理」靠它生效）。"""
    row = _FakeProxyRow(key="http://bad:1")
    session = _FakeSession([[row], [row], [row]])
    _stub_health(
        monkeypatch,
        mapping={
            "http://bad:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            )
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert (
        await SQLHelper.select_random_proxy(
            tier=ProxyTier.FAST, exclude=frozenset({"http://bad:1"})
        )
        is None
    )


# ---------------------------------------------------------------------------
# 前缀级（网段）判定
# ---------------------------------------------------------------------------

def _prefix_key(ip: str) -> str:
    return proxy_prefix_of(f"http://{ip}:8080")


async def test_same_prefix_cooling_blocks_all_addresses_for_fast(monkeypatch):
    """fast 档：同 /24 内一个代理 412 → 整段冷却，同段其它地址也不能再被选中。"""
    from CONFIG import CONFIG

    sibling_a = _FakeProxyRow(key="http://45.74.31.7:8080")
    sibling_b = _FakeProxyRow(key="http://45.74.31.99:8080")
    attempts = CONFIG.proxy_health.pick_attempts
    session = _FakeSession([[sibling_a, sibling_b] for _ in range(attempts)])
    _stub_health(
        monkeypatch,
        mapping={
            "http://45.74.31.7:8080": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            ),
            "http://45.74.31.99:8080": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            ),
        },
        prefix_records={
            _prefix_key("45.74.31.7"): ProxyPrefixRecord(
                state=ProxyHealthState.QUARANTINE,
                cooldown_until=10**12,
                risk_level=1,
            )
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.FAST) is None


async def test_same_prefix_cooling_does_not_empty_pool_for_slow(monkeypatch):
    """slow 档默认口径：网段冷却只记账，整段冷却时仍从同段返回一条（不空池）。

    前缀冷却继续参与健康记账（``record_failure`` 会给该段降权），但不会把
    「整段冷却」翻译成「没有可用代理」—— 线上 fast 空池的主因之一。
    """
    sibling_a = _FakeProxyRow(key="http://45.74.31.7:8080")
    sibling_b = _FakeProxyRow(key="http://45.74.31.99:8080")
    session = _FakeSession([[sibling_a, sibling_b] for _ in range(8)])
    _stub_health(
        monkeypatch,
        mapping={
            "http://45.74.31.7:8080": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            ),
            "http://45.74.31.99:8080": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            ),
        },
        prefix_records={
            _prefix_key("45.74.31.7"): ProxyPrefixRecord(
                state=ProxyHealthState.QUARANTINE,
                cooldown_until=10**12,
                risk_level=1,
            )
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    proxy = await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW)

    assert proxy in (sibling_a, sibling_b)


async def test_other_prefix_still_selectable_when_one_cools(monkeypatch):
    """整段冷却只影响该段：另一个 /24 的代理照常可选。"""
    cooled = _FakeProxyRow(key="http://45.74.31.7:8080")
    healthy = _FakeProxyRow(key="http://8.8.8.8:8080")
    session = _FakeSession([[cooled, healthy]])
    _stub_health(
        monkeypatch,
        mapping={
            "http://45.74.31.7:8080": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            ),
            "http://8.8.8.8:8080": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            ),
        },
        prefix_records={
            _prefix_key("45.74.31.7"): ProxyPrefixRecord(
                state=ProxyHealthState.QUARANTINE, cooldown_until=10**12
            )
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.FAST) is healthy


async def test_failed_proxy_blocks_its_prefix(monkeypatch):
    """任务内失败过的代理 → 同 /24 的其它地址一并跳过（同段换地址没有意义）。"""
    sibling = _FakeProxyRow(key="http://45.74.31.99:8080")
    session = _FakeSession([[sibling], [sibling], [sibling]])
    _stub_health(
        monkeypatch,
        mapping={
            "http://45.74.31.99:8080": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            )
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert (
        await SQLHelper.select_random_proxy(
            tier=ProxyTier.FAST, exclude=frozenset({"http://45.74.31.7:8080"})
        )
        is None
    )


async def test_prefix_inflight_limit_blocks_segment_for_fast(monkeypatch):
    """fast 档仍遵守段级在途上限（同段在途打满不再加压）。"""
    from CONFIG import CONFIG

    limit = CONFIG.proxy_health.prefix_inflight_limit
    row = _FakeProxyRow(key="http://45.74.31.7:8080")
    session = _FakeSession([[row], [row], [row]])
    _stub_health(
        monkeypatch,
        mapping={
            "http://45.74.31.7:8080": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            )
        },
        prefix_in_flight={_prefix_key("45.74.31.7"): limit},
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.FAST) is None


async def test_verified_pool_respects_prefix_cooling_for_fast(monkeypatch):
    """fast 档的已验证分档取样也要过前缀闸门（hot 里同段整片冷却时不返回）。"""
    row = _FakeProxyRow(key="http://45.74.31.7:8080")
    _stub_health(
        monkeypatch,
        mapping={
            "http://45.74.31.7:8080": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=1.0
            )
        },
        verified=["http://45.74.31.7:8080"],
        prefix_records={
            _prefix_key("45.74.31.7"): ProxyPrefixRecord(
                state=ProxyHealthState.QUARANTINE, cooldown_until=10**12
            )
        },
    )
    _stub_db_rows(monkeypatch, {"http://45.74.31.7:8080": row})
    session = _FakeSession([[row], [row]])
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.FAST) is None


# ---------------------------------------------------------------------------
# slow 档默认口径（对齐老版本 select_proxy("rand")，2026-11-16 代理池故障后）
# ---------------------------------------------------------------------------


async def test_slow_tier_returns_proxy_when_all_health_zero(monkeypatch):
    """线上复现场景：hot 集合里 22/25 条 ewma=0.0 → fast 取不到，slow 必须给代理。"""
    rows = [
        _FakeProxyRow(key=f"http://10.0.0.{i}:8080", success_times=0, score=0)
        for i in range(1, 6)
    ]
    session = _FakeSession([rows for _ in range(8)])
    _stub_health(
        monkeypatch,
        mapping={
            row.computed_proxy_str: ProxyHealthRecord(
                state=ProxyHealthState.COLD, ewma_success=0.0
            )
            for row in rows
        },
    )
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    proxy = await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW)

    assert proxy in rows


async def test_slow_tier_pick_keeps_random_id_start(monkeypatch):
    """slow 档取池同样必须 O(1)：随机主键起点 + 升序 LIMIT，禁止 ORDER BY RAND。"""
    row = _FakeProxyRow(key="http://slow:1", success_times=0, score=0)
    session = _FakeSession([[row]])
    _stub_health(monkeypatch)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert await SQLHelper.select_random_proxy(tier=ProxyTier.SLOW) is row

    compiled = str(
        session.statements[-1].compile(
            dialect=mysql_dialect.dialect(), compile_kwargs={"literal_binds": True}
        )
    )
    assert "ORDER BY proxy_tab.proxy_id" in compiled
    assert "RAND" not in compiled.upper()
    assert "LIMIT" in compiled.upper()
    # 随机主键起点 = 主键范围下界比较，不是全表扫描
    assert "proxy_tab.proxy_id >=" in compiled


async def test_slow_tier_respects_exclude_prefix(monkeypatch):
    """slow 档仍然排除「本任务内失败代理的前缀」：同段换地址不重试。"""
    sibling = _FakeProxyRow(key="http://45.74.31.99:8080")
    session = _FakeSession([[sibling] for _ in range(8)])
    _stub_health(monkeypatch)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(SQLHelper, "async_session", lambda: session)

    assert (
        await SQLHelper.select_random_proxy(
            tier=ProxyTier.SLOW, exclude=frozenset({"http://45.74.31.7:8080"})
        )
        is None
    )


# ---------------------------------------------------------------------------
# 僵尸口径
# ---------------------------------------------------------------------------


def test_zombie_success_times():
    assert ZOMBIE_SUCCESS_TIMES_MAX == 0
    assert is_zombie_success_times(None) is False
    assert is_zombie_success_times(0) is False
    assert is_zombie_success_times(3) is False
    assert is_zombie_success_times(-1) is True


# ---------------------------------------------------------------------------
# 僵尸探活（按原因清理的前置：slow 档小比例重新分类 success_times<0）
# ---------------------------------------------------------------------------


async def test_zombie_probe_only_for_slow_tier(monkeypatch):
    """slow 档按比例取 success_times<0 探活；fast 档永远不取僵尸。"""
    seen: list[bool] = []

    async def _cand(self, start_id: int, limit: int, probe_zombie: bool = False):
        seen.append(probe_zombie)
        return []

    _stub_health(monkeypatch, verified=[])
    monkeypatch.setattr(type(SQLHelper), "_select_candidate_rows", _cand)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    # 0.0：跳过已验证分档取样，并让探活抽签必中（ratio=1.0）
    monkeypatch.setattr(
        "Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver.random.random",
        lambda: 0.0,
    )
    monkeypatch.setattr(CONFIG.proxy_health, "slow_zombie_probe_ratio", 1.0)

    await SQLHelper.select_random_proxy_detailed(tier=ProxyTier.SLOW)
    assert any(seen), f"slow 档未触发僵尸探活：{seen}"

    seen.clear()
    await SQLHelper.select_random_proxy_detailed(tier=ProxyTier.FAST)
    assert seen and not any(seen), f"fast 档不应取僵尸：{seen}"


# ---------------------------------------------------------------------------
# cold 直接取用（业务请求按 cold_probe_ratio 从 MySQL 冷池取，非独立探活）
# ---------------------------------------------------------------------------


async def test_slow_directly_picks_cold_when_probe_enabled(monkeypatch):
    """cold_probe_enabled / allow_cold_probe 打开后，业务请求按比例直接取 cold。

    2026-12-13 生产现场：cold 池 579,934 条（status=0 且 success_times NULL/0）
    一条都没被用过 —— ``select_random_proxy_detailed`` 在「已验证分档取样」命中后
    立即 return，后面按比例掺 cold 的分支永远不可达。这里验证顺序被修正：
    抽签命中时直接从 MySQL 冷池取一条，**优先于**已验证池。
    """
    import Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver as sql_mod

    cold = _FakeProxyRow(key="http://188.95.10.7:8000", success_times=None, score=10)
    warm = _FakeProxyRow(key="http://warm:1", success_times=9, score=80)
    _stub_health(
        monkeypatch,
        mapping={
            "http://warm:1": ProxyHealthRecord(
                state=ProxyHealthState.WARM, ewma_success=0.9
            )
        },
        verified=["http://warm:1"],
    )
    _stub_db_rows(monkeypatch, {"http://warm:1": warm})

    async def _cold_rows(self, start_id: int, limit: int):
        return [cold]

    monkeypatch.setattr(type(SQLHelper), "_select_cold_candidate_rows", _cold_rows)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(sql_mod.random, "random", lambda: 0.0)  # 抽签必中
    sql_mod._cold_pick_quota.reset()

    proxy, stats = await SQLHelper.select_random_proxy_detailed(
        tier=ProxyTier.SLOW, allow_cold_probe=True
    )

    assert proxy is cold, "开 cold 探活时应直接从冷池取，而不是先回已验证池"
    assert stats.fallback_stage == "cold"


async def test_fast_tier_never_directly_picks_cold(monkeypatch):
    """fast 档严格准入不变：即使 allow_cold_probe=True 也不从冷池直接取。"""
    import Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver as sql_mod

    scanned: list[bool] = []

    async def _cold_rows(self, start_id: int, limit: int):
        scanned.append(True)
        return []

    row = _FakeProxyRow(key="http://good:1", success_times=10, score=100)
    _stub_health(
        monkeypatch,
        mapping={
            "http://good:1": ProxyHealthRecord(
                state=ProxyHealthState.HOT, ewma_success=0.99
            )
        },
        verified=["http://good:1"],
    )
    _stub_db_rows(monkeypatch, {"http://good:1": row})
    monkeypatch.setattr(type(SQLHelper), "_select_cold_candidate_rows", _cold_rows)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(sql_mod.random, "random", lambda: 0.0)
    sql_mod._cold_pick_quota.reset()

    proxy, _ = await SQLHelper.select_random_proxy_detailed(
        tier=ProxyTier.FAST, allow_cold_probe=True
    )

    assert proxy is row
    assert scanned == [], "fast 档不得扫描冷池"


async def test_cold_direct_pick_respects_per_minute_limit(monkeypatch):
    """每分钟 cold 取用上限：打满后本次回到已验证池，避免同一批坏代理反复消耗预算。"""
    import Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver as sql_mod

    cold = _FakeProxyRow(key="http://188.95.10.8:8000", success_times=0, score=10)
    warm = _FakeProxyRow(key="http://warm:2", success_times=9, score=80)
    _stub_health(
        monkeypatch,
        mapping={
            "http://warm:2": ProxyHealthRecord(
                state=ProxyHealthState.WARM, ewma_success=0.9
            )
        },
        verified=["http://warm:2"],
    )
    _stub_db_rows(monkeypatch, {"http://warm:2": warm})

    async def _cold_rows(self, start_id: int, limit: int):
        return [cold]

    monkeypatch.setattr(type(SQLHelper), "_select_cold_candidate_rows", _cold_rows)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(sql_mod.random, "random", lambda: 0.0)
    monkeypatch.setattr(CONFIG.proxy_health, "cold_pick_per_minute", 1)
    sql_mod._cold_pick_quota.reset()

    first = await SQLHelper.select_random_proxy(
        tier=ProxyTier.SLOW, allow_cold_probe=True
    )
    second = await SQLHelper.select_random_proxy(
        tier=ProxyTier.SLOW, allow_cold_probe=True
    )

    assert first is cold
    assert second is warm, "分钟配额打满后应回到已验证池"


async def test_cold_direct_pick_skips_cooling_prefix(monkeypatch):
    """冷池行同样要过前缀闸门：网段在风控冷却中时不取，避免刚被风控的段再赌一次。"""
    import Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver as sql_mod

    cold = _FakeProxyRow(key="http://45.74.31.50:8080", success_times=None, score=10)
    cooling_prefix = proxy_prefix_of("http://45.74.31.50:8080")
    _stub_health(
        monkeypatch,
        mapping={},
        verified=[],
        prefix_records={cooling_prefix: ProxyPrefixRecord(cooldown_until=10**12)},
    )

    async def _cold_rows(self, start_id: int, limit: int):
        return [cold]

    async def _no_rows(self, start_id: int, limit: int, probe_zombie: bool = False):
        return []

    monkeypatch.setattr(type(SQLHelper), "_select_cold_candidate_rows", _cold_rows)
    monkeypatch.setattr(type(SQLHelper), "_select_candidate_rows", _no_rows)
    monkeypatch.setattr(SQLHelper, "_get_proxy_id_range", _fake_id_range(2, 100))
    monkeypatch.setattr(sql_mod.random, "random", lambda: 0.0)
    sql_mod._cold_pick_quota.reset()

    assert (
        await SQLHelper.select_random_proxy(
            tier=ProxyTier.SLOW, allow_cold_probe=True
        )
        is None
    )
