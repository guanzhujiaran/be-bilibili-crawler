from Utils.代理.数据库操作.ProxyHealth import (
    ProxyFailureKind,
    proxy_health_store,
)
from Utils.代理.数据库操作.SqlAlcheyObj.ProxyModel import ProxyTab
from Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver import (
    SQLHelper,
    is_local_ipv6_proxy,
    to_proxy_key,
)
from CONFIG import CONFIG
from log.base_log import sql_log

# 代理事件的两个副作用：
# 1. proxy_tab 的 status / score / success_times + 失败原因计数（MySQL 侧可聚合）；
# 2. Redis 健康状态机（连续失败 / EWMA / 冷却），见 ProxyHealth.py。
# available_proxy 表已于 2026-11-10 废弃（取代理改为 MySQL 随机），这里不再写它。
#
# 口径（2026-11-14 起）：**判定看前缀**（IPv6 /64、IPv4 /24），地址级明细只留作日志。
# 自建 IPv6 出口（PROXY_SERVER）不再豁免记账：它是一条固定出口，
# 以前被伪造成 score=10000/success_times=10000，导致永不降权、永不冷却。
# 口径（2026-12-07 起）：自建出口**只记前缀级**（``prefix_only``）—— 它不是
# proxy_tab 成员，地址级 key 在 MySQL 点查不到，写进 hot/warm/suspect 会变成
# 脏成员，取样时把整次取代理误判成「没有可用代理」（见 ``_health_keys``）。
#
# status 语义（2026-11-17 起拆分）：
# - 0    可用；
# - -1   非风控失败（network / response / unknown），由 refresh_proxy 两小时后复位；
# - -412 真正的 B 站风控码（412），不再被网络失败复用；
# - -352 风控挑战（352）。
# 只有风控类失败会写 -412/-352；网络失败写 -1，MySQL 侧因此可直接区分两类失败。

#: 网络 / 响应 / 未知失败写回 MySQL 的 status（不再复用 -412）
NETWORK_FAIL_STATUS = -1


def _pool_proxy_key(proxy_tab: ProxyTab | None) -> str:
    """代理事件的健康明细 key（地址级）。

    自建出口同样返回代理串：它只作**前缀级**健康统计（IPv6 /64、IPv4 /24），
    绝不进地址级分档集合（见 ``_health_keys``）。
    """
    if proxy_tab is None:
        return ""
    return to_proxy_key(proxy_tab.proxy) or ""


def _health_keys(proxy_tab: ProxyTab | None, address_level: bool) -> tuple[str, str]:
    """拆分本次事件要写的 ``(地址级 key, 前缀级 key)``。

    - 池代理：两者都是代理串（地址级明细 / 分档集合 + 前缀级冷却）；
    - 自建出口（``CONFIG.my_ipv6_addr``）/ 非 ``proxy_tab`` 成员：地址级为空，
      只写前缀级。它的地址级 key 在 MySQL 里查不到（``update_to_proxy_list`` 本来就是
      no-op），写进 ``hot`` / ``warm`` / ``suspect`` 会让取样抽到「Redis 有、MySQL 无」
      的脏成员，最终把整次取代理判成「没有可用代理」（2026-12-07 动态爬虫池级失败根因）。
    """
    if proxy_tab is None:
        return "", ""
    key = _pool_proxy_key(proxy_tab)
    if not key:
        return "", ""
    if not proxy_tab.proxy_id:
        # pinned 出口（``pinned_proxy_tab``，proxy_id=0）是「池外的当前出口」：
        # 按既定语义不参与任何池健康记账（前缀 / 地址级都不写）。
        return "", ""
    if address_level and not is_local_ipv6_proxy(key):
        return key, key
    return "", key


async def handle_proxy_succ(
    proxy_tab: ProxyTab | None,
    scope: str | None = None,
    *,
    address_level: bool = True,
):
    """请求成功：分数 +10，status 归零，健康状态回到 hot 并清该 scope 的冷却。

    :param address_level: 是否写地址级健康（明细 + 分档集合 + MySQL 分数）。
        自建出口传 ``False``：只记前缀级，避免把自己写成分档集合里的脏成员。
    """
    if not proxy_tab:
        sql_log.warning("handle_proxy_succ called with None proxy_tab.")
        return
    address_key, prefix_key = _health_keys(proxy_tab, address_level)
    if address_key:
        proxy_tab.status = 0
        await SQLHelper.update_to_proxy_list(proxy_tab, change_score_num=10)
        await proxy_health_store.record_success(address_key, scope=scope)
    elif prefix_key:
        # 自建出口：MySQL 侧没有这行，只记前缀级成功（段级 EWMA / 解冻）
        await proxy_health_store.record_success(
            prefix_key, scope=scope, prefix_only=True
        )


async def handle_proxy_352(
    proxy_tab: ProxyTab | None,
    mark_db_invalid: bool = False,
    scope: str | None = None,
    *,
    address_level: bool = True,
):
    """-352（风控挑战）：按临时状态处理，健康侧按 **(scope, 前缀)** 风控长冷却。

    :param mark_db_invalid: 是否把 ``status=-352`` 写回 MySQL。

        - ``False``（默认，gRPC / HTTP 都已对齐）：352 是**出口风控**而不是「代理坏了」。
          写回 MySQL 会让该代理永久不满足 ``status==0``（候选查询只取 0），
          几轮 352 就能把整个池子打空；这里只在 Redis 健康度上做前缀冷却
          （``ProxyFailureKind.RISK_CONTROL``），代理行本身保持可用。
        - ``True``：沿用 HTTP 通道旧行为（412/352 都置 -352 并等 ``refresh_proxy`` 复位）。
    :param scope: 风控域（如 ``grpc:dynamic``）；None = 全局桶（历史口径）。
    :param address_level: 是否写地址级健康；自建出口传 ``False``（只记前缀冷却）。
    """
    if not proxy_tab:
        sql_log.warning("handle_proxy_352 called with None proxy_tab.")
        return
    address_key, prefix_key = _health_keys(proxy_tab, address_level)
    if address_key and mark_db_invalid:
        proxy_tab.status = -352
        # risk_control 只累加 quarantine_times（观测用），不进入 fail_* 删除计数
        await SQLHelper.update_to_proxy_list(
            proxy_tab, change_score_num=10, kind=ProxyFailureKind.RISK_CONTROL
        )
    if prefix_key:
        await proxy_health_store.record_failure(
            prefix_key,
            ProxyFailureKind.RISK_CONTROL,
            scope=scope,
            prefix_only=not address_key,
        )


async def handle_proxy_412(
    proxy_tab: ProxyTab | None,
    mark_db_invalid: bool | None = None,
    scope: str | None = None,
    *,
    address_level: bool = True,
):
    """-412（安全风控）：按 **(scope, 前缀)** 长冷却（2h→6h→24h）。

    :param mark_db_invalid: 是否把 ``status=-412`` 写回 MySQL。默认取
        ``CONFIG.proxy_health.risk_write_db_status``（默认 False）：412 是出口风控，
        写 status 会让候选查询（``status==0``）在所有接口上一并剔除该代理 ——
        这正是「一个接口风控 → 整条出口不可用」的第二层放大。
    :param scope: 风控域；None = 全局桶（历史口径）。
    :param address_level: 是否写地址级健康；自建出口传 ``False``（只记前缀冷却）。
    """
    if not proxy_tab:
        sql_log.warning("handle_proxy_412 called with None proxy_tab.")
        return
    if mark_db_invalid is None:
        mark_db_invalid = bool(CONFIG.proxy_health.risk_write_db_status)
    address_key, prefix_key = _health_keys(proxy_tab, address_level)
    if address_key and mark_db_invalid:
        proxy_tab.status = -412
        # risk_control 只累加 quarantine_times（观测用），不进入 fail_* 删除计数
        await SQLHelper.update_to_proxy_list(
            proxy_tab, change_score_num=10, kind=ProxyFailureKind.RISK_CONTROL
        )
    if prefix_key:
        await proxy_health_store.record_failure(
            prefix_key,
            ProxyFailureKind.RISK_CONTROL,
            scope=scope,
            prefix_only=not address_key,
        )


async def handle_proxy_request_fail(
    proxy_tab: ProxyTab | None,
    kind: ProxyFailureKind = ProxyFailureKind.NETWORK,
    scope: str | None = None,
    *,
    address_level: bool = True,
):
    """请求失败（连接错误 / 超时 / 407 / 上游响应异常）：扣分 + 按原因记账 + 冷却。

    - status 写 ``-1``（非风控失败），与真正的 B 站风控码 -412 区分开；
    - MySQL 侧按 ``kind`` 累加 ``fail_network_times`` / ``fail_response_times`` /
      ``fail_unknown_times``（窗口内滚动），供清理任务按原因判定；
    - 网络层冷却与风控域无关（``scope`` 只透传给健康状态机）。
    - 自建出口传 ``address_level=False``：只记前缀级冷却，不写地址级分档集合。
    """
    if not proxy_tab:
        sql_log.warning("handle_proxy_request_fail called with None proxy_tab.")
        return
    address_key, prefix_key = _health_keys(proxy_tab, address_level)
    if address_key:
        proxy_tab.status = NETWORK_FAIL_STATUS
        await SQLHelper.update_to_proxy_list(proxy_tab, change_score_num=-10, kind=kind)
    if prefix_key:
        await proxy_health_store.record_failure(
            prefix_key, kind, scope=scope, prefix_only=not address_key
        )


async def handle_proxy_dead(
    proxy_tab: ProxyTab | None,
    scope: str | None = None,
    reason: str = "",
    *,
    address_level: bool = True,
):
    """「该代理已死」：返回体不是 JSON / 空 body（``RequestProxyDeadError``）。

    与 ``handle_proxy_request_fail`` 的区别只在**地址级**健康记账：

    - MySQL 仍写 ``status=-1`` + ``fail_response_times``（复用 RESPONSE 计数列，
      不新增列），让候选查询（``status==0``）立刻摘掉这条代理；
    - Redis 地址级**直接置 dead**（长冷却，默认 6h），不走「累计 18 次才降档」——
      返回垃圾体的代理再放回去重试，只会把执行时间耗在同一个坏出口上；
    - 前缀级仍按 RESPONSE 的正常阈值记账：单条代理返回垃圾不代表整个 /24 坏了。

    :param address_level: 是否写地址级健康（明细 + 分档集合 + MySQL status/分数）。
        自建出口（``CONFIG.my_ipv6_addr``）传 ``False``：它不在 ``proxy_tab`` 里，
        写地址级只会变成「Redis 有、MySQL 无」的脏成员，因此只记前缀级长冷却
        （``prefix_only=True``），并把 ``force_dead`` 关掉（地址级根本不写）。
    """
    if not proxy_tab:
        sql_log.warning("handle_proxy_dead called with None proxy_tab.")
        return
    address_key, prefix_key = _health_keys(proxy_tab, address_level)
    if address_key:
        proxy_tab.status = NETWORK_FAIL_STATUS
        await SQLHelper.update_to_proxy_list(
            proxy_tab, change_score_num=-10, kind=ProxyFailureKind.RESPONSE
        )
    if prefix_key:
        await proxy_health_store.record_failure(
            prefix_key,
            ProxyFailureKind.RESPONSE,
            scope=scope,
            force_dead=bool(address_key),
            prefix_only=not address_key,
        )
        if address_key:
            sql_log.debug(f"代理已摘除（返回体不可用，{reason}）：{address_key}")


async def handle_proxy_unknown_err(
    proxy_tab: ProxyTab | None,
    *,
    address_level: bool = True,
):
    """未知错误：按未知失败处理（status=-1，按 unknown 计数，冷却策略与网络层一致）。

    自建出口传 ``address_level=False``：只记前缀级，不进地址级分档集合。
    """
    if not proxy_tab:
        sql_log.warning("handle_proxy_unknown_err called with None proxy_tab.")
        return
    address_key, prefix_key = _health_keys(proxy_tab, address_level)
    if address_key:
        proxy_tab.status = NETWORK_FAIL_STATUS
        await SQLHelper.update_to_proxy_list(
            proxy_tab, change_score_num=-10, kind=ProxyFailureKind.UNKNOWN
        )
    if prefix_key:
        await proxy_health_store.record_failure(
            prefix_key, ProxyFailureKind.UNKNOWN, prefix_only=not address_key
        )
