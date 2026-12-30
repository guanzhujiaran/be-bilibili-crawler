# -*- coding: utf-8 -*-
# 成功代理：\{'http': 'http://(?!.*(192)) 查找非192本地代理
import asyncio
import base64
import gzip
import json
import os
import random
import time
import uuid
from ssl import SSLError
from typing import Union
from urllib.parse import urlparse
import curl_cffi
import grpc
from exceptiongroup import ExceptionGroup
from google.protobuf.message import DecodeError, EncodeError
from httpx import (
    ProxyError,
    RemoteProtocolError,
    ConnectError,
    ConnectTimeout,
    ReadTimeout,
    ReadError,
    InvalidURL,
    Response,
    WriteError,
    NetworkError,
    HTTPStatusError,
    HTTPError,
)
from python_socks._errors import (
    ProxyConnectionError,
    ProxyTimeoutError,
    ProxyError as SocksProxyError,
)
from socksio import ProtocolError
from CONFIG import CONFIG
from Utils.GrpcUtils.CONST import AppChannels
from Utils.GrpcUtils.GrpcMsgTools import message_to_dict_async, raw_resp_content_2_dict
from Utils.推送.PushMe import PushSubject, a_push_error
from log.base_log import BiliGrpcApi_logger, Voucher352_logger
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    CaptchaServiceUnavailableError,
    CaptchaUnresolvableError,
    GrpcRequestBudgetExhausted,
    MetadataUnavailableError,
    Request352Error,
)
from Service.GrpcModule.Models.GrpcApiBaseModel import MetaDataWrapper
from Utils.GrpcUtils.metadata.device_env import DeviceEnv
from Utils.GrpcUtils.metadata.device_pool import get_pool
from Utils.GrpcUtils.metadata.makeMetaData import (
    make_metadata,
    is_useable_Dalvik,
    gen_trace_id,
)
from Utils.GrpcUtils.极验.极验点击验证码 import geetest_v3_breaker
from Utils.GrpcUtils.极验.models.captcha_models import GaiaRequestIdentity
from Service.GrpcModule.Grpc.Bapi.BiliApi import (
    get_latest_version_builds,
    resource_abtest_abserver,
)
from Service.GrpcModule.Grpc.Bapi.models import LatestVersionBuild
from Service.GrpcModule.Grpc.GrpcProto.bilibili.app.archive.middleware.v1.preload_pb2 import (
    PlayerArgs,
)
from Service.GrpcModule.Grpc.GrpcProto.bilibili.app.dynamic.v2.dynamic_pb2 import (
    Config,
    DynDetailReq,
    DynDetailReply,
    DynDetailsReq,
    DynSpaceReq,
    DynSpaceRsp,
)
from Service.GrpcModule.Grpc.GrpcProto.bilibili.app.dynamic.v2.dynamic_pb2_grpc import (
    DynamicStub,
)
from Utils.数据库.SqlalchemyTool import sqlalchemy_model_2_dict
from Utils.代理.SealedRequests import my_async_httpx
from Utils.代理.数据库操作.ProxyCommOp import get_available_proxy
from Utils.代理.数据库操作.ProxyEvent import (
    NETWORK_FAIL_STATUS,
    handle_proxy_succ,
    handle_proxy_request_fail,
    handle_proxy_352,
    handle_proxy_unknown_err,
)
from Utils.代理.数据库操作.SqlAlcheyObj.ProxyModel import ProxyTab
from Utils.代理.数据库操作.async_proxy_op_alchemy_mysql_ver import (
    SQLHelper,
    to_proxy_key,
)
from Utils.代理.数据库操作.ProxyHealth import (
    ProxyFailureKind,
    proxy_health_store,
    proxy_prefix_of,
)
from Utils.代理.数据库操作.comm import get_scheme_ip_port_form_proxy_dict
from Utils.代理.mdoel.request_context import (
    excluded_proxy_keys,
    note_failed_proxy,
)
from Utils.代理.mdoel.RiskScope import risk_scope_of, scope_label
from Utils.通用.LogAggregator import LogAggregator, LogDecision
from bili_common.core.log_mask import mask_text

ad_extra = "979CD936E441AD18D4DA41A86BACC8168EBE79AA118B33339F80B75C0CD4A1992D36232462A56F4CC7C7E93BFAE33C2EDEA22F19D1DB9C021604DAB304035F8FD09CC00070E1751C322FDA073FE81362163A60D48EF19F79929E98E56202A64E9CC418923EBCC72B8D676AA9423D243CBA9F7F544456356D3F20CC8EF065EB485098B21A7C39249AAA2944F0878CEB6400A58D841A31395E563CC9C9D0EC24F85A956FC3C0BEBBD28A04F20CA973344137F8583324E9EA32FE172917A0F5068F6C711E0EE360CB39DF943E09D7479CDA7584FB8AAECF4207C2AE5CCB652D1B0E445CCF13E1DAC3DFE45D86190945FECFBD82ED8DFE3BC7182313203A9DF1D93BDB0B32F3542EF35D78A806F29C5F1A66D94790E1B3077361C48F0F6C62202E21E7ACB125B18093EA08237831BB23E545610141CEEDC7D7D3F1B2D8AA4E305B91C22C112EF4E12C0C90034FFE36E32304A3926E7AD04BB7A23C3068DBF1DD757C6B43837275DF468FB0AFA297B71A8C9422175EB48877DA262EF6A41351614E89C05AB4E47292E4B405E49BE54E5F0D30D6FBCB8B441433444A8C0E4B37EDF281170B66BA8CDF704CFEBC6C9C8A8AFD9B35B55A716DEF754409DE4300E5F7A609D6EFC5FF10F253513971D6D8F09552184C7ECF6A62358BB3DBF2DA3B2FFFB77A2F8D34E8DADECDAA842A5A4966797C03"


def grpc_error(err):
    status = grpc.StatusCode.UNKNOWN
    details = str(err)
    if isinstance(err, grpc.RpcError):
        status = err.code()
        if err.details():
            details = err.details()
    return status, details


#: gRPC 通道从代理池取代理的最大尝试次数：socks / 无协议的代理在这里被丢弃重取
_GRPC_PROXY_PICK_TRIES = 5

#: 故障态日志聚合：同一「原因」每个窗口只放行 1 条 WARNING，其余降 debug。
#: 2026-12-03 极验不可用时，每条 -352 都会打 2~3 条带完整 body/headers 的 WARNING，
#: 41 分钟 27,567 条（约 700 行/分钟），loguru 的 enqueue 队列跟着涨 —— 日志量本身就是
#: 内存上涨的一部分。这里只做「机制」（按 key 节流），原因分类由调用方给定。
_LOG_AGG = LogAggregator()


def _aggregated(*parts: str) -> LogDecision:
    """按 ``(scope, reason...)`` 聚合的一次判定（间隔取 ``CONFIG.grpc_device``）。"""
    _LOG_AGG.interval = max(1.0, CONFIG.grpc_device.log_aggregate_interval_seconds)
    return _LOG_AGG.hit(*parts)


def _request_ident(grpc_req_message) -> str:
    """取请求里最能定位问题的一个字段（动态 id / rid / uid），不带整个 body。"""
    for attr in ("dynamic_id", "rid", "host_uid"):
        try:
            value = getattr(grpc_req_message, attr, "")
        except Exception:  # noqa: BLE001 —— 只读展示字段，取不到就算了
            continue
        if value:
            return f"{attr}={value}"
    return ""


def _proxy_brief(proxy: ProxyTab | None) -> str:
    """代理的最小可读标识（脱敏，不打印账号密码）。"""
    if proxy is None:
        return "-"
    return mask_text(str(proxy.computed_proxy_str or proxy.proxy))


def _exit_proxy_str(proxy: ProxyTab | None) -> str | None:
    """取出口的单条代理串（http / https 同值）。

    极验 register 必须与触发 -352 的请求**同出口**：换出口等于换了个身份去领挑战，
    服务端直接回 100000。``RequestConf.pinned_proxy`` 的语义就是「一条固定出口」。
    """
    if proxy is None or not isinstance(proxy.proxy, dict):
        return None
    return str(proxy.proxy.get("https") or proxy.proxy.get("http") or "") or None


def _gaia_identity_of(md: MetaDataWrapper | None) -> GaiaRequestIdentity:
    """取出 register 要自证的设备身份（与触发 -352 的 gRPC 请求同源）。

    设备对象（``DeviceEnv``）在时优先用它：指纹 / 会话 / 版本 / 构建号都在设备上，
    metadata 只有 buvid / session_id / guestid / version_name 四个字段。
    """
    device = getattr(md, "device", None)
    return GaiaRequestIdentity(
        buvid=str(getattr(md, "buvid", "") or getattr(device, "buvid", "") or ""),
        fp_local=str(getattr(device, "fp_local", "") or ""),
        fp_remote=str(getattr(device, "fp_remote", "") or ""),
        session_id=str(
            getattr(md, "session_id", "") or getattr(device, "session_id", "") or ""
        ),
        guest_id=str(getattr(md, "guestid", "") or getattr(device, "guest_id", "") or ""),
        ticket=str(getattr(device, "ticket", "") or ""),
        version=str(
            getattr(md, "version_name", "") or getattr(device, "version_name", "") or ""
        ),
        build=str(getattr(device, "build", "") or ""),
        channel=str(getattr(device, "channel", "") or ""),
        device_model=str(getattr(device, "device_model", "") or ""),
        osver=str(getattr(device, "osver", "") or ""),
    )


class BiliGrpc:
    #: 池代理「连不上」计数的衰减窗口（秒）：窗口外的失败不再影响出口决策
    _POOL_FAIL_DECAY_WINDOW = 300
    #: 专线网络层失败时刻（``time.monotonic()``；0 = 从未失败/已过冷却）
    _local_exit_failed_at: float = 0.0

    @property
    def _352_prefer_local_window(self) -> float:
        """-352 之后「专线优先」的时间窗（秒）。

        原先是硬编码 ``30 * 60``：专线出口一旦被 -352 标记，半小时内所有请求都被
        锁在专线上（哪怕池代理已经证明可用），等于把「一个被标记的出口」绑定 30 分钟。
        现在走 ``GRPC_DEVICE__PREFER_LOCAL_352_WINDOW_SECONDS``（0 = 关闭该偏好），
        出口被标记时可以按 env 缩短窗口 / 关掉偏好，无需改代码。
        """
        return max(0.0, float(CONFIG.grpc_device.prefer_local_352_window_seconds))

    @staticmethod
    def _normalize_base_uris(hosts) -> list[str]:
        """入口列表归一化（去空 / 去尾斜杠 / 去重，保序）。"""
        result: list[str] = []
        for raw in hosts or []:
            host = str(raw or "").strip().rstrip("/")
            if host and host not in result:
                result.append(host)
        return result or ["https://app.bilibili.com"]

    def _grpc_urls(self, path: str) -> list[str]:
        """把一个 gRPC 方法路径拼成按优先级排好的入口 URL 列表。"""
        normalized = "/" + path.lstrip("/")
        return [f"{base}{normalized}" for base in self.base_uris]

    async def _handle_grpc_with_host_fallback(
        self,
        path: str,
        grpc_req_message,
        grpc_resp_msg,
        *,
        func_name: str = "",
        **kwargs,
    ):
        """按入口优先级发请求：单条请求固定 host（voucher 绑定 host），整条失败后回退下一个。"""
        urls = self._grpc_urls(path)
        last_error: Exception | None = None
        for index, url in enumerate(urls):
            try:
                return await self.handle_grpc_request(
                    url,
                    grpc_req_message,
                    grpc_resp_msg,
                    func_name=func_name,
                    **kwargs,
                )
            except Exception as err:
                last_error = err
                if index + 1 >= len(urls):
                    raise
                next_url = urls[index + 1]
                decision = _aggregated(
                    "grpc_host",
                    "failover",
                    f"{urlparse(url).netloc}->{urlparse(next_url).netloc}",
                )
                line = (
                    f"gRPC 入口 {urlparse(url).netloc} 请求失败"
                    f"（{type(err).__name__}: {err}），回退到 "
                    f"{urlparse(next_url).netloc} 重试一次：path={path}"
                )
                if decision.allowed:
                    self.grpc_api_any_log.warning(
                        f"event=grpc_host_failover {line} suppressed={decision.suppressed}"
                    )
                else:
                    self.grpc_api_any_log.debug(f"{line}（已在窗口内聚合）")
        if last_error is not None:
            raise last_error
        raise RuntimeError("gRPC 入口列表为空")

    def __init__(self):
        # gRPC 入口按 CONFIG 顺序优先（默认 app.bilibili.com → grpc.biliapi.net 兜底）。
        # 单条请求内固定一个 host（极验 voucher 的 ori 绑定 host），整条失败才回退下一个。
        self.base_uris = self._normalize_base_uris(
            CONFIG.grpc_device.grpc_base_uris
        )
        self.base_uri = self.base_uris[0]
        self.debug_mode = False
        # 池代理连续连接失败计数 / 最后一次失败时刻：免费池对 HTTP/2 经常整片不可用，
        # 连续几条都连不上就该回专线，而不是把每条请求都拖到 30s 超时（见 _decide_use_proxy）
        self._pool_grpc_fail_streak = 0
        self._pool_grpc_fail_ts = 0
        self.metadata_pool_size = 30  # 元数据（headers）池大小
        self.metadata_list = []  # 元数据（headers）池大小列表
        self.queue_num = 0
        self.my_proxy_addr = CONFIG.my_ipv6_addr
        self.grpc_api_any_log = BiliGrpcApi_logger
        # 版本号根据 ```https://app.bilibili.com/x/v2/version?mobi_app=android```这个api获取
        self.version_name_build_list: list[LatestVersionBuild] = [
            LatestVersionBuild(**x)
            for x in [
                {"build": 8000200, "version": "8.0.0"},
                {"build": 7810200, "version": "7.81.0"},
                {"build": 7800300, "version": "7.80.0"},
                {"build": 7790400, "version": "7.79.0"},
                {"build": 7780300, "version": "7.78.0"},
                {"build": 7770300, "version": "7.77.0"},
                {"build": 7760700, "version": "7.76.0"},
                {"build": 7750300, "version": "7.75.0"},
                {"build": 7740200, "version": "7.74.0"},
                {"build": 7730300, "version": "7.73.0"},
                {"build": 7720200, "version": "7.72.0"},
                {"build": 7710300, "version": "7.71.0"},
            ]
        ]
        try:
            self.version_name_build_list: list[LatestVersionBuild] = (
                get_latest_version_builds()[:70]
            )  # 获取最新的build
        except Exception as e:
            self.grpc_api_any_log.exception(e)
        # 安装包渠道列表：与 makeMetaData 共用同一渠道池，随机取用
        self.channel_list = list(AppChannels)
        with open(
            os.path.join(
                CONFIG.root_dir,
                "Utils/GrpcUtils/user-agents_dalvik_application_2-1.json",
            ),
            "r",
            encoding="utf-8",
        ) as f:
            self.Dalvik_list = json.loads(f.read())
            self.Dalvik_list = list(
                filter(
                    lambda x: (
                        "Dalvik/2.1.0" in x
                        and "[ip:" not in x
                        and "AppleWebKit" not in x
                    ),
                    self.Dalvik_list,
                )
            )
        self.brand_list = [
            "Xiaomi",
            "Huawei",
            "Samsung",
            "Vivo",
            "Oppo",
            "Oneplus",
            "Meizu",
            "Nubia",
            "Sony",
            "Zte",
            "Honor",
            "Lenovo",
            "Lg",
            "Blu",
            "Asus",
            "Panasonic",
            "Htc",
            "Nokia",
            "Motorola",
            "Realme",
            "Alcatel",
            "BlackBerry",
        ]
        self.channel = None
        self.proxy: ProxyTab | None = None

        self.timeout = 30
        self.latest_352_ts = 0
        self._local_exit_failed_at = 0.0

    @property
    def proxy_id(self):
        return self.proxy.proxy_id if self.proxy else 0

    # region 准备工作
    async def _prepare_channel_proxy(self):
        proxy = self.proxy
        channel = self.channel
        if not channel:
            proxy, channel = await self._get_random_channel(is_need_channel=True)
            if proxy is None:
                blocked = await self._local_exit_blocked_reason()
                detail = f"，{blocked}" if blocked else ""
                raise GrpcRequestBudgetExhausted(
                    f"无可用出口（池无 gRPC 代理{detail}）",
                    reason="no_exit",
                )
        return proxy, channel

    async def _get_random_channel(
        self,
        is_need_channel: bool = False,
        is_use_available_proxy: bool = False,
        scope: str | None = None,
    ) -> tuple[ProxyTab | None, grpc.aio.Channel | None]:
        # 档位跟随当前爬虫上下文（is_use_available_proxy 已废弃为死参数：
        # 「是否用探测档」由 CrawlerConfig.proxy_tier / RequestConf.tier 决定）
        proxy_tab = await self._pick_pool_proxy_for_grpc(scope)
        if proxy_tab is None:
            # 池里没有 gRPC 可用的 http/https 代理：回退本地 ipv6 代理（它不是池成员，
            # 不参与打分），不能让 proxy 为 None —— 下面的 using_proxy 会直接取 proxy.proxy。
            # 但专线本任务内已失败 / 前缀正在隔离时**不**回退：这正是 captcha 换出口
            # 要绕开的出口，返回 None 由调用方快速失败（否则还会带着坏出口重试）。
            blocked = await self._local_exit_blocked_reason(scope)
            if blocked:
                self.grpc_api_any_log.debug(
                    f"池无可用 gRPC 代理且专线不可用（{blocked}），不回退专线"
                )
                return None, None
            proxy_tab = self._local_exit_proxy_tab()
        channel = None
        if is_need_channel:
            channel = grpc.aio.secure_channel(
                f"{urlparse(self.base_uri).netloc}:443",
                grpc.ssl_channel_credentials(),
                options=[],
                # FIRERPA 真机抓包：grpc-encoding: gzip 且请求体确实压缩。
                # 与 make_metadata 里手写的 grpc-encoding 保持一致。
                compression=grpc.Compression.Gzip,
            )  # Connect to the gRPC server
        return proxy_tab, channel

    def _local_exit_proxy_tab(self) -> ProxyTab:
        """专线（自建出口）的代理行：它不是池成员，score / success_times 如实填 0。

        以前伪造成 10000（等于宣称「历史表现完美」），配合健康度豁免就是永不降权、
        永不冷却；它的健康度按 /64 前缀记账（见 ``ProxyHealth.proxy_prefix_of``）。
        """
        return ProxyTab(
            **{
                "proxy_id": 1,
                "proxy": CONFIG.custom_proxy,
                "status": 0,
                "update_ts": 0,
                "score": 0,
                "add_ts": 0,
                "success_times": 0,
                "zhihu_status": 0,
                "computed_proxy_str": CONFIG.my_ipv6_addr,
            }
        )

    def _local_exit_proxy_key(self) -> str:
        """专线的代理串（与 ``proxy_tab.computed_proxy_str`` 同口径）。"""
        return to_proxy_key(CONFIG.custom_proxy) or (CONFIG.my_ipv6_addr or "").strip()

    def _is_local_exit_proxy(self, proxy: ProxyTab | None) -> bool:
        """本次用的出口是不是专线（自建出口）。"""
        return bool(proxy) and (
            get_scheme_ip_port_form_proxy_dict(proxy.proxy) == self.my_proxy_addr
        )

    @staticmethod
    def _grpc_proxy_allows(proxy_tab: ProxyTab | None) -> bool:
        """该代理行能否承载 gRPC（HTTP/2 + TLS）。

        gRPC 必须经 http CONNECT 隧道，socks4 / socks5 / 无协议的明文代理一定失败，
        因此只看协议：``proxy`` 字典里的每个地址都必须以允许的 scheme 开头
        （默认 ``http://`` / ``https://``，见 ``CONFIG.grpc_device.grpc_proxy_schemes``）。
        """
        if proxy_tab is None:
            return False
        allowed = tuple(
            f"{scheme.strip().lower().rstrip(':/')}://"
            for scheme in CONFIG.grpc_device.grpc_proxy_schemes
            if scheme and scheme.strip()
        )
        if not allowed:
            return True
        proxy = proxy_tab.proxy
        if not isinstance(proxy, dict) or not proxy:
            return False
        values = [
            str(value).strip()
            for value in proxy.values()
            if isinstance(value, str) and str(value).strip()
        ]
        if not values:
            return False
        return all(value.lower().startswith(allowed) for value in values)

    async def _pick_pool_proxy_for_grpc(
        self, scope: str | None = None
    ) -> ProxyTab | None:
        """从代理池取一条 **gRPC 可用、且出口未被隔离** 的代理。

        取到不合协议的行的处理见 :meth:`_grpc_proxy_allows`；此外还要跳过：

        - **本任务内已失败**的代理（``excluded_proxy_keys``）：换出口必须真的换，
          不能原地重取刚失败的那一条；
        - 在**当前 gRPC 风控域**处于冷却 / 隔离的前缀：captcha 明确不下发挑战
          （``gaia_register no_geetest``）时会对该前缀做短期隔离，同段换地址没有意义。

        取不到返回 None，由调用方回退专线。
        """
        skipped: list[str] = []
        seen: set[str] = set()
        # 本任务失败的出口 + 本轮已丢弃的候选：每丢一条就并进排除集，下一次取代理
        # 才会真正换候选。否则状态优先序「hot 先行」会把同一条 hot 代理反复取回来
        # （唯一 hot 前缀被隔离时 5 次尝试全是它，warm 永远轮不到），最终误判
        # 「无可用出口」——2026-12-10 GET_DYN 批量 no_exit 的根因。
        excluded = set(excluded_proxy_keys())
        for _ in range(max(1, _GRPC_PROXY_PICK_TRIES)):
            proxy_tab, _ = await get_available_proxy(exclude=excluded)
            if proxy_tab is None:
                break
            key = to_proxy_key(proxy_tab.proxy) or str(proxy_tab.proxy)
            if key in seen:
                continue
            seen.add(key)
            if not self._grpc_proxy_allows(proxy_tab):
                skipped.append(key)
                excluded.add(key)
                self.grpc_api_any_log.debug(
                    f"池代理 {mask_text(key)} 协议不被 gRPC 支持"
                    f"（允许 {CONFIG.grpc_device.grpc_proxy_schemes}），丢弃重取"
                )
                continue
            if key in excluded:
                skipped.append(key)
                self.grpc_api_any_log.debug(
                    f"池代理 {mask_text(key)} 本任务内已失败，丢弃重取"
                )
                continue
            prefix = proxy_prefix_of(key)
            if prefix:
                try:
                    cooling = await proxy_health_store.is_prefix_cooling(prefix, scope)
                except Exception as e:  # noqa: BLE001 读冷却失败不能挡住取代理
                    self.grpc_api_any_log.debug(
                        f"读取池代理前缀冷却失败：{type(e).__name__} {e}"
                    )
                    cooling = False
                if cooling:
                    skipped.append(key)
                    excluded.add(key)
                    self.grpc_api_any_log.debug(
                        f"池代理 {mask_text(key)} 所在前缀 {prefix} 在风控域 "
                        f"{scope_label(scope)} 处于隔离，丢弃重取"
                    )
                    continue
            return proxy_tab
        if skipped:
            decision = _aggregated("grpc_pool_proxy", "no_http_proxy")
            if decision.allowed:
                self.grpc_api_any_log.warning(
                    f"代理池连续 {len(skipped)} 条都不可用于 gRPC（协议 / 本任务失败 / "
                    f"前缀隔离），回退专线"
                    f"（已跳过：{mask_text('、'.join(skipped[:5]))}）"
                    f" suppressed={decision.suppressed}"
                )
            else:
                self.grpc_api_any_log.debug(
                    f"代理池无可用 gRPC 代理，回退专线（已在窗口内聚合，"
                    f"key={mask_text('、'.join(skipped[:3]))}）"
                )
        return None

    # endregion

    # region metadata 池（配额 / 建链）
    def _release_metadata_quota(self) -> None:
        """归还一个 metadata 配额（``queue_num`` 只统计「在用 / 在途」的 metadata）。"""
        self.queue_num = max(0, self.queue_num - 1)

    def _take_reusable_metadata(self) -> MetaDataWrapper | None:
        """从缓存池取一条可复用的 metadata；过期 / 超次数的顺手回收配额。"""
        while self.metadata_list:
            metadata = random.choice(self.metadata_list)
            if metadata.is_need_delete:
                self.metadata_list.remove(metadata)
                self._release_metadata_quota()
                continue
            return metadata
        return None

    async def _reserve_metadata_slot(self) -> MetaDataWrapper | None:
        """占一个 metadata 配额；池里有可复用的就直接返回它。

        返回 ``None`` 表示「配额已占、需要自己新建」：调用方 **必须** 在失败时归还
        （``_release_metadata_quota``），否则 ``queue_num`` 只增不减，最终所有请求
        都卡在「池满且无可用 metadata」的等待里（2026-12-03 事故的内存 / 卡死形态）。

        等待空位有硬超时：原来是 ``while 1 + sleep(1)``，池子被泄漏的配额占满时
        请求既不会成功也不会失败，worker 并发额度被慢慢吃光。
        """
        wait_timeout = max(1.0, CONFIG.grpc_device.metadata_wait_timeout_seconds)
        deadline = time.monotonic() + wait_timeout
        while True:
            if self.queue_num < self.metadata_pool_size:
                self.queue_num += 1
                return None
            metadata = self._take_reusable_metadata()
            if metadata is not None:
                return metadata
            if self.queue_num <= 0:
                # 池里没有任何 metadata、也没有在途的：占一个配额自己建
                self.queue_num += 1
                return None
            if time.monotonic() >= deadline:
                raise MetadataUnavailableError(
                    f"metadata 池等待空位超时（{wait_timeout:.0f}s）："
                    f"queue_num={self.queue_num} cache={len(self.metadata_list)} "
                    f"pool_size={self.metadata_pool_size}",
                    reason="pool_wait_timeout",
                    waited_seconds=wait_timeout,
                )
            await asyncio.sleep(1)

    async def _build_metadata(self, proxy) -> MetaDataWrapper:
        """新建一台 metadata（buvid / ticket / abserver），带有限尝试与总时长预算。

        历史实现是 ``while 1`` + ticket 缺失就 ``sleep(30)`` 无限重试：
        验证码 / ticket 服务故障时请求既不返回也不报错，配额与设备对象一起堆积。
        """
        max_attempts = max(1, CONFIG.grpc_device.metadata_build_max_attempts)
        budget = max(1.0, CONFIG.grpc_device.metadata_build_timeout_seconds)
        deadline = time.monotonic() + budget
        last_error = ""
        attempt = 0
        while attempt < max_attempts:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                last_error = last_error or "建链总时长预算耗尽"
                break
            attempt += 1
            brand = random.choice(self.brand_list)
            Dalvik = random.choice(self.Dalvik_list)
            while not is_useable_Dalvik(Dalvik):
                Dalvik = random.choice(self.Dalvik_list)
            version_name_build: LatestVersionBuild = random.choice(
                self.version_name_build_list
            )
            version_name = version_name_build.version
            build = version_name_build.build
            channel = random.choice(self.channel_list)
            # 设备池：优先复用池里已有的设备（保留其 buvid/指纹/region），没有就新建。
            # Redis 异常/超时不让爬取挂住：降级为本次新建一台
            try:
                device = await asyncio.wait_for(
                    get_pool().acquire(
                        brand=brand,
                        Dalvik=Dalvik,
                        version_name=version_name,
                        build=build,
                        channel=channel,
                    ),
                    timeout=10,
                )
            except Exception as pool_err:
                decision = _aggregated("metadata_pool", "acquire_failed")
                line = (
                    f"设备池取设备失败（降级为新建）："
                    f"{type(pool_err).__name__} {pool_err}"
                )
                if decision.allowed:
                    self.grpc_api_any_log.warning(
                        f"{line} suppressed={decision.suppressed}"
                    )
                else:
                    self.grpc_api_any_log.debug(f"{line}（已在窗口内聚合）")
                device = None
            try:
                # 建链本身也必须受预算约束：make_metadata 内部是多段网络往返
                # （buvid / ticket / unidbg），无上限时一次卡死就能顶穿整个请求预算。
                md, ticket_resp, metadat_basic_info = await asyncio.wait_for(
                    make_metadata(
                        "",
                        brand=brand,
                        Dalvik=Dalvik,
                        version_name=version_name,
                        build=build,
                        channel=channel,
                        proxy=proxy,
                        device=device,
                    ),
                    timeout=max(1.0, deadline - time.monotonic()),
                )
            except Exception as build_err:
                # 建链链路（unidbg / ticket / abserver）自身异常：算一次失败的尝试，
                # 由上面的次数 / 时长预算收敛，不再把异常直接抛给业务请求。
                last_error = f"{type(build_err).__name__}: {build_err}"
                decision = _aggregated("metadata_build", "make_metadata_error")
                if decision.allowed:
                    self.grpc_api_any_log.warning(
                        f"建链失败（make_metadata，第 {attempt}/{max_attempts} 次）："
                        f"{last_error} suppressed={decision.suppressed}"
                    )
                else:
                    self.grpc_api_any_log.debug(
                        f"建链失败（make_metadata，已在窗口内聚合）：{last_error}"
                    )
                backoff = min(10.0, max(0.0, deadline - time.monotonic()))
                if backoff > 0:
                    await asyncio.sleep(backoff)
                continue
            session_id = uuid.uuid4().hex[0:8]
            md_dict = dict(md)
            if not md_dict.get("x-bili-ticket"):
                last_error = "x-bili-ticket 缺失"
                decision = _aggregated("metadata_build", "no_ticket")
                if decision.allowed:
                    self.grpc_api_any_log.warning(
                        f"bili-ticket 获取失败，将重建 metadata："
                        f"第 {attempt}/{max_attempts} 次，buvid={metadat_basic_info.buvid} "
                        f"proxy={_proxy_brief(None)} suppressed={decision.suppressed}"
                    )
                else:
                    self.grpc_api_any_log.debug(
                        f"bili-ticket 获取失败（已在窗口内聚合）：buvid="
                        f"{metadat_basic_info.buvid} 第 {attempt}/{max_attempts} 次"
                    )
                # 退避但不超过剩余预算：不再无条件 sleep 30s 无限重试
                backoff = min(30.0, max(0.0, deadline - time.monotonic()))
                if backoff > 0:
                    await asyncio.sleep(backoff)
                continue
            try:
                await resource_abtest_abserver(
                    buvid=metadat_basic_info.buvid,
                    fp_local=metadat_basic_info.fp_local,
                    fp_remote=metadat_basic_info.fp_remote,
                    session_id=session_id,
                    guestid=metadat_basic_info.guestid,
                    app_version_name=metadat_basic_info.app_version_name,
                    model=metadat_basic_info.model,
                    app_build=metadat_basic_info.app_build,
                    channel=metadat_basic_info.channel,
                    osver=metadat_basic_info.osver,
                    ticket=metadat_basic_info.ticket,
                    brand=metadat_basic_info.brand,
                )
                self.grpc_api_any_log.debug(
                    f"激活metadata成功！buvid={metadat_basic_info.buvid}"
                )
            except Exception as activate_err:
                decision = _aggregated("metadata_build", "activate_abserver_error")
                line = (
                    f"激活metadata失败："
                    f"{type(activate_err).__name__}: {activate_err}"
                )
                if decision.allowed:
                    self.grpc_api_any_log.warning(
                        f"{line} suppressed={decision.suppressed}"
                    )
                else:
                    self.grpc_api_any_log.debug(f"{line}（已在窗口内聚合）")
            metadata = MetaDataWrapper(
                md=md,
                buvid=metadat_basic_info.buvid,
                expire_ts=ticket_resp.created_at + ticket_resp.ttl,
                version_name=version_name,
                session_id=session_id,
                guestid=metadat_basic_info.guestid,
                device=metadat_basic_info.device,
            )
            self.metadata_list.append(metadata)
            # 回写设备：本次请求可能让它学到了新的 region 等信息（失败不影响主流程）。
            # 池取设备失败会降级为 make_metadata 内部新建（device is None），此时回写的是
            # 「本次实际使用的那台设备」（metadat_basic_info.device），下次仍能从池里复用，
            # 绝不能拿 None 去 save（历史日志：AttributeError 'NoneType' ... 'buvid'）。
            write_back_device = device or metadat_basic_info.device
            if isinstance(write_back_device, DeviceEnv):
                try:
                    await asyncio.wait_for(
                        get_pool().save(write_back_device), timeout=10
                    )
                except Exception as pool_err:
                    decision = _aggregated("metadata_pool", "save_failed")
                    line = f"设备池回写失败：{type(pool_err).__name__} {pool_err}"
                    if decision.allowed:
                        self.grpc_api_any_log.warning(
                            f"{line} suppressed={decision.suppressed}"
                        )
                    else:
                        self.grpc_api_any_log.debug(f"{line}（已在窗口内聚合）")
            return metadata
        raise MetadataUnavailableError(
            f"新建 metadata 失败（{attempt}/{max_attempts} 次，预算 {budget:.0f}s）：{last_error}",
            reason="build_failed",
        )

    async def metadata_productor(self, proxy) -> MetaDataWrapper:
        """
        metadata生产者
        :param proxy:
        :return:
        """
        metadata = await self._reserve_metadata_slot()
        if metadata is not None:
            return metadata
        try:
            return await self._build_metadata(proxy)
        except BaseException:
            # 配额是「正在使用中」的计数：建不出来就必须还回去，
            # 否则故障态下 queue_num 只增不减，最终把整个池子锁死。
            self._release_metadata_quota()
            raise

    # endregion

    # region 出口决策（专线 / 代理池）
    async def _local_exit_blocked_reason(self, scope: str | None = None) -> str:
        """专线为什么不能用于本次请求（``""`` = 可用）。

        - 专线前缀在**当前 gRPC 风控域**处于风控冷却（412/352 记在 /64 上）→ 冷却期内不用；
          风控冷却优先级高于网络失败冷却；
        - 专线网络层失败后在 ``local_exit_fail_cooldown_seconds`` 冷却期内 → 快速失败并带剩余
          秒数；到期自动恢复使用专线（不再按「本任务内已失败」永久排除）；
        - 0 = 关闭网络失败冷却，立即重试。
        """
        proxy_key = self._local_exit_proxy_key()
        if not proxy_key:
            return "专线未配置（CONFIG.my_ipv6_addr 为空）"
        prefix = proxy_prefix_of(proxy_key)
        if prefix:
            try:
                if await proxy_health_store.is_prefix_cooling(prefix, scope):
                    return (
                        f"专线前缀 {prefix} 在风控域 {scope_label(scope)} 处于风控冷却"
                    )
            except Exception as e:  # noqa: BLE001 读冷却失败不能挡住业务请求
                self.grpc_api_any_log.debug(
                    f"读取专线前缀冷却状态失败：{type(e).__name__} {e}"
                )
        cooldown = max(
            0, int(CONFIG.grpc_device.local_exit_fail_cooldown_seconds)
        )
        failed_at = self._local_exit_failed_at
        if cooldown > 0 and failed_at > 0:
            remain = cooldown - (time.monotonic() - failed_at)
            if remain > 0:
                return f"专线失败冷却中（剩余 {int(remain)}s）"
        return ""

    async def _decide_use_proxy(
        self,
        *,
        force_proxy: bool,
        validate_token: str,
        ipv6_proxy_weights: int,
        real_proxy_weights: int,
        scope: str | None = None,
        force_exit: bool | None = None,
    ) -> bool:
        """本次请求走代理池（True）还是专线（False）。

        优先级（2026-11-16 修正：原实现里「最近 30 分钟有 352」先置 False，
        紧接着又被一句 ``if 最近 30 分钟有 352: proxy_flag = True`` 覆盖，
        结果 352 之后 30 分钟内**专线被排除**、请求全部降级到免费代理池，
        每条请求都等到 300s 超时，补数零产出）：

        1. ``debug_mode`` → 专线；``force_proxy`` → 代理池；
           ``force_exit`` 非 None → 直接用调用方指定的一侧（极验连续失败后的换出口重试）；
        2. 最近 ``prefer_local_352_window_seconds`` 内有 -352 → **专线优先**
           （-352 是出口风控，正确处置是换设备 + 收敛出口，把请求甩给免费池
           只是把每条请求都拖到超时；窗口可配，0 = 关闭该偏好）；
        3. 池代理连续连不上（免费池对 HTTP/2 整片不可用）→ 专线；
        4. 已经拿到 ``x-bili-gaia-vtoken`` → 继续专线（换出口等于重新挑战）；
        5. 其余按历史权重随机；``ipv6_proxy_weights`` 只影响这一步的随机，
           **不再覆盖**上面的 352 / 池不可用决策；
        6. 选定专线后仍要过闸门（前缀冷却 / 本任务内已失败）才允许降级到池。
        """
        if self.debug_mode:
            return False
        if force_proxy:
            return True
        if force_exit is not None:
            # 极验链路连续失败后的「换出口再试」：明确指定这一轮走哪一侧，
            # 不再参与下面的权重 / 偏好判断（只换出口，不换设备）。
            return force_exit
        window = self._352_prefer_local_window
        recent_352 = window > 0 and int(time.time()) - self.latest_352_ts <= window
        if recent_352:
            proxy_flag = False
            self.grpc_api_any_log.debug(
                f"最近 {window:.0f}s 内出现过 -352，本次优先专线"
                f"（剩余 {window - (int(time.time()) - self.latest_352_ts):.0f}s）"
            )
        elif self._pool_grpc_pinned():
            proxy_flag = False
            decision = _aggregated("grpc_pool_proxy", "pinned_to_local")
            if decision.allowed:
                self.grpc_api_any_log.warning(
                    f"gRPC 池代理连续 {self._pool_grpc_fail_streak} 次连不上"
                    f"（阈值 {CONFIG.grpc_device.pool_fail_streak_to_local}），本次改用专线"
                    f" suppressed={decision.suppressed}"
                )
            else:
                self.grpc_api_any_log.debug(
                    f"gRPC 池代理连不上，仍走专线（已在窗口内聚合，"
                    f"streak={self._pool_grpc_fail_streak}）"
                )
        elif validate_token:
            # 手上已有有效的 gaia token：继续用同一出口，换出口等于重新被挑战
            proxy_flag = False
        else:
            proxy_flag = random.choices(
                [True, False],
                weights=[
                    real_proxy_weights if real_proxy_weights >= 0 else 0,
                    ipv6_proxy_weights * 2 if ipv6_proxy_weights >= 0 else 0,
                ],
                k=1,
            )[0]  # True 用真实代理池，False 用专线
        if proxy_flag:
            return True
        blocked = await self._local_exit_blocked_reason(scope)
        if blocked:
            # 按「原因」聚合：冷却时间随秒数变化，去掉括号内剩余秒数保持稳定的聚合 key
            reason_key = blocked.split("（", 1)[0]
            decision = _aggregated("grpc_local_exit", reason_key)
            if decision.allowed:
                self.grpc_api_any_log.warning(
                    f"专线不可用（{blocked}），本次降级到 gRPC 代理池"
                    f" suppressed={decision.suppressed}"
                )
            else:
                self.grpc_api_any_log.debug(
                    f"专线不可用（{blocked}），降级到 gRPC 代理池（已在窗口内聚合）"
                )
            return True
        return False

    async def _note_captcha_no_geetest(self, exit_key: str, scope: str) -> int:
        """captcha 硬拒绝（``code=0`` 但不下发挑战）：对出口前缀做**阶梯**隔离。

        这是**唯一**会把出口判定成「无法通过 captcha 解除风控」的信号：

        - 只有 ``code=0`` 且 ``data.geetest`` 为空才触发（服务端明确不给挑战）；
        - 网络超时 / 抖动不触发（仍按原逻辑重试），也不推进 412/352 的风控阶梯；
        - 冷却按该前缀累计命中次数走 ``captcha_unresolvable_cooldown_ladder``
          （默认 30 → 60 → 120 分钟）；
        - 单出口命中**不剔除设备**：设备是否被咬死由
          ``_note_captcha_unresolvable_device`` 按「不同出口前缀数」判定。

        返回隔离到期时间（0 = 没做隔离），便于调用方/日志核对。
        """
        key = (exit_key or "").strip()
        if not key:
            return 0
        isolation = await proxy_health_store.cool_prefix_for_captcha(
            key,
            scope=scope,
            cooldown_ladder=CONFIG.grpc_device.captcha_unresolvable_cooldown_ladder,
        )
        self.grpc_api_any_log.warning(
            f"event=grpc_captcha_exit_cooled exit={mask_text(key)} "
            f"prefix={isolation.prefix or '-'} scope={scope_label(scope)} "
            f"hits={isolation.hits} cooldown={isolation.cooldown}s "
            f"until={isolation.until}（captcha_unresolvable：该出口无法通过 captcha "
            f"解除风控，按命中次数阶梯隔离；不剔除设备、不推进风控阶梯）"
        )
        return isolation.until

    async def _note_captcha_unresolvable_device(
        self, md: MetaDataWrapper | None, proxy: ProxyTab | None
    ) -> bool:
        """captcha 硬拒绝的设备维度记账：**多出口前缀命中**才判定设备被咬死。

        - 单个前缀命中只冷却出口（由 ``_note_captcha_no_geetest`` 负责），设备保留；
        - 同一设备累计在 ``captcha_unresolvable_device_prefix_limit``（默认 2）个
          不同出口前缀收到 no_geetest → 设备身份被咬死，从设备池剔除并摘掉当前
          metadata（下一次请求会重建）；返回是否已剔除。
        """
        device = getattr(md, "device", None) if md else None
        if not device:
            return False
        prefix = proxy_prefix_of(to_proxy_key(proxy.proxy)) if proxy else ""
        try:
            dropped = await asyncio.wait_for(
                get_pool().note_prefix_risk(
                    device,
                    prefix,
                    max_prefixes=CONFIG.grpc_device.captcha_unresolvable_device_prefix_limit,
                    ttl=CONFIG.grpc_device.risk_ttl_seconds,
                    kind="captcha_unresolvable",
                ),
                timeout=10,
            )
        except Exception as pool_err:  # noqa: BLE001 设备池故障不能拖垮请求
            self.grpc_api_any_log.error(
                f"设备池 captcha_unresolvable 记账失败："
                f"{type(pool_err).__name__} {pool_err}"
            )
            return False
        if not dropped:
            self.grpc_api_any_log.debug(
                f"设备 {md.buvid} 在出口前缀 {prefix} 收到 captcha 硬拒绝，"
                f"仅冷却该前缀，设备保留"
            )
            return False
        # 设备被咬死：把当前 metadata 从缓存池摘掉（配额归还），下一次重建新设备
        if md in self.metadata_list:
            self.metadata_list.remove(md)
            self._release_metadata_quota()
        self.grpc_api_any_log.warning(
            f"event=grpc_captcha_device_burned buvid={md.buvid} prefix={prefix or '-'} "
            f"—— 设备已在多个不同出口前缀收到 captcha 硬拒绝（no_geetest），"
            f"判定身份被咬死：已从设备池剔除并摘掉当前 metadata"
        )
        return True

    # region 池代理可用性（gRPC 通道口径）
    def _note_pool_grpc_fail(self) -> None:
        """记一次「池代理连不上」（只统计连接层失败，352 不算）。"""
        self._pool_grpc_fail_streak += 1
        self._pool_grpc_fail_ts = int(time.time())

    def _note_pool_grpc_ok(self) -> None:
        """池代理成功一次：说明池子对 gRPC 还能用，清空连不上计数。"""
        self._pool_grpc_fail_streak = 0
        self._pool_grpc_fail_ts = 0

    def _pool_grpc_pinned(self) -> bool:
        """池代理是否已被判定「对 gRPC 不可用」（连续失败超阈值，且未超出衰减窗口）。

        为什么需要：免费池默认权重是 1000:2，少数几条坏代理不会改变随机结果；
        一旦整片不可用，每条请求都要等满 30s 超时（线上补数零产出就是这么来的）。
        这里按「连续失败」快速切到专线，成功后或窗口过期自动回到原口径。
        """
        threshold = max(1, CONFIG.grpc_device.pool_fail_streak_to_local)
        if self._pool_grpc_fail_streak < threshold:
            return False
        if int(time.time()) - self._pool_grpc_fail_ts > self._POOL_FAIL_DECAY_WINDOW:
            self._note_pool_grpc_ok()
            return False
        return True

    # endregion

    # region 设备（metadata）重建
    async def _note_device_prefix_risk(
        self, md: MetaDataWrapper | None, proxy: ProxyTab | None
    ) -> None:
        """-352 设备风险记账：按「设备 + 出口前缀」去重（同段重复命中只算一次）。

        见 ``device_pool.note_prefix_risk``：坏的是出口前缀，不是设备；
        多个不同前缀都对它报 -352 才判定设备本身不可用。
        """
        device = getattr(md, "device", None) if md else None
        if not device:
            return
        try:
            prefix = proxy_prefix_of(to_proxy_key(proxy.proxy)) if proxy else ""
            dropped = await asyncio.wait_for(
                get_pool().note_prefix_risk(
                    device,
                    prefix,
                    max_prefixes=CONFIG.grpc_device.max_352_prefixes,
                    ttl=CONFIG.grpc_device.risk_ttl_seconds,
                ),
                timeout=10,
            )
            if not dropped:
                self.grpc_api_any_log.debug(
                    f"设备 {md.buvid} 在出口前缀 {prefix} 触发-352，"
                    f"仅冷却该前缀，设备保留"
                )
        except Exception as pool_err:  # noqa: BLE001 设备池故障不能拖垮请求
            self.grpc_api_any_log.error(
                f"设备池 -352 记账失败：{type(pool_err).__name__} {pool_err}"
            )

    async def _recreate_metadata(
        self, md: MetaDataWrapper | None
    ) -> MetaDataWrapper:
        """丢弃当前 metadata（连同它的设备）并**立刻重建**一台。

        -352 的第一处置是换设备而不是换 IP：同一台设备在任意出口都会被拒，
        继续换 IP 只会把池子里的出口一条条打成 -352。
        """
        if md is not None:
            # 配额只在「真的从缓存池摘掉」时归还：它可能已被别的协程按
            # is_need_delete 摘除并归还过，重复扣减会让 queue_num 失真。
            removed = False
            if md in self.metadata_list:
                self.metadata_list.remove(md)
                removed = True
            if removed:
                self._release_metadata_quota()
            device = getattr(md, "device", None)
            if device:
                try:
                    await asyncio.wait_for(get_pool().drop(device), timeout=10)
                except Exception as pool_err:  # noqa: BLE001
                    self.grpc_api_any_log.error(
                        f"设备池剔除失败：{type(pool_err).__name__} {pool_err}"
                    )
        # 重建走与首建完全相同的链路（专线建 metadata，保证出口一致）
        return await self.metadata_productor(
            {"proxy": {"http": self.my_proxy_addr, "https": self.my_proxy_addr}}
        )

    # endregion

    async def handle_grpc_request(
        self,
        url: str,
        grpc_req_message,
        grpc_resp_msg,
        func_name: str = "",
        force_proxy: bool = False,
        force_non_proxy: bool = False,
    ):  # 连续请求20次出现-352
        """
        处理grpc请求
        :param force_non_proxy:  强制不使用代理，也就是直连
        :param force_proxy: 强制使用真实代理
        :param func_name:
        :param url:
        :param grpc_req_message: dynamic_pb2.DynDetailReq(**data_dict)
        :param grpc_resp_msg: dynamic_pb2.DynDetailReply()
        :return:
        """
        md: MetaDataWrapper | None = None
        validate_token: str = ""
        channel = None
        ipv6_proxy_weights = 1
        real_proxy_weights = 1000
        # 风控域：gRPC 方法与 web 接口的风控相互独立（DynDetail -352 不应冷却 web 接口）。
        # func_name 为空时用 url（含 ``/bilibili.app.dynamic.v2.Dynamic/DynDetail``）推导。
        grpc_scope = risk_scope_of(func_name or url, channel="grpc")
        # ---- 单请求的硬上限（2026-12-03 事故：极验不可用导致 while 1 无限重试）----
        max_attempts = max(1, int(CONFIG.grpc_device.request_max_attempts))
        budget_seconds = max(1.0, float(CONFIG.grpc_device.request_budget_seconds))
        captcha_limit = max(1, int(CONFIG.grpc_device.captcha_fail_streak_limit))
        started_at = time.monotonic()
        attempt = 0
        # 连续「-352 且极验未取得 token」的次数：达到阈值后先**换出口**再试
        # （见 captcha_failover_max_attempts），换完仍失败才快速失败。
        captcha_fail_streak = 0
        # 已经用掉几次「换出口重试」
        captcha_failovers = 0
        captcha_failover_limit = max(
            0, int(CONFIG.grpc_device.captcha_failover_max_attempts)
        )
        # 下一轮强制走哪一侧出口（True=代理池 / False=专线 / None=按规则）
        force_exit_next: bool | None = None
        req_ident = _request_ident(grpc_req_message)
        while 1:
            attempt += 1
            elapsed = time.monotonic() - started_at
            if attempt > max_attempts:
                raise GrpcRequestBudgetExhausted(
                    f"{func_name} 尝试次数达到上限 {max_attempts}，快速失败："
                    f"url={url} {req_ident} elapsed={elapsed:.1f}s "
                    f"captcha_fail_streak={captcha_fail_streak}",
                    attempts=attempt - 1,
                    elapsed_seconds=elapsed,
                    reason="max_attempts",
                )
            if elapsed >= budget_seconds:
                raise GrpcRequestBudgetExhausted(
                    f"{func_name} 超过单请求总时长预算 {budget_seconds:.0f}s，快速失败："
                    f"url={url} {req_ident} attempts={attempt - 1} "
                    f"captcha_fail_streak={captcha_fail_streak}",
                    attempts=attempt - 1,
                    elapsed_seconds=elapsed,
                    reason="deadline",
                )
            # self.grpc_api_any_log.debug(f'距离上次352时间：{int(time.time()) - self.latest_352_ts}秒')
            proxy_flag = await self._decide_use_proxy(
                force_proxy=force_proxy,
                validate_token=validate_token,
                ipv6_proxy_weights=ipv6_proxy_weights,
                real_proxy_weights=real_proxy_weights,
                scope=grpc_scope,
                force_exit=force_exit_next,
            )
            force_exit_next = None
            if proxy_flag:
                proxy, channel = await self._get_random_channel(scope=grpc_scope)
                if proxy is None:
                    # 池里没有可用 gRPC 代理，且专线正在冷却 / 风控隔离：
                    # 继续硬发只会带着已知坏出口重试，直接快速失败交回调用方。
                    blocked = await self._local_exit_blocked_reason(grpc_scope)
                    detail = f"，{blocked}" if blocked else ""
                    raise GrpcRequestBudgetExhausted(
                        f"{func_name} 无可用出口（池无 gRPC 代理{detail}），"
                        f"快速失败：url={url} {req_ident} "
                        f"attempt={attempt}/{max_attempts}",
                        attempts=attempt - 1,
                        elapsed_seconds=time.monotonic() - started_at,
                        reason="no_exit",
                    )
            else:
                proxy: ProxyTab = self._local_exit_proxy_tab()

            if force_non_proxy or not proxy:
                proxy_flag = False
            msg = grpc_req_message
            proto_bytes = msg.SerializeToString()
            headers = {
                "content-type": "application/Grpc",
                # 'Connection': 'close',
                # "user-agent": ua,
                # 'user-agent': random.choice(CONFIG.UA_LIST),
            }
            if (not md or not md.able(num_add=False)) and not validate_token:
                md: MetaDataWrapper = await self.metadata_productor(
                    {"proxy": {"http": self.my_proxy_addr, "https": self.my_proxy_addr}}
                )
            md_dict = dict(md.md)
            headers |= md_dict
            if not headers.get("x-bili-ticket"):
                raise ValueError("headers中没有有效的x-bili-ticket！")
            new_headers = []
            for k, v in md.md:
                if isinstance(v, bytes):
                    new_headers.append(
                        (k, base64.b64encode(v).decode("utf-8").strip("="))
                    )
                    continue
                if k == "x-bili-trace-id":
                    new_headers.append((k, gen_trace_id()))
                    continue
                if k == "x-bili-gaia-vtoken":
                    # if validate_token:
                    #     self.grpc_api_any_log.debug(f'x-bili-gaia-vtoken被覆盖！{validate_token}')
                    new_headers.append((k, validate_token if validate_token else ""))
                    continue
                if isinstance(v, str):
                    new_headers.append((k, v))
                else:
                    new_headers.append((k, ""))
                    self.grpc_api_any_log.warning(f"headers中出现了非法类型！{k}:{v}")
            headers.update(dict(new_headers))
            resp = Response(status_code=114514)
            try:
                if "gzip" in headers.get("grpc-encoding"):
                    compressed_proto_bytes = gzip.compress(proto_bytes, compresslevel=6)
                    data = (
                        b"\01"
                        + len(compressed_proto_bytes).to_bytes(4, "big")
                        + compressed_proto_bytes
                    )
                else:
                    data = b"\01" + len(proto_bytes).to_bytes(4, "big") + proto_bytes
                using_proxy = (
                    {"http": self.my_proxy_addr, "https": self.my_proxy_addr}
                    if force_proxy
                    else proxy.proxy
                )
                # 单次请求的超时不超过剩余预算：否则 30s 超时 × 若干次会顶穿总预算
                remaining = max(1.0, budget_seconds - (time.monotonic() - started_at))
                self.grpc_api_any_log.debug(
                    f"请求url：{url}\n请求body：{grpc_req_message}\n请求headers：{new_headers}\n请求代理：{using_proxy}"
                )
                resp = await my_async_httpx.request(
                    method="post",
                    url=url,
                    data=data,
                    headers=tuple(new_headers),
                    # headers=dict(new_headers),
                    timeout=min(float(self.timeout), remaining),
                    proxies=using_proxy,
                )
                self.grpc_api_any_log.debug(
                    f"响应url：{url}\n响应body：{resp.text}\n响应headers：{resp.headers}"
                )
                # 让本次请求所属的设备从响应里学习 region
                # （APK: kntr.base.region.impl.h.b，先响应头再 trailer）
                device_env = getattr(md, "device", None)
                learned_region = (
                    device_env.learn_region(
                        resp.headers, getattr(resp, "trailers", None)
                    )
                    if device_env
                    else {}
                )
                if learned_region:
                    self.grpc_api_any_log.debug(f"更新region缓存：{learned_region}")
                resp.raise_for_status()
                md.able(num_add=True)
                if (
                    type(resp.headers.get("Grpc-status")) is not str
                    and type(resp.headers.get("Grpc-status")) is not bytes
                ):
                    # 响应异常同样视为设备有问题，从设备池剔除
                    if getattr(md, "device", None):
                        try:
                            await asyncio.wait_for(
                                get_pool().drop(md.device), timeout=10
                            )
                        except Exception as pool_err:
                            self.grpc_api_any_log.error(
                                f"设备池剔除失败：{type(pool_err).__name__} {pool_err}"
                            )
                    raise MY_Error(resp.text.replace("\n", ""))
                if (
                    "-352" in str(resp.headers.get("bili-status-code"))
                    or "-352" in str(resp.headers.get("Grpc-Message"))
                    or "-412" in str(resp.headers.get("bili-status-code"))
                    or "-412" in str(resp.headers.get("Grpc-Message"))
                ):  # -352的话尝试把这个metadata丢弃
                    status_code = (
                        resp.headers.get("bili-status-code")
                        or resp.headers.get("Grpc-Message")
                    )
                    # 排障最小字段：url / dynamic_id / buvid / proxy / 错误码 / 尝试次数。
                    # 完整 body + headers 只留 debug —— 故障期它们是「一条几十 KB、每分钟几百条」
                    # 的主要来源（2026-12-03：41 分钟 27,567 条 WARNING）。
                    detail = (
                        f"func={func_name or 'grpc'} url={url} {req_ident} "
                        f"buvid={md.buvid if md else '-'} proxy={_proxy_brief(proxy)} "
                        f"code={status_code} attempt={attempt}/{max_attempts} "
                        f"token={'yes' if validate_token else 'no'}"
                    )
                    decision = _aggregated("grpc_risk", str(status_code), func_name or "grpc")
                    if decision.allowed:
                        self.grpc_api_any_log.warning(
                            f"event=grpc_risk_control {detail} "
                            f"suppressed={decision.suppressed}"
                        )
                    else:
                        self.grpc_api_any_log.debug(
                            f"event=grpc_risk_control {detail}（已在窗口内聚合）"
                        )
                    self.grpc_api_any_log.debug(
                        mask_text(
                            f"event=grpc_risk_control_detail {detail}\n"
                            f"body={grpc_req_message}\n"
                            f"headers={new_headers}\n"
                            f"token={validate_token}\n"
                            f"{sqlalchemy_model_2_dict(proxy)}"
                        )
                    )
                    if not validate_token:
                        # self.grpc_api_any_log.debug(f'未携带validate_token报错-352')
                        parsed_url = urlparse(url)

                        async def _on_exit_unavailable(exit_key: str) -> None:
                            """register 明确不下发挑战 → 隔离这个出口（只换出口，不换设备）。"""
                            await self._note_captcha_no_geetest(exit_key, grpc_scope)

                        # 换 vtoken 必须**同出口 + 同会话 + 同设备身份**：
                        # voucher 是服务端按「出口 + 设备」签发的，换任何一个都会得到
                        # 100000 验证码获取失败（2026-12-06 事故）。
                        validate_token = (
                            await geetest_v3_breaker.a_validate_form_voucher_ua(
                                v_voucher=resp.headers.get("x-bili-gaia-vvoucher", ""),
                                ua=headers.get("user-agent", ""),
                                ck=md.buvid,
                                ori=f"https://{parsed_url.netloc}",
                                ref=url,
                                ticket=headers.get("x-bili-ticket", ""),
                                version=md.version_name,
                                session_id=md.session_id,
                                identity=_gaia_identity_of(md),
                                proxy=_exit_proxy_str(proxy),
                                on_exit_unavailable=_on_exit_unavailable,
                                # 硬拒绝（no_geetest）必须以异常形式交回这里：
                                # 当前请求立即停止 captcha 重试并快速失败。
                                raise_unresolvable=True,
                            )
                        )
                        if validate_token:
                            self.grpc_api_any_log.debug(
                                f"获取到-352验证token:{validate_token}"
                            )
                            continue
                        else:
                            # 极验这条链路自己就没拿到 token：属于「验证码服务不可用 /
                            # 验证码获取失败」，不能算作设备风险信号（见捕获分支）。
                            raise Request352Error(
                                f"{func_name} url={url} {req_ident} "
                                f"metadata已经发起了{md.used_times}次有效请求，遇到-352，"
                                f"未获取到-352验证token（attempt={attempt}/{max_attempts}）",
                                -352,
                                token_acquired=False,
                            )
                    else:
                        raise Request352Error(
                            f"{func_name} url={url} {req_ident} "
                            f"metadata已经发起了{md.used_times}次有效请求，携带 validate_token "
                            f"请求依旧 -352（proxy={_proxy_brief(proxy)}，"
                            f"attempt={attempt}/{max_attempts}）",
                            -352,
                            token_acquired=True,
                        )
                resp_dict = await raw_resp_content_2_dict(
                    raw_resp=resp,
                    protobuf_msg=grpc_resp_msg,
                    is_gzip="gzip" in headers.get("grpc-encoding"),
                )
                if proxy:
                    await handle_proxy_succ(
                        proxy_tab=proxy,
                        scope=grpc_scope,
                    )
                if proxy_flag:
                    # 池代理对 gRPC 可用：清空「连不上」计数
                    self._note_pool_grpc_ok()
                # self.grpc_api_any_log.critical(
                #     f'{func_name}\t{url} \n获取grpc动态请求成功代理：{proxy.proxy} \n{grpc_req_message}\n{new_headers}')  # 成功代理：\{'http': 'http://(?!.*(192)) 查找非192本地代理
                md.times_352 = 0
                return resp_dict
            except (
                ConnectionError,
                ProxyError,
                RemoteProtocolError,
                ConnectError,
                ConnectTimeout,
                ReadTimeout,
                ReadError,
                WriteError,
                InvalidURL,
                NetworkError,
                ValueError,
                OverflowError,
                ExceptionGroup,
                ProxyConnectionError,
                ProxyTimeoutError,
                SocksProxyError,
                ProtocolError,
                SSLError,
                HTTPStatusError,
                HTTPError,
                curl_cffi.requests.exceptions.ConnectionError,
                curl_cffi.curl.CurlError,
                curl_cffi.requests.exceptions.ProxyError,
                curl_cffi.requests.exceptions.SSLError,
                curl_cffi.requests.exceptions.Timeout,
                curl_cffi.requests.exceptions.HTTPError,
                TimeoutError,
            ) as connect_error:
                self.grpc_api_any_log.debug(
                    f"请求url：{url}\n请求body：{grpc_req_message}\n请求headers：{new_headers}\n请求代理：{using_proxy}"
                    f"连接错误：{connect_error}"
                )
                await asyncio.sleep(3)
                if proxy_flag:
                    await handle_proxy_request_fail(
                        proxy_tab=proxy,
                    )
                    ipv6_proxy_weights += 1
                    # 池代理连不上：连续几条都这样就直接回专线（别把每条请求都拖到超时）
                    self._note_pool_grpc_fail()
                else:
                    real_proxy_weights += 20
                    # 专线自己也连不上：池子重新给一次机会（不是每次都要等衰减窗口）
                    self._note_pool_grpc_ok()
                if self._is_local_exit_proxy(proxy):
                    # 专线网络层失败：进入可配置冷却，到期自动恢复使用专线（不再整任务永久排除）；
                    # 池代理的记账已经在 handle_proxy_request_fail 里做，这里不重复排除网段。
                    self._local_exit_failed_at = time.monotonic()
            except Request352Error as _352_err:
                if isinstance(_352_err, CaptchaUnresolvableError):
                    # captcha 硬拒绝（code=0 但服务端不下发 geetest）：
                    # **立即停止** captcha 重试 / failover，直接快速失败。
                    # 出口冷却已在 GeetestHandler 的 hook 里完成；这里只做设备维度
                    # 「多出口前缀命中」判定（单前缀不剔除设备）。
                    dropped = await self._note_captcha_unresolvable_device(md, proxy)
                    self.grpc_api_any_log.warning(
                        f"event=grpc_captcha_unresolvable func={func_name or 'grpc'} "
                        f"url={url} {req_ident} buvid={md.buvid if md else '-'} "
                        f"proxy={_proxy_brief(proxy)} exit={mask_text(_352_err.exit_key or '-')} "
                        f"device_burned={dropped} "
                        f"attempt={attempt}/{max_attempts} —— 服务端明确不下发挑战，"
                        f"停止 captcha 重试并快速失败（不计失败 streak / 不做 failover）"
                    )
                    raise
                self.grpc_api_any_log.debug(
                    f"请求url：{url}\n请求body：{grpc_req_message}\n请求headers：{new_headers}\n请求代理：{using_proxy}"
                    f"352错误：{_352_err}"
                )
                await asyncio.sleep(3)
                # token 已被消费（或压根没取到）：下一轮必须重新取，
                # 否则「携带旧 token + 同一个 md」会一直原地 352。
                validate_token = ""
                if _352_err.token_acquired:
                    # 「拿到 token 仍被 -352」才是设备/出口被标记的信号，才推进设备风险计数
                    md.times_352 += 1
                    captcha_fail_streak = 0
                    # -352 是**出口风控**信号：cookie / 设备 / 出口前缀三者耦合，
                    # 不能一遇 -352 就剔除设备（一个坏前缀会把设备池逐台清空）。
                    # 按「出口前缀 + 设备」记账：同一前缀只记一次，
                    # 多个不同前缀都对它报 -352 才判定设备本身不可用。
                    await self._note_device_prefix_risk(md, proxy)
                else:
                    captcha_fail_streak += 1
                    # 极验环节就没拿到 token（服务不可用 / 验证码获取失败）：
                    # 挑战都没做完，不能据此判定设备有问题（不记设备风险）。
                    # 否则验证码服务抖动会把设备池整批清空，重建出来还是同一类设备。
                    decision = _aggregated(
                        "grpc_captcha", func_name or "grpc", "no_token"
                    )
                    captcha_detail = (
                        f"func={func_name or 'grpc'} url={url} {req_ident} "
                        f"buvid={md.buvid} proxy={_proxy_brief(proxy)} "
                        f"code={_352_err.code} streak={captcha_fail_streak}/{captcha_limit} "
                        f"attempt={attempt}/{max_attempts}"
                    )
                    if decision.allowed:
                        self.grpc_api_any_log.warning(
                            f"event=grpc_captcha_unavailable {captcha_detail} "
                            f"（验证码服务不可用 / 验证码获取失败，不计入设备风险）"
                            f" suppressed={decision.suppressed}"
                        )
                    else:
                        self.grpc_api_any_log.debug(
                            f"event=grpc_captcha_unavailable {captcha_detail}（已在窗口内聚合）"
                        )
                    if captcha_fail_streak >= captcha_limit:
                        # 注意：这里只处理 captcha_unavailable（code!=0 的验证码服务抖动 /
                        # 网络层失败）。captcha 硬拒绝（code=0 但无 geetest）在进入本分支前
                        # 就以 CaptchaUnresolvableError 快速失败，**不会**换 voucher 重试。
                        #
                        # 验证码链路连续失败：先**换出口**再试（只换出口、不换设备）。
                        # 为什么换出口有意义：voucher / vtoken 都是按出口 + 设备签发的，
                        # 当前出口可能已被标记成「不给挑战」，换个出口往往就能拿到 geetest；
                        # 为什么**不**换设备：-352 的口径是出口风控，一失败就剔除设备会把
                        # 设备池逐台清空（见 _note_device_prefix_risk）。
                        if captcha_failovers < captcha_failover_limit:
                            captcha_failovers += 1
                            captcha_fail_streak = 0
                            # 真正换出口：把刚失败的那条 proxy key 加进本任务排除集合，
                            # 下一轮取池代理会跳过它（及同前缀）。只切池/专线而不排除
                            # 失败 key 时，池子仍可能原样抽回同一条代理 —— 等于没换。
                            failed_key = (
                                to_proxy_key(proxy.proxy)
                                if proxy and isinstance(proxy.proxy, dict)
                                else ""
                            )
                            if failed_key:
                                note_failed_proxy(failed_key)
                            # 专线失败 → 转池；池代理失败 → 换**另一条**池代理
                            force_exit_next = True
                            self.grpc_api_any_log.warning(
                                f"event=grpc_captcha_failover func={func_name or 'grpc'} "
                                f"url={url} {req_ident} buvid={md.buvid} "
                                f"from={'池' if proxy_flag else '专线'}"
                                f"({_proxy_brief(proxy)}) "
                                f"to=池(排除 {mask_text(failed_key or '-')}) "
                                f"failover={captcha_failovers}/{captcha_failover_limit} "
                                f"attempt={attempt}/{max_attempts}"
                            )
                            continue
                        # 换过出口仍然拿不到 token：判定验证码链路整体不可用，
                        # 快速失败交回调用方（落失败队列 / 延迟重入队），
                        # 不再在同一个调用栈里无限 while 1。
                        raise CaptchaServiceUnavailableError(
                            f"{func_name} 验证码链路连续 {captcha_fail_streak} 次未取得 token"
                            f"（已换出口 {captcha_failovers} 次，code={_352_err.code}，"
                            f"第 {attempt}/{max_attempts} 次尝试），"
                            f"判定验证码服务不可用，快速失败：url={url} {req_ident} "
                            f"buvid={md.buvid} proxy={_proxy_brief(proxy)}",
                            streak=captcha_fail_streak,
                            limit=captcha_limit,
                        ) from _352_err
                ipv6_proxy_weights -= 10
                if proxy and _352_err.token_acquired:
                    if self._is_local_exit_proxy(proxy):
                        self.latest_352_ts = int(time.time())
                        self.grpc_api_any_log.debug(
                            f"设置本地代理最后-352时间为：{self.latest_352_ts}"
                        )
                        # 这里**不**把专线记进「本任务已失败」：-352 的正确处置是换设备
                        # 继续用专线，出口本身没坏（降级到免费池只会把每条请求拖到超时）。
                        # 专线的节流由前缀冷却负责（上面 handle_proxy_352）；
                        # 只有网络层连不上（专线端口黑洞）才算「本任务内专线已失败」。
                    voucher_decision = _aggregated(
                        "voucher352", _proxy_brief(proxy)
                    )
                    if voucher_decision.allowed:
                        # 排障最小字段即可：完整 headers / body 在故障期一条几十 KB
                        Voucher352_logger.warning(
                            f"代理{_proxy_brief(proxy)} 报错-352 被封禁 "
                            f"url={url} {req_ident} buvid={md.buvid} "
                            f"code={_352_err.code} attempt={attempt}/{max_attempts} "
                            f"suppressed={voucher_decision.suppressed}"
                        )
                    else:
                        Voucher352_logger.debug(
                            f"代理{_proxy_brief(proxy)} 报错-352（已在窗口内聚合）"
                        )
                    # gRPC 通道不再把代理在 MySQL 里永久置为不可用（否则几轮 352
                    # 就把池子打空），只在 Redis 健康度上做**当前 gRPC 风控域**的前缀冷却。
                    await handle_proxy_352(
                        proxy_tab=proxy, mark_db_invalid=False, scope=grpc_scope
                    )
                    ipv6_proxy_weights += 1
                elif not proxy:
                    real_proxy_weights += 20
                else:
                    # 极验没拿到 token：出口本身没有被标记，不能据此冷却出口前缀
                    # （否则验证码服务一抖，专线就被整段冷却、流量全降级到免费池，
                    # 每条请求等到超时 —— 这是 2026-11-16 的老坑）。
                    self.grpc_api_any_log.debug(
                        f"{func_name} url={url} {req_ident} 未取得 token 的 -352 "
                        f"不记出口风控：proxy={_proxy_brief(proxy)}"
                    )
                if (
                    md
                    and _352_err.token_acquired
                    and CONFIG.grpc_device.recreate_device_on_352
                    and md.times_352 <= max(1, CONFIG.grpc_device.max_352_times)
                ):
                    # 只有「拿到 token 仍被 -352」才重建：这是设备 / 出口已被标记的信号。
                    # 极验压根没拿到 token 时（验证码服务不可用）重建设备没有任何意义 ——
                    # 2026-12-03 事故里每条 -352 都走一次「重建设备 → 重试」，
                    # 5 小时把设备池与内存一起耗空。这种情况交给上面的
                    # captcha_fail_streak 阈值快速失败。
                    rebuild_decision = _aggregated("grpc_rebuild", func_name or "grpc")
                    if rebuild_decision.allowed:
                        self.grpc_api_any_log.warning(
                            f"{func_name} url={url} {req_ident} -352 后重建设备："
                            f"buvid={md.buvid} 累计 {md.times_352} 次（阈值 "
                            f"{CONFIG.grpc_device.max_352_times}），丢弃当前 metadata "
                            f"suppressed={rebuild_decision.suppressed}"
                        )
                    else:
                        self.grpc_api_any_log.debug(
                            f"{func_name} -352 后重建设备（已在窗口内聚合）："
                            f"buvid={md.buvid} 累计 {md.times_352} 次"
                        )
                    try:
                        md = await self._recreate_metadata(md)
                    except MetadataUnavailableError as rebuild_err:
                        # 建链本身被预算挡住：再循环也没有意义（下一轮还是同一条链路），
                        # 直接抛给调用方按失败处理，避免故障期把请求挂在 while 里。
                        raise GrpcRequestBudgetExhausted(
                            f"{func_name} -352 后重建 metadata 失败，快速失败："
                            f"url={url} {req_ident} attempts={attempt}/{max_attempts} "
                            f"reason={rebuild_err.reason}",
                            attempts=attempt,
                            elapsed_seconds=time.monotonic() - started_at,
                            reason="metadata_unavailable",
                        ) from rebuild_err
                    except Exception as rebuild_err:  # noqa: BLE001
                        # 重建链路（buvid / ticket / abserver）本身也可能超时：
                        # 不能让它把整条请求打成异常，交给下一轮循环重新建
                        self.grpc_api_any_log.error(
                            f"-352 后重建设备失败，下一轮重新建："
                            f"{type(rebuild_err).__name__} {rebuild_err}"
                        )
                        md = None
            except Exception as err:
                self.grpc_api_any_log.debug(
                    f"请求url：{url}\n请求body：{grpc_req_message}\n请求headers：{new_headers}\n请求代理：{using_proxy}"
                    f"未知错误：{err}"
                )
                await asyncio.sleep(3)
                if type(err) is DecodeError or type(err) is EncodeError:
                    parse_decision = _aggregated(
                        "grpc_parse", "response_decode_failed", func_name or "grpc"
                    )
                    if parse_decision.allowed:
                        self.grpc_api_any_log.warning(
                            f"{func_name}\t解析grpc消息失败（等级=WARNING）！url={url} {req_ident} "
                            f"err={type(err).__name__}: {err} "
                            f"resp_status={resp.status_code} resp_len={len(resp.content)} "
                            f"suppressed={parse_decision.suppressed}"
                        )
                    else:
                        self.grpc_api_any_log.debug(
                            f"{func_name}\t解析grpc消息失败（已在窗口内聚合）"
                        )
                    self.grpc_api_any_log.debug(
                        f"解析grpc消息失败明细：\n{resp.headers}\n"
                        f"{grpc_req_message}\n{resp.text}\n{resp.content.hex()}"
                    )
                    if parse_decision.allowed:
                        await a_push_error(
                            subject="接口告警",
                            content=(
                                f"[Bili]解析grpc消息失败，解析结果为空（等级=WARNING）\n"
                                f"url={url} {req_ident} err={type(err).__name__}: {err} "
                                f"resp_len={len(resp.content)}"
                                f"\nsuppressed={parse_decision.suppressed}"
                            ),
                            topic=PushSubject.WARNING,
                        )
                    if proxy:
                        await handle_proxy_succ(
                            proxy_tab=proxy,
                            scope=grpc_scope,
                        )
                    return {}

                # 未知错误：排障字段一行，完整 headers / body 只留 debug
                error_decision = _aggregated(
                    "grpc_unknown_error", func_name or "grpc", type(err).__name__
                )
                summary = (
                    f"{func_name} grpc 未知错误 url={url} {req_ident} "
                    f"buvid={md.buvid if md else '-'} proxy={_proxy_brief(proxy)} "
                    f"err={type(err).__name__}: {err} attempt={attempt}/{max_attempts}"
                )
                if error_decision.allowed:
                    self.grpc_api_any_log.error(
                        f"{summary} suppressed={error_decision.suppressed}"
                    )
                else:
                    self.grpc_api_any_log.debug(
                        f"{summary}（已在窗口内聚合）"
                    )
                self.grpc_api_any_log.debug(
                    f"{summary}\n请求headers={new_headers}\n请求body={grpc_req_message}"
                )
                if proxy:
                    await handle_proxy_unknown_err(
                        proxy_tab=proxy,
                    )
                    ipv6_proxy_weights += 1
                    if self._is_local_exit_proxy(proxy):
                        self._local_exit_failed_at = time.monotonic()
                else:
                    real_proxy_weights += 20
                validate_token = ""

    # region 第三方grpc库发起的请求
    async def grpc_api_get_DynDetails(self, dyn_ids: list[int]) -> dict:
        """
        通过grpc客户端请求的，不太好一起统一处理
        通过动态id的列表批量获取动态详情，但是需要有所有的动态id，不能用，很难受
        :param dyn_ids:
        :return:
        """
        if type(dyn_ids) is not list:
            raise TypeError(f"dyn_ids must be a list!{dyn_ids}")
        if len(dyn_ids) == 0:
            return {}
        dyn_ids = [int(x) for x in dyn_ids]
        # proxy_server_address = sqlhelper.select_rand_proxy()['proxy']['https']
        # intercept_channel = grpc.intercept_channel(
        #     channel,
        #     # RequestInterceptor()
        # )

        while 1:
            proxy, channel = await self._prepare_channel_proxy()
            dyn_details_req = DynDetailsReq(
                dynamic_ids=json.dumps({"dyn_ids": dyn_ids}),
            )
            try:
                dynamic_client = DynamicStub(channel)
                # print(dyn_details_req.SerializeToString())
                # ack = gen_random_access_key()
                ack = ""
                md, ticket, metadat_basic_info = await make_metadata(ack)

                dyn_all_resp = await dynamic_client.DynDetails(
                    dyn_details_req, metadata=md, timeout=self.timeout
                )
                ret_dict = await message_to_dict_async(dyn_all_resp)
                if proxy.proxy_id != self.proxy_id:
                    proxy.status = 0
                    await SQLHelper.update_to_proxy_list(proxy, 10)
                return ret_dict
            except grpc.RpcError as e:
                stat, det = grpc_error(e)
                self.grpc_api_any_log.warning(
                    f"\nBiliGRPC error: {stat} - {proxy['proxy']}"
                )
                score_change = -10
                # 400状态码表示代理可能是http1.1协议，不支持grpc的http2.0
                if (
                    "HTTP proxy returned response code 400" in det
                    or "OPENSSL_internal" in det
                ):
                    score_change = -10
                # 已知的不重要的错误
                if det == "Deadline Exceeded":
                    pass
                elif "failed to connect to all addresses" in det:
                    pass
                elif "OPENSSL_internal:TLSV1_ALERT_NO_APPLICATION_PROTOCOL." in det:
                    pass
                elif "OPENSSL_internal:WRONG_VERSION_NUMBER." in det:
                    pass
                else:
                    self.grpc_api_any_log.warning(
                        # 重大错误！
                        f"{dyn_ids} grpc_api_get_DynDetails\n BiliGRPC error: {stat} - {det}\n{dyn_details_req}\n{type(e)}"
                    )
                # gRPC RpcError 无法区分网络 / 风控：按 unknown 记账（status=-1），
                # 不再复用 -412 —— 后者只代表真正的 B 站风控码。
                proxy.status = NETWORK_FAIL_STATUS
                await SQLHelper.update_to_proxy_list(
                    proxy, score_change, kind=ProxyFailureKind.UNKNOWN
                )

    # endregion

    # region grpc请求接口
    async def grpc_get_dynamic_detail_by_type_and_rid(
        self, rid: Union[int, str], dynamic_type: int = 2, force_proxy: bool = False
    ) -> dict:
        """
        通过rid和动态类型特定获取一个动态详情
        :param force_proxy:是否强制使用代理
        :param dynamic_type:动态类型
        :param rid:动态rid
        :return:
        """
        if type(rid) is str and str.isdigit(rid):
            rid = int(rid)
        if type(rid) is not int:
            raise TypeError(f"rid must be number! rid:{rid}")
        path = "/bilibili.app.dynamic.v2.Dynamic/DynDetail"
        data_dict = {
            # 'uid': random.randint(1, 3537105317792299),
            "dyn_type": dynamic_type,
            "rid": rid,
            # "ad_param": AdParam(
            #     ad_extra=ad_extra
            # ),
            "player_args": PlayerArgs(qn=112, fnval=17360, voice_balance=1),
            "share_id": "dt.dt-detail.0.0.pv",
            "share_mode": 3,
            "local_time": 8,
            "config": Config(),
        }
        msg = DynDetailReq(**data_dict)
        gresp = DynDetailReply()
        return await self._handle_grpc_with_host_fallback(
            path, msg, gresp, force_proxy=force_proxy
        )

    async def grpc_get_dynamic_detail_by_dynamic_id(
        self, dynamic_id: int | str, force_proxy: bool = False
    ) -> dict:
        """
        通过rid和动态类型特定获取一个动态详情
        :param dynamic_id:动态id
        :param force_proxy:
        :return:
        """
        if type(dynamic_id) is int:
            dynamic_id = str(dynamic_id)
        if type(dynamic_id) is not str or not str.isdigit(dynamic_id):
            raise TypeError(
                f"dynamic_id must be string type number! dynamic_id:{dynamic_id}"
            )
        path = "/bilibili.app.dynamic.v2.Dynamic/DynDetail"
        data_dict = {
            # 'uid': random.randint(1, 3537105317792299),
            "dynamic_id": dynamic_id,
            # "ad_param": AdParam(
            #     ad_extra=ad_extra
            # ),
            "player_args": PlayerArgs(qn=112, fnval=17360, voice_balance=1),
            "share_id": "dt.dt-detail.0.0.pv",
            "share_mode": 3,
            "local_time": 8,
            "config": Config(),
        }
        msg = DynDetailReq(**data_dict)
        gresp = DynDetailReply()
        return await self._handle_grpc_with_host_fallback(
            path, msg, gresp, force_proxy=force_proxy
        )

    async def grpc_get_space_dyn_by_uid(
        self,
        uid: Union[str, int],
        history_offset: str = "",
        page: int = 1,
        force_non_proxy: bool = False,
    ) -> dict:
        """
         获取up空间
        :param force_non_proxy:
        :param proxy_flag:
        :param uid:
        :param history_offset:
        :param page:
        :return:
        """
        if type(uid) is str and str.isdigit(uid):
            uid = int(uid)
        if type(uid) is not int or type(history_offset) is not str:
            raise TypeError(
                f"uid must be a number and history_offset must be str! uid:{uid} history_offset:{history_offset}"
            )
        path = "/bilibili.app.dynamic.v2.Dynamic/DynSpace"
        data_dict = {
            "host_uid": int(uid),
            "history_offset": history_offset,
            "local_time": 8,
            "page": page,
            "from": "space",
        }
        msg = DynSpaceReq(**data_dict)
        gresp = DynSpaceRsp()
        return await self._handle_grpc_with_host_fallback(
            path, msg, gresp, force_non_proxy=force_non_proxy
        )

    # endregion


class MY_Error(ValueError):
    pass


bili_grpc = BiliGrpc()

if __name__ == "__main__":

    async def _test():
        bili_grpc.my_proxy_addr = "http://192.168.1.200:8080"  # mitm代理默认地址
        result1 = await bili_grpc.grpc_get_dynamic_detail_by_type_and_rid(
            dynamic_type=2, rid=343543865, force_proxy=True
        )
        print(result1)

    asyncio.run(_test())
