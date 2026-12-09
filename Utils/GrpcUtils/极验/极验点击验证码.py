import asyncio
import os
from functools import cached_property
from typing import Awaitable, Callable

import bili_ticket_gt_python
from log.base_log import Voucher352_logger
from Service.GrpcModule.Models.CustomRequestErrorModel import (
    CaptchaUnresolvableError,
)
from Utils.GrpcUtils.UserAgentParser import UserAgentParser
from Utils.GrpcUtils.极验.models.captcha_models import (
    GaiaRequestIdentity,
    GeetestSuccessTimeCalc,
)
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.代理.mdoel.RequestConf import RequestConf
from Service.GrpcModule.Grpc.Bapi.GeetestHandler import (
    get_geetest_reg_info,
    validate_geetest,
)


class GeetestV3Breaker:
    def __init__(self):
        self.log = Voucher352_logger
        self.current_file_root_dir = os.path.dirname(
            os.path.abspath(__file__)
        )  # 就是当前文件的路径目录
        # 本地极验校验工具的路径
        self.succ_stats = GeetestSuccessTimeCalc()

    @cached_property
    def click(self) -> "bili_ticket_gt_python.ClickPy":
        """极验点击识别器（惰性创建，首次真正识别验证码时才加载模型）。

        ``ClickPy()`` 的构造函数会从 ``models/`` 加载 yolov11n_captcha.onnx
        （约 10MB）与 siamese.onnx（约 56MB），并常驻 onnxruntime 推理 session。
        它只服务于「B 站极验点击验证码」，而本模块的单例 ``geetest_v3_breaker``
        被爬虫状态查询等接口间接 import —— 原先在 ``__init__`` 里创建，等于让
        「只读状态」的进程也白背 66MB 模型。改惰性后：不用极验就永远不加载。
        """
        return bili_ticket_gt_python.ClickPy()

    @staticmethod
    def _request_conf(session_id: str, proxy: str | None) -> RequestConf:
        """register / validate 的通道配置：**同出口 + 同会话**。

        - ``pinned_proxy``：固定成触发 -352 的那个出口。换出口等于换了个身份去领挑战，
          服务端会直接回 ``100000 验证码获取失败``（2026-12-06 事故排障结论）；
        - ``session_key``：固定 TLS 指纹 / UA 的会话来源，避免同一次挑战的
          register 与 validate 落到不同指纹上；
        - ``tier=fast``：voucher 是一次性的，等慢档预算纯粹浪费，失败就让上层换 voucher。

        没有传入出口时（历史调用）仍按「专线」取，与旧行为一致。
        """
        return RequestConf(
            is_use_custom_proxy=True,
            is_use_available_proxy=False,
            is_use_cookie=False,
            session_key=session_id or None,
            pinned_proxy=proxy,
            tier=ProxyTier.FAST,
        )

    async def a_validate_form_voucher_ua(
        self,
        v_voucher: str,
        ua: str = "Dalvik/2.1.0 (Linux; U; Android 9; PCRT00 Build/PQ3A.190605.05081124) 8.13.0 os/android model/PCRT00 mobi_app/android build/8130300 channel/master innerVer/8130300 osVer/9 network/2",
        ck: str = "",
        ori: str = "",
        ref: str = "",
        ticket: str = "",
        version: str = "",
        session_id: str = "",
        use_bili_ticket_gt=True,
        identity: GaiaRequestIdentity | None = None,
        proxy: str | None = None,
        on_exit_unavailable: Callable[[str], Awaitable[None]] | None = None,
        raise_unresolvable: bool = False,
    ) -> str:
        """极验点击验证码：register 取挑战 → 本地识别 → validate 换 vtoken。

        :param v_voucher: -352 响应头 ``x-bili-gaia-vvoucher``（一次性，别重复用）
        :param ua: 触发 -352 的那个 gRPC UA（h5 UA 由它派生，保证版本自洽）
        :param ck: 传 buvid 的值就行了
        :param ori: 兼容旧签名（参考来源由配置统一控制）
        :param ref: 兼容旧签名（同上）
        :param ticket: 设备自己的 ``x-bili-ticket``
        :param version: 设备声明的版本名（会被 UA 解析结果校正）
        :param session_id: 设备会话 id（同时作为固定出口的会话键）
        :param identity: 设备身份（buvid / 指纹 / 会话 / 版本），必须与 -352 请求同源
        :param proxy: 触发 -352 的那个出口（如 ``http://1.2.3.4:8080``）；
            None = 按专线取（历史行为）
        :param on_exit_unavailable: register 明确不下发挑战（``code=0`` 且无 geetest）
            时的回调，参数是出口串；调用方据此对该出口做阶梯冷却
        :param raise_unresolvable: ``True`` 时把硬拒绝以
            :class:`CaptchaUnresolvableError` 抛给调用方（gRPC 链路用它立即快速失败）；
            默认 ``False`` 与历史行为一致（返回空串），供 MQ / 探针等无 grpc 上下文调用
        """
        h5_ua = UserAgentParser.parse_h5_ua(ua, ck, session_id=session_id)
        request_conf = self._request_conf(session_id, proxy)
        self.log.info(
            f"\n当前成功率：{self.succ_stats.calc_succ_rate()}\n成功数：{self.succ_stats.succ_time}\t总尝试数：{self.succ_stats.total_time}"
        )
        try:
            geetest_reg_info = await get_geetest_reg_info(
                v_voucher,
                h5_ua,
                ck,
                ori,
                ref,
                ticket=ticket,
                version=version,
                request_conf=request_conf,
                identity=identity,
                on_exit_unavailable=on_exit_unavailable,
            )
            if geetest_reg_info is False:
                return ""
            # 验证码获取成功才加1
            self.succ_stats.total_time += 1
            gt, challenge = (
                geetest_reg_info.geetest_gt,
                geetest_reg_info.geetest_challenge,
            )
            validation = await asyncio.to_thread(
                self.click.simple_match_retry, gt, challenge
            )
            if not validation:
                self.log.warning(
                    f"event=geetest_solve_failed voucher={v_voucher[:12]} "
                    f"gt={gt} challenge={challenge}"
                )
                return ""
            validate_result = await validate_geetest(
                geetest_reg_info.geetest_challenge,
                geetest_reg_info.token,
                validation,
                h5_ua,
                ck,
                ori,
                ref,
                ticket=ticket,
                version=version,
                request_conf=request_conf,
                identity=identity,
            )
            if validate_result:
                self.succ_stats.succ_time += 1
            return validate_result
        except CaptchaUnresolvableError:
            # 硬拒绝（code=0 但无 geetest）：不做任何重试，按调用方要求抛出或吞掉。
            # 出口冷却 / 设备多前缀记账已由 GeetestHandler 的 hook 与上层完成。
            if raise_unresolvable:
                raise
            self.log.warning(
                f"event=gaia_captcha_unresolvable_drop voucher={v_voucher[:12]} "
                f"proxy={proxy or '-'}（调用方未要求抛出，返回空串）"
            )
            return ""
        except Exception as e:
            self.log.warning(f"极验验证失败！{type(e).__name__}: {e}")
            self.succ_stats.total_time -= 1
            return ""


geetest_v3_breaker = GeetestV3Breaker()
if __name__ == "__main__":
    _g = GeetestV3Breaker()
    asyncio.run(_g.a_validate_form_voucher_ua(v_voucher=""))
