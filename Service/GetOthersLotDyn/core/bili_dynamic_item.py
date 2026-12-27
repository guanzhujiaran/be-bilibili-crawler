from bili_common.models import StrEnumAutoDoc
import asyncio
import datetime
import json
import os
import re
from dataclasses import dataclass, field

from log.base_log import get_others_lot_logger as get_others_lot_log
from Models.lottery_database.bili.LotteryDataModels import OfficialLotType
from Service.GetOthersLotDyn.parser.dynamic_detail_parsed import DynamicDetailParsed
from Service.GetOthersLotDyn.parser.dynamic_detail_parser import parse_dynamic_item
from Service.GetOthersLotDyn.filter.manual_reply_judge import manual_reply_judge
from Service.MQ.base.MQClient.BiliLotDataPublisher import BiliLotDataPublisher
from Service.GetOthersLotDyn.Sql.models import TLotdyninfo
from Service.GetOthersLotDyn.Sql.sql_helper import SqlHelper
from Service.GrpcModule.Grpc.Bapi.BiliApi import (
    get_polymer_web_dynamic_detail,
    get_lot_notice,
)
from Utils.推送.PushMe import a_push_error
from Utils.代理.mdoel.RequestConf import RequestConf
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.通用.dynamic_id_caculate import dynamic_id_2_ts
from bili_common.core.log_mask import (
    format_full_response,
    full_response_log_enabled,
    response_brief,
)

_is_use_available_proxy = True

# 单条动态详情 / 抽奖判定的最大重试深度：历史实现用无界递归自愈，
# 遇到持续 412 / 响应异常时会无限递归，最终栈溢出或任务永久卡住。
_MAX_DETAIL_RETRY = 3


class FileMap(StrEnumAutoDoc):
    current_file_path = os.path.dirname(os.path.abspath(__file__))
    github_bili_upload = os.path.join(
        current_file_path, "../../../../github/bili_upload"
    )


@dataclass
class BiliDynamicItemJudgeLotteryResult:
    cur_dynamic: TLotdyninfo | None = field(
        default=None
    )  # 如果是本来就判断过的，那么同样设置成None
    orig_dynamic: TLotdyninfo | None = field(default=None)
    attached_card: TLotdyninfo | None = field(default=None)


@dataclass
class BiliDynamicItem:
    dynamic_id: int | str = field(
        default=0,
    )  # 动态类型
    dynamic_type: int | str = field(
        default=2,
    )  # 动态类型
    dynamic_rid: int | str = field(
        default=0,
    )  # 动态rid
    dynamic_raw_resp: dict = field(
        default_factory=dict,
    )  # 返回的响应，带code和data的dict
    dynamic_raw_detail: DynamicDetailParsed = field(
        default_factory=DynamicDetailParsed
    )  # 动态详情解析结果模型
    bili_judge_lottery_result: BiliDynamicItemJudgeLotteryResult = field(
        default_factory=BiliDynamicItemJudgeLotteryResult
    )
    is_lot_orig: bool = field(default=False)  # 是否是抽奖动态的原动态
    is_use_available_proxy: bool = field(default=_is_use_available_proxy)

    def __post_init__(self):
        if not self.dynamic_id and not (self.dynamic_rid and self.dynamic_type):
            get_others_lot_log.error(
                "BiliDynamicItem初始化失败：缺少有效的动态标识（需要dynamic_id或dynamic_rid+dynamic_type）"
            )
            raise ValueError("没有有效的动态信息！")

    def __hash__(self):
        if self.dynamic_id:
            return hash(int(self.dynamic_id))
        return hash(-int(self.dynamic_type) - int(self.dynamic_rid))

    def release_heavy_payload(self) -> bool:
        """释放响应体 / 解析结果 / 判定结果等大字段（轮次收尾后不再需要）。

        为什么需要：``dynamic_raw_resp`` 是一条动态的完整 gRPC 响应（几 KB ~ 几十 KB），
        ``dynamic_raw_detail`` 与 ``bili_judge_lottery_result`` 还持有解析后的对象与
        ``TLotdyninfo``（含 dynContent）。故障态下轮次会异常终止，整轮对象会一直挂在
        ``goto_check_dynamic_item_set`` / ``_current_phase_objs`` 上
        （2026-12-03 生产实测该类型各有 613 个实例常驻），是 RSS 上涨的一部分。

        只清「事后没人再读」的字段：轮次统计已经落库（``t_lotmaininfo``），
        等待集合只用 ``dynId``（见 ``_collect_run_dyn_ids``）。
        """
        released = False
        if self.dynamic_raw_resp:
            self.dynamic_raw_resp = {}
            released = True
        detail = self.dynamic_raw_detail
        if (
            detail.rawJSON
            or detail.dynamic_item
            or detail.dynamic_content
            or detail.module_dynamic
        ):
            self.dynamic_raw_detail = DynamicDetailParsed()
            released = True
        if (
            self.bili_judge_lottery_result.cur_dynamic is not None
            or self.bili_judge_lottery_result.orig_dynamic is not None
            or self.bili_judge_lottery_result.attached_card is not None
        ):
            self.bili_judge_lottery_result = BiliDynamicItemJudgeLotteryResult()
            released = True
        return released

    @property
    def pub_ts(self) -> int:
        """发布时间戳（秒）：优先取响应里的 pub_ts，缺失时从动态 id 反解。

        增量轮用它筛「最近 N 小时发布」的动态，不再把额度耗在老动态上。
        """
        try:
            item = ((self.dynamic_raw_resp or {}).get("data") or {}).get("item") or {}
            modules = item.get("modules") or {}
            if isinstance(modules, dict):
                author = modules.get("module_author") or {}
                raw_ts = author.get("pub_ts")
                if raw_ts:
                    return int(raw_ts)
        except (TypeError, ValueError, AttributeError):
            pass
        if self.dynamic_id:
            try:
                return dynamic_id_2_ts(int(self.dynamic_id))
            except (TypeError, ValueError, ZeroDivisionError):
                return 0
        return 0

    async def _init(self):
        if not self.dynamic_id and self.dynamic_rid and self.dynamic_type:
            self.dynamic_id = await SqlHelper.getDynIdByRidType(
                self.dynamic_rid, self.dynamic_type
            )

    async def __solve_dynamic_item_detail(
        self, dynamic_detail_resp: dict, _retry_depth: int = 0
    ) -> DynamicDetailParsed:
        """
        使用代理获取动态详情，传入空间的动态响应前，需要先构建成单个动态的响应！！！
        委托给 dynamic_detail_parser.parse_dynamic_item 进行纯数据解析，
        本方法仅负责网络重试逻辑（412/None/动态ID不匹配等）。
        :param dynamic_detail_resp: 动态详情响应字典
        :param _retry_depth: 内部重试深度（有界，避免持续异常时无限递归）
        :return: DynamicDetailParsed 解析结果模型
        """
        get_others_lot_log.debug(f"正在解析动态详情：{self.dynamic_id}")
        if _retry_depth > _MAX_DETAIL_RETRY:
            get_others_lot_log.error(
                f"解析动态详情重试 {_retry_depth} 次仍失败，放弃：dynamic_id={self.dynamic_id}"
            )
            return DynamicDetailParsed()
        try:
            result = parse_dynamic_item(self.dynamic_id, dynamic_detail_resp)
            if not result.is_valid():
                code = dynamic_detail_resp.get("code")
                # 动态不存在 (4101131) 或 data 为 None，parse_dynamic_item 已处理，不重试
                if code == 4101131 or dynamic_detail_resp.get("data") is None:
                    return result
                # 动态ID不匹配，重新获取
                get_others_lot_log.error(
                    f"API返回的动态ID与期望的不匹配，将强制通过API重新获取，dynamic_id={self.dynamic_id}"
                )
                new_req = await self._get_dyn_detail_resp(
                    force_api=True, _retry_depth=_retry_depth + 1
                )
                return await self.__solve_dynamic_item_detail(
                    new_req, _retry_depth=_retry_depth + 1
                )
            return result
        except Exception as e:
            # ERROR 只留「异常 + code/message/关键 id」；完整响应属于排查细节，
            # 放在 debug（且受 LOG_FULL_RESPONSE 控制），否则一条 ERROR 就是几十 KB，
            # 真正的原因反而被埋在正文后面。
            get_others_lot_log.exception(
                f"解析动态详情失败：dynamic_id={self.dynamic_id} "
                f"链接=https://t.bilibili.com/{self.dynamic_id} "
                f"err={type(e).__name__}: {e} "
                f"resp={response_brief(dynamic_detail_resp)}"
            )
            if full_response_log_enabled():
                get_others_lot_log.debug(
                    f"解析动态详情失败完整响应（dynamic_id={self.dynamic_id}）："
                    f"{format_full_response(dynamic_detail_resp)}"
                )
            code = dynamic_detail_resp.get("code")
            if code == -412:
                get_others_lot_log.info("触发B站412风控，等待10秒后重试")
                await asyncio.sleep(10)
                new_req = await self._get_dyn_detail_resp(
                    force_api=True, _retry_depth=_retry_depth + 1
                )
                return await self.__solve_dynamic_item_detail(
                    new_req, _retry_depth=_retry_depth + 1
                )
            elif code == 4101128:
                get_others_lot_log.info(
                    f"动态被B站屏蔽或不可见，code=4101128，msg={dynamic_detail_resp.get('message')}"
                )
            elif code is None:
                get_others_lot_log.info(
                    "动态响应中缺少code字段，可能响应格式异常，将重新获取"
                )
                new_req = await self._get_dyn_detail_resp(
                    force_api=True, _retry_depth=_retry_depth + 1
                )
                return await self.__solve_dynamic_item_detail(
                    new_req, _retry_depth=_retry_depth + 1
                )
            else:
                get_others_lot_log.error(
                    f"动态详情解析失败，未知错误码code={code}，dynamic_id={self.dynamic_id}，等待10秒后重试"
                )
                await asyncio.sleep(10)
                new_req = await self._get_dyn_detail_resp(
                    force_api=True, _retry_depth=_retry_depth + 1
                )
                return await self.__solve_dynamic_item_detail(
                    new_req, _retry_depth=_retry_depth + 1
                )
            return DynamicDetailParsed()

    async def _solve_dynamic_item_detail(self):
        if not self.dynamic_raw_resp:
            await self._get_dyn_detail_resp()
        dynamic_raw_detail = await self.__solve_dynamic_item_detail(
            self.dynamic_raw_resp
        )
        self.dynamic_raw_detail = dynamic_raw_detail
        return dynamic_raw_detail

    async def _get_dyn_detail_resp(
        self, force_api: bool = False, _retry_depth: int = 0
    ) -> dict:
        """
        返回{
                        'code':0,
                        'data':{
                            "item":dynamic_req
                        }
                    }这样的dict
        :return:
        """
        await self._init()
        get_others_lot_log.debug(f"正在获取动态响应：{self.dynamic_id}")
        dynamic_req = None
        dynamic_detail_resp = None
        if self.dynamic_id and not force_api:
            # 看动态数据库里面有没有
            is_dyn_exist = await SqlHelper.isExistDynInfoByDynId(self.dynamic_id)
            if is_dyn_exist:
                # rawJsonStr 在垂直分表里，按 dynId 主键点查
                dynamic_detail_resp = await SqlHelper.get_raw_json_by_dyn_id(
                    self.dynamic_id
                )
                if dynamic_detail_resp is not None:
                    get_others_lot_log.debug(
                        f"动态【{self.dynamic_id}】在动态数据库中已存在，直接使用数据库缓存数据"
                    )
                    dynamic_req = {"code": 0, "data": {"item": dynamic_detail_resp}}
                else:
                    get_others_lot_log.debug(
                        f"动态【{self.dynamic_id}】在动态数据库中存在但officialLotType={is_dyn_exist.officialLotType}，需要通过API重新获取完整数据"
                    )
            else:
                get_others_lot_log.warning(
                    f"动态【{self.dynamic_id}】不在动态数据库中，尝试从空间数据库查找"
                )

            if not bool(
                dynamic_detail_resp
            ):  # 如果动态数据库里面的还是需要获取api，那就查看空间数据库的内容
                # 看空间里面有没有
                is_space_exist = await SqlHelper.isExistSpaceInfoByDynId(
                    self.dynamic_id
                )
                if is_space_exist:
                    # get_others_lot_log.critical(f'存在过的动态！！！{isDynExist.__dict__}')
                    dynamic_detail_resp = is_space_exist.spaceRespJson
                    if dynamic_detail_resp is not None:
                        get_others_lot_log.debug(
                            f"动态【{self.dynamic_id}】在空间数据库中已存在，直接使用数据库缓存数据"
                        )
                        dynamic_req = {"code": 0, "data": {"item": dynamic_detail_resp}}
                    else:
                        get_others_lot_log.warning(
                            f"动态【{self.dynamic_id}】在空间数据库中存在但spaceRespJson为None，需要通过API获取"
                        )
                else:
                    get_others_lot_log.warning(
                        f"动态【{self.dynamic_id}】不在空间数据库中，需要通过API获取"
                    )

        force_api = not bool(
            dynamic_detail_resp
        )  # 查看是否缺少模块，缺少模块就强制重新获取
        try:
            if not dynamic_req or force_api:
                get_others_lot_log.debug(
                    f"动态【{self.dynamic_id}】数据库中无缓存或数据不完整，通过B站API获取动态详情"
                )
                if str(self.dynamic_type) != "2" and not self.dynamic_id:
                    dynamic_req = await get_polymer_web_dynamic_detail(
                        rid=self.dynamic_rid,
                        dynamic_type=self.dynamic_type,
                        request_conf=RequestConf(
                            is_use_available_proxy=self.is_use_available_proxy,
                            pool_only=True,
                            tier=ProxyTier.FAST,
                        ),
                    )
                else:
                    dynamic_req = await get_polymer_web_dynamic_detail(
                        dynamic_id=self.dynamic_id,
                        request_conf=RequestConf(
                            is_use_available_proxy=self.is_use_available_proxy,
                            pool_only=True,
                            tier=ProxyTier.FAST,
                        ),
                    )
        except Exception as e:
            get_others_lot_log.exception(e)
            if _retry_depth >= _MAX_DETAIL_RETRY:
                get_others_lot_log.error(
                    f"获取动态详情重试 {_retry_depth} 次仍失败，放弃：dynamic_id={self.dynamic_id}"
                )
                raise
            await asyncio.sleep(10)
            return await self._get_dyn_detail_resp(
                force_api=force_api, _retry_depth=_retry_depth + 1
            )
        self.dynamic_raw_resp = dynamic_req
        return dynamic_req

    async def _solve_official_lot_data(
        self, dyn_id: str | int, lot_type: OfficialLotType | None, official_lot_id: str
    ):
        """
        将官方抽奖数据爬取并上传到数据库
        :param official_lot_id:
        :param lot_type:
        :param dyn_id:
        :return:
        """
        try:
            business_type = 0
            business_id = 0
            if lot_type == OfficialLotType.official_lot:
                business_type = 1
                business_id = dyn_id
            elif lot_type == OfficialLotType.reserve_lot:
                business_type = 10
                business_id = official_lot_id
            elif lot_type == OfficialLotType.charge_lot:
                business_type = 12
                business_id = dyn_id
            if business_type == 0 or business_id == 0:
                raise ValueError(
                    f"未知的官方抽奖类型：{lot_type}，无法确定business_type和business_id"
                )
            # 在获取数据处直接拉取 lottery_notice（与 scrapyLotteryDataFromBapi 保持一致，只取一次数据），
            # 同时触发主表落库与（解耦的）大模型大奖判断两条 MQ 链路
            try:
                lot_notice = await get_lot_notice(
                    business_type=business_type,
                    business_id=business_id,
                    origin_dynamic_id=dyn_id,
                    # 他人动态整体走公共池 hot/warm：不带 cookie 的 notice 也不能落到
                    # 固定自建出口（is_use_custom_proxy 默认 True，必须显式覆盖）
                    request_conf=RequestConf(
                        is_use_cookie=True, pool_only=True, tier=ProxyTier.FAST
                    ),
                )
                newly_lot_data = lot_notice.get("data")
            except Exception as e:
                newly_lot_data = None
                get_others_lot_log.warning(
                    f"拉取官方抽奖 lottery_notice 失败，回退到消费者拉取落库：{e}"
                )
            if newly_lot_data:
                await BiliLotDataPublisher.pub_upsert_official_reserve_charge_lot(
                    da=newly_lot_data,
                    extra_routing_key="GetOthersLotDyn.solve_official_lot_data",
                )
                # 获取抽奖数据后，异步触发大模型大奖判断链路（与落库解耦）
                await BiliLotDataPublisher.pub_prize_extract_from_lot_data(
                    lot_data_dict=newly_lot_data,
                    extra_routing_key="GetOthersLotDyn.solve_official_lot_data",
                )
            else:
                # 拉取失败时回退到原有 MQ 链路，由消费者重新拉取并落库（大奖判断由其兜底触发）
                if not newly_lot_data:
                    get_others_lot_log.warning(
                        f"官方抽奖数据获取为空，回退到消费者拉取，dyn_id={dyn_id}，lot_type={lot_type}"
                    )
                await BiliLotDataPublisher.pub_official_reserve_charge_lot(
                    business_type=business_type,
                    business_id=business_id,
                    origin_dynamic_id=dyn_id,
                    extra_routing_key="GetOthersLotDyn.solve_official_lot_data",
                )
        except Exception as e:
            get_others_lot_log.exception(
                f"官方抽奖数据提取并发布到MQ失败，dyn_id={dyn_id}，lot_type={lot_type}，official_lot_id={official_lot_id}\nerror={e}"
            )

    async def judge_lottery(
        self, lotRound_id: int, _retry_depth: int = 0
    ) -> BiliDynamicItemJudgeLotteryResult:
        """
        判断是否是抽奖 并且存储到数据库
        :param lotRound_id:
        :return:
        """
        await self._init()
        get_others_lot_log.debug(f"正在判断抽奖动态：{self.dynamic_id}")
        cur_dynamic = None
        orig_dynamic = None
        attached_card = None
        is_lot = True
        if self.dynamic_id:
            t_lot_dyn_info = await SqlHelper.getDynInfoByDynamicId(self.dynamic_id)
            if t_lot_dyn_info:  # 如果是本轮没有跑完的，那就添加进去
                if t_lot_dyn_info.dynLotRound_id == lotRound_id:
                    self.bili_judge_lottery_result = BiliDynamicItemJudgeLotteryResult(
                        cur_dynamic=t_lot_dyn_info
                    )
                # else:
                #     self.bili_judge_lottery_result = BiliDynamicItemJudgeLotteryResult()  # 这个是以前的动态，不加进去了
                #     return self.bili_judge_lottery_result
        await self._solve_dynamic_item_detail()
        dynamic_detail = self.dynamic_raw_detail
        try:
            if dynamic_detail and dynamic_detail.dynamic_id:
                # 获取正确的动态id，不然可能会是rid或者aid
                dynamic_detail_dynamic_id = dynamic_detail.dynamic_id
                dynamic_content = dynamic_detail.dynamic_content or ""
                author_name = dynamic_detail.author_name
                pub_time = dynamic_detail.pub_time
                pub_ts = dynamic_detail.pub_ts or 0
                comment_count = dynamic_detail.comment_count
                forward_count = dynamic_detail.forward_count
                like_count = dynamic_detail.like_count
                official_verify_type = dynamic_detail.official_verify_type
                author_uid = dynamic_detail.author_uid
                rid = dynamic_detail.rid
                _type = dynamic_detail.type
                module_dynamic: dict = dynamic_detail.module_dynamic or {}
                rawJSON = dynamic_detail.rawJSON
                is_official_lot = False
                is_charge_lot = False
                is_reserve_lot = False
                lot_rid = ""
                # O(1) 直接按键取值，替代原先 O(n) 遍历 module_dynamic.items()
                # 原逻辑：additional 命中 charge/reserve 时 break，major/desc 仅在未命中时检查
                additional = module_dynamic.get("additional")
                if additional:
                    upower_lottery = additional.get("upower_lottery")
                    if upower_lottery:
                        lot_rid = str(upower_lottery.get("rid"))
                        is_charge_lot = True
                    else:
                        reserve = additional.get("reserve")
                        if reserve and "lottery/result" in json.dumps(reserve):
                            lot_rid = reserve.get("rid")
                            is_reserve_lot = True
                # 仅在未命中 charge/reserve 时检查 official lot
                if not is_charge_lot and not is_reserve_lot:
                    major = module_dynamic.get("major")
                    if major and major.get("type") == "MAJOR_TYPE_OPUS":
                        for nodes in (major.get("opus") or {}).get("summary", {}).get(
                            "rich_text_nodes", []
                        ) or []:
                            if nodes.get("type") == "RICH_TEXT_NODE_TYPE_LOTTERY":
                                is_official_lot = True
                                lot_rid = str(nodes.get("rid"))
                                break
                    if not is_official_lot:
                        desc_md = module_dynamic.get("desc")
                        if desc_md:
                            for nodes in desc_md.get("rich_text_nodes", []) or []:
                                if nodes.get("type") == "RICH_TEXT_NODE_TYPE_LOTTERY":
                                    is_official_lot = True
                                    lot_rid = str(nodes.get("rid"))
                                    break
                if dynamic_content != "":
                    # deadline = self.nlp.information_extraction(dynamic_content, ['开奖日期'])['开奖日期']
                    deadline = None
                else:
                    get_others_lot_log.info(
                        f"动态内容为空，无法提取抽奖信息，动态链接=https://t.bilibili.com/{dynamic_detail_dynamic_id}?type={self.dynamic_type}"
                    )
                    deadline = None
                # manual_judge 判断
                manual_judge = False
                if await asyncio.to_thread(
                    manual_reply_judge.call, "manual_reply_judge", dynamic_content
                ):
                    manual_judge = True
                # is_lot / need_repost / required_topic_text 为非立即需要的数据，
                # LLM 提取完全由 addDynInfo 发布到 MQ 后，消费者异步处理并写入 t_lot_extra_info
                ret_url = f"https://t.bilibili.com/{dynamic_detail_dynamic_id}"
                if re.match(r".*//@.*", str(dynamic_content), re.DOTALL) is not None:
                    dynamic_content = re.findall(
                        r"(.*?)//@", dynamic_content, re.DOTALL
                    )[0]
                # is_lot 逻辑：
                # 官方抽奖=1，预约/充电=0，orig 转发=1
                # 普通抽奖的 is_lot 判断（LLM + 互动量阈值）由 MQ 消费者异步处理后更新 t_lotdyninfo.isLot
                if is_official_lot:
                    is_lot = True
                elif is_reserve_lot or is_charge_lot:
                    is_lot = False
                elif self.is_lot_orig:
                    is_lot = True
                else:
                    is_lot = False
                official_lot_type = (
                    OfficialLotType.official_lot
                    if is_official_lot
                    else OfficialLotType.charge_lot
                    if is_charge_lot
                    else OfficialLotType.reserve_lot
                    if is_reserve_lot
                    else None
                )
                cur_dynamic = TLotdyninfo(
                    dynId=dynamic_detail_dynamic_id,
                    dynamicUrl=ret_url,
                    authorName=author_name,
                    up_uid=author_uid,
                    pubTime=datetime.datetime.fromtimestamp(int(pub_ts)),
                    dynContent=dynamic_content,
                    commentCount=comment_count,
                    repostCount=forward_count,
                    likeCount=like_count,
                    officialLotType=official_lot_type,
                    officialLotId=str(lot_rid),
                    isOfficialAccount=int(
                        official_verify_type if official_verify_type else 0
                    ),
                    dynLotRound_id=lotRound_id,
                    rawJsonStr=rawJSON,
                )
                await SqlHelper.addDynInfo(cur_dynamic, need_comment=int(manual_judge))

                try:
                    if is_official_lot or is_reserve_lot or is_charge_lot:
                        await self._solve_official_lot_data(
                            str(dynamic_detail_dynamic_id), official_lot_type, lot_rid
                        )
                except Exception as e:
                    get_others_lot_log.exception(
                        f"提交官方/预约/充电抽奖数据到MQ失败，dynamic_id={dynamic_detail_dynamic_id}，lot_type={official_lot_type}，lot_rid={lot_rid}\nerror={e}"
                    )
                if dynamic_detail.orig_dynamic_id:
                    orig_dynamic_id = dynamic_detail.orig_dynamic_id
                    orig_name = dynamic_detail.orig_name
                    orig_pub_ts = dynamic_detail.orig_pub_ts
                    orig_dynamic_content = dynamic_detail.orig_dynamic_content
                    orig_comment_count = dynamic_detail.orig_comment_count
                    orig_forward_count = dynamic_detail.orig_forward_count
                    orig_official_verify = dynamic_detail.orig_official_verify
                    dynamic_orig = dynamic_detail.dynamic_orig
                    orig_ret_url = f"https://t.bilibili.com/{orig_dynamic_id}"
                    # 源动态必须写原动态发布者 uid（orig.modules.module_author.mid），
                    # 写转发者 uid 会让一个转发号对应多个作者名，污染 UP 覆盖统计与源池。
                    orig_author_uid = (
                        dynamic_detail.orig_author_uid
                        if dynamic_detail.orig_author_uid is not None
                        else dynamic_detail.orig_mid
                    )
                    # need_repost 为非立即需要的数据，LLM 提取由 MQ 消费者异步处理
                    orig_dynamic = TLotdyninfo(
                        dynId=orig_dynamic_id,
                        dynamicUrl=orig_ret_url,
                        authorName=orig_name,
                        up_uid=orig_author_uid,
                        pubTime=datetime.datetime.fromtimestamp(int(orig_pub_ts or 0)),
                        dynContent=orig_dynamic_content,
                        commentCount=orig_comment_count,
                        repostCount=orig_forward_count,
                        likeCount=like_count,
                        officialLotType=OfficialLotType.lot_dyn_origin_dyn,
                        officialLotId=None,
                        isOfficialAccount=orig_official_verify
                        if type(orig_official_verify) is int
                        else 0,
                        dynLotRound_id=lotRound_id,
                        rawJsonStr=dynamic_orig,
                    )
                    await SqlHelper.addDynInfo(
                        orig_dynamic, need_comment=int(manual_judge)
                    )
                if is_lot:
                    if dynamic_detail.module_dynamic:
                        if dynamic_detail.module_dynamic.get("additional"):
                            if (
                                dynamic_detail.module_dynamic.get("additional").get(
                                    "type"
                                )
                                == "ADDITIONAL_TYPE_UGC"
                            ):
                                ugc = dynamic_detail.module_dynamic.get(
                                    "additional"
                                ).get("ugc")
                                aid_str = ugc.get("id_str")
                                if aid_str:
                                    aid_dynamic_item = BiliDynamicItem(
                                        dynamic_rid=aid_str,
                                        dynamic_type=8,
                                        is_lot_orig=True,
                                        is_use_available_proxy=self.is_use_available_proxy,
                                    )
                                    await aid_dynamic_item.judge_lottery(lotRound_id)
                                    attached_card = (
                                        aid_dynamic_item.bili_judge_lottery_result.cur_dynamic
                                        if aid_dynamic_item.bili_judge_lottery_result
                                        else None
                                    )
                                else:
                                    get_others_lot_log.error(
                                        f"附加视频(UGC)动态缺少id_str字段，无法进一步获取抽奖信息\ndynamic_detail={dynamic_detail}"
                                    )
            else:
                get_others_lot_log.info(
                    f"动态已失效（被删除或不可见），记录为失效动态，dynamic_id={self.dynamic_id}，链接=https://t.bilibili.com/{self.dynamic_id}"
                )
                cur_dynamic = TLotdyninfo(
                    dynId=str(self.dynamic_id) if self.dynamic_id else 0,
                    dynamicUrl=f"https://t.bilibili.com/{self.dynamic_id}",
                    authorName="",
                    up_uid=-1,
                    pubTime=datetime.datetime.fromtimestamp(86400),
                    dynContent="",
                    commentCount=-1,
                    repostCount=-1,
                    likeCount=-1,
                    officialLotType=None,
                    officialLotId=None,
                    isOfficialAccount=-1,
                    dynLotRound_id=lotRound_id,
                    rawJsonStr=dynamic_detail.rawJSON,
                )
                await SqlHelper.addDynInfo(cur_dynamic)
        except Exception as e:
            get_others_lot_log.exception(
                f"判断抽奖动态时发生异常，dynamic_id={dynamic_detail.dynamic_id if dynamic_detail else 'None'}\nerror={e}"
            )
            await a_push_error(
                subject="运行异常",
                content=f"【fastapi】判断抽奖动态异常\ndynamic_id={dynamic_detail.dynamic_id if dynamic_detail else 'None'}\nerror={e}",
            )
            if _retry_depth >= _MAX_DETAIL_RETRY:
                get_others_lot_log.error(
                    f"判断抽奖动态重试 {_retry_depth} 次仍失败，放弃："
                    f"dynamic_id={dynamic_detail.dynamic_id if dynamic_detail else 'None'}"
                )
                raise
            await asyncio.sleep(30)
            return await self.judge_lottery(
                lotRound_id, _retry_depth=_retry_depth + 1
            )
        judge_result = BiliDynamicItemJudgeLotteryResult(
            cur_dynamic=cur_dynamic,
            orig_dynamic=orig_dynamic,
            attached_card=attached_card,
        )
        self.bili_judge_lottery_result = judge_result
        return judge_result
