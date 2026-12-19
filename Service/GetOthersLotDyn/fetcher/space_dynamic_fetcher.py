"""B站用户空间动态抓取模块

从 get_other_lot_main.py 中拆分出来的 BiliSpaceUserItem 类。
负责获取用户空间动态、解析转发动态、记录发布抽奖的用户。

算法优化：
1. _add_pub_lot_user: O(n) 遍历查找 -> O(1) 集合查找
2. __add_space_card_to_db: 多次 .get('data').get('items') -> 缓存中间变量
3. _solve_space_dynamic: 多次 .get('data') -> 缓存；过滤 + 遍历合并为单次遍历
"""

import asyncio
import datetime
import json
import re
import time
from copy import deepcopy
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, List, Set

from log.base_log import get_others_lot_logger as get_others_lot_log
from Models.get_other_lot_dyn.dyn_robot_model import BiliSpaceUserParamsType
from Service.GetOthersLotDyn.Sql.models import TLotuserinfo, TLotuserspaceresp
from Service.GetOthersLotDyn.Sql.sql_helper import SqlHelper
from Service.GrpcModule.Grpc.Bapi.BiliApi import get_space_dynamic_req_with_proxy
from Utils.通用.Common import asyncio_gather
from Utils.通用.Tool import format_duration
from Utils.推送.PushMe import PushSubject, a_push_error
from Utils.通用.LogAggregator import LogAggregator
from Utils.代理.mdoel.RequestConf import RequestConf
from Utils.代理.mdoel.ProxyTier import ProxyTier
from Utils.通用.dynamic_id_caculate import dynamic_id_2_ts
from Utils.通用.CommMethods import methods
from Service.GetOthersLotDyn.core.bili_dynamic_item import BiliDynamicItem
from bili_common.core.log_mask import (
    format_full_response,
    full_response_log_enabled,
    response_brief,
)

BAPI = methods()

# 默认是否使用可用代理
_is_use_available_proxy = True

#: 接口响应异常（如缺少 offset）告警推送的窗口节流：降级为 [w] 后不再走失败聚合。
_space_response_alert_agg = LogAggregator(interval=60.0)


def _is_pinned_dynamic(card_dict: dict) -> bool:
    """判断空间动态是否被置顶

    置顶动态的发布时间与本轮的抓取区间无关，且不会写入 t_lotuserspaceresp，
    因此统一在计数、动态解析、时间判断中剔除，保证「全新跑」与「断点续爬」行为一致。
    """
    module_tag = (card_dict.get("modules") or {}).get("module_tag") or {}
    return module_tag.get("text") == "置顶"


def _extract_space_dynamic_times(space_req_dict: dict) -> list[int]:
    """从空间动态响应中提取所有动态的发布时间戳

    原先作为 get_user_space_dynamic_id 内的嵌套函数，提取为模块级函数便于复用。
    """
    data = space_req_dict.get("data") or {}
    cards_json = data.get("items")
    if not cards_json:
        return []
    time_list = []
    for card_dict in cards_json:
        if _is_pinned_dynamic(card_dict):
            continue
        # 一次性取出 module_author，避免重复 .get()
        module_author = (card_dict.get("modules") or {}).get("module_author") or {}
        pub_ts = module_author.get("pub_ts")
        if pub_ts is not None:
            # 接口返回的 pub_ts 可能为字符串，统一转成 int 以匹配返回类型注解
            time_list.append(int(pub_ts) if isinstance(pub_ts, str) else pub_ts)
    return time_list


@dataclass
class BiliSpaceUserItem:
    """
    B站用户的空间
    """

    lot_round_id: int
    uid: int | str
    _offset: int | str | None = field(default=0)
    lot_user_info: TLotuserinfo | None = field(default=None)  # 用户信息
    dynamic_infos: Set["BiliDynamicItem"] = field(
        default_factory=set
    )  # 存放用户的空间动态详情
    pub_lot_users: Set["BiliSpaceUserItem"] = field(
        default_factory=set
    )  # 存放用户发布抽奖的用户详情
    # O(1) 查找缓存：记录 pub_lot_users 中已有的 uid 字符串，避免遍历集合
    _pub_lot_uids: set = field(default_factory=set)
    updateNum: int = field(default=0)
    # 本轮实际抓到的动态数量（用于轮次汇总「本轮无产出用户」，不再逐条打 warning）
    fetched_dyn_count: int = field(default=0)
    is_use_available_proxy: bool = field(default=_is_use_available_proxy)
    # 代理档位由使用方（GetOthersLotDynRobot）从 Config 注入，抓取器内不硬编码档位：
    # 需要改档位时只改 GetOthersLotDynRobotConfig.proxy_tier。
    proxy_tier: ProxyTier = field(default=ProxyTier.FAST)
    params: BiliSpaceUserParamsType | None = field(default=None)
    # 是否按「发布抽奖用户」口径解析空间（收集其全部动态，而不只转发）：
    # 有效抽奖动态的 UP 直接入池时置 True，否则这类账号的空间永远解析不出东西。
    is_pub_lot: bool = field(default=False)
    # 最近一页解析出的原动态 id（按页面顺序，供「连续 K 条已入库」提前停止判断）。
    # 轮次级的新鲜度指标由 SqlHelper.getRoundNoveltyStats 统一按库统计，
    # 这里只保留判断所需的页面顺序，不在内存里重复维护一份统计。
    _last_page_orig_ids: list[int] = field(default_factory=list)
    _consecutive_known_orig: int = field(default=0)

    def __post_init__(self):
        if self.params is None:
            self.params = BiliSpaceUserParamsType(
                uid=self.uid,
            )
            self.params.offset = self._offset

    @property
    def offset(self):
        return self._offset

    @offset.setter
    def offset(self, value):
        self._offset = value
        if type(value) is int:
            self.params.offset = value

    def __hash__(self):
        return hash(int(self.uid))

    async def get_user_space_dynamic_id(
        self,
        secondRound=False,
        isPubLotUser=False,
        isPreviousRoundFinished=False,
        SpareTime=5 * 86400,
        succ_counter=None,
        early_stop_known: int = 0,
        max_pages: int = 0,
        cold_start_hours: int = 0,
        enable_second_round: bool = True,
    ) -> None:
        """
        支持了断点续爬
        根据时间和获取过的动态来判断是否结束爬取别人的空间主页

        :param early_stop_known: 连续 K 条 orig 动态已在 t_lotdyninfo 中即停止翻页
            （0 = 关闭）。源池账号的页面里前几条几乎必然是已入库的老动态，
            靠时间窗口翻到 SpareTime 才能停，既慢又只产出重复数据。
        :param max_pages: 单用户最多翻几页（0 = 不限）。增量轮只看最新页。
        :param cold_start_hours: 新增用户（t_lotuserinfo 首次创建）的回溯窗口(小时)，
            0 = 与 SpareTime 一致。一入池就全量回溯代价高且几乎全是老动态。
        """
        n = 0
        first_get_dynamic_flag = True
        origin_offset = 0  # 初始offset
        lot_user_info: TLotuserinfo | None = await SqlHelper.getLotUserInfoByUid(
            self.uid
        )
        # 首次创建的用户走冷启动窗口：只在「库里还没有这个用户」时成立，
        # 之后同一用户的后续轮次仍按 SpareTime 回溯。
        is_new_user = lot_user_info is None
        effective_spare_time = (
            min(SpareTime, cold_start_hours * 3600)
            if is_new_user and cold_start_hours > 0
            else SpareTime
        )
        self._consecutive_known_orig = 0
        page_no = 0
        first_dynamic_id = 0
        self.offset = lot_user_info.offset if lot_user_info else 0
        # region 这部分是主要逻辑，包括断点续爬，需要注意逻辑是否正确
        if secondRound:
            newest_space_offset = await SqlHelper.getNewestSpaceDynInfoByUid(self.uid)
            if newest_space_offset:
                dynamic_calculated_ts = dynamic_id_2_ts(newest_space_offset)
                if int(time.time() - dynamic_calculated_ts) < 2 * 3600:
                    get_others_lot_log.info(
                        f"用户uid={self.uid}的最新动态(https://t.bilibili.com/{newest_space_offset})距离上次获取时间({datetime.datetime.fromtimestamp(dynamic_calculated_ts)})不足2小时，跳过本轮获取"
                    )
                    return
        if lot_user_info:
            # 只有当第二轮也获取完的时候，才会将latestFinishedOffset设置为最新的一条动态id值
            # 如果上一轮也没有完成，同时这个用户的空间没获取完，从上次的offset继续获取下去
            if not lot_user_info.isUserSpaceFinished and not isPreviousRoundFinished:
                origin_offset = lot_user_info.offset
            # 如果上一轮抽奖没有完成，重新开始了，但是这个用户的空间获取完了，查询数据库，获取当前round_id的最小值 最多多获取到上一轮的全部数据
            elif lot_user_info.isUserSpaceFinished and not isPreviousRoundFinished:
                origin_offset = await SqlHelper.getOldestSpaceOffsetByUidRoundId(
                    self.uid, self.lot_round_id
                )
            else:  # lot_user_info.isUserSpaceFinished and isPreviousRoundFinished
                # 如果上一轮抽奖已经完成，并且这个用户的空间获取完了，那么就从0开始重新获取
                origin_offset = 0
            # 不会存在上一轮获取完了，但是用户没获取完的情况！！！不用讨论
        else:
            lot_user_info = TLotuserinfo(
                uid=self.uid,
                isPubLotUser=isPubLotUser,
                isUserSpaceFinished=0,
                offset=0,
                latestFinishedOffset=0,
            )
        await SqlHelper.addLotUserInfo(lot_user_info)
        # endregion
        self.lot_user_info = lot_user_info
        cur_offset = deepcopy(origin_offset)
        uname = ""
        time_list = [0]
        get_others_lot_log.info(
            f"开始获取用户空间动态，uid={self.uid}，主页=https://space.bilibili.com/{self.uid}/dynamic，初始offset={origin_offset}，是否为第二轮获取={secondRound}"
        )
        while 1:
            if succ_counter:
                succ_counter.update_ts = int(time.time())
            # 断点续爬：上一次运行中途退出后，从数据库恢复动态继续获取。
            # 注意必须只恢复「本轮」已获取到的动态（round_id 相同）：
            # 1) 否则上一轮/更早轮次的历史动态也会被恢复并计入 n，重新启动后
            #    「动态数量过少」的判断会被历史数据放大而失真；
            # 2) 恢复出的动态发布时间也只应反映本轮的扫描进度，避免过早命中 SpareTime 结束条件。
            is_resume_from_db = (
                origin_offset != 0 and first_get_dynamic_flag and not secondRound
            )
            restored_items: list[dict] = []
            if is_resume_from_db:
                first_get_dynamic_flag = False
                restored_items = await SqlHelper.getSpaceRespTillOffset(
                    self.uid, origin_offset, round_id=self.lot_round_id
                )
            if is_resume_from_db and restored_items:  # 从半当中开始接着获取动态
                dyreq_dict = {
                    "code": 0,
                    "data": {
                        "has_more": True,
                        "items": restored_items,
                        "offset": origin_offset,
                        "update_baseline": "",
                        "update_num": 0,
                    },
                    "message": "0",
                    "ttl": 1,
                }
                get_others_lot_log.info(
                    f"断点续爬：uid={self.uid}，从数据库恢复本轮offset={origin_offset}之后的空间动态{len(restored_items)}条，之后将继续从B站API获取"
                )
                time_list = _extract_space_dynamic_times(dyreq_dict)
            else:
                if is_resume_from_db:
                    get_others_lot_log.warning(
                        f"断点续爬：uid={self.uid}，数据库中未找到本轮offset={origin_offset}之后的空间动态，改为直接从B站API获取"
                    )
                start_ts = time.time()
                get_others_lot_log.debug(
                    f"正在请求B站API获取用户uid={self.uid}的空间动态"
                )
                dyreq_dict = await asyncio.create_task(
                    get_space_dynamic_req_with_proxy(
                        self.uid,
                        cur_offset if cur_offset else "",
                        RequestConf(
                            is_use_available_proxy=self.is_use_available_proxy,
                            is_use_cookie=True,
                            # 只走公共代理池的 hot/warm：他人动态需要换 IP，
                            # 不能用固定自建出口；档位由 Config（self.proxy_tier）
                            # 注入，历史 is_use_available_proxy 会优先解析成 slow。
                            pool_only=True,
                            tier=self.proxy_tier,
                        ),
                    )
                )
                code = dyreq_dict.get("code")
                msg = dyreq_dict.get("message")
                if code != 0:
                    # 账号被封禁 / 隐私设置 / 拒绝访问属「调用方不可修正」的预期响应，
                    # 按 WARNING 记录且不推「运行异常」；其余业务码仍按 ERROR + 推送。
                    expected = code in (4101128, 4101129)
                    if expected:
                        get_others_lot_log.warning(
                            f"获取用户uid={self.uid}空间动态未获取（预期业务码），"
                            f"offset={cur_offset}，code={code}，msg={msg}"
                        )
                    else:
                        get_others_lot_log.error(
                            f"获取用户uid={self.uid}空间动态失败，offset={cur_offset}，code={code}，msg={msg}"
                        )
                        await a_push_error(
                            subject="运行异常",
                            content=f"GetOthersLotDyn\n获取用户uid={self.uid}空间动态失败，offset={cur_offset}，code={code}，msg={msg}",
                        )
                    if code == 4101128:
                        get_others_lot_log.warning(
                            f"用户uid={self.uid}空间动态异常（可能账号被封禁或隐私设置），等待30秒后重试，msg={msg}"
                        )
                        await asyncio.sleep(30)
                        continue
                    if code == 4101129:
                        get_others_lot_log.warning(
                            f"用户uid={self.uid}空间动态请求被拒绝（code=4101129），停止获取，msg={msg}"
                        )
                        break
                get_others_lot_log.info(
                    f"获取用户uid={self.uid}空间动态成功，耗时{format_duration(time.time() - start_ts)}，获取到{len(dyreq_dict.get('data', {}).get('items', []))}条动态"
                )
                resp_dyn_ids, time_list = await self.__add_space_card_to_db(
                    dyreq_dict
                )
                if not first_dynamic_id and resp_dyn_ids:
                    first_dynamic_id = resp_dyn_ids[0]
            try:
                dynamic_items: list[dict] = (dyreq_dict.get("data") or {}).get("items")
                if dynamic_items:
                    uname = (
                        (dynamic_items[0].get("modules") or {}).get("module_author")
                        or {}
                    ).get("name")
            except Exception as e:
                get_others_lot_log.error(
                    f"解析空间动态用户名失败，uid={self.uid}，offset={cur_offset}"
                )
                get_others_lot_log.exception(e)
            try:
                repost_dynamic_id_list = await self._solve_space_dynamic(
                    dyreq_dict, isPubLotUser
                )  # 脚本们转发生成的动态id 同时将需要获取的抽奖发布者的uid记录下来
            except Exception as e:
                get_others_lot_log.error(
                    f"解析空间动态失败，uid={self.uid}，offset={cur_offset}，error={e}"
                )
                get_others_lot_log.exception(e)
                break
            if not repost_dynamic_id_list:
                get_others_lot_log.info(
                    f"用户uid={self.uid}空间动态解析结果为空（无转发动态），停止获取"
                )
                break
            n += len(repost_dynamic_id_list)
            page_no += 1
            # 「连续 K 条 orig 已入库就停止翻页」：源池封闭时越往下翻越是重复数据，
            # 翻到时间窗口才停会白烧代理额度。只有开启阈值时才查库。
            stop_by_known = False
            if early_stop_known > 0 and self._last_page_orig_ids:
                known_ids = await SqlHelper.get_existing_dyn_ids(
                    self._last_page_orig_ids
                )
                for orig_id in self._last_page_orig_ids:
                    if orig_id in known_ids:
                        self._consecutive_known_orig += 1
                        if self._consecutive_known_orig >= early_stop_known:
                            stop_by_known = True
                            break
                    else:
                        self._consecutive_known_orig = 0
            dyreq_data = dyreq_dict.get("data") or {}
            if dyreq_data.get("offset") is not None:
                offset_str = dyreq_data.get("offset")
                cur_offset = int(offset_str if offset_str else "0")
            else:
                get_others_lot_log.warning(
                    f"获取用户uid={self.uid}空间动态失败：响应中缺少offset字段，"
                    f"offset={cur_offset} resp={response_brief(dyreq_dict)}"
                )
                if full_response_log_enabled():
                    get_others_lot_log.debug(
                        f"uid={self.uid} 空间动态完整响应：{format_full_response(dyreq_dict)}"
                    )
                alert_decision = _space_response_alert_agg.hit(
                    "space_dynamic_missing_offset", "响应缺少offset字段"
                )
                if alert_decision.allowed:
                    await a_push_error(
                        subject="接口告警",
                        content=(
                            f"GetOthersLotDyn（等级=WARNING）\n获取用户uid={self.uid}空间动态失败：响应中缺少offset字段，"
                            f"offset={cur_offset}\n响应摘要：{response_brief(dyreq_dict)}"
                            f"\nsuppressed={alert_decision.suppressed}"
                        ),
                        topic=PushSubject.WARNING,
                    )
                else:
                    get_others_lot_log.debug(
                        f"空间动态缺 offset 告警推送已聚合（窗口内 suppressed={alert_decision.suppressed}）"
                    )
                break
            self.offset = cur_offset
            if not secondRound:  # 第二轮获取动态，不更新数据库
                lot_user_info = TLotuserinfo(
                    uid=self.uid,
                    uname=uname,
                    updateNum=self.updateNum,
                    updatetime=lot_user_info.updatetime,  # 只有最后完成了才会更新`updatetime`
                    isUserSpaceFinished=0,
                    offset=cur_offset,
                    latestFinishedOffset=lot_user_info.latestFinishedOffset,
                    isPubLotUser=isPubLotUser,
                )
                await SqlHelper.addLotUserInfo(lot_user_info)
            self.lot_user_info = lot_user_info
            if stop_by_known:
                get_others_lot_log.info(
                    f"用户uid={self.uid}连续{early_stop_known}条原动态已入库，"
                    f"提前停止翻页（第{page_no}页，offset={cur_offset}）"
                )
                break
            if max_pages > 0 and page_no >= max_pages:
                get_others_lot_log.debug(
                    f"用户uid={self.uid}已达单用户翻页上限({max_pages}页)，停止获取"
                )
                break
            if len(time_list) == 0:
                get_others_lot_log.error(
                    f"空间动态响应中未提取到任何发布时间戳，uid={self.uid}，"
                    f"停止获取 resp={response_brief(dyreq_dict)}"
                )
                if full_response_log_enabled():
                    get_others_lot_log.debug(
                        f"uid={self.uid} 空间动态完整响应：{format_full_response(dyreq_dict)}"
                    )
                break
            if time_list and time.time() - time_list[-1] >= effective_spare_time:
                get_others_lot_log.info(
                    f"用户uid={self.uid}空间动态已超过时间限制"
                    f"({effective_spare_time // 3600}小时)，获取结束，"
                    f"当前时间={BAPI.timeshift(time.time())}"
                )
                break
            if cur_offset and cur_offset <= lot_user_info.latestFinishedOffset:
                get_others_lot_log.info(
                    f"用户uid={self.uid}遇到已获取过的动态offset，获取结束，"
                    f"cur_offset={cur_offset}，latestFinishedOffset={lot_user_info.latestFinishedOffset}"
                )
                break
            try:
                if not dyreq_data.get("has_more"):
                    get_others_lot_log.info(
                        f"用户uid={self.uid}空间动态已全部获取完毕（has_more=false）"
                    )
                    break
            except Exception as e:
                get_others_lot_log.error(
                    f"解析has_more字段失败，uid={self.uid}，offset={cur_offset}，"
                    f"err={type(e).__name__}: {e} resp={response_brief(dyreq_dict)}"
                )
                get_others_lot_log.exception(e)
        get_others_lot_log.debug(f"更新lot_user_info")
        await SqlHelper.addLotUserInfo(
            TLotuserinfo(
                uid=self.uid,
                uname=uname,
                updateNum=self.updateNum,
                updatetime=datetime.datetime.now(),
                isUserSpaceFinished=1,
                offset=cur_offset,
                latestFinishedOffset=first_dynamic_id
                if first_dynamic_id
                else lot_user_info.latestFinishedOffset,
                isPubLotUser=isPubLotUser,
            )
        )
        if not secondRound and enable_second_round:
            # 第二轮只是「补一遍发布抽奖用户」，增量轮只看最新页，跑它纯属浪费代理额度
            get_others_lot_log.debug(f"更新lot_user_info最终状态")
            await asyncio.create_task(
                self.get_user_space_dynamic_id(
                    secondRound=True,
                    isPubLotUser=isPubLotUser,
                    isPreviousRoundFinished=isPreviousRoundFinished,
                    SpareTime=SpareTime,
                    succ_counter=succ_counter,
                )
            )
        # n 只统计「本轮」（含断点续爬时从数据库恢复的本轮动态）获取到的动态数量，
        # 因此重新启动续爬时不会被上一轮的历史动态放大，也不会因为本轮只爬了一部分而误报
        if not secondRound:
            self.fetched_dyn_count = n
        if not time_list:
            # 空 items / 全置顶 / 解析异常时 __add_space_card_to_db 返回空列表，
            # 本轮没有可用于「动态过少」判断的发布时间戳，跳过告警正常结束。
            get_others_lot_log.debug(
                f"用户uid={self.uid}空间动态响应中未提取到任何发布时间戳，"
                f"跳过本轮动态数量过少告警"
            )
        elif (
            n <= 50
            and time.time() - time_list[-1] >= effective_spare_time
            and secondRound == False
            and not isPubLotUser
        ):
            # 逐条 warning 会在低活跃号较多时刷屏（实测单轮 33 条），
            # 改为 debug，由 robot.main() 汇总为「本轮无产出用户: N 个」写入轮次总结。
            get_others_lot_log.debug(
                f"用户uid={self.uid}本轮获取到的动态数量过少({n}条)，可能存在异常，请前往主页查看：https://space.bilibili.com/{self.uid}"
            )
        get_others_lot_log.debug(
            f"用户uid={self.uid}空间动态获取完毕，本轮获取到的动态数量={n}条"
        )

    async def __add_space_card_to_db(
        self, spaceResp: dict
    ) -> tuple[List[int | str], list[int]]:
        """将空间动态响应保存到数据库，同时返回动态 id 和发布时间戳。

        优化：缓存 data/items，过滤置顶、收集动态 id、收集发布时间、保存数据库
        合并为单次遍历（原先这三件事各遍历一次 items）。
        """
        try:
            data = spaceResp.get("data") or {}
            items = data.get("items") or []
            ret_list = []
            time_list: list[int] = []
            batch: list[TLotuserspaceresp] = []
            for i in items:
                if _is_pinned_dynamic(i):
                    continue
                space_resp_card_dynamic_id = i.get("id_str")
                batch.append(
                    TLotuserspaceresp(
                        spaceUid=self.uid,
                        spaceOffset=space_resp_card_dynamic_id,
                        spaceRespJson=i,
                        dynLotRound_id=self.lot_round_id,
                    )
                )
                ret_list.append(space_resp_card_dynamic_id)
                module_author = (i.get("modules") or {}).get("module_author") or {}
                pub_ts = module_author.get("pub_ts")
                if pub_ts is not None:
                    time_list.append(
                        int(pub_ts) if isinstance(pub_ts, str) else pub_ts
                    )
            await SqlHelper.addSpaceRespBatch(batch)
            return ret_list, time_list
        except Exception as _e:
            get_others_lot_log.error(
                f"保存空间动态响应到数据库失败，uid={self.uid}，error={_e}"
            )
            get_others_lot_log.exception(_e)
            return [], []

    def _add_pub_lot_user(self, uid):
        """添加发布抽奖的用户

        优化：使用 _pub_lot_uids 集合实现 O(1) 查找，替代原先 O(n) 遍历 pub_lot_users
        """
        uid_str = str(uid)
        if uid_str in self._pub_lot_uids:  # O(1) 查找
            return
        self._pub_lot_uids.add(uid_str)
        self.pub_lot_users.add(
            BiliSpaceUserItem(
                uid=str(uid),
                lot_round_id=self.lot_round_id,
                # 阶段二沿用阶段一的档位（来自 Config，不在抓取器里硬编码）
                proxy_tier=self.proxy_tier,
            )
        )

    async def _solve_space_dynamic(
        self, space_req_dict: dict, isPubLotUser: bool
    ) -> List["BiliDynamicItem"] | None:
        """解析空间动态，提取转发动态和发布抽奖的用户

        优化：缓存 data/items，减少重复 .get() 调用
        """
        # 延迟导入 BiliDynamicItem，避免循环依赖
        from Service.GetOthersLotDyn.core.bili_dynamic_item import BiliDynamicItem

        ret_list = []
        # 本页解析出的原动态 id（按页面顺序、去重）：供「连续 K 条已入库」判断，
        # 必须在这里按顺序收集 —— 页面里越靠前越新，越靠后越老。
        page_orig_ids: list[int] = []
        self._last_page_orig_ids = page_orig_ids
        try:
            data = space_req_dict.get("data") or {}
            items = data.get("items") or []
            for dynamic_item in items:
                # 置顶动态与本轮抓取区间无关，且不会入库，续爬时也无法从数据库恢复，
                # 因此这里直接剔除（不计入动态数量，也不参与抽奖动态判定），保证两种跑法结果一致
                if _is_pinned_dynamic(dynamic_item):
                    continue
                self.updateNum += 1
                dynamic_id_str = str(dynamic_item.get("id_str"))
                ret_list.append(dynamic_id_str)
                if (
                    isPubLotUser
                ):  # 只有是发布抽奖动态的up才会将他的动态信息加入抽奖动态列表里面
                    single_dynamic_resp = {"code": 0, "data": {"item": dynamic_item}}
                    bili_dynamic_item = BiliDynamicItem(
                        dynamic_id=dynamic_id_str,
                        dynamic_raw_resp=single_dynamic_resp,
                        is_use_available_proxy=self.is_use_available_proxy,
                    )
                    # 只添加发布抽奖动态的人的原始动态
                    self.dynamic_infos.add(bili_dynamic_item)
                else:
                    if dynamic_item.get("type") == "DYNAMIC_TYPE_FORWARD":
                        orig_dynamic_item = dynamic_item.get("orig", {})
                        orig_dynamic_id_str = orig_dynamic_item.get("id_str")
                        orig_single_dynamic_resp = {
                            "code": 0,
                            "data": {"item": orig_dynamic_item},
                        }
                        if (
                            orig_dynamic_id_str
                            and orig_dynamic_item.get("type") != "DYNAMIC_TYPE_NONE"
                        ):
                            try:
                                orig_id_int = int(orig_dynamic_id_str)
                            except (TypeError, ValueError):
                                orig_id_int = 0
                            if orig_id_int and orig_id_int not in page_orig_ids:
                                page_orig_ids.append(orig_id_int)
                            orig_bili_dynamic_item = BiliDynamicItem(
                                dynamic_id=orig_dynamic_id_str,
                                dynamic_raw_resp=orig_single_dynamic_resp,
                                is_use_available_proxy=self.is_use_available_proxy,
                            )
                            self.dynamic_infos.add(orig_bili_dynamic_item)
                        else:
                            if (
                                orig_dynamic_item
                                and orig_dynamic_item.get("type") != "DYNAMIC_TYPE_NONE"
                            ):
                                get_others_lot_log.warning(
                                    f"转发动态的原动态缺失或类型异常，无法解析原动态，转发动态dynamic_id={dynamic_item.get('id_str')}"
                                )
                        # 提取 at 用户信息
                        module_dynamic = (dynamic_item.get("modules") or {}).get(
                            "module_dynamic"
                        ) or {}
                        desc = module_dynamic.get("desc") or {}
                        rich_text_nodes = desc.get("rich_text_nodes") or []
                        dynamic_text = desc.get("text") or ""
                        # O(n) 过滤出 AT 类型的节点
                        at_users_nodes = [
                            x
                            for x in rich_text_nodes
                            if x.get("type") == "RICH_TEXT_NODE_TYPE_AT"
                        ]
                        need_at_usernames = re.findall("//@(.{0,20}):", dynamic_text)
                        for need_at_username in need_at_usernames:
                            for i in at_users_nodes:
                                if need_at_username in (i.get("text") or ""):
                                    need_uid = i.get("rid")
                                    self._add_pub_lot_user(need_uid)
            # 处理折叠内容
            inplace_fold = data.get("inplace_fold")
            if inplace_fold:
                for i in inplace_fold:
                    if i.get("dynamic_ids"):
                        for dyn_id in i.get("dynamic_ids"):
                            ret_list.append(dyn_id)
                    get_others_lot_log.warning(
                        f"遇到折叠动态内容(inplace_fold)，当前未处理该类型，内容={i}"
                    )
            if not data.get("has_more") and len(ret_list) == 0:
                return None
            return ret_list
        except Exception as _e:
            get_others_lot_log.exception(_e)
            raise _e
