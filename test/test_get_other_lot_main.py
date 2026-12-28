"""
测试 get_other_lot_main.py 中的核心解析逻辑。

运行方式：
    cd /home/minato_aqua/BilibiliExplosion/FastapiApp
    uv run pytest test/test_get_other_lot_main.py -v

注意：
    mock 响应数据从 test/fixtures/ 目录的 JSON 文件加载。
    获取方式：在浏览器中打开 B站动态页面，从 Network 面板复制对应的 API 响应，
    填入 test/fixtures/ 下对应的 JSON 文件中。
"""

import asyncio
import datetime
from copy import deepcopy
from dataclasses import field
from types import SimpleNamespace

import pytest

from Service.GetOthersLotDyn import (
    BiliDynamicItem,
    BiliSpaceUserItem,
    OfficialLotType,
    manual_reply_judge,
)
from CONFIG import settings
from Service.GetOthersLotDyn.Sql.models import TLotdyninfo
from Service.GetOthersLotDyn.Sql.sql_helper import LotUserFetchStat, TargetUserItem
from Service.GetOthersLotDyn.core import user_pool_service as ups
from Service.GetOthersLotDyn.parser.dynamic_detail_parsed import DynamicDetailParsed
from Service.GetOthersLotDyn.filter.lottery_filter import is_need_lot

# ============================================================================
# 从 JSON 文件加载 mock 响应数据
# 文件位于 test/fixtures/ 目录，可手动填入真实的 B站 API 响应
# ============================================================================
import json
import os

_FIXTURES_DIR = os.path.join(os.path.dirname(__file__), "fixtures")


def _load_fixture(filename: str):
    """从 test/fixtures/ 目录加载 JSON 响应数据

    :param filename: fixtures 目录下的文件名
    :return: 解析后的 dict/list；文件为空或不存在时返回 None
    """
    filepath = os.path.join(_FIXTURES_DIR, filename)
    if not os.path.exists(filepath):
        return None
    with open(filepath, "r", encoding="utf-8") as f:
        data = json.load(f)
    # 空模板文件（{}）视为未填入数据
    if data == {} or data == []:
        return None
    return data


# 已填入数据的 fixtures（可直接用于断言）
MOCK_DYNAMIC_DETAIL_RESP = _load_fixture("dynamic_detail_resp.json")
MOCK_FORWARDED_DYNAMIC_RESP = _load_fixture("forwarded_dynamic_resp.json")
MOCK_DYNAMIC_NOT_FOUND_RESP = _load_fixture("dynamic_not_found_resp.json")
MOCK_DYNAMIC_412_RESP = _load_fixture("dynamic_412_resp.json")
MOCK_SPACE_DYNAMIC_RESP = _load_fixture("space_dynamic_resp.json")
MOCK_REPLY_RESP = _load_fixture("reply_resp.json")

# 待手动填入的 fixtures（未填入时为 None，相关测试会跳过）
MOCK_DYNAMIC_DETAIL_RESP_VIDEO = _load_fixture("dynamic_detail_resp_video.json")
MOCK_DYNAMIC_DETAIL_RESP_ARTICLE = _load_fixture("dynamic_detail_resp_article.json")
MOCK_DYNAMIC_DETAIL_RESP_CHARGE_LOT = _load_fixture(
    "dynamic_detail_resp_charge_lot.json"
)
MOCK_DYNAMIC_DETAIL_RESP_RESERVE_LOT = _load_fixture(
    "dynamic_detail_resp_reserve_lot.json"
)
MOCK_DYNAMIC_DETAIL_RESP_OFFICIAL_LOT = _load_fixture(
    "dynamic_detail_resp_official_lot.json"
)
MOCK_DYNAMIC_DETAIL_RESP_PINNED = _load_fixture("dynamic_detail_resp_pinned.json")
MOCK_DYNAMIC_DETAIL_RESP_4101128 = _load_fixture("dynamic_detail_resp_4101128.json")
MOCK_SPACE_DYNAMIC_RESP_EMPTY = _load_fixture("space_dynamic_resp_empty.json")
MOCK_SPACE_DYNAMIC_RESP_NO_MORE = _load_fixture("space_dynamic_resp_no_more.json")
MOCK_REPLY_RESP_EMPTY = _load_fixture("reply_resp_empty.json")


# ============================================================================
# 辅助函数
# ============================================================================


def _make_dynamic_item(
    dynamic_id: str | int | None = None,
    dynamic_rid: int | None = None,
    dynamic_type: int = 2,
) -> BiliDynamicItem:
    """创建 BiliDynamicItem 实例，跳过 __post_init__ 校验"""
    item = BiliDynamicItem.__new__(BiliDynamicItem)
    item.dynamic_id = dynamic_id
    item.dynamic_rid = dynamic_rid
    item.dynamic_type = dynamic_type
    item.dynamic_raw_resp = {}
    item.dynamic_raw_detail = {}
    item.bili_judge_lottery_result = BiliDynamicItem.__dataclass_fields__[
        "bili_judge_lottery_result"
    ].default_factory()
    item.is_lot_orig = False
    item.is_use_available_proxy = True
    return item


def _make_lot_dyn_info(**kwargs) -> TLotdyninfo:
    """创建 TLotdyninfo 实例，填充默认值"""
    defaults = {
        "dynId": 1000000000000000000,
        "dynamicUrl": "https://t.bilibili.com/1000000000000000000",
        "authorName": "测试UP主",
        "up_uid": 123456,
        "pubTime": datetime.datetime.now() - datetime.timedelta(days=3),
        "dynContent": "转发抽奖！关注+转发即可参与",
        "commentCount": 100,
        "repostCount": 200,
        "likeCount": 50,
        "officialLotType": "",
        "officialLotId": None,
        "isOfficialAccount": 0,
        "dynLotRound_id": 1,
        "rawJsonStr": None,
    }
    defaults.update(kwargs)
    return TLotdyninfo(**defaults)


def _extract_dynamic_id_from_mock(mock_resp: dict) -> str | None:
    """从 mock API 响应中提取 dynamic_id（id_str）"""
    try:
        return mock_resp["data"]["item"]["id_str"]
    except (KeyError, TypeError):
        return None


def _extract_space_dynamic_ids_from_mock(mock_resp: dict) -> list[str]:
    """从空间动态 mock 响应中提取所有 dynamic_id"""
    try:
        return [item["id_str"] for item in mock_resp["data"]["items"]]
    except (KeyError, TypeError):
        return []


# ============================================================================
# 测试: BiliDynamicItem.__solve_dynamic_item_detail — 动态详情解析
# ============================================================================


class TestDynamicItemDetailParsing:
    """测试 __solve_dynamic_item_detail 对各种动态响应的解析"""

    @pytest.mark.asyncio
    async def test_parse_normal_dynamic(self):
        """测试解析普通动态（非转发）"""
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("MOCK_DYNAMIC_DETAIL_RESP 未填入真实数据，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed), (
            "返回类型应为 DynamicDetailParsed"
        )
        assert result.is_valid(), "解析结果应有效（dynamic_id 不为空）"
        assert result.rawJSON is not None, "rawJSON 不应为空"
        assert result.dynamic_id == "1216239392159432721"
        assert result.author_uid == 80696429
        assert result.author_name == "恋与制作人"
        assert result.pub_ts == 1782016200
        assert result.pub_time == "2026年06月21日 12:40"
        assert result.type == "2"
        assert result.rid == "398757595"
        assert result.comment_count == 9
        assert result.forward_count == 2
        assert result.like_count == 98
        assert result.official_verify_type == 1
        assert result.relation == 1
        assert result.card_stype == "DYNAMIC_TYPE_DRAW"
        assert result.is_liked == 0
        assert "凌肖生日快乐" in result.dynamic_content
        assert result.module_dynamic is not None

    @pytest.mark.asyncio
    async def test_parse_forwarded_dynamic(self):
        """测试解析转发动态（含 orig 原始动态信息）"""
        resp = deepcopy(MOCK_FORWARDED_DYNAMIC_RESP)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("MOCK_FORWARDED_DYNAMIC_RESP 未填入真实数据，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        assert result.is_valid()
        assert result.rawJSON is not None
        # 转发动态应包含原始动态信息
        if result.orig_dynamic_id:
            assert result.orig_name is not None, "转发动态应包含 orig_name"
            assert result.orig_mid is not None, "转发动态应包含 orig_mid"
            assert result.orig_author_uid == result.orig_mid, (
                "orig_author_uid 应暴露原动态发布者 uid"
            )
            assert result.orig_author_uid != result.author_uid, (
                "原动态发布者 uid 不应等于转发者 uid"
            )
            assert result.orig_pub_ts is not None, "转发动态应包含 orig_pub_ts"
            assert result.orig_dynamic_content is not None, (
                "转发动态应包含 orig_dynamic_content"
            )

    @pytest.mark.asyncio
    async def test_parse_dynamic_not_found(self):
        """测试动态不存在（code=4101131）"""
        resp = deepcopy(MOCK_DYNAMIC_NOT_FOUND_RESP)
        result = await _make_dynamic_item(
            dynamic_id=9999999999999999999
        )._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        assert not result.is_valid(), "不存在的动态应返回无效结果"
        assert result.rawJSON is None, "不存在的动态 rawJSON 应为 None"

    @pytest.mark.asyncio
    async def test_parse_dynamic_with_empty_data(self):
        """测试 data 为 None 的响应"""
        resp = {"code": 0, "data": None}
        result = await _make_dynamic_item(
            dynamic_id=1
        )._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        assert not result.is_valid()
        assert result.rawJSON is None

    @pytest.mark.asyncio
    async def test_parse_dynamic_has_major_archive(self):
        """测试含视频稿件(major.archive)的动态"""
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("MOCK_DYNAMIC_DETAIL_RESP 未填入真实数据，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        if result.rawJSON:
            assert result.module_dynamic is not None, "应包含 module_dynamic"

    @pytest.mark.asyncio
    async def test_parse_dynamic_has_major_opus(self):
        """测试含图文(opus)的动态"""
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("MOCK_DYNAMIC_DETAIL_RESP 未填入真实数据，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        if result.rawJSON:
            assert result.card_stype is not None, "应包含 card_stype"


# ============================================================================
# 测试: manual_reply_judge — 人工回复判断（JS 引擎）
# ============================================================================


class TestManualReplyJudge:
    """测试人工回复判断逻辑"""

    # ---- 需要人工回复的动态内容 ----
    NEED_MANUAL_CASES = [
        "评论告诉我想看什么",  # manual_re1
        "评论说出你的理由",  # manual_re2
        "评论对一下",  # manual_re3
        "猜对答案的有奖",  # manual_re4
        "大家来说说自己的想法",  # manual_re5
        "艾特你的朋友一起来",  # manual_re6
        "最先猜中的有奖",  # manual_re7
        "新衣回直播",  # manual_re8
        "留言给点建议",  # manual_re9
        "评论送祝福",  # manual_re11
        "评论讨论一下",  # manual_re12
        "评论说出你的想法",  # manual_re14
        "评论分享你的经历",  # manual_re15
        "评论聊一聊",  # manual_re16
        "评接力",  # manual_re17
        "聊聊这个话题",  # manual_re18
        "评论扣1",  # manual_re19
        "转发分享给朋友",  # manual_re20
        "评论告诉我",  # manual_re21
        "评论唠一唠",  # manual_re22
        "今日话题",  # manual_re23
        "说答案",  # manual_re24
        "说出你的想法",  # manual_re25
        "为中国队加油",  # manual_re26
        "评论你最喜欢的话",  # manual_re27
        "评论最喜欢的事情",  # manual_re28
        "分享你的经历",  # manual_re29
        "分享心情",  # manual_re30
        "评论一句",  # manual_re31
        "评论包含关键词",  # manual_re31 (变体)
        "转关评下方视频",  # manual_re32
        "分享美好",  # manual_re33
        "视频弹幕抽奖",  # manual_re34
        "生日快乐",  # manual_re35
        "一句话形容",  # manual_re36
        "分享喜爱",  # manual_re38
        "评论最喜欢",  # manual_re39
        "带话题晒",  # manual_re40
        "分享有趣的事",  # manual_re41
        "送出祝福",  # manual_re42
        "评论原因",  # manual_re43
        "答案参与抽奖",  # manual_re47
        "唠唠",  # manual_re48
        "分享一下",  # manual_re49
        "评论你的故事",  # manual_re50
        "告诉我想什么",  # manual_re51
        "发布图文动态",  # manual_re53
        "视频评论",  # manual_re54
        "复zhi",  # manual_re55
        "多少合适",  # manual_re56
        "喜欢哪一款",  # manual_re57
        "有没有人？",  # manual_re58 (需要问号)
    ]

    # ---- 不需要人工回复的动态内容 ----
    NO_MANUAL_CASES = [
        "关注+转发即可参与抽奖，三天后开奖",
        "转发此动态抽三位粉丝送周边",
        "抽奖来啦！关注转发评论三连",
        "【抽奖】转发+关注，抽5位幸运儿",
        "互动抽奖 转发关注",
        "转发动态抽奖 关注我",
        "关注转发抽奖",
        "在评论区随便说点什么 抽奖",
        "来抽奖了 关注转发",
        "关注+转发 抽",
    ]

    def test_needs_manual_reply(self):
        """测试需要人工回复的动态内容"""
        for content in self.NEED_MANUAL_CASES:
            result = manual_reply_judge.call("manual_reply_judge", content)
            assert result is True, f"内容应触发人工回复: {content}"

    def test_no_manual_reply_needed(self):
        """测试不需要人工回复的动态内容"""
        for content in self.NO_MANUAL_CASES:
            result = manual_reply_judge.call("manual_reply_judge", content)
            assert result is not True, f"内容不应触发人工回复: {content}"

    def test_manual_reply_with_special_chars(self):
        """测试包含特殊字符的动态内容"""
        # 全角符号替换测试
        content = "评论「说出」你的想法"
        result = manual_reply_judge.call("manual_reply_judge", content)
        assert result is True, "全角符号替换后应正确判断"

    def test_manual_reply_empty_content(self):
        """测试空内容"""
        result = manual_reply_judge.call("manual_reply_judge", "")
        assert result is not True, "空内容不应触发人工回复"


# ============================================================================
# 测试: is_need_lot — 抽奖过滤逻辑（独立函数）
# ============================================================================


class TestIsNeedLot:
    """测试 is_need_lot 过滤逻辑（lottery_filter.is_need_lot 独立函数）"""

    def setup_method(self):
        self.get_dyn_ts = int(datetime.datetime.now().timestamp())

    def test_normal_lot_passes(self):
        """正常抽奖动态应该通过过滤"""
        lot = _make_lot_dyn_info(
            officialLotType="",
            isOfficialAccount=0,
            commentCount=100,
            repostCount=200,
            pubTime=datetime.datetime.now() - datetime.timedelta(days=3),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is True

    def test_official_lot_filtered(self):
        """官方抽奖应该被过滤"""
        lot = _make_lot_dyn_info(
            officialLotType=OfficialLotType.official_lot.value,
        )
        assert is_need_lot(lot, self.get_dyn_ts) is False

    def test_charge_lot_filtered(self):
        """充电抽奖应该被过滤"""
        lot = _make_lot_dyn_info(
            officialLotType=OfficialLotType.charge_lot.value,
        )
        assert is_need_lot(lot, self.get_dyn_ts) is False

    def test_reserve_lot_filtered(self):
        """预约抽奖应该被过滤"""
        lot = _make_lot_dyn_info(
            officialLotType=OfficialLotType.reserve_lot.value,
        )
        assert is_need_lot(lot, self.get_dyn_ts) is False

    def test_origin_dyn_passes_within_20_days(self):
        """抽奖动态的源动态在20天内应通过"""
        lot = _make_lot_dyn_info(
            officialLotType=OfficialLotType.lot_dyn_origin_dyn.value,
            pubTime=datetime.datetime.now() - datetime.timedelta(days=15),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is True

    def test_origin_dyn_filtered_after_20_days(self):
        """抽奖动态的源动态超过20天应被过滤"""
        lot = _make_lot_dyn_info(
            officialLotType=OfficialLotType.lot_dyn_origin_dyn.value,
            pubTime=datetime.datetime.now() - datetime.timedelta(days=25),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is False

    def test_non_official_old_dynamic_filtered(self):
        """非官方号超过10天的动态应被过滤"""
        lot = _make_lot_dyn_info(
            officialLotType="",
            isOfficialAccount=0,
            commentCount=100,
            repostCount=200,
            pubTime=datetime.datetime.now() - datetime.timedelta(days=12),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is False

    def test_official_account_within_7_days_passes(self):
        """官方号 7 天内的动态应通过（>7 天统一丢弃）"""
        lot = _make_lot_dyn_info(
            officialLotType="",
            isOfficialAccount=1,
            commentCount=50,
            repostCount=50,
            pubTime=datetime.datetime.now() - datetime.timedelta(days=6),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is True

    def test_over_7_days_discarded_regardless_of_engagement(self):
        """>7 天的动态直接丢弃，不再靠互动量兜底（官方号也一样）"""
        lot = _make_lot_dyn_info(
            officialLotType="",
            isOfficialAccount=1,
            commentCount=500,
            repostCount=500,
            pubTime=datetime.datetime.now() - datetime.timedelta(days=8),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is False

    def test_official_account_over_15_days_filtered(self):
        """官方号超过15天的动态应被过滤"""
        lot = _make_lot_dyn_info(
            officialLotType="",
            isOfficialAccount=1,
            commentCount=50,
            repostCount=50,
            pubTime=datetime.datetime.now() - datetime.timedelta(days=18),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is False

    def test_low_engagement_filtered(self):
        """低评论低转发的动态（超过2小时）应被过滤"""
        # get_dyn_ts 设为现在，pubTime 设为3天前，确保时间差 > 2小时
        self.get_dyn_ts = int(datetime.datetime.now().timestamp())
        lot = _make_lot_dyn_info(
            officialLotType="",
            isOfficialAccount=0,
            commentCount=5,
            repostCount=3,
            pubTime=datetime.datetime.now() - datetime.timedelta(days=3),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is False

    def test_very_old_pubtime_filtered(self):
        """pubTime 年份小于2000的应被过滤"""
        lot = _make_lot_dyn_info(
            pubTime=datetime.datetime(1970, 1, 1),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is False

    def test_recent_dynamic_passes_regardless_of_engagement(self):
        """发布时间与获取时间间隔小于2小时的动态不按评论转发数过滤"""
        lot = _make_lot_dyn_info(
            officialLotType="",
            isOfficialAccount=0,
            commentCount=1,
            repostCount=1,
            pubTime=datetime.datetime.now() - datetime.timedelta(hours=1),
        )
        assert is_need_lot(lot, self.get_dyn_ts) is True


# ============================================================================
# 测试: BiliSpaceUserItem._solve_space_dynamic — 空间动态解析
# ============================================================================


class TestSpaceDynamicParsing:
    """测试空间动态解析"""

    @pytest.mark.asyncio
    async def test_parse_space_with_forward_dynamic(self):
        """测试解析含转发动态的空间响应"""
        if not MOCK_SPACE_DYNAMIC_RESP:
            pytest.skip("space_dynamic_resp.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_SPACE_DYNAMIC_RESP)
        if not resp.get("data", {}).get("items"):
            pytest.skip("MOCK_SPACE_DYNAMIC_RESP 未填入真实数据，跳过测试")

        user_item = BiliSpaceUserItem.__new__(BiliSpaceUserItem)
        user_item.uid = 123456
        user_item.lot_round_id = 1
        user_item._offset = 0
        user_item.dynamic_infos = set()
        user_item.pub_lot_users = set()
        user_item._pub_lot_uids = set()
        user_item.updateNum = 0
        user_item.is_use_available_proxy = True
        user_item.lot_user_info = None
        user_item.params = None

        result = await user_item._solve_space_dynamic(resp, isPubLotUser=False)

        assert result is not None, "返回的动态ID列表不应为空"
        assert len(result) > 0, "应至少解析出一条动态"

    @pytest.mark.asyncio
    async def test_parse_space_as_pub_lot_user(self):
        """测试解析发布抽奖用户的空间（isPubLotUser=True）"""
        if not MOCK_SPACE_DYNAMIC_RESP:
            pytest.skip("space_dynamic_resp.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_SPACE_DYNAMIC_RESP)
        if not resp.get("data", {}).get("items"):
            pytest.skip("MOCK_SPACE_DYNAMIC_RESP 未填入真实数据，跳过测试")

        user_item = BiliSpaceUserItem.__new__(BiliSpaceUserItem)
        user_item.uid = 123456
        user_item.lot_round_id = 1
        user_item._offset = 0
        user_item.dynamic_infos = set()
        user_item.pub_lot_users = set()
        user_item._pub_lot_uids = set()
        user_item.updateNum = 0
        user_item.is_use_available_proxy = True
        user_item.lot_user_info = None
        user_item.params = None

        result = await user_item._solve_space_dynamic(resp, isPubLotUser=True)

        assert result is not None
        assert len(result) > 0
        # 发布抽奖用户的空间动态会被加入 dynamic_infos
        assert len(user_item.dynamic_infos) > 0, (
            "发布抽奖用户的动态应被加入 dynamic_infos"
        )

    @pytest.mark.asyncio
    async def test_parse_space_empty_items(self):
        """测试空 items 的空间响应"""
        resp = {
            "code": 0,
            "data": {
                "items": [],
                "has_more": False,
                "offset": "",
            },
        }

        user_item = BiliSpaceUserItem.__new__(BiliSpaceUserItem)
        user_item.uid = 123456
        user_item.lot_round_id = 1
        user_item._offset = 0
        user_item.dynamic_infos = set()
        user_item.pub_lot_users = set()
        user_item._pub_lot_uids = set()
        user_item.updateNum = 0
        user_item.is_use_available_proxy = True
        user_item.lot_user_info = None
        user_item.params = None

        result = await user_item._solve_space_dynamic(resp, isPubLotUser=False)

        # 空 items + has_more=False 时返回 None
        assert result is None, "空 items 且无更多数据时返回 None"


# ============================================================================
# 测试: 额外 fixture 文件 — 不同类型的动态响应
# 这些测试在对应的 JSON 文件填入真实数据后才会运行
# ============================================================================


class TestAdditionalFixtures:
    """测试额外的 fixture 文件（需手动填入真实 API 响应后才会运行）"""

    @pytest.mark.asyncio
    async def test_parse_video_dynamic(self):
        """测试解析视频类型动态（dynamic_detail_resp_video.json）"""
        if not MOCK_DYNAMIC_DETAIL_RESP_VIDEO:
            pytest.skip("dynamic_detail_resp_video.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP_VIDEO)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("响应中未找到 dynamic_id，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        assert result.is_valid(), "视频动态解析结果应有效"
        assert result.rawJSON is not None

    @pytest.mark.asyncio
    async def test_parse_article_dynamic(self):
        """测试解析文章类型动态（dynamic_detail_resp_article.json）"""
        if not MOCK_DYNAMIC_DETAIL_RESP_ARTICLE:
            pytest.skip("dynamic_detail_resp_article.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP_ARTICLE)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("响应中未找到 dynamic_id，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        assert result.is_valid(), "文章动态解析结果应有效"
        assert result.rawJSON is not None

    @pytest.mark.asyncio
    async def test_parse_charge_lot_dynamic(self):
        """测试解析充电抽奖动态（dynamic_detail_resp_charge_lot.json）"""
        if not MOCK_DYNAMIC_DETAIL_RESP_CHARGE_LOT:
            pytest.skip("dynamic_detail_resp_charge_lot.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP_CHARGE_LOT)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("响应中未找到 dynamic_id，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        assert result.is_valid(), "充电抽奖动态解析结果应有效"

    @pytest.mark.asyncio
    async def test_parse_reserve_lot_dynamic(self):
        """测试解析预约抽奖动态（dynamic_detail_resp_reserve_lot.json）"""
        if not MOCK_DYNAMIC_DETAIL_RESP_RESERVE_LOT:
            pytest.skip("dynamic_detail_resp_reserve_lot.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP_RESERVE_LOT)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("响应中未找到 dynamic_id，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        assert result.is_valid(), "预约抽奖动态解析结果应有效"

    @pytest.mark.asyncio
    async def test_parse_official_lot_dynamic(self):
        """测试解析官方抽奖动态（dynamic_detail_resp_official_lot.json）"""
        if not MOCK_DYNAMIC_DETAIL_RESP_OFFICIAL_LOT:
            pytest.skip(
                "dynamic_detail_resp_official_lot.json 未填入真实数据，跳过测试"
            )
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP_OFFICIAL_LOT)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("响应中未找到 dynamic_id，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        assert result.is_valid(), "官方抽奖动态解析结果应有效"

    @pytest.mark.asyncio
    async def test_parse_pinned_dynamic(self):
        """测试解析置顶动态（dynamic_detail_resp_pinned.json）"""
        if not MOCK_DYNAMIC_DETAIL_RESP_PINNED:
            pytest.skip("dynamic_detail_resp_pinned.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP_PINNED)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        if not dyn_id:
            pytest.skip("响应中未找到 dynamic_id，跳过测试")

        item = _make_dynamic_item(dynamic_id=dyn_id)
        result = await item._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        assert result.is_valid(), "置顶动态解析结果应有效"

    @pytest.mark.asyncio
    async def test_parse_dynamic_4101128(self):
        """测试动态被删除/不可见（code=4101128）（dynamic_detail_resp_4101128.json）"""
        if not MOCK_DYNAMIC_DETAIL_RESP_4101128:
            pytest.skip("dynamic_detail_resp_4101128.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_DYNAMIC_DETAIL_RESP_4101128)
        result = await _make_dynamic_item(
            dynamic_id=1
        )._BiliDynamicItem__solve_dynamic_item_detail(resp)

        assert isinstance(result, DynamicDetailParsed)
        # 4101128 错误应返回无效结果
        assert not result.is_valid(), "code=4101128 的动态应返回无效结果"

    @pytest.mark.asyncio
    async def test_parse_space_dynamic_empty(self):
        """测试空的空间动态响应（space_dynamic_resp_empty.json）"""
        if not MOCK_SPACE_DYNAMIC_RESP_EMPTY:
            pytest.skip("space_dynamic_resp_empty.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_SPACE_DYNAMIC_RESP_EMPTY)

        user_item = BiliSpaceUserItem.__new__(BiliSpaceUserItem)
        user_item.uid = 123456
        user_item.lot_round_id = 1
        user_item._offset = 0
        user_item.dynamic_infos = set()
        user_item.pub_lot_users = set()
        user_item._pub_lot_uids = set()
        user_item.updateNum = 0
        user_item.is_use_available_proxy = True
        user_item.lot_user_info = None
        user_item.params = None

        result = await user_item._solve_space_dynamic(resp, isPubLotUser=False)
        # 空 items 响应应返回 None
        assert result is None, "空空间动态响应应返回 None"

    @pytest.mark.asyncio
    async def test_parse_space_dynamic_no_more(self):
        """测试无更多动态的空间响应（space_dynamic_resp_no_more.json）"""
        if not MOCK_SPACE_DYNAMIC_RESP_NO_MORE:
            pytest.skip("space_dynamic_resp_no_more.json 未填入真实数据，跳过测试")
        resp = deepcopy(MOCK_SPACE_DYNAMIC_RESP_NO_MORE)

        user_item = BiliSpaceUserItem.__new__(BiliSpaceUserItem)
        user_item.uid = 123456
        user_item.lot_round_id = 1
        user_item._offset = 0
        user_item.dynamic_infos = set()
        user_item.pub_lot_users = set()
        user_item._pub_lot_uids = set()
        user_item.updateNum = 0
        user_item.is_use_available_proxy = True
        user_item.lot_user_info = None
        user_item.params = None

        result = await user_item._solve_space_dynamic(resp, isPubLotUser=False)
        # has_more=False 但响应中仍可能包含动态，验证解析结果为列表
        assert isinstance(result, list), "空间动态解析结果应为列表"


# ============================================================================
# 测试: GetOthersLotDynRobot — 初始化与常量
# ============================================================================


class TestConstants:
    """测试模块常量"""

    def test_max_user_list_size(self):
        """用户池容量为 120，且单轮探索配额 / 补充上限都不得超过容量"""
        cfg = settings.get_others_lot
        assert cfg.max_user_list_size == 120
        assert 0 < cfg.supplement_max_per_round <= cfg.max_user_list_size
        assert round(cfg.max_user_list_size * cfg.exploration_ratio) <= (
            cfg.supplement_max_per_round
        )

    def test_novelty_tuning_defaults(self):
        """新鲜度调优默认值（换血速度 / 剔除口径 / 来源优先级）。

        这些值是按「轮次 390 基线（1143 去重 / 196 新 / dup 83%）」定的，
        改动会直接影响池子周转速度，需要同步更新这里。
        """
        cfg = settings.get_others_lot
        # 换血：120 人 × 0.2 = 每天 24 人（约 5 天轮一遍）
        assert cfg.exploration_ratio == pytest.approx(0.2)
        # 剔除：全量轮每天一次，3 轮 = 3 天，避开隔天才有产出的账号
        assert cfg.zero_new_orig_cull_rounds == 3
        assert cfg.high_dup_cull_rounds == 3
        assert cfg.high_dup_ratio_threshold == pytest.approx(0.9)
        # 裁剪：0.5 是「明显后排」而不是「判死」
        assert cfg.diversity_penalty == pytest.approx(0.5)
        assert cfg.up_coverage_days == 7
        # 来源：源池只收转发用户，发布者 up_uid 来源已废弃；转发列表开启并翻 3 页
        assert cfg.lot_up_source_enabled is False
        assert cfg.lot_up_source_count == 0
        assert cfg.lot_up_source_days == 0
        assert cfg.lot_up_source_as_pub is False
        assert cfg.repost_user_fetch is True
        assert cfg.repost_page_limit == 3
        # 调度：全量 07:00、增量 09:00-24:00 每 2h
        assert cfg.cron_full == "0 7 * * *"
        assert cfg.cron_incremental == "0 9-23/2 * * *"
        assert cfg.incremental_max_pages == 1
        assert cfg.incremental_pub_hours == 24

    def test_min_valid_lot_threshold(self):
        """有效抽奖阈值应为正数"""
        assert settings.get_others_lot.min_valid_lot_threshold > 0

    def test_get_lot_dyn_time_limit(self):
        """抽奖动态时间限制应为正数"""
        assert settings.get_others_lot.dyn_time_limit > 0

    def test_space_dyn_concurrency(self):
        """并发统一由 CONFIG.concurrency 控制（GetOthersLotDynConfig 里已不再单独配置）。"""
        assert settings.concurrency.space_dyn > 0
        assert settings.concurrency.judge_dyn > 0
        assert not hasattr(settings.get_others_lot, "space_dyn_concurrency")


# ============================================================================
# 测试: OfficialLotType 枚举
# ============================================================================


class TestOfficialLotType:
    """测试官方抽奖类型枚举"""

    def test_enum_values(self):
        assert OfficialLotType.reserve_lot.value == "预约抽奖"
        assert OfficialLotType.charge_lot.value == "充电抽奖"
        assert OfficialLotType.official_lot.value == "官方抽奖"
        assert OfficialLotType.lot_dyn_origin_dyn.value == "抽奖动态的源动态"


# ============================================================================
# 测试: 用户池容量硬约束（超容量裁剪 / 幂等 / 补充不越界 / 轮次摘要）
# ============================================================================


class _FakeTargetUidRedisManager:
    """内存版 target_uid_list，替代真实 Redis 读写。"""

    def __init__(self, items: list[TargetUserItem]):
        self.items = [item.model_copy(deep=True) for item in items]
        self.write_count = 0

    async def get_target_uid_list(self) -> list[TargetUserItem]:
        return [item.model_copy(deep=True) for item in self.items]

    async def set_target_uid_list(self, uid_list: list[TargetUserItem]) -> None:
        self.items = [item.model_copy(deep=True) for item in uid_list]
        self.write_count += 1


class _FakeUserPoolSqlHelper:
    """只实现用户池管理用到的只读查询，返回预置的统计。

    ``novelty_stats`` 是新口径（new_orig / total_orig）；
    ``latest_round`` / ``round_stats`` 用于验证 ``zero_output_rounds`` 的逐轮累计。
    """

    def __init__(
        self,
        stats: list[LotUserFetchStat] | None = None,
        latest_round=None,
        round_stats: list[LotUserFetchStat] | None = None,
        novelty_stats: list[LotUserFetchStat] | None = None,
        authored: dict[int, int] | None = None,
        coverage: dict[int, set[int]] | None = None,
        lot_up_uids: list[tuple[int, str]] | None = None,
        orig_lot_sets: dict[int, set[int]] | None = None,
        authored_lot_sets: dict[int, set[int]] | None = None,
    ):
        self.stats = list(stats) if stats else []
        self.latest_round = latest_round
        self.round_stats = list(round_stats) if round_stats else []
        self.novelty_stats = list(novelty_stats) if novelty_stats else []
        self.authored = dict(authored) if authored else {}
        self.coverage = dict(coverage) if coverage else {}
        self.lot_up_uids = list(lot_up_uids) if lot_up_uids else []
        self.orig_lot_sets = (
            {uid: set(lots) for uid, lots in orig_lot_sets.items()}
            if orig_lot_sets
            else {}
        )
        self.authored_lot_sets = (
            {uid: set(lots) for uid, lots in authored_lot_sets.items()}
            if authored_lot_sets
            else {}
        )

    async def getUserLotOrigIdSetsByWindow(self, uid_list, days=7):
        wanted = set(uid_list)
        return {
            uid: set(lots)
            for uid, lots in self.orig_lot_sets.items()
            if uid in wanted
        }

    async def getAuthoredLotIdSetsByWindow(self, uid_list, days=7):
        wanted = set(uid_list)
        return {
            uid: set(lots)
            for uid, lots in self.authored_lot_sets.items()
            if uid in wanted
        }

    async def getUserOrigNoveltyStatsByRound(self, uid_list, lot_round_id):
        wanted = set(uid_list)
        return [stat for stat in self.novelty_stats if stat.uid in wanted]

    async def getUserAuthoredNewLotStatsByRound(self, uid_list, lot_round_id):
        wanted = set(uid_list)
        return {uid: value for uid, value in self.authored.items() if uid in wanted}

    async def getUserUpCoverage(self, uid_list, days=3):
        wanted = set(uid_list)
        return {uid: cov for uid, cov in self.coverage.items() if uid in wanted}

    async def getRecentLotUpUids(self, days=7, limit=10):
        return list(self.lot_up_uids)[:limit]

    async def getLatestFinishedRound(self):
        return self.latest_round

    async def getLatestLotDynInfoByUidList(self, uid_list):
        return []

    async def getLotUserInfoByUidList(self, uid_list):
        return {}

    async def getUserLotHitStatsByRound(self, uid_list, lot_round_id):
        wanted = set(uid_list)
        return [stat for stat in self.round_stats if stat.uid in wanted]

    async def getRecentHotLotDyns(self, days, top_n):
        return []


def _patch_user_pool(
    monkeypatch: pytest.MonkeyPatch,
    redis: _FakeTargetUidRedisManager,
    stats: list[LotUserFetchStat] | None = None,
    comment_users: list[TargetUserItem] | None = None,
    latest_round=None,
    round_stats: list[LotUserFetchStat] | None = None,
    novelty_stats: list[LotUserFetchStat] | None = None,
    authored: dict[int, int] | None = None,
    coverage: dict[int, set[int]] | None = None,
    lot_up_uids: list[tuple[int, str]] | None = None,
    orig_lot_sets: dict[int, set[int]] | None = None,
    authored_lot_sets: dict[int, set[int]] | None = None,
) -> ups.LotUserPoolService:
    """把用户池服务的外部依赖替换成内存实现。"""
    monkeypatch.setattr(ups, "get_other_lot_redis_manager", redis)
    monkeypatch.setattr(
        ups,
        "SqlHelper",
        _FakeUserPoolSqlHelper(
            stats,
            latest_round,
            round_stats,
            novelty_stats=novelty_stats,
            authored=authored,
            coverage=coverage,
            lot_up_uids=lot_up_uids,
            orig_lot_sets=orig_lot_sets,
            authored_lot_sets=authored_lot_sets,
        ),
    )

    async def _fake_comment_users(self, pick_count=5, exclude_uids=None):
        return list(comment_users) if comment_users else []

    async def _fake_repost_users(self, pick_count=5, exclude_uids=None):
        # 转发来源默认开启，用例里一律返回空，避免真的去打接口
        return []

    monkeypatch.setattr(
        ups.LotUserPoolService,
        "_get_users_from_latest_lot_dyn_comment",
        _fake_comment_users,
    )
    monkeypatch.setattr(
        ups.LotUserPoolService,
        "_get_users_from_latest_lot_dyn_repost",
        _fake_repost_users,
    )
    return ups.LotUserPoolService()


class TestUserPoolCapacity:
    """容量硬约束：超容量按 new_orig 降序裁剪、幂等、补充后不越界。"""

    @staticmethod
    def _build_users() -> tuple[list[TargetUserItem], list[LotUserFetchStat]]:
        """容量 + 60 个 uid：30 高产出 + 30 total_orig==0 + 30 低产出 + 其余无统计。"""
        max_size = settings.get_others_lot.max_user_list_size
        items = [TargetUserItem(uid=1_000_000 + i) for i in range(max_size + 60)]
        stats: list[LotUserFetchStat] = []
        for index, item in enumerate(items):
            if index < 30:
                stats.append(
                    LotUserFetchStat(
                        uid=item.uid, total_orig=100, new_orig=100 - index
                    )
                )
            elif index < 60:
                # total_orig == 0：新补入 / 抓取失败，豁免剔除，但不得因此突破容量
                stats.append(LotUserFetchStat(uid=item.uid, total_orig=0, new_orig=0))
            elif index < 90:
                # 产出偏低但重复率仍在阈值内（14/20）：排在最后，但不会被剔除
                stats.append(LotUserFetchStat(uid=item.uid, total_orig=20, new_orig=6))
        return items, stats

    def test_trim_to_capacity(self):
        items, stats = self._build_users()
        max_size = settings.get_others_lot.max_user_list_size
        kept, trimmed = ups.LotUserPoolService._trim_to_capacity(
            items, stats, max_size
        )
        assert len(kept) == max_size
        assert len(trimmed) == len(items) - max_size
        kept_uids = {item.uid for item in kept}
        assert set(trimmed).isdisjoint(kept_uids)
        assert kept_uids | set(trimmed) == {item.uid for item in items}
        # 裁剪一定是从尾部砍：保留者的 new_orig 不低于任何一个被裁者
        new_orig_by_uid = {stat.uid: stat.new_orig for stat in stats}
        assert min(new_orig_by_uid.get(i.uid, 0) for i in kept) >= max(
            new_orig_by_uid.get(uid, 0) for uid in trimmed
        )
        # 保留结果维持原列表顺序（先入池者优先）
        assert [item.uid for item in kept] == sorted(
            (item.uid for item in kept)
        )

    def test_trim_ties_keep_original_order(self):
        items = [TargetUserItem(uid=7_000_000 + i) for i in range(30)]
        stats = [
            LotUserFetchStat(uid=item.uid, total_orig=10, new_orig=3) for item in items
        ]
        kept, trimmed = ups.LotUserPoolService._trim_to_capacity(items, stats, 20)
        # 同分按原列表顺序保留（先入池者优先），保留结果也维持原顺序
        assert [item.uid for item in kept] == [item.uid for item in items[:20]]
        assert trimmed == [item.uid for item in items[20:]]

    def test_trim_prefers_diverse_up_coverage(self):
        """同样 new_orig 时，UP 覆盖与已选账号高度重合的账号被后排。"""
        items = [TargetUserItem(uid=8_100_000 + i) for i in range(3)]
        stats = [
            LotUserFetchStat(uid=item.uid, total_orig=10, new_orig=5) for item in items
        ]
        coverage = {
            items[0].uid: set(range(1, 11)),  # 与 items[1] 完全重合
            items[1].uid: set(range(1, 11)),
            items[2].uid: set(range(100, 110)),  # 完全不同的 UP
        }
        kept, trimmed = ups.LotUserPoolService._trim_to_capacity(
            items,
            stats,
            2,
            coverage=coverage,
            diversity_penalty=settings.get_others_lot.diversity_penalty,
        )
        kept_uids = {item.uid for item in kept}
        assert items[0].uid in kept_uids, "先入池者按原顺序优先"
        assert items[2].uid in kept_uids, "覆盖集合不同的账号应取代完全重合的账号"
        assert trimmed == [items[1].uid]

    def test_trim_is_idempotent(self):
        items, stats = self._build_users()
        max_size = settings.get_others_lot.max_user_list_size
        kept, _ = ups.LotUserPoolService._trim_to_capacity(items, stats, max_size)
        kept_again, trimmed_again = ups.LotUserPoolService._trim_to_capacity(
            kept, stats, max_size
        )
        assert [item.uid for item in kept_again] == [item.uid for item in kept]
        assert trimmed_again == []

    @pytest.mark.asyncio
    async def test_manage_user_list_trims_many_and_is_stable(self, monkeypatch):
        items, stats = self._build_users()
        round_obj = SimpleNamespace(
            lotRound_id=401, allNum=100, lotNum=80, uselessNum=20
        )
        redis = _FakeTargetUidRedisManager(items)
        service = _patch_user_pool(
            monkeypatch, redis, stats, latest_round=round_obj, novelty_stats=stats
        )
        max_size = settings.get_others_lot.max_user_list_size

        first = await service.manage_user_list()
        assert first.before_count == len(items)
        assert first.after_count == max_size
        assert len(redis.items) == max_size
        # 新口径不再按「命中抽奖数」剔除：只有连续 new_orig=0 才剔除，
        # 本用例所有用户都是首轮（计数为 0 → 累加到 1），无人被剔除
        assert first.removed == []
        assert len(first.trimmed) == len(items) - max_size
        assert first.added == []
        # 期望保留的是 new_orig 最高的 max_size 个（同分取原顺序）
        new_orig_by_uid = {stat.uid: stat.new_orig for stat in stats}
        expected = {
            item.uid
            for item in sorted(items, key=lambda i: -new_orig_by_uid.get(i.uid, 0))[
                :max_size
            ]
        }
        assert {item.uid for item in redis.items} == expected
        # 写回 Redis 时保持原列表顺序（不是评分顺序）
        assert [item.uid for item in redis.items] == [
            item.uid for item in items if item.uid in expected
        ]

        # 第二轮：不再触发裁剪 / 剔除 / 补充，池子稳定在容量上限
        second = await service.manage_user_list()
        assert second.before_count == max_size
        assert second.after_count == max_size
        assert second.trimmed == []
        assert second.removed == []
        assert second.added == []
        assert len(redis.items) == max_size

    @pytest.mark.asyncio
    async def test_supplement_added_never_exceeds_capacity(self, monkeypatch):
        """池子有空缺时按缺口补满，不再只补探索配额，且不得超过容量。"""
        items = [TargetUserItem(uid=8_000_000 + i) for i in range(3)]
        stats = [LotUserFetchStat(uid=item.uid, total_orig=10, new_orig=5) for item in items]
        redis = _FakeTargetUidRedisManager(items)
        # 评论区故意返回 500 个用户，远超探索配额与容量上限
        comment_users = [TargetUserItem(uid=9_000_000 + i) for i in range(500)]
        service = _patch_user_pool(
            monkeypatch, redis, stats, comment_users=comment_users
        )
        summary = await service.supplement_users()
        max_size = settings.get_others_lot.max_user_list_size
        assert summary.exploration_count == max(
            1, round(max_size * settings.get_others_lot.exploration_ratio)
        )
        assert summary.after_count == max_size
        assert len(summary.added) == max_size - len(items)
        assert summary.trimmed == []
        assert len(redis.items) == max_size

    @pytest.mark.asyncio
    async def test_supplement_trims_tail_for_exploration_quota(self, monkeypatch):
        """池子已满时：先拿到探索候选，再按 new_orig 淘汰尾部腾位置。"""
        max_size = settings.get_others_lot.max_user_list_size
        items = [TargetUserItem(uid=6_000_000 + i) for i in range(max_size)]
        stats = [
            LotUserFetchStat(uid=item.uid, total_orig=10, new_orig=max_size - i)
            for i, item in enumerate(items)
        ]
        # 候选要够探索配额（容量 × exploration_ratio）
        comment_users = [
            TargetUserItem(uid=9_100_000 + i) for i in range(max_size)
        ]
        redis = _FakeTargetUidRedisManager(items)
        round_obj = SimpleNamespace(
            lotRound_id=402, allNum=100, lotNum=80, uselessNum=20
        )
        service = _patch_user_pool(
            monkeypatch,
            redis,
            stats,
            comment_users=comment_users,
            latest_round=round_obj,
            novelty_stats=stats,
        )
        summary = await service.supplement_users()
        max_size = settings.get_others_lot.max_user_list_size
        assert summary.after_count == max_size
        assert len(summary.added) == summary.exploration_count
        assert len(summary.evicted_for_exploration) == summary.exploration_count
        # 淘汰的是 new_orig 最低的尾部用户
        assert set(summary.evicted_for_exploration) == {
            item.uid for item in items[-summary.exploration_count :]
        }
        assert len(redis.items) == max_size

    @pytest.mark.asyncio
    async def test_supplement_keeps_pool_when_no_candidates(self, monkeypatch):
        """来源全挂时不得把池子砍空（没有候选就不腾位置）。"""
        max_size = settings.get_others_lot.max_user_list_size
        items = [TargetUserItem(uid=6_000_000 + i) for i in range(max_size + 74)]
        stats = [
            LotUserFetchStat(uid=item.uid, total_orig=2, new_orig=2) for item in items
        ]
        redis = _FakeTargetUidRedisManager(items)
        service = _patch_user_pool(monkeypatch, redis, stats)
        summary = await service.supplement_users()
        assert summary.added == []
        assert summary.evicted_for_exploration == []
        # 超容量的部分仍由防御性截断兜住（不能突破硬上限）
        assert len(summary.trimmed) == len(items) - max_size
        assert summary.after_count == max_size
        assert len(redis.items) == max_size

    @pytest.mark.asyncio
    async def test_default_uids_fallback_is_capped(self, monkeypatch):
        """默认名单仍只在列表完全为空时兜底，但数量不得超过容量。"""
        redis = _FakeTargetUidRedisManager([])
        service = _patch_user_pool(monkeypatch, redis)
        summary = await service.supplement_users()
        max_size = settings.get_others_lot.max_user_list_size
        expected = settings.get_others_lot.default_user_uids[:max_size]
        assert summary.added == expected
        assert summary.after_count == len(expected)
        assert [item.uid for item in redis.items] == expected
        assert len(redis.items) <= max_size

    @pytest.mark.asyncio
    async def test_push_round_summary_shows_three_counts(self, monkeypatch):
        pushed: list[tuple[str, str]] = []

        async def _fake_pushme(title, content, push_type="text"):
            pushed.append((title, content))

        monkeypatch.setattr(ups, "a_pushme", _fake_pushme)
        summary = ups.LotUserPoolSummary(
            before_count=194,
            after_count=40,
            added=[901],
            removed=[1, 2],
            active_in_window=18,
            round_id=366,
            round_all=100,
            round_lot=80,
            round_useless=20,
            trimmed=[3, 4, 5],
        )
        await ups.LotUserPoolService().push_round_summary(summary)
        assert len(pushed) == 1
        content = pushed[0][1]
        assert "194 -> 40个" in content
        assert "剔除" in content and "2个" in content
        assert "超容量裁剪" in content and "3个" in content
        assert "新补充" in content and "1个" in content


class TestUserPoolZeroOutputCull:
    """剔除口径：连续 new_orig=0 / 高重复率 / 连续无产出，首轮均豁免。"""

    @pytest.mark.asyncio
    async def test_cull_zero_new_orig_and_high_dup(self, monkeypatch):
        n_new = max(1, settings.get_others_lot.zero_new_orig_cull_rounds)
        n_dup = max(1, settings.get_others_lot.high_dup_cull_rounds)
        n_zero = max(1, settings.get_others_lot.zero_output_cull_rounds)
        dup_threshold = float(settings.get_others_lot.high_dup_ratio_threshold)
        if min(n_new, n_dup, n_zero) < 2:
            pytest.skip("剔除阈值 < 2，无法覆盖「首轮豁免」语义")

        # 连续 new_orig=0，本轮再 +1 到阈值
        no_new = TargetUserItem(uid=1_001, zero_new_orig_rounds=n_new - 1)
        # 首次 new_orig=0：累加到 1，未达阈值
        first_empty = TargetUserItem(uid=1_002)
        # 有新增原动态：计数清零
        productive = TargetUserItem(uid=1_003, zero_new_orig_rounds=5)
        # 完全没有可统计动态：按连续无产出剔除
        no_stat = TargetUserItem(uid=1_004, zero_output_rounds=n_zero)
        # 完全没有可统计动态但首轮：豁免
        fresh = TargetUserItem(uid=1_005)
        # 本轮因代理池不可用未取到数：全部口径豁免
        excluded = TargetUserItem(uid=1_006, zero_output_rounds=n_zero)
        # 重复率长期贴着 1：再 +1 到阈值
        high_dup = TargetUserItem(uid=1_007, high_dup_rounds=n_dup - 1)

        items = [no_new, first_empty, productive, no_stat, fresh, excluded, high_dup]
        novelty_stats = [
            LotUserFetchStat(uid=1_001, total_orig=10, new_orig=0),
            LotUserFetchStat(uid=1_002, total_orig=10, new_orig=0),
            LotUserFetchStat(uid=1_003, total_orig=10, new_orig=3),
            LotUserFetchStat(uid=1_007, total_orig=20, new_orig=1),
        ]
        assert 1 - 1 / 20 > dup_threshold, "用例前提：1/20 的重复率要高于阈值"
        round_obj = SimpleNamespace(
            lotRound_id=403, allNum=100, lotNum=80, uselessNum=20
        )
        redis = _FakeTargetUidRedisManager(items)
        service = _patch_user_pool(
            monkeypatch,
            redis,
            latest_round=round_obj,
            novelty_stats=novelty_stats,
        )

        summary = await service.cull_users(exclude_uids={1_006})

        assert set(summary.removed) == {1_001, 1_004, 1_007}
        assert summary.before_count == 7
        assert summary.after_count == 4
        assert {item.uid for item in redis.items} == {
            1_002,
            1_003,
            1_005,
            1_006,
        }

    @pytest.mark.asyncio
    async def test_cull_purges_legacy_lot_up_publishers(self, monkeypatch):
        """存量发布者（is_lot_up=True）无条件清理；转发号保留且不被发布者口径加权。"""
        publisher = TargetUserItem(
            uid=1_101, is_lot_up=True, zero_new_orig_rounds=5
        )
        forwarder = TargetUserItem(uid=1_102)
        item_list = [publisher, forwarder]
        round_obj = SimpleNamespace(
            lotRound_id=404, allNum=10, lotNum=8, uselessNum=2
        )
        redis = _FakeTargetUidRedisManager(item_list)
        service = _patch_user_pool(
            monkeypatch,
            redis,
            latest_round=round_obj,
            novelty_stats=[
                LotUserFetchStat(uid=1_101, total_orig=0, new_orig=0),
                LotUserFetchStat(uid=1_102, total_orig=10, new_orig=5),
            ],
            authored={1_101: 2},
        )

        summary = await service.cull_users()

        assert 1_101 in summary.removed
        assert [item.uid for item in redis.items] == [1_102]
        assert all(not item.is_lot_up for item in redis.items)
        # 转发号仍按空间原动态口径统计，不合并发布者 authored 产出
        assert redis.items[0].new_orig_count == 5

    @pytest.mark.asyncio
    async def test_cull_purges_all_legacy_publishers_leaving_empty_pool(
        self, monkeypatch
    ):
        """池内只有存量发布者时：清理后写回空列表，由补充阶段补位。"""
        redis = _FakeTargetUidRedisManager(
            [
                TargetUserItem(uid=1_201, is_lot_up=True),
                TargetUserItem(uid=1_202, is_lot_up=True),
            ]
        )
        service = _patch_user_pool(monkeypatch, redis)

        summary = await service.cull_users()

        assert set(summary.removed) == {1_201, 1_202}
        assert summary.after_count == 0
        assert redis.items == []
        assert redis.write_count == 1

    @pytest.mark.asyncio
    async def test_enrich_counts_zero_output_rounds(self, monkeypatch):
        """每轮 enrich：total=0 累加、有产出清零；新用户与代理豁免用户不累加。"""
        round_obj = SimpleNamespace(
            lotRound_id=381, allNum=100, lotNum=80, uselessNum=20
        )
        stale = TargetUserItem(uid=2_001, zero_output_rounds=1)
        active = TargetUserItem(uid=2_002, zero_output_rounds=2)
        excluded = TargetUserItem(uid=2_003, zero_output_rounds=2)

        items = [stale, active, excluded]
        round_stats = [
            LotUserFetchStat(uid=2_001, total=0, lot=0),
            LotUserFetchStat(uid=2_002, total=5, lot=3),
            LotUserFetchStat(uid=2_003, total=0, lot=0),
            # 新用户在本轮补入，本轮统计里必然是 0
            LotUserFetchStat(uid=2_004, total=0, lot=0),
        ]
        redis = _FakeTargetUidRedisManager(items)
        service = _patch_user_pool(
            monkeypatch,
            redis,
            latest_round=round_obj,
            round_stats=round_stats,
            comment_users=[TargetUserItem(uid=2_004, uname="评论区新用户")],
        )

        await service.supplement_users(exclude_uids={2_003})

        by_uid = {item.uid: item for item in redis.items}
        assert by_uid[2_001].zero_output_rounds == 2
        assert by_uid[2_002].zero_output_rounds == 0
        assert by_uid[2_003].zero_output_rounds == 2, "代理豁免用户不累加"
        assert by_uid[2_004].zero_output_rounds == 0, "本轮新补用户首轮豁免"
        assert all(item.added_ts > 0 for item in redis.items)


class TestUserPoolOverlapCull:
    """抽奖覆盖冗余剔除：贪心顺序、K 边界、只处理转发号、缺口补满。"""

    @pytest.mark.asyncio
    async def test_overlap_greedy_picks_least_unique_and_respects_k(
        self, monkeypatch
    ):
        monkeypatch.setattr(settings.get_others_lot, "overlap_cull_enabled", True)
        monkeypatch.setattr(settings.get_others_lot, "overlap_min_lots", 4)
        monkeypatch.setattr(settings.get_others_lot, "overlap_max_unique_lots", 1)
        monkeypatch.setattr(
            settings.get_others_lot, "overlap_cull_max_per_round", 5
        )
        common = {1, 2, 3, 4}
        # A 的独有抽奖数=1（10）；B 的独有抽奖数=2（20、21）
        a = TargetUserItem(uid=10_001)
        b = TargetUserItem(uid=10_002)
        items = [a, b]
        redis = _FakeTargetUidRedisManager(items)
        service = _patch_user_pool(
            monkeypatch,
            redis,
            orig_lot_sets={
                a.uid: common | {10},
                b.uid: common | {20, 21},
            },
        )

        summary = await service.cull_users()

        assert summary.overlap_removed == [a.uid]
        assert summary.overlap_removed_unique == {a.uid: 1}
        assert summary.overlap_lost_lots == 1
        assert summary.removed == [a.uid]
        assert {item.uid for item in redis.items} == {b.uid}

    @pytest.mark.asyncio
    async def test_overlap_recomputes_after_each_cull(self, monkeypatch):
        monkeypatch.setattr(settings.get_others_lot, "overlap_cull_enabled", True)
        monkeypatch.setattr(settings.get_others_lot, "overlap_min_lots", 4)
        monkeypatch.setattr(settings.get_others_lot, "overlap_max_unique_lots", 1)
        monkeypatch.setattr(
            settings.get_others_lot, "overlap_cull_max_per_round", 5
        )
        common = {1, 2, 3, 4}
        a = TargetUserItem(uid=11_001)
        b = TargetUserItem(uid=11_002)
        # A 独有=0（9 与 B 共享）；删 A 后 9 变成 B 独有，B 独有变为 2（9、8）> K=1
        items = [a, b]
        redis = _FakeTargetUidRedisManager(items)
        service = _patch_user_pool(
            monkeypatch,
            redis,
            orig_lot_sets={
                a.uid: common | {9},
                b.uid: common | {8, 9},
            },
        )

        summary = await service.cull_users()

        assert summary.overlap_removed == [a.uid]
        assert summary.overlap_removed_unique == {a.uid: 0}
        assert summary.overlap_lost_lots == 0
        assert {item.uid for item in redis.items} == {b.uid}

    @pytest.mark.asyncio
    async def test_overlap_limits_per_round_and_picks_minimum_unique(
        self, monkeypatch
    ):
        monkeypatch.setattr(settings.get_others_lot, "overlap_cull_enabled", True)
        monkeypatch.setattr(settings.get_others_lot, "overlap_min_lots", 4)
        monkeypatch.setattr(settings.get_others_lot, "overlap_max_unique_lots", 10)
        monkeypatch.setattr(
            settings.get_others_lot, "overlap_cull_max_per_round", 1
        )
        common = {1, 2, 3, 4}
        u_more = TargetUserItem(uid=12_001)  # 独有 2
        u_least = TargetUserItem(uid=12_002)  # 独有 1
        u_most = TargetUserItem(uid=12_003)  # 独有 3
        items = [u_more, u_least, u_most]
        redis = _FakeTargetUidRedisManager(items)
        service = _patch_user_pool(
            monkeypatch,
            redis,
            orig_lot_sets={
                u_more.uid: common | {100, 101},
                u_least.uid: common | {200},
                u_most.uid: common | {300, 301, 302},
            },
        )

        summary = await service.cull_users()

        assert summary.overlap_removed == [u_least.uid]
        assert summary.overlap_removed_unique == {u_least.uid: 1}
        assert summary.overlap_lost_lots == 1
        assert {item.uid for item in redis.items} == {u_more.uid, u_most.uid}

    @pytest.mark.asyncio
    async def test_overlap_purges_legacy_publisher_before_coverage(self, monkeypatch):
        """存量发布者先被清理，不再计入转发号覆盖集合。"""
        monkeypatch.setattr(settings.get_others_lot, "overlap_cull_enabled", True)
        monkeypatch.setattr(settings.get_others_lot, "overlap_min_lots", 4)
        monkeypatch.setattr(settings.get_others_lot, "overlap_max_unique_lots", 1)
        monkeypatch.setattr(
            settings.get_others_lot, "overlap_cull_max_per_round", 5
        )
        lots = {1, 2, 3, 4}
        publisher = TargetUserItem(uid=13_001, is_lot_up=True)
        forwarder_a = TargetUserItem(uid=13_002, is_lot_up=False)
        forwarder_b = TargetUserItem(uid=13_003, is_lot_up=False)
        items = [publisher, forwarder_a, forwarder_b]
        redis = _FakeTargetUidRedisManager(items)
        service = _patch_user_pool(
            monkeypatch,
            redis,
            orig_lot_sets={
                forwarder_a.uid: set(lots),
                forwarder_b.uid: set(lots),
            },
            authored_lot_sets={publisher.uid: set(lots)},
        )

        summary = await service.cull_users()

        # 发布者被无条件清理（不算重叠剔除、不计入覆盖）；剩下的转发号互相覆盖，
        # 删掉一个（独有 0）后另一个独有 4 > 阈值 1，保留
        assert publisher.uid in summary.removed
        assert publisher.uid not in summary.overlap_removed
        assert summary.overlap_removed == [forwarder_a.uid]
        assert summary.overlap_lost_lots == 0
        assert [item.uid for item in redis.items] == [forwarder_b.uid]

    @pytest.mark.asyncio
    async def test_overlap_skips_excluded_uids_and_min_lots(self, monkeypatch):
        monkeypatch.setattr(settings.get_others_lot, "overlap_cull_enabled", True)
        monkeypatch.setattr(settings.get_others_lot, "overlap_min_lots", 4)
        monkeypatch.setattr(settings.get_others_lot, "overlap_max_unique_lots", 10)
        monkeypatch.setattr(
            settings.get_others_lot, "overlap_cull_max_per_round", 5
        )
        lots = {1, 2, 3, 4}
        excluded = TargetUserItem(uid=14_001)
        normal = TargetUserItem(uid=14_002)
        tiny = TargetUserItem(uid=14_003)  # 只有 3 条，低于 overlap_min_lots
        items = [excluded, normal, tiny]
        redis = _FakeTargetUidRedisManager(items)
        service = _patch_user_pool(
            monkeypatch,
            redis,
            orig_lot_sets={
                excluded.uid: lots,
                normal.uid: lots,
                tiny.uid: {20, 21, 22},
            },
        )

        summary = await service.cull_users(exclude_uids={excluded.uid})

        # 豁免账号不可删；低于 min_lots 的账号不参与；normal 仍可被删
        assert summary.overlap_removed == [normal.uid]
        assert excluded.uid not in summary.removed
        assert tiny.uid not in summary.removed
        assert {item.uid for item in redis.items} == {excluded.uid, tiny.uid}

    @pytest.mark.asyncio
    async def test_supplement_fills_cull_gap_beyond_exploration_quota(
        self, monkeypatch
    ):
        """剔除产生的空缺大于探索配额时，补充按缺口补满。"""
        max_size = settings.get_others_lot.max_user_list_size
        monkeypatch.setattr(settings.get_others_lot, "overlap_cull_enabled", True)
        monkeypatch.setattr(settings.get_others_lot, "overlap_min_lots", 4)
        monkeypatch.setattr(settings.get_others_lot, "overlap_max_unique_lots", 10)
        monkeypatch.setattr(
            settings.get_others_lot, "overlap_cull_max_per_round", 5
        )
        # 池子比上限少 30：剔除 5 个后缺口 35 > 探索配额(24)
        keep_count = max_size - 30
        shared_lots = {1, 2, 3, 4}
        items = [TargetUserItem(uid=15_000 + i) for i in range(keep_count)]
        for item in items[:5]:
            item.is_lot_up = False
        # 前 5 个 + 第 6 个覆盖完全相同，全部可删（单轮上限 5）
        orig_lot_sets = {item.uid: shared_lots for item in items[:5]}
        orig_lot_sets[items[5].uid] = shared_lots
        redis = _FakeTargetUidRedisManager(items)
        candidates = [
            TargetUserItem(uid=16_000 + i) for i in range(max_size)
        ]
        service = _patch_user_pool(
            monkeypatch,
            redis,
            orig_lot_sets=orig_lot_sets,
            comment_users=candidates,
        )

        cull = await service.cull_users()
        assert len(cull.overlap_removed) == 5
        gap_after_cull = max_size - cull.after_count
        assert gap_after_cull > 0

        supp = await service.supplement_users()
        assert supp.after_count == max_size
        # 缺口 > 探索配额时，新增数量应至少覆盖缺口而不是只补探索配额
        if gap_after_cull > supp.exploration_count:
            assert len(supp.added) >= gap_after_cull
        assert len(redis.items) == max_size


class TestUserPoolSupplementSources:
    """补充来源：转发列表优先、评论区兜底、禁止发布者入池、合并去重后截断。"""

    @pytest.mark.asyncio
    async def test_supplement_prefers_repost_then_comment(self, monkeypatch):
        monkeypatch.setattr(settings.get_others_lot, "repost_user_fetch", True)
        redis = _FakeTargetUidRedisManager([])
        service = _patch_user_pool(monkeypatch, redis)

        repost_users = [
            TargetUserItem(uid=7_001, uname="转发用户1"),
            TargetUserItem(uid=7_002, uname="转发用户2"),
        ]
        comment_users = [
            TargetUserItem(uid=7_002, uname="重复用户"),
            TargetUserItem(uid=7_003, uname="评论用户"),
        ]
        calls: list[tuple[str, int, set[int]]] = []

        async def _fake_repost(self, pick_count=5, exclude_uids=None):
            calls.append(("repost", pick_count, set(exclude_uids or ())))
            return list(repost_users)

        async def _fake_comment(self, pick_count=5, exclude_uids=None):
            calls.append(("comment", pick_count, set(exclude_uids or ())))
            return list(comment_users)

        monkeypatch.setattr(
            ups.LotUserPoolService,
            "_get_users_from_latest_lot_dyn_repost",
            _fake_repost,
        )
        monkeypatch.setattr(
            ups.LotUserPoolService,
            "_get_users_from_latest_lot_dyn_comment",
            _fake_comment,
        )

        summary = await service.supplement_users()

        # 转发列表先跑满补充配额，评论区只拿剩余名额
        max_size = settings.get_others_lot.max_user_list_size
        expected_pick = max(summary.exploration_count, max_size)
        assert [c[0] for c in calls] == ["repost", "comment"]
        assert calls[0][1] == expected_pick
        assert calls[1][1] == expected_pick - len(repost_users)
        assert {7_001, 7_002}.issubset(calls[1][2])
        assert summary.added == [7_001, 7_002, 7_003]
        assert summary.after_count == 3
        assert [item.uid for item in redis.items] == [7_001, 7_002, 7_003]
        # 新补用户都回填了入池时间
        assert all(item.added_ts > 0 for item in redis.items)

    @pytest.mark.asyncio
    async def test_supplement_never_adds_lot_up_publishers(self, monkeypatch):
        """禁止把近期抽奖发布者 up_uid 作为源池来源，新用户不再标记 is_lot_up。"""
        # 即使旧配置被打开，实现也不再读取发布者来源
        monkeypatch.setattr(settings.get_others_lot, "lot_up_source_enabled", True)
        redis = _FakeTargetUidRedisManager([])
        service = _patch_user_pool(
            monkeypatch,
            redis,
            lot_up_uids=[(5_001, "抽奖UP1"), (5_002, "抽奖UP2")],
            comment_users=[
                TargetUserItem(uid=5_002, uname="重复"),
                TargetUserItem(uid=5_003, uname="评论转发用户"),
            ],
        )
        calls: list[str] = []

        async def _fake_repost(self, pick_count=5, exclude_uids=None):
            calls.append("repost")
            return []

        async def _fake_comment(self, pick_count=5, exclude_uids=None):
            calls.append("comment")
            return [
                TargetUserItem(uid=5_002, uname="重复"),
                TargetUserItem(uid=5_003, uname="评论转发用户"),
            ]

        monkeypatch.setattr(
            ups.LotUserPoolService,
            "_get_users_from_latest_lot_dyn_repost",
            _fake_repost,
        )
        monkeypatch.setattr(
            ups.LotUserPoolService,
            "_get_users_from_latest_lot_dyn_comment",
            _fake_comment,
        )

        summary = await service.supplement_users()

        assert not hasattr(ups.LotUserPoolService, "_get_users_from_lot_up")
        assert calls == ["repost", "comment"]
        assert summary.added == [5_002, 5_003]
        assert {5_001, 5_002}.isdisjoint({item.uid for item in redis.items if item.is_lot_up})
        assert all(not item.is_lot_up for item in redis.items)

    @pytest.mark.asyncio
    async def test_supplement_purges_legacy_lot_up_entries(self, monkeypatch):
        """直接进入补充阶段时，存量 is_lot_up=True 条目也会被清理并由转发号补位。"""
        legacy = TargetUserItem(uid=6_001, uname="老发布者", is_lot_up=True)
        forwarder = TargetUserItem(uid=6_002, uname="老转发号")
        redis = _FakeTargetUidRedisManager([legacy, forwarder])
        service = _patch_user_pool(
            monkeypatch,
            redis,
            comment_users=[TargetUserItem(uid=6_003, uname="新评论用户")],
        )

        await service.supplement_users()

        uids = [item.uid for item in redis.items]
        assert 6_001 not in uids
        assert all(not item.is_lot_up for item in redis.items)

    @pytest.mark.asyncio
    async def test_repost_failure_falls_back_to_comment(self, monkeypatch):
        monkeypatch.setattr(settings.get_others_lot, "repost_user_fetch", True)
        redis = _FakeTargetUidRedisManager([])
        service = _patch_user_pool(monkeypatch, redis)

        async def _broken_repost(self, pick_count=5, exclude_uids=None):
            # 真实实现内部吞掉异常并返回空列表，这里模拟「不可用」
            return []

        comment_users = [TargetUserItem(uid=8_001, uname="评论兜底用户")]

        async def _fake_comment(self, pick_count=5, exclude_uids=None):
            return list(comment_users)

        monkeypatch.setattr(
            ups.LotUserPoolService,
            "_get_users_from_latest_lot_dyn_repost",
            _broken_repost,
        )
        monkeypatch.setattr(
            ups.LotUserPoolService,
            "_get_users_from_latest_lot_dyn_comment",
            _fake_comment,
        )

        summary = await service.supplement_users()

        assert summary.added == [8_001]
        assert summary.after_count == 1


class TestRepostListParsing:
    """转发列表请求构造与响应解析（不触网）。"""

    def test_build_repost_list_req_only_needs_dynamic_id(self):
        req = ups.LotUserPoolService._build_repost_list_req(123456789)
        assert req.dynamic_id == "123456789"
        # 不传 rid / dyn_type，避免评论业务类型与动态类型编码混用
        assert req.rid == 0
        assert req.dyn_type == 0

    def test_extract_repost_user_camel_and_snake_case(self):
        camel = {
            "modules": [
                {"moduleAuthor": {"mid": "700001", "author": {"name": "转发者"}}}
            ]
        }
        snake = {
            "modules": [
                {"module_author": {"mid": "700002", "author": {"name": "转发者2"}}}
            ]
        }
        user = ups.LotUserPoolService._extract_repost_user(camel)
        assert user is not None and user.uid == 700001 and user.uname == "转发者"
        assert ups.LotUserPoolService._extract_repost_user(snake).uid == 700002

        # uid 非法 / uname 为空 / 无 moduleAuthor 均丢弃
        assert (
            ups.LotUserPoolService._extract_repost_user(
                {"modules": [{"moduleAuthor": {"mid": "0", "author": {"name": "x"}}}]}
            )
            is None
        )
        assert (
            ups.LotUserPoolService._extract_repost_user(
                {"modules": [{"moduleAuthor": {"mid": "700003", "author": {}}}]}
            )
            is None
        )
        assert ups.LotUserPoolService._extract_repost_user({"modules": []}) is None


class TestTargetUserItemLegacyJson:
    """旧 Redis JSON 没有 zero_output_rounds / added_ts，必须用默认值兼容。"""

    def test_model_validate_old_json_uses_defaults(self):
        legacy = {
            "uid": 3546740766541963,
            "uname": "旧版用户",
            "last_dyn_pub_ts": 1_700_000_000,
            "last_dyn_pub_datetime": "2023-11-15T06:13:20",
            "last_round_lot_count": 2,
            "last_round_total_count": 5,
        }
        item = TargetUserItem.model_validate(legacy)

        assert item.uid == legacy["uid"]
        assert item.last_round_total_count == 5
        assert item.zero_output_rounds == 0
        assert item.added_ts == 0

        # 新字段可正常序列化 / 反序列化，不影响旧字段
        dumped = item.model_dump(mode="json")
        assert dumped["zero_output_rounds"] == 0
        again = TargetUserItem.model_validate(dumped)
        assert again == item

    def test_new_user_validation(self):
        assert ups.LotUserPoolService._is_valid_user(0, "用户") is False
        assert ups.LotUserPoolService._is_valid_user(123, "   ") is False
        assert ups.LotUserPoolService._is_valid_user(123456789, "用户") is True
        # 超过 int64 范围 / 位数异常的 uid 直接丢弃
        assert ups.LotUserPoolService._is_valid_user(10**20, "用户") is False


# ============================================================================
# 源动态 up_uid / 轮次新鲜度指标 / 源池转发号排除
# ============================================================================


class TestSourceDynamicUpUidAndFreshnessMetrics:
    def test_judge_lottery_orig_dynamic_uses_orig_author_uid(self, monkeypatch):
        """转发动态的「源动态」行必须写原作者 uid，不能写转发者 uid。"""
        from Service.GetOthersLotDyn.core import bili_dynamic_item as bdi_module

        resp = deepcopy(MOCK_FORWARDED_DYNAMIC_RESP)
        dyn_id = _extract_dynamic_id_from_mock(resp)
        assert dyn_id, "MOCK_FORWARDED_DYNAMIC_RESP 应包含真实转发动态"

        saved: list[TLotdyninfo] = []

        async def _fake_add_dyn_info(dyn, need_comment=0):
            saved.append(dyn)

        monkeypatch.setattr(bdi_module.SqlHelper, "getDynInfoByDynamicId", _async_none)
        monkeypatch.setattr(bdi_module.SqlHelper, "addDynInfo", _fake_add_dyn_info)
        monkeypatch.setattr(manual_reply_judge, "call", lambda *args, **kwargs: False)

        item = BiliDynamicItem(dynamic_id=dyn_id, dynamic_raw_resp=resp)
        asyncio.run(item.judge_lottery(lotRound_id=635))

        assert len(saved) == 2
        forward_row, orig_row = saved
        assert orig_row.up_uid == 1340190821  # 原动态发布者（崩坏星穹铁道）
        assert orig_row.authorName == "崩坏星穹铁道"
        assert forward_row.up_uid == 1268155263  # 转发者
        assert orig_row.up_uid != forward_row.up_uid

    @pytest.mark.asyncio
    async def test_add_lot_main_info_persists_novelty_metrics(self):
        """addLotMainInfo 更新已有轮次时必须持久化 3 个新鲜度指标。"""
        from sqlalchemy import text as sa_text
        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
        from Service.GetOthersLotDyn.Sql import sql_helper as sh
        from Service.GetOthersLotDyn.Sql.models import TLotmaininfo

        engine = create_async_engine("sqlite+aiosqlite://")
        async with engine.begin() as conn:
            await conn.execute(
                sa_text(
                    """CREATE TABLE t_lotmaininfo (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        lotRound_id INTEGER, allNum INTEGER, lotNum INTEGER,
                        uselessNum INTEGER, isRoundFinished INTEGER,
                        newOrigNum INTEGER, dupRatio REAL, avgLagHours REAL,
                        created_at TIMESTAMP, updated_at TIMESTAMP
                    )"""
                )
            )
        helper = type(sh.SqlHelper).__new__(type(sh.SqlHelper))
        helper.async_session = async_sessionmaker(engine, expire_on_commit=False)
        now = datetime.datetime.now()
        try:
            await helper.addLotMainInfo(
                TLotmaininfo(
                    lotRound_id=635,
                    allNum=150,
                    lotNum=150,
                    uselessNum=0,
                    isRoundFinished=0,
                    newOrigNum=0,
                    dupRatio=0.0,
                    avgLagHours=0.0,
                    created_at=now,
                    updated_at=now,
                )
            )
            await helper.addLotMainInfo(
                TLotmaininfo(
                    lotRound_id=635,
                    allNum=150,
                    lotNum=150,
                    uselessNum=0,
                    isRoundFinished=1,
                    newOrigNum=31,
                    dupRatio=0.7933,
                    avgLagHours=12.5,
                    created_at=now,
                    updated_at=now,
                )
            )
            async with helper.async_session() as session:
                row = (
                    await session.execute(
                        sa_text(
                            "SELECT newOrigNum, dupRatio, avgLagHours, isRoundFinished "
                            "FROM t_lotmaininfo WHERE lotRound_id=635"
                        )
                    )
                ).one()
            assert row[0] == 31
            assert row[1] == pytest.approx(0.7933)
            assert row[2] == pytest.approx(12.5)
            assert row[3] == 1
        finally:
            await engine.dispose()

    @pytest.mark.asyncio
    async def test_get_recent_lot_up_uids_excludes_repost_accounts(self):
        """同一 up_uid 近 7 天出现多个 authorName（转发号）不得补进源池。"""
        from sqlalchemy import text as sa_text
        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
        from Service.GetOthersLotDyn.Sql import sql_helper as sh

        engine = create_async_engine("sqlite+aiosqlite://")
        async with engine.begin() as conn:
            await conn.execute(
                sa_text(
                    """CREATE TABLE t_lotdyninfo (
                        dynId INTEGER PRIMARY KEY, dynamicUrl TEXT, authorName TEXT,
                        up_uid INTEGER, pubTime TIMESTAMP, dynContent TEXT,
                        commentCount INTEGER, repostCount INTEGER, likeCount INTEGER,
                        officialLotType TEXT, officialLotId TEXT, isOfficialAccount INTEGER,
                        dynLotRound_id INTEGER, rawJsonStr TEXT,
                        created_at TIMESTAMP, updated_at TIMESTAMP
                    )"""
                )
            )
            await conn.execute(
                sa_text(
                    """CREATE TABLE t_lot_extra_info (
                        id INTEGER PRIMARY KEY AUTOINCREMENT, ref_id INTEGER NOT NULL,
                        lot_type TEXT NOT NULL, is_lot INTEGER NOT NULL DEFAULT 0,
                        is_grand_prize INTEGER NOT NULL DEFAULT 0,
                        need_comment INTEGER NOT NULL DEFAULT 0,
                        need_repost INTEGER NOT NULL DEFAULT 0,
                        required_topic_text TEXT, prize_names TEXT, lottery_time TEXT,
                        predicted_at TIMESTAMP, created_at TIMESTAMP, updated_at TIMESTAMP
                    )"""
                )
            )
        helper = type(sh.SqlHelper).__new__(type(sh.SqlHelper))
        helper.async_session = async_sessionmaker(engine, expire_on_commit=False)
        now = datetime.datetime.now()
        try:
            async with engine.begin() as conn:
                older = now - datetime.timedelta(days=5)
                rows = [
                    # 真实发布者：近 7 天只有一个作者名
                    (1, "原作者A", 100001, now, "官方抽奖"),
                    (2, "原作者A", 100001, now, "官方抽奖"),
                    # 转发号：历史源动态把不同原作者写到同一个 up_uid 上；
                    # 其中一条落在 3~7 天前，验证 7 天检测窗口独立于候选窗口
                    (3, "原作者B", 6435997, now, "官方抽奖"),
                    (4, "原作者C", 6435997, older, "官方抽奖"),
                    # 真实发布者：只有一个作者名
                    (5, "原作者D", 200002, now, "官方抽奖"),
                ]
                for dyn_id, author_name, uid, pub_time, lot_type in rows:
                    await conn.execute(
                        sa_text(
                            "INSERT INTO t_lotdyninfo "
                            "(dynId, authorName, up_uid, pubTime, officialLotType) "
                            "VALUES (:dyn_id, :author_name, :uid, :pub_time, :lot_type)"
                        ),
                        dict(
                            dyn_id=dyn_id,
                            author_name=author_name,
                            uid=uid,
                            pub_time=pub_time,
                            lot_type=lot_type,
                        ),
                    )
                await conn.execute(
                    sa_text(
                        "INSERT INTO t_lot_extra_info (ref_id, lot_type, is_lot) "
                        "VALUES (1, 'common', 1)"
                    )
                )
            result = await helper.getRecentLotUpUids(days=3, limit=10)
            assert {uid for uid, _ in result} == {100001, 200002}
            assert 6435997 not in {uid for uid, _ in result}
        finally:
            await engine.dispose()

    @pytest.mark.asyncio
    async def test_overlap_sets_exclude_lot_dyn_origin_dyn(self):
        """officialLotType='抽奖动态的源动态' 且 is_lot=0 的 dyn 不得进入覆盖集合。"""
        from sqlalchemy import text as sa_text
        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
        from Service.GetOthersLotDyn.Sql import sql_helper as sh

        engine = create_async_engine("sqlite+aiosqlite://")
        # sqlite 没有 MySQL 的 json_unquote，测试里注册一个同名函数对齐生产语法
        from sqlalchemy import event

        @event.listens_for(engine.sync_engine, "connect")
        def _register_json_unquote(dbapi_conn, _):
            dbapi_conn.create_function("json_unquote", 1, lambda v: v)

        async with engine.begin() as conn:
            await conn.execute(
                sa_text(
                    """CREATE TABLE t_lotmaininfo (
                        lotRound_id INTEGER PRIMARY KEY, created_at TIMESTAMP
                    )"""
                )
            )
            await conn.execute(
                sa_text(
                    """CREATE TABLE t_lotuserspaceresp (
                        spaceOffset INTEGER PRIMARY KEY, spaceUid INTEGER,
                        spaceRespJson JSON, dynLotRound_id INTEGER
                    )"""
                )
            )
            await conn.execute(
                sa_text(
                    """CREATE TABLE t_lotdyninfo (
                        dynId INTEGER PRIMARY KEY, up_uid INTEGER,
                        officialLotType TEXT, created_at TIMESTAMP
                    )"""
                )
            )
            await conn.execute(
                sa_text(
                    """CREATE TABLE t_lot_extra_info (
                        id INTEGER PRIMARY KEY AUTOINCREMENT, ref_id INTEGER,
                        lot_type TEXT, is_lot INTEGER
                    )"""
                )
            )
        helper = type(sh.SqlHelper).__new__(type(sh.SqlHelper))
        helper.async_session = async_sessionmaker(engine, expire_on_commit=False)
        now = datetime.datetime.now()
        forwarder_uid = 900001
        publisher_uid = 900002
        origin_dyn = 102
        common_dyn = 103
        official_dyn = 104
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    sa_text(
                        "INSERT INTO t_lotmaininfo (lotRound_id, created_at) "
                        "VALUES (700, :now)"
                    ),
                    dict(now=now),
                )
                # 每条转发记录对应一个被转发的原动态
                for offset, dyn_id in enumerate(
                    (origin_dyn, common_dyn, official_dyn), start=1
                ):
                    await conn.execute(
                        sa_text(
                            "INSERT INTO t_lotuserspaceresp "
                            "(spaceOffset, spaceUid, spaceRespJson, dynLotRound_id) "
                            "VALUES (:offset, :uid, :json, 700)"
                        ),
                        dict(
                            offset=offset,
                            uid=forwarder_uid,
                            json=f'{{"orig": {{"id_str": "{dyn_id}"}}}}',
                        ),
                    )
                rows = [
                    # 转发来源标记：非抽奖，必须排除
                    (origin_dyn, publisher_uid, "抽奖动态的源动态"),
                    # 普通抽奖：is_lot=1，应保留
                    (common_dyn, publisher_uid, ""),
                    # 官方抽奖：应保留
                    (official_dyn, publisher_uid, "官方抽奖"),
                ]
                for dyn_id, uid, official_type in rows:
                    await conn.execute(
                        sa_text(
                            "INSERT INTO t_lotdyninfo "
                            "(dynId, up_uid, officialLotType, created_at) "
                            "VALUES (:dyn_id, :uid, :official_type, :now)"
                        ),
                        dict(
                            dyn_id=dyn_id,
                            uid=uid,
                            official_type=official_type,
                            now=now,
                        ),
                    )
                await conn.execute(
                    sa_text(
                        "INSERT INTO t_lot_extra_info (ref_id, lot_type, is_lot) "
                        "VALUES (:ref_id, 'common', 1)"
                    ),
                    dict(ref_id=common_dyn),
                )
                await conn.execute(
                    sa_text(
                        "INSERT INTO t_lot_extra_info (ref_id, lot_type, is_lot) "
                        "VALUES (:ref_id, 'common', 0)"
                    ),
                    dict(ref_id=origin_dyn),
                )
            orig_sets = await helper.getUserLotOrigIdSetsByWindow(
                [forwarder_uid], days=7
            )
            authored_sets = await helper.getAuthoredLotIdSetsByWindow(
                [publisher_uid], days=7
            )
            assert orig_sets[forwarder_uid] == {common_dyn, official_dyn}
            assert origin_dyn not in orig_sets[forwarder_uid]
            assert authored_sets[publisher_uid] == {common_dyn, official_dyn}
            assert origin_dyn not in authored_sets[publisher_uid]
        finally:
            await engine.dispose()


async def _async_none(*args, **kwargs):
    return None


# ============================================================================
# 运行入口
# ============================================================================

if __name__ == "__main__":
    pytest.main([__file__, "-v"])
