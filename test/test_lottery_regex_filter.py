"""普通动态正则初筛（LLM 前置过滤）单测。

正则来自历史 ``CommMethods.choujiangxinxipanduan``（commit 18387d7 删除，已从历史恢复），
并在 6000 条线上 ``t_lot_extra_info.is_lot`` 样本上做过复盘调整。这里覆盖：
正向命中、反向否决（含「钓鱼」歧义词收紧）、归一化（谐音/拆字/emoji 数字/全角加号）、
以及合并 pattern 与逐条模式的结果等价性。
"""

import re

import pytest

from Service.GetOthersLotDyn.filter import lottery_regex_filter as lf
from Service.GetOthersLotDyn.filter.lottery_regex_filter import (
    judge_lottery_by_regex,
    looks_like_lottery,
    normalize_dynamic_content,
)

# ----------------------------------------------------------------------------
# 正向：像抽奖
# ----------------------------------------------------------------------------
LOTTERY_CASES = [
    # —— 历史模式覆盖的经典形态 ——
    "关注+转发，抽3人送蓝牙耳机，10月30日开奖",
    "【抽】评论区留言送抱枕",
    "卷+关 抽一位送立牌",  # 谐音变体（卷→转）
    "扌由 3 位小可爱 每人一份周边",  # 拆字变体（扌由→抽）
    "本动态抽个奖，评论区随机抓一位",
    "roll 关注，送一杯奶茶",
    "转发参与，有机会获得签名照",
    "评论区里抽 5 位小伙伴送现金红包",
    "有奖互动：留言你最喜欢的一句话",
    "关注up主，抽奖送官方周边",  # 繁体 → 简体
    # —— 线上样本复盘后补充的形态 ——
    "【抽键帽盲盒】量子机甲键帽现已上市",  # 标题式方括号
    "【小报福利视频】抽！红包！记得一键三连+认真评论哦",  # 抽+红包
    "本期老规矩随机耳机一只！",  # 老规矩
    "老规矩，掉落一份游戏外设",  # 抽奖行话
    "三连掉落同款，铠雷黑川pro开箱测评",  # 三连 + 掉落
    "关注咱TOPC科技的小伙伴素质三连直接参与~",  # 三连 + 参与
    "一键4️⃣连，pick5️⃣玩家",  # emoji keycap 数字 → 一键4连
    "🎁关注➕分享星露谷游戏截图 手柄包一个",  # 全角加号归一化
    "重要的事情说三遍，送断眉CharliePuth中国巡演广东站门票",  # 送门票（长文案）
    "直播间整点送出电竞显示器，还有亲签周边不定时掉落",  # 送出 + 掉落
    "关注+评论，随机选一位幸运粉丝送出耳机",  # 随机选人
    "猜出这几首歌的名字，评论区留下答案",  # 猜谜互动
]

# ----------------------------------------------------------------------------
# 反向：明确不是抽奖
# ----------------------------------------------------------------------------
NOT_LOTTERY_CASES = [
    "",
    "   ",
    "今天吃了碗面，天气不错",
    "开奖啦！转发抽奖结果公布，中奖名单见下图",  # 开奖公告
    "这条是钓鱼，别信",  # 否定语境下的钓鱼
    "不抽奖，只是分享日常",
]


@pytest.mark.parametrize("content", LOTTERY_CASES)
def test_should_match_lottery(content: str):
    assert judge_lottery_by_regex(content).is_lottery is True, f"应初筛为抽奖: {content}"


@pytest.mark.parametrize("content", NOT_LOTTERY_CASES)
def test_should_reject_non_lottery(content: str):
    verdict = judge_lottery_by_regex(content)
    assert verdict.is_lottery is False, f"不应初筛为抽奖: {content}"


def test_negative_pattern_overrides_positive():
    """反向模式一票否决：同时含「转发/送」与「不抽奖」时判非抽奖。"""
    content = "转发本条送周边？不抽奖，只是说明一下活动规则"
    assert judge_lottery_by_regex(content).is_lottery is False


def test_fishing_activity_not_rejected():
    """「钓鱼」不再一票否决：户外钓鱼活动的抽奖不能被误杀。"""
    content = "互动抽奖 🎣【山海钓鱼奇遇季】第一阶段 TOP10 稿件出炉，每位额外获得奖励"
    assert judge_lottery_by_regex(content).is_lottery is True


def test_explain_returns_matched_pattern():
    """explain=True 才回填命中模式，避免正常运行多扫一遍。"""
    content = "关注+转发，抽3人送蓝牙耳机"
    plain = judge_lottery_by_regex(content)
    explained = judge_lottery_by_regex(content, explain=True)
    assert plain.is_lottery is True
    assert plain.matched_pattern is None
    assert explained.matched_pattern is not None


def test_merged_pattern_equivalence():
    """合并 pattern（单次扫描）必须与「逐条模式」结果完全一致。"""
    samples = [
        *LOTTERY_CASES,
        *NOT_LOTTERY_CASES,
        "随机抽一位送手办，记得转发关注",
        "转+关+评 抽 2 位送键盘",
        "今天风好大",
    ]
    for content in samples:
        text = normalize_dynamic_content(content)
        per_pattern = bool(text) and not any(
            re.search(pat, text, re.DOTALL) for pat in lf._NEGATIVE_PATTERNS
        )
        if per_pattern:
            per_pattern = any(
                re.search(pat, text, re.DOTALL) for pat in lf._POSITIVE_PATTERNS
            )
        assert judge_lottery_by_regex(content).is_lottery == per_pattern, content


def test_normalize_removes_at_mention_and_homophones():
    """@昵称被去掉、空格清零，谐音/拆字统一成标准字。"""
    assert normalize_dynamic_content("@小明 车专 扌由 苹论 卷") == "转抽评论转"


def test_normalize_che_guan_slang():
    """「车关」黑话归一化成「转关」，由通用转发模式覆盖。"""
    normalized = normalize_dynamic_content("车关 抽奖")
    assert "车关" not in normalized
    assert "转关" in normalized


def test_normalize_keycap_and_plus():
    assert normalize_dynamic_content("一键4️⃣连") == "一键4连"
    assert normalize_dynamic_content("关注➕分享") == "关注+分享"


def test_normalize_keeps_fullwidth_at():
    """历史实现只处理半角「@昵称 」，全角 ＠ 不参与去 @。"""
    assert "＠" in normalize_dynamic_content("＠好友 抽奖")


def test_normalize_empty():
    assert normalize_dynamic_content("") == ""
    verdict = judge_lottery_by_regex("   ")
    assert verdict.is_lottery is False
    assert verdict.normalized_length == 0


def test_looks_like_lottery_wrapper():
    assert looks_like_lottery("关注转发抽3人送手办") is True
    assert looks_like_lottery("今天的日落很好看") is False
