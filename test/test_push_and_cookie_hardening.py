# -*- coding: utf-8 -*-
"""推送 / cookie / 日志脱敏的回归单测（不连网络、不连 Redis）。

覆盖 2026-11 线上问题对应的两条硬约束：

1. ``CookieWrapper`` 的 -352 计数按**出口前缀**去重：一个坏出口不能把整个 cookie 池废掉；
2. ``mask_secret`` 必须把 push_key / token / cookie 打码（含文本混排形态）。
"""

from bili_common.core.log_mask import mask_secret, mask_text
from Models.AntiRisk.Bili.WebCookie import BiliWebCookie, CookieWrapper
from Utils.加密.utils import GenWebCookieParams


def _cookie() -> CookieWrapper:
    ck = BiliWebCookie(
        gen_web_cookie_params=GenWebCookieParams(
            ua="test-ua",
            window_h=1080,
            window_w=1920,
            avail_w=1920,
            avail_h=1080,
        ),
        buvid3="buvid3",
        b_nut="1",
    )
    return CookieWrapper(ck=ck, ua="test-ua", expire_ts=2**31, max_352_prefixes=3)


def test_same_exit_prefix_only_counts_once():
    """同一出口前缀反复 -352 只记 1 次，cookie 仍然可用。"""
    cw = _cookie()
    for _ in range(20):
        cw.note_352("2001:db8:1::")
    assert cw.times_352 == 1
    assert cw.able is True


def test_multiple_exit_prefixes_disable_cookie():
    """多个不同出口都报 -352，才判定 cookie 本身不可用。"""
    cw = _cookie()
    for prefix in ("2001:db8:1::", "2001:db8:2::", "2001:db8:3::"):
        cw.note_352(prefix)
    assert cw.times_352 == 3
    assert cw.able is False


def test_mask_secret_hides_push_key_and_tokens():
    masked = mask_secret(
        {
            "push_key": "jPtlm4HGbPICyzJN9601pushplus.plus/send",
            "push_plus_token": "abc123",
            "title": "正常标题",
            "proxy_key": "http://1.2.3.4:8080",
        }
    )
    assert masked["push_key"] == "****"
    assert masked["push_plus_token"] == "****"
    # 非敏感字段保持原值，便于排查
    assert masked["title"] == "正常标题"
    assert masked["proxy_key"] == "http://1.2.3.4:8080"
    assert "jPtlm4HGbPICyzJN9601" not in str(masked)


def test_mask_text_handles_mixed_text():
    text = "PushMe 推送失败：url=https://push.i-i.me body={'push_key': 'SECRET-KEY'} Cookie: SESSDATA=xyz"
    masked = mask_text(text)
    assert "SECRET-KEY" not in masked
    assert "SESSDATA=xyz" not in masked
    assert "push_key" in masked  # 字段名保留，便于定位
