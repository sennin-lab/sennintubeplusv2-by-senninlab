"""サーバー側で参照する利用者設定 (Cookie)。

設定画面 (/setting) が以下の Cookie を書き込む。既定値はすべて「オフ / 直接読み込み」。
- pref_show_shorts  = "1" のときだけ検索結果に Shorts を表示する (既定: 非表示)
- pref_image_proxy  = "1" のときだけ画像を仙人tube経由で中継する (既定: 中継しない)
"""

from __future__ import annotations

from fastapi import Request

SHOW_SHORTS_COOKIE = "pref_show_shorts"
IMAGE_PROXY_COOKIE = "pref_image_proxy"


def show_shorts(request: Request) -> bool:
    return request.cookies.get(SHOW_SHORTS_COOKIE) == "1"


def image_proxy_enabled(request: Request) -> bool:
    return request.cookies.get(IMAGE_PROXY_COOKIE) == "1"


def direct_thumb_url(video_id: str, quality: str = "mqdefault") -> str:
    return f"https://i.ytimg.com/vi/{video_id}/{quality}.jpg"
