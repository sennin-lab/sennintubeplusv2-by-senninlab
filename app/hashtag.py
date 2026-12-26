"""ハッシュタグページ: /hashtag/{tag} (例: /hashtag/にゃんこ大戦争)。

動画の取得は choco の Invidious 経路 (/api/v1/hashtag/{tag}) をそのまま使い、
ページ送りは /api/hashtag/{tag}?page=N で行う (無限スクロール用)。
"""

from __future__ import annotations

import re
from urllib.parse import quote

from fastapi import APIRouter, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates

from app.choco.invidious import proxy_parallel as choco_proxy_parallel
from app.prefs import show_shorts
from app.search import _is_short_item

router = APIRouter()
templates = Jinja2Templates(directory="templates")

_TAG_RE = re.compile(r"^[\w\-]{1,100}$")


def _clean_tag(tag: str) -> str:
    return (tag or "").strip().lstrip("#").strip()


@router.get("/hashtag/{tag}", response_class=HTMLResponse)
async def hashtag_page(request: Request, tag: str):
    tag = _clean_tag(tag)
    if not _TAG_RE.match(tag):
        return templates.TemplateResponse("404.html", {"request": request}, status_code=404)
    return templates.TemplateResponse("hashtag.html", {"request": request, "tag": tag})


@router.get("/api/hashtag/{tag}")
async def api_hashtag(request: Request, tag: str, page: int = Query(1, ge=1)):
    tag = _clean_tag(tag)
    if not _TAG_RE.match(tag):
        return JSONResponse({"items": [], "page": page, "has_more": False}, status_code=400)

    try:
        result = await choco_proxy_parallel(
            "hashtag", f"/api/v1/hashtag/{quote(tag, safe='')}?page={page}"
        )
    except Exception:
        return JSONResponse({"error": "ハッシュタグの取得に失敗しました"}, status_code=502,
                            headers={"Cache-Control": "no-store"})

    data = result.get("data")
    raw = data.get("results", []) if isinstance(data, dict) else (data if isinstance(data, list) else [])
    show = show_shorts(request)
    items = []
    for item in raw:
        if not isinstance(item, dict) or item.get("type") not in (None, "video") or not item.get("videoId"):
            continue
        if not show and _is_short_item(item):
            continue
        items.append({
            "videoId": item.get("videoId"),
            "title": item.get("title", ""),
            "author": item.get("author", ""),
            "authorId": item.get("authorId", ""),
            "lengthSeconds": item.get("lengthSeconds", 0),
            "viewCount": item.get("viewCount", 0),
            "viewCountText": item.get("viewCountText", ""),
            "publishedText": item.get("publishedText", ""),
        })
    # 結果が空になるまで次のページがある扱い (上限 50 ページ)
    has_more = bool(raw) and page < 50
    return JSONResponse({"items": items, "page": page, "has_more": has_more},
                        headers={"Cache-Control": "no-store"})
