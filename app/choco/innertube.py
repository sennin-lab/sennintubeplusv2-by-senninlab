"""Optional InnerTube-proxy channel tabs and Invidious-compatible enrichment.

Invidious is the primary source for channel tabs. When ``INNERTUBE_BASE`` is set,
the InnerTube proxy's tab list is used to fill video IDs that Invidious left
out (some instances return titles without IDs). When it is not set, every
function here degrades to an empty result and Invidious is used alone.
"""

from __future__ import annotations

import copy
import logging
from typing import Any

import httpx

from app.choco.cache import TTLCache
from app.choco.errors import log_upstream_failure
from app.choco.http_client import get_client
from app.choco.settings import INNERTUBE_BASE

# (channel_id, tab, invidious_continuation) -> innertube continuation token
_continuation_cache: TTLCache[tuple[str, str, str], str] = TTLCache(
    default_ttl=600, max_entries=1000
)

_TAB_MAP = {"videos": "videos", "shorts": "shorts", "streams": "live", "latest": "videos"}


def set_continuation(channel_id: str, tab: str, inv_cont: str, innertube_key: str) -> None:
    _continuation_cache.set((channel_id, tab, inv_cont), innertube_key)


def get_continuation(channel_id: str, tab: str, inv_cont: str) -> str | None:
    return _continuation_cache.get((channel_id, tab, inv_cont))


def _title_text(value: Any) -> str:
    if isinstance(value, dict):
        return str(value.get("text", ""))
    return str(value or "")


def extract_videos(data: dict[str, Any]) -> tuple[list[dict[str, str]], str | None]:
    """Parse an InnerTube channel-tab payload into ``(videos, continuation_token)``."""

    result: list[dict[str, str]] = []
    token = data.get("_rawContToken") or None

    contents = (data.get("current_tab") or {}).get("content", {}).get("contents", [])
    for item in contents:
        if not isinstance(item, dict):
            continue
        if item.get("type") == "ContinuationItem":
            token = token or (item.get("endpoint") or {}).get("payload", {}).get("token")
            continue
        content = item.get("content")
        if not isinstance(content, dict) or content.get("content_type") != "VIDEO":
            continue
        video_id = content.get("content_id")
        if video_id:
            title = _title_text((content.get("metadata") or {}).get("title"))
            result.append({"videoId": video_id, "title": title})

    if not result:
        for item in data.get("videos") or data.get("items") or []:
            if not isinstance(item, dict):
                continue
            video_id = item.get("videoId") or item.get("id")
            if video_id:
                result.append({"videoId": video_id, "title": _title_text(item.get("title"))})

    return result, token


async def fetch_videos(channel_id: str, tab: str) -> tuple[list[dict[str, str]], str | None]:
    if not INNERTUBE_BASE:
        return [], None
    try:
        client = await get_client()
        resp = await client.get(
            f"{INNERTUBE_BASE}/channel/{channel_id}/{_TAB_MAP.get(tab, 'videos')}",
            timeout=httpx.Timeout(30.0),
        )
        resp.raise_for_status()
        return extract_videos(resp.json())
    except Exception as exc:
        log_upstream_failure(
            "innertube", "channel-videos", exc,
            level=logging.DEBUG, channel_id=channel_id, tab=tab,
        )
        return [], None


async def fetch_continuation(raw_token: str) -> tuple[list[dict[str, str]], str | None]:
    if not INNERTUBE_BASE:
        return [], None
    try:
        client = await get_client()
        resp = await client.get(
            f"{INNERTUBE_BASE}/channel/continue-raw",
            params={"token": raw_token},
            timeout=httpx.Timeout(30.0),
        )
        resp.raise_for_status()
        return extract_videos(resp.json())
    except Exception as exc:
        log_upstream_failure("innertube", "channel-continue", exc, level=logging.DEBUG)
        return [], None


def to_invidious(items: list[dict[str, str]], channel_id: str = "") -> list[dict[str, Any]]:
    """Shape InnerTube items like Invidious video objects (metadata left empty)."""

    return [
        {
            "videoId": item["videoId"],
            "title": item["title"],
            "author": "",
            "authorId": channel_id,
            "lengthSeconds": 0,
            "viewCount": 0,
            "publishedText": "",
            "authorThumbnails": [],
        }
        for item in items
    ]


def _title_keys(title: str) -> list[str]:
    return [title[:n] for n in (80, 60, 40, 20) if len(title) >= n]


def apply_enrichment(data: Any, innertube_items: list[dict[str, str]], channel_id: str) -> Any:
    """Fill missing ``videoId``s in an Invidious payload by matching titles.

    Works on a deep copy so cached Invidious responses are never mutated.
    """

    if not innertube_items:
        return data

    data = copy.deepcopy(data)
    is_list = isinstance(data, list)
    items = data if is_list else data.get("videos", [])

    valid = [i for i in items if not i.get("errorMessage")]
    needing_id = [i for i in valid if not i.get("videoId") and i.get("title")]
    if not needing_id and valid:
        return data
    if not valid:
        fallback = to_invidious(innertube_items, channel_id)
        return fallback if is_list else {"videos": fallback, "continuation": None}

    title_map: dict[str, str] = {}
    for item in innertube_items:
        title = item.get("title", "").strip()
        if title and item.get("videoId"):
            title_map[title] = item["videoId"]
            for key in _title_keys(title):
                title_map[key] = item["videoId"]

    for item in needing_id:
        title = item["title"].strip()
        video_id = title_map.get(title)
        if not video_id:
            for key in _title_keys(title):
                video_id = title_map.get(key)
                if video_id:
                    break
        if not video_id:
            for known_title, known_id in title_map.items():
                n = min(len(known_title), len(title), 25)
                if n >= 15 and known_title[:n] == title[:n]:
                    video_id = known_id
                    break
        if video_id:
            item["videoId"] = video_id

    return data
