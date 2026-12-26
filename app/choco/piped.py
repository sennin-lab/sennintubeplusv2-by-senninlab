"""Piped API support: video info (converted to the Invidious shape), search and suggestions."""

from __future__ import annotations

import datetime
import logging
from typing import Any

import httpx

from app.choco.cache import TTLCache
from app.choco.errors import log_upstream_failure
from app.choco.http_client import get_client
from app.choco.settings import PIPED_INSTANCE_URLS, PIPED_INSTANCES

# ── Instance discovery ───────────────────────────────────────────────────────

_instance_cache: TTLCache[str, list[str]] = TTLCache(
    default_ttl=10 * 60, max_entries=4, copy_values=True
)


async def _discover(endpoint: str) -> list[str]:
    url = PIPED_INSTANCE_URLS.get(endpoint)
    if url:
        try:
            client = await get_client()
            resp = await client.get(url, timeout=httpx.Timeout(8.0))
            if resp.is_success:
                working = resp.json().get("working_instances", [])
                if isinstance(working, list) and working:
                    return [str(i).rstrip("/") for i in working]
        except Exception as exc:
            log_upstream_failure(
                "piped", "instance-discovery", exc, level=logging.DEBUG, endpoint=endpoint
            )
    return list(PIPED_INSTANCES)


async def get_piped_instances(endpoint: str) -> list[str]:
    return await _instance_cache.get_or_load(endpoint, lambda: _discover(endpoint))


# ── Video info ───────────────────────────────────────────────────────────────


def _relative_date(date_str: str) -> str:
    try:
        dt = datetime.date.fromisoformat(date_str[:10])
    except ValueError:
        return date_str
    days = (datetime.date.today() - dt).days
    if days < 0:
        return date_str
    if days == 0:
        return "今日"
    if days < 30:
        return f"{days} 日前"
    if days < 365:
        return f"{days // 30} ヶ月前"
    return f"{days // 365} 年前"


def _format_sub_count(count: int) -> str:
    if not count:
        return ""
    if count >= 1_000_000:
        return f"{count / 1_000_000:.1f}M"
    if count >= 1_000:
        return f"{round(count / 1_000)}K"
    return str(count)


def _author_id_from_url(url: str) -> str:
    if "/channel/" in url:
        return url.split("/channel/")[-1].strip("/").split("/")[0]
    if url.startswith("/@"):
        return url[1:]
    if url.startswith("/c/"):
        return url[3:]
    return ""


def _video_id_from_url(url: str) -> str:
    if "?v=" in url:
        return url.split("?v=")[-1].split("&")[0]
    if "/watch?v=" in url:
        return url.split("/watch?v=")[-1].split("&")[0]
    return ""


def piped_to_invidious(piped: dict[str, Any]) -> dict[str, Any]:
    """Convert a Piped ``/streams/{id}`` payload into an Invidious-style video object."""

    uploader_url = piped.get("uploaderUrl", "") or ""
    thumb_url = piped.get("thumbnailUrl", "") or ""
    avatar = piped.get("uploaderAvatar", "") or ""
    sub_count = piped.get("uploaderSubscriberCount") or 0

    related: list[dict[str, Any]] = []
    for s in piped.get("relatedStreams") or []:
        if s.get("type") != "stream":
            continue
        vid = _video_id_from_url(s.get("url", "") or "")
        if not vid:
            continue
        s_thumb = s.get("thumbnail", "") or ""
        related.append({
            "videoId": vid,
            "title": s.get("title", ""),
            "author": s.get("uploaderName", ""),
            "authorId": _author_id_from_url(s.get("uploaderUrl", "") or ""),
            "lengthSeconds": s.get("duration", 0) or 0,
            "viewCount": s.get("views", 0) or 0,
            "publishedText": s.get("uploadedDate") or "",
            "videoThumbnails": [{"quality": "hq", "url": s_thumb}] if s_thumb else [],
        })

    upload_date = piped.get("uploadDate", "") or ""
    return {
        "title": piped.get("title", ""),
        "author": piped.get("uploader", "") or "",
        "authorId": _author_id_from_url(uploader_url),
        "viewCount": piped.get("views", 0) or 0,
        "likeCount": piped.get("likes", 0) or 0,
        "publishedText": _relative_date(upload_date) if upload_date else "",
        "description": "",
        "descriptionHtml": piped.get("description", ""),
        "lengthSeconds": piped.get("duration", 0) or 0,
        "subCount": sub_count,
        "subCountText": _format_sub_count(sub_count),
        "authorVerified": piped.get("uploaderVerified", False),
        "authorThumbnails": [{"url": avatar, "width": 48, "height": 48}] if avatar else [],
        "videoThumbnails": [
            {"quality": "maxresdefault", "url": thumb_url, "width": 1280, "height": 720}
        ] if thumb_url else [],
        "recommendedVideos": related,
        "_source": "piped",
    }


async def fetch_piped_video_info(video_id: str) -> dict[str, Any] | None:
    client = await get_client()
    for instance in PIPED_INSTANCES:
        try:
            resp = await client.get(
                f"{instance}/streams/{video_id}", timeout=httpx.Timeout(12.0)
            )
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, dict) or data.get("error") or not data.get("title"):
                continue
            return piped_to_invidious(data)
        except Exception as exc:
            log_upstream_failure(
                "piped", "video-info", exc, level=logging.DEBUG,
                instance=instance, video_id=video_id,
            )
    return None


# ── Search ───────────────────────────────────────────────────────────────────


def _normalize_search_item(item: dict[str, Any]) -> dict[str, Any] | None:
    kind = item.get("type", "")
    url = item.get("url", "") or ""
    thumb = item.get("thumbnail", "") or ""

    if kind == "stream":
        video_id = _video_id_from_url(url)
        if not video_id:
            return None
        uploader_url = item.get("uploaderUrl", "") or ""
        uploaded = item.get("uploaded", 0) or 0
        return {
            "type": "video",
            "videoId": video_id,
            "title": item.get("title", ""),
            "author": item.get("uploaderName", ""),
            "authorId": _author_id_from_url(uploader_url),
            "authorUrl": uploader_url,
            "lengthSeconds": item.get("duration", 0) or 0,
            "viewCount": item.get("views", 0) or 0,
            "published": uploaded // 1000 if uploaded else 0,
            "videoThumbnails": [{"quality": "medium", "url": thumb}] if thumb else [],
            "description": item.get("shortDescription", "") or "",
            "_source": "piped",
        }
    if kind == "channel":
        channel_id = url.split("/channel/")[-1].split("/")[0] if "/channel/" in url else ""
        return {
            "type": "channel",
            "authorId": channel_id,
            "author": item.get("name", "") or item.get("title", ""),
            "description": item.get("description", "") or "",
            "authorThumbnails": [{"quality": "medium", "url": thumb}] if thumb else [],
            "subCount": item.get("subscribers", 0) or 0,
            "_source": "piped",
        }
    if kind == "playlist":
        playlist_id = url.split("?list=")[-1].split("&")[0] if "?list=" in url else ""
        return {
            "type": "playlist",
            "playlistId": playlist_id,
            "title": item.get("name", "") or item.get("title", ""),
            "author": item.get("uploaderName", "") or "",
            "videoCount": item.get("videos", 0) or 0,
            "playlistThumbnail": thumb,
            "_source": "piped",
        }
    return None


async def piped_search(q: str, filter_: str, nextpage: str | None) -> dict[str, Any] | None:
    """Return the first Piped instance that answers, normalized; None if all fail."""

    client = await get_client()
    for instance in await get_piped_instances("search"):
        try:
            params: dict[str, str] = {"q": q, "filter": filter_}
            if nextpage:
                params["nextpage"] = nextpage
            resp = await client.get(
                f"{instance}/search", params=params, timeout=httpx.Timeout(10.0)
            )
            if not resp.is_success:
                log_upstream_failure(
                    "piped", "search", level=logging.DEBUG,
                    instance=instance, upstream_status=resp.status_code,
                )
                continue
            raw = resp.json()
            results = [
                r for item in raw.get("items", [])
                if (r := _normalize_search_item(item)) is not None
            ]
            return {
                "results": results,
                "nextpage": raw.get("nextpage"),
                "_source": "piped",
                "_instance": instance,
            }
        except Exception as exc:
            log_upstream_failure("piped", "search", exc, level=logging.DEBUG, instance=instance)
    return None


async def piped_suggestions(q: str) -> list[Any] | None:
    client = await get_client()
    for instance in await get_piped_instances("suggestions"):
        try:
            resp = await client.get(
                f"{instance}/suggestions", params={"query": q}, timeout=httpx.Timeout(6.0)
            )
            if not resp.is_success:
                continue
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception as exc:
            log_upstream_failure("piped", "suggestions", exc, level=logging.DEBUG, instance=instance)
    return None
