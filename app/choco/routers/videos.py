"""Video metadata: ``/api/videos/{id}`` (Invidious only) and ``/api/videoinfo/{id}``
(Invidious and Piped raced, then enriched with channel and related-video data)."""

from __future__ import annotations

import asyncio
import re
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from app.choco.cache import TTLCache
from app.choco.errors import log_upstream_failure, upstream_error
from app.choco.invidious import proxy_parallel
from app.choco.piped import fetch_piped_video_info

router = APIRouter(prefix="/api")

_videoinfo_cache: TTLCache[str, dict] = TTLCache(
    default_ttl=600, max_entries=300, copy_values=True
)


def _related_from_search(data: Any, video_id: str) -> list[dict]:
    if not isinstance(data, list):
        return []
    related: list[dict] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        if item.get("type") not in (None, "video"):
            continue
        item_id = item.get("videoId")
        if not item_id or item_id == video_id or not item.get("title"):
            continue
        related.append(item)
        if len(related) >= 20:
            break
    return related


def _has_author_icon(result: dict) -> bool:
    return any(
        isinstance(t, dict) and t.get("url") for t in (result.get("authorThumbnails") or [])
    )


def _has_sub_count(result: dict) -> bool:
    if result.get("subCount"):
        return True
    text = str(result.get("subCountText") or "").strip()
    return bool(text) and text != "-"


def _clean_title_query(title: str) -> str:
    """Exact title+author searches often return only the video itself, so strip
    bracketed decorations and symbols to find neighbouring videos."""
    cleaned = re.sub(r"[【\[（(][^】\]）)]*[】\]）)]", " ", title)
    cleaned = re.sub(r'[×✕/／|｜・:：~〜!！?？"\'“”‘’]', " ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


async def _enrich(result: dict, video_id: str) -> dict:
    """Some instances answer quickly but leave related videos empty, author
    thumbnails blank and subscriber text as "-". Fill those gaps from the
    channel endpoint and from title-based searches."""

    needs_related = not result.get("recommendedVideos")
    needs_author = not _has_author_icon(result) or not _has_sub_count(result)
    if not needs_related and not needs_author:
        return result

    result = dict(result)
    author_id = str(result.get("authorId") or "").strip()

    channel: dict | None = None
    if author_id:
        try:
            fetched = await proxy_parallel(
                "channel", f"/api/v1/channels/{quote(author_id, safe='')}"
            )
            if isinstance(fetched.get("data"), dict):
                channel = fetched["data"]
        except Exception as exc:
            log_upstream_failure("invidious", "channel-enrich", exc, video_id=video_id)

    if channel:
        if not _has_author_icon(result) and _has_author_icon(channel):
            result["authorThumbnails"] = channel["authorThumbnails"]
        if not _has_sub_count(result) and _has_sub_count(channel):
            result["subCount"] = channel.get("subCount")
            result["subCountText"] = channel.get("subCountText")

    if not result.get("recommendedVideos"):
        title = str(result.get("title") or "").strip()
        author = str(result.get("author") or "").strip()
        queries: list[str] = []
        cleaned = _clean_title_query(title)
        if cleaned:
            queries.append(cleaned)
        if title and author:
            queries.append(f"{title} {author}")
        if author:
            queries.append(author)

        for query in dict.fromkeys(queries):  # de-duplicate, keep order
            try:
                search = await proxy_parallel(
                    "search",
                    f"/api/v1/search?q={quote(query)}&type=video&region=JP",
                    prefer="videos",
                )
            except Exception as exc:
                log_upstream_failure("invidious", "related-search", exc, video_id=video_id)
                continue
            related = _related_from_search(search.get("data"), video_id)
            if related:
                result["recommendedVideos"] = related
                result["_related_source"] = "search"
                break

    if not result.get("recommendedVideos") and channel:
        related = _related_from_search(channel.get("latestVideos"), video_id)
        if related:
            result["recommendedVideos"] = related
            result["_related_source"] = "channel"

    return result


async def _load_video_info(video_id: str) -> dict:
    async def invidious() -> dict | None:
        try:
            return (await proxy_parallel("video", f"/api/v1/videos/{video_id}"))["data"]
        except Exception as exc:
            log_upstream_failure("invidious", "video-info", exc, video_id=video_id)
            return None

    # Race Invidious against Piped; the first non-empty answer wins.
    pending = {asyncio.create_task(invidious()), asyncio.create_task(fetch_piped_video_info(video_id))}
    result: dict | None = None
    try:
        while pending and result is None:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                try:
                    candidate = task.result()
                except Exception as exc:
                    log_upstream_failure("videoinfo", "load", exc, video_id=video_id)
                    continue
                if candidate is not None:
                    result = candidate
                    break
    finally:
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    if result is None:
        raise LookupError("動画情報の取得に失敗しました")
    return await _enrich(result, video_id)


@router.get("/videos/{video_id}")
async def get_video(video_id: str):
    """Raw Invidious video object."""
    try:
        result = await proxy_parallel("video", f"/api/v1/videos/{video_id}")
    except Exception as exc:
        return upstream_error("invidious", "video", exc, message="動画を取得できませんでした", video_id=video_id)
    return JSONResponse(result["data"])


async def get_videoinfo_data(video_id: str, nocache: bool = False) -> dict:
    """Same pipeline as ``/api/videoinfo`` (used directly by sennin). Raises LookupError."""
    if nocache:
        return await _load_video_info(video_id)
    return await _videoinfo_cache.get_or_load(
        video_id,
        lambda: _load_video_info(video_id),
        cache_if=lambda data: not data.get("error"),
    )


@router.get("/videoinfo/{video_id}")
async def get_video_info(video_id: str, nocache: bool = False):
    """Combined metadata (Invidious + Piped + enrichment), cached for 10 minutes."""
    try:
        result = await get_videoinfo_data(video_id, nocache=nocache)
    except LookupError:
        return upstream_error("videoinfo", "load", message="動画情報の取得に失敗しました", video_id=video_id)
    return JSONResponse(result)
