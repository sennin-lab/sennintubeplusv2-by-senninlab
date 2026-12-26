"""Channel endpoints.

* ``/api/channels/{id}``            channel metadata (Invidious).
* ``/api/channels/{id}/videos``     ┐
* ``/api/channels/{id}/shorts``     │ Invidious raced with the optional
* ``/api/channels/{id}/streams``    │ InnerTube proxy; InnerTube fills
* ``/api/channels/{id}/latest``     ┘ missing IDs and carries continuations.
* ``/api/channels/{id}/playlists``, ``/comments``, ``/search``: Invidious only.
"""

from __future__ import annotations

import asyncio
from urllib.parse import quote, urlencode

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.choco.errors import log_upstream_failure, upstream_error
from app.choco.innertube import (
    apply_enrichment,
    fetch_continuation,
    fetch_videos,
    get_continuation,
    set_continuation,
    to_invidious,
)
from app.choco.invidious import proxy_parallel

router = APIRouter(prefix="/api/channels")

_HYBRID_TABS = {"videos", "shorts", "streams", "latest"}
_PASSTHROUGH_TABS = {"playlists", "comments", "search"}


@router.get("/{channel_id}")
async def channel_info(channel_id: str):
    try:
        result = await proxy_parallel("channel", f"/api/v1/channels/{quote(channel_id, safe='')}")
    except Exception as exc:
        return upstream_error("invidious", "channel", exc, message="チャンネル情報を取得できませんでした", channel_id=channel_id)
    return JSONResponse(result["data"])


@router.get("/{channel_id}/{tab}")
async def channel_tab(channel_id: str, tab: str, request: Request):
    if tab in _HYBRID_TABS:
        return await _hybrid_tab(channel_id, tab, request)
    if tab in _PASSTHROUGH_TABS:
        return await _invidious_tab(channel_id, tab, request)
    return JSONResponse({"error": "未対応のタブです", "provider": "choco-server"}, status_code=404)


def _tab_path(channel_id: str, tab: str, request: Request) -> str:
    query = urlencode(list(request.query_params.multi_items()))
    path = f"/api/v1/channels/{quote(channel_id, safe='')}/{tab}"
    return f"{path}?{query}" if query else path


async def _invidious_tab(channel_id: str, tab: str, request: Request):
    try:
        result = await proxy_parallel(f"channel_{tab}", _tab_path(channel_id, tab, request))
    except Exception as exc:
        return upstream_error("invidious", f"channel-{tab}", exc, message="チャンネル情報を取得できませんでした", channel_id=channel_id)
    return JSONResponse(result["data"])


async def _hybrid_tab(channel_id: str, tab: str, request: Request):
    inv_cont_in = request.query_params.get("continuation")
    innertube_key = get_continuation(channel_id, tab, inv_cont_in) if inv_cont_in else None

    inv_task = asyncio.create_task(
        proxy_parallel(f"channel_{tab}", _tab_path(channel_id, tab, request), prefer="videos")
    )
    if innertube_key:
        it_task = asyncio.create_task(fetch_continuation(innertube_key))
    else:
        it_task = asyncio.create_task(fetch_videos(channel_id, tab))

    try:
        it_items, new_innertube_key = await asyncio.wait_for(it_task, timeout=8.0)
    except Exception as exc:
        log_upstream_failure("innertube", "channel-videos", exc, channel_id=channel_id, tab=tab)
        it_items, new_innertube_key = [], None

    try:
        inv = (await inv_task)["data"]
    except Exception as exc:
        if it_items:
            # Invidious is down but InnerTube has IDs: serve the degraded list.
            fallback = to_invidious(it_items, channel_id)
            return JSONResponse(fallback if tab == "latest" else {"videos": fallback, "continuation": None})
        return upstream_error("invidious", f"channel-{tab}", exc, message="チャンネル情報を取得できませんでした", channel_id=channel_id)

    if new_innertube_key and isinstance(inv, dict) and inv.get("continuation"):
        set_continuation(channel_id, tab, inv["continuation"], new_innertube_key)

    return JSONResponse(apply_enrichment(inv, it_items, channel_id))
