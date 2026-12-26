"""Playlist and mix endpoints (Invidious ``/api/v1/playlists`` and ``/api/v1/mixes``).

Query parameters such as ``page`` are forwarded unchanged. A playlist response
contains ``videos`` (each with ``videoId``, ``title``, ``author``, ``index``...).
"""

from __future__ import annotations

from urllib.parse import quote, urlencode

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.choco.errors import upstream_error
from app.choco.invidious import proxy_parallel

router = APIRouter(prefix="/api")


def _with_query(path: str, request: Request) -> str:
    query = urlencode(list(request.query_params.multi_items()))
    return f"{path}?{query}" if query else path


@router.get("/playlists/{playlist_id}")
async def get_playlist(playlist_id: str, request: Request):
    path = _with_query(f"/api/v1/playlists/{quote(playlist_id, safe='')}", request)
    try:
        result = await proxy_parallel("playlist", path)
    except Exception as exc:
        return upstream_error("invidious", "playlist", exc, message="プレイリストを取得できませんでした", playlist_id=playlist_id)
    return JSONResponse(result["data"])


@router.get("/mixes/{mix_id}")
async def get_mix(mix_id: str, request: Request):
    path = _with_query(f"/api/v1/mixes/{quote(mix_id, safe='')}", request)
    try:
        result = await proxy_parallel("mix", path)
    except Exception as exc:
        return upstream_error("invidious", "mix", exc, message="ミックスを取得できませんでした", mix_id=mix_id)
    return JSONResponse(result["data"])
