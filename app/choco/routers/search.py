"""Search endpoints.

* ``/api/search``              Invidious search (all query parameters forwarded).
* ``/api/piped-search``        Piped search, normalized to the same item shape.
* ``/api/search/suggestions``  Invidious suggestions, Piped as fallback.
"""

from __future__ import annotations

from urllib.parse import urlencode

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from app.choco.cache import TTLCache
from app.choco.errors import upstream_error
from app.choco.invidious import proxy_parallel
from app.choco.piped import piped_search, piped_suggestions

router = APIRouter(prefix="/api")

_piped_search_cache: TTLCache[str, dict] = TTLCache(default_ttl=60, max_entries=200)
_suggest_cache: TTLCache[str, dict] = TTLCache(default_ttl=30, max_entries=200)


@router.get("/search")
async def search(request: Request, q: str = Query(...)):
    # Forward every query parameter (type, page, sort, region, ...) unchanged.
    query = urlencode(list(request.query_params.multi_items()))
    try:
        result = await proxy_parallel("search", f"/api/v1/search?{query}")
    except Exception as exc:
        return upstream_error("invidious", "search", exc, message="検索できませんでした", q=q)
    return JSONResponse(result["data"])


@router.get("/piped-search")
async def piped_search_endpoint(
    q: str = Query(...),
    filter: str = Query(default="all"),
    nextpage: str | None = Query(default=None),
):
    cache_key = f"{q}:{filter}:{nextpage or ''}"
    cached = _piped_search_cache.get(cache_key)
    if cached is not None:
        return JSONResponse(cached)

    data = await piped_search(q, filter, nextpage)
    if data is None:
        return upstream_error("piped", "search", message="検索できませんでした", q=q)
    if data["results"]:
        _piped_search_cache.set(cache_key, data)
    return JSONResponse(data)


@router.get("/search/suggestions")
async def search_suggestions(q: str = Query(...)):
    cached = _suggest_cache.get(q)
    if cached is not None:
        return JSONResponse(cached)

    try:
        result = await proxy_parallel(
            "search_suggestions", f"/api/v1/search/suggestions?{urlencode({'q': q})}"
        )
        _suggest_cache.set(q, result["data"])
        return JSONResponse(result["data"])
    except Exception:
        pass

    suggestions = await piped_suggestions(q)
    payload = {"suggestions": suggestions or []}
    _suggest_cache.set(q, payload)
    return JSONResponse(payload)
