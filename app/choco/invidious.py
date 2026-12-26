"""Invidious instance discovery and parallel "race" requests.

Every Invidious call goes through ``proxy_parallel``: the request is sent to
all known instances at once, the first acceptable answer wins, and the rest
are cancelled. Results are cached per category with category-specific TTLs.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any

import httpx

from app.choco.cache import TTLCache
from app.choco.errors import log_upstream_failure
from app.choco.http_client import get_client
from app.choco.settings import INVIDIOUS_LIST_URL

# ── Instance list ────────────────────────────────────────────────────────────

_instance_caches: dict[str, TTLCache[str, list[str]]] = {}


def _instance_cache_for(list_url: str) -> TTLCache[str, list[str]]:
    cache = _instance_caches.get(list_url)
    if cache is None:
        cache = TTLCache(default_ttl=5 * 60, max_entries=1, copy_values=True)
        _instance_caches[list_url] = cache
    return cache


def _normalize_instances(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    instances: list[str] = []
    seen: set[str] = set()
    for item in value:
        if isinstance(item, dict):  # sennin's lists use {"instance": "..."}
            item = item.get("instance")
        if not isinstance(item, str):
            continue
        base = item.strip().rstrip("/")
        if not base.startswith(("https://", "http://")) or base in seen:
            continue
        seen.add(base)
        instances.append(base)
    return instances


async def _fetch_instance_list(list_url: str) -> list[str]:
    client = await get_client()
    response = await client.get(list_url, timeout=10)
    response.raise_for_status()
    return _normalize_instances(response.json())


async def get_instances(
    list_url: str = INVIDIOUS_LIST_URL, fallback: list[str] | None = None
) -> list[str]:
    """Return instances, falling back to the last good list when refresh fails."""

    cache = _instance_cache_for(list_url)
    cached = cache.get("instances")
    if cached is not None:
        return cached
    try:
        instances = await cache.get_or_load(
            "instances", lambda: _fetch_instance_list(list_url), cache_if=bool
        )
    except Exception as exc:
        stale = cache.peek_stale("instances")
        if stale:
            log_upstream_failure("invidious", "instance-list", exc, level=logging.DEBUG)
            return stale
        if fallback:
            log_upstream_failure("invidious", "instance-list", exc, level=logging.WARNING)
            return list(fallback)
        raise
    return instances or cache.peek_stale("instances") or list(fallback or [])


# ── Racing ───────────────────────────────────────────────────────────────────

_RETRYABLE = (httpx.RemoteProtocolError, httpx.LocalProtocolError, httpx.ConnectError)


async def _try_instance(base: str, path: str) -> dict:
    client = await get_client()
    for attempt in range(2):
        try:
            response = await client.get(base + path)
            response.raise_for_status()
            return {"data": response.json(), "used_instance": base}
        except _RETRYABLE:
            if attempt == 0:
                continue
            raise
    raise RuntimeError("unreachable")


def _has_valid_videos(data: Any) -> bool:
    if isinstance(data, list):
        items = data
    elif isinstance(data, dict):
        items = data.get("videos") or []
    else:
        items = []
    return any(
        isinstance(item, dict)
        and not item.get("errorMessage")
        and (item.get("videoId") or item.get("title"))
        for item in items
    )


def _has_valid_stream(data: Any) -> bool:
    if not isinstance(data, dict):
        return False
    streams = data.get("formatStreams") or data.get("adaptiveFormats") or []
    return any(isinstance(s, dict) and s.get("url") for s in streams)


_PREFERENCES: dict[str, Callable[[Any], bool]] = {
    "videos": _has_valid_videos,
    "stream": _has_valid_stream,
}


def _is_usable(data: Any) -> bool:
    if data is None:
        return False
    if isinstance(data, dict):
        return bool(data) and not data.get("error")
    if isinstance(data, list):
        return bool(data)
    return True


async def _race(
    instances: list[str], path: str, prefer: str | None, accept: Callable[[Any], bool] | None = None
) -> dict:
    accept = accept or _PREFERENCES.get(prefer or "")
    tasks = {asyncio.create_task(_try_instance(b, path)): b for b in instances}
    pending = set(tasks)
    errors: list[str] = []
    winner: dict | None = None
    fallback: dict | None = None
    try:
        while pending and winner is None:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                if task.exception() is not None:
                    errors.append(f"{tasks[task]}:{task.exception()!r}")
                    continue
                result = task.result()
                if accept is None or accept(result["data"]):
                    winner = winner or result
                else:
                    fallback = fallback or result
            if winner is not None:
                break
    finally:
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    best = winner or fallback
    if best is None:
        raise RuntimeError("All instances failed: " + ", ".join(errors))
    return best


# ── Public entry point ───────────────────────────────────────────────────────

PROXY_TTL: dict[str, int] = {
    "video": 180,
    "search": 60,
    "search_suggestions": 30,
    "channel": 120,
    "channel_videos": 120,
    "channel_shorts": 120,
    "channel_streams": 120,
    "channel_latest": 120,
    "channel_playlists": 120,
    "channel_comments": 120,
    "channel_search": 60,
    "playlist": 180,
    "mix": 180,
}
_DEFAULT_TTL = 60
_proxy_cache: TTLCache[str, dict] = TTLCache(max_entries=150, copy_values=True)


async def proxy_parallel(
    category: str,
    path: str,
    *,
    prefer: str | None = None,
    no_cache: bool = False,
    list_url: str = INVIDIOUS_LIST_URL,
    fallback: list[str] | None = None,
    accept: Callable[[Any], bool] | None = None,
) -> dict:
    """Race all instances for ``path`` and return ``{"data", "used_instance"}``.

    ``prefer`` ("videos" or "stream") or ``accept`` makes the racer skip instances
    that answer with an unusable payload, keeping the first usable one as a fallback.
    ``list_url`` selects the instance list (sennin uses one list for video, one for search).
    """

    async def load() -> dict:
        instances = await get_instances(list_url, fallback)
        if not instances:
            raise RuntimeError(f'No Invidious instances available for "{category}"')
        return await _race(instances, path, prefer, accept)

    if no_cache:
        return await load()

    key = f"{category}:{prefer or ''}:{list_url}:{path}"
    return await _proxy_cache.get_or_load(
        key,
        load,
        ttl=PROXY_TTL.get(category, _DEFAULT_TTL),
        cache_if=lambda result: _is_usable(result.get("data")),
    )
