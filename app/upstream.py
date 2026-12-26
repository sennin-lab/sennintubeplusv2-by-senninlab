"""上流(Invidious)取得の共通処理。

choco-server (https://github.com/kuru-bana/choco-tube-plus を参考にした
choco-server/choco_server/{http_client,cache,invidious}.py) の取得方式を移植したもの。

- 共有 httpx.AsyncClient (get_client / close_client)
- TTLCache (LRU + single-flight)
- インスタンス一覧: 公開 JSON から取得 (5分キャッシュ)。取得失敗時は前回の一覧を使用
- proxy_parallel: 全インスタンスに同時リクエストし、条件を満たす最初の応答を採用

Choco-Tube-Plus License 1.0 に従い、改変元の参照を明記しています。
"""

from __future__ import annotations

import asyncio
import copy
import logging
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Hashable
from typing import Any, Generic, TypeVar
from urllib.parse import urlparse

import httpx

logger = logging.getLogger("sennin.upstream")

# ── HTTP client (choco_server/http_client.py) ────────────────────────────────

CLIENT_TIMEOUT = httpx.Timeout(connect=5.0, read=18.0, write=5.0, pool=5.0)
CLIENT_LIMITS = httpx.Limits(max_keepalive_connections=20, keepalive_expiry=30.0)

_client: httpx.AsyncClient | None = None
_client_lock = asyncio.Lock()


async def get_client() -> httpx.AsyncClient:
    global _client
    if _client is not None and not _client.is_closed:
        return _client
    async with _client_lock:
        if _client is None or _client.is_closed:
            _client = httpx.AsyncClient(
                timeout=CLIENT_TIMEOUT,
                limits=CLIENT_LIMITS,
                follow_redirects=True,
            )
        return _client


async def close_client() -> None:
    global _client
    async with _client_lock:
        if _client is not None and not _client.is_closed:
            await _client.aclose()
        _client = None


# ── TTL cache (choco_server/cache.py) ────────────────────────────────────────

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")


class TTLCache(Generic[K, V]):
    def __init__(
        self,
        *,
        default_ttl: float | None = None,
        max_entries: int | None = None,
        copy_values: bool = False,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_entries is not None and max_entries < 1:
            raise ValueError("max_entries must be at least 1")
        self.default_ttl = default_ttl
        self.max_entries = max_entries
        self.copy_values = copy_values
        self._clock = clock
        self._entries: OrderedDict[K, tuple[float | None, V]] = OrderedDict()
        self._inflight: dict[K, asyncio.Task[V]] = {}

    def _copy(self, value: V) -> V:
        return copy.deepcopy(value) if self.copy_values else value

    def get(self, key: K, default: V | None = None) -> V | None:
        entry = self._entries.get(key)
        if entry is None:
            return default
        expires_at, value = entry
        if expires_at is not None and self._clock() >= expires_at:
            # 期限切れは peek_stale() 用に残す (LRU で上限管理)
            return default
        self._entries.move_to_end(key)
        return self._copy(value)

    def peek_stale(self, key: K, default: V | None = None) -> V | None:
        entry = self._entries.get(key)
        if entry is None:
            return default
        return self._copy(entry[1])

    def set(self, key: K, value: V, ttl: float | None = None) -> V:
        effective_ttl = self.default_ttl if ttl is None else ttl
        expires_at = None if effective_ttl is None else self._clock() + effective_ttl
        self._entries[key] = (expires_at, self._copy(value))
        self._entries.move_to_end(key)
        if self.max_entries is not None:
            while len(self._entries) > self.max_entries:
                self._entries.popitem(last=False)
        return value

    async def get_or_load(
        self,
        key: K,
        loader: Callable[[], Awaitable[V]],
        *,
        ttl: float | None = None,
        cache_if: Callable[[V], bool] | None = None,
    ) -> V:
        cached = self.get(key)
        if cached is not None:
            return cached
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.create_task(self._load(key, loader, ttl, cache_if))
            self._inflight[key] = task
            task.add_done_callback(lambda done, k=key: self._finish(k, done))
        # shield(): 待機側がキャンセルされても共有の読み込みは止めない
        return await asyncio.shield(task)

    async def _load(
        self,
        key: K,
        loader: Callable[[], Awaitable[V]],
        ttl: float | None,
        cache_if: Callable[[V], bool] | None,
    ) -> V:
        value = await loader()
        if cache_if is None or cache_if(value):
            self.set(key, value, ttl=ttl)
        return self._copy(value)

    def _finish(self, key: K, task: asyncio.Task[V]) -> None:
        if self._inflight.get(key) is task:
            self._inflight.pop(key, None)
        if not task.cancelled():
            task.exception()


# ── Instance list (choco_server/invidious.py) ────────────────────────────────

_instance_caches: dict[str, TTLCache[str, list[str]]] = {}
INSTANCE_LIST_TTL = 5 * 60


def _instance_cache_for(list_url: str) -> TTLCache[str, list[str]]:
    cache = _instance_caches.get(list_url)
    if cache is None:
        cache = TTLCache(default_ttl=INSTANCE_LIST_TTL, max_entries=1, copy_values=True)
        _instance_caches[list_url] = cache
    return cache


def _normalize_instances(value: Any) -> list[str]:
    """公開JSONを URL の配列に正規化する。

    choco は文字列の配列を想定するが、sennin のリストは {"instance": "..."} 形式も
    含むため、どちらも受け付ける。
    """
    if not isinstance(value, list):
        return []
    instances: list[str] = []
    seen: set[str] = set()
    for item in value:
        if isinstance(item, dict):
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


async def get_instances(list_url: str, fallback: list[str] | None = None) -> list[str]:
    """インスタンス一覧を返す。取得に失敗したら前回の一覧 (無ければ fallback) を使う。"""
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
            logger.debug("instance-list refresh failed, using stale: %r", exc)
            return stale
        if fallback:
            logger.warning("instance-list unavailable, using built-in fallback")
            return list(fallback)
        raise
    return instances or cache.peek_stale("instances") or list(fallback or [])


# ── Racing (choco_server/invidious.py) ───────────────────────────────────────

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


def _is_usable(data: Any) -> bool:
    if data is None:
        return False
    if isinstance(data, dict):
        return bool(data) and not data.get("error")
    if isinstance(data, list):
        return bool(data)
    return True


async def _race(
    instances: list[str],
    path: str,
    accept: Callable[[Any], bool] | None,
) -> dict:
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
                    errors.append(f"{urlparse(tasks[task]).hostname}:{task.exception()!r}")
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
    "channel": 120,
    "channel_videos": 120,
    "channel_shorts": 120,
    "channel_streams": 120,
    "channel_playlists": 120,
    "playlist": 180,
}
_DEFAULT_TTL = 60
_proxy_cache: TTLCache[str, dict] = TTLCache(max_entries=150, copy_values=True)


async def proxy_parallel(
    category: str,
    path: str,
    *,
    list_url: str,
    fallback: list[str] | None = None,
    accept: Callable[[Any], bool] | None = None,
    no_cache: bool = False,
) -> dict:
    """path を全インスタンスへ同時に投げ、最初に条件を満たした応答を
    ``{"data", "used_instance"}`` として返す。

    accept を省略した場合は choco と同じく「使える応答 (_is_usable)」を採用する。
    """

    async def load() -> dict:
        instances = await get_instances(list_url, fallback)
        if not instances:
            raise RuntimeError(f'No Invidious instances available for "{category}"')
        return await _race(instances, path, accept)

    if no_cache:
        return await load()

    key = f"{category}:{path}"
    return await _proxy_cache.get_or_load(
        key,
        load,
        ttl=PROXY_TTL.get(category, _DEFAULT_TTL),
        cache_if=lambda result: _is_usable(result.get("data")),
    )
