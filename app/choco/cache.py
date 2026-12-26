"""Small in-process TTL cache with LRU eviction and single-flight async loading."""

from __future__ import annotations

import asyncio
import copy
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Hashable
from typing import Generic, TypeVar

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
            # Expired entries stay for peek_stale(); LRU still bounds memory.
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
        # shield(): one cancelled caller must not cancel the shared load.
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
            task.exception()  # mark retrieved so asyncio does not warn
