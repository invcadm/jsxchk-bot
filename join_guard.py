"""Extracted membership check for the group + channel join guard.

Keeps the cache/coalescing/semaphore logic out of main.py so the middleware and
any other caller share one implementation. Fail-open on Telegram trouble is
intentional: a transient API error must not deny paying users.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time

from aiogram.utils.exceptions import RetryAfter

logger = logging.getLogger(__name__)


class JoinGuard:
    def __init__(
        self,
        allowed_group: int,
        required_channel: int,
        *,
        cache_ttl: int | None = None,
        negative_cache_ttl: int | None = None,
        concurrency: int | None = None,
    ) -> None:
        self.allowed_group = int(allowed_group or 0)
        self.required_channel = int(required_channel or 0)
        self.cache_ttl = int(cache_ttl if cache_ttl is not None
                             else os.getenv("JOIN_CACHE_TTL", "1800"))
        self.negative_cache_ttl = int(
            negative_cache_ttl if negative_cache_ttl is not None
            else os.getenv("JOIN_NEGATIVE_CACHE_TTL", "60")
        )
        self.concurrency = int(
            concurrency if concurrency is not None
            else os.getenv("JOIN_CHECK_CONCURRENCY", "16")
        )
        self._cache: dict[int, tuple[float, bool]] = {}
        self._inflight: dict[int, asyncio.Task] = {}
        self._sem: asyncio.Semaphore | None = None

    def _get_sem(self) -> asyncio.Semaphore:
        if self._sem is None:
            self._sem = asyncio.Semaphore(max(1, self.concurrency))
        return self._sem

    async def _check_membership(self, bot, uid: int) -> bool:
        async with self._get_sem():
            for attempt in range(2):
                try:
                    member_g = await bot.get_chat_member(self.allowed_group, uid)
                    st_g = getattr(member_g, "status", "")
                    is_member_g = st_g in ("member", "administrator", "creator", "restricted")
                    member_c = await bot.get_chat_member(self.required_channel, uid)
                    st_c = getattr(member_c, "status", "")
                    is_member_c = st_c in ("member", "administrator", "creator", "restricted")
                    return bool(is_member_g and is_member_c)
                except RetryAfter as exc:
                    wait = (getattr(exc, "timeout", None)
                            or getattr(exc, "retry_after", None) or 1.0)
                    if attempt == 0:
                        await asyncio.sleep(min(float(wait), 2.0))
                        continue
                    return True
                except Exception as exc:
                    logger.debug("Join check error for %s: %s", uid, exc)
                    if attempt == 0:
                        await asyncio.sleep(0.25)
                        continue
                    return True
        return True

    async def is_joined(self, bot, uid: int) -> bool:
        uid = int(uid)
        now = time.monotonic()
        cached = self._cache.get(uid)
        if cached and cached[0] > now:
            return cached[1]

        task = self._inflight.get(uid)
        if task is None:
            task = asyncio.create_task(self._check_membership(bot, uid))
            self._inflight[uid] = task

            def _done(done: asyncio.Task) -> None:
                if self._inflight.get(uid) is done:
                    self._inflight.pop(uid, None)

            task.add_done_callback(_done)

        try:
            joined = await asyncio.shield(task)
            ttl = self.cache_ttl if joined else self.negative_cache_ttl
            self._cache[uid] = (time.monotonic() + ttl, joined)
            if len(self._cache) > 10_000:
                cutoff = time.monotonic()
                for key, (expires, _) in list(self._cache.items()):
                    if expires <= cutoff:
                        self._cache.pop(key, None)
            return joined
        finally:
            if task.done():
                self._inflight.pop(uid, None)
