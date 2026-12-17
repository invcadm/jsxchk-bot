"""Guard the polling loop against JSON-bomb updates.

An attacker can craft a forwarded Telegram message containing a `rich_message`
whose `blockquote` blocks nest 50-100 levels deep.  When aiogram 2.x hands
that raw dict to pydantic, `remove_unset` recurses on every nested block and
explodes to 2^depth operations, freezing the event loop at 100% CPU with no
log output.  Symptoms match a stuck getUpdates poll while the container still
reports "Online".

This module patches `Bot.get_updates` so the raw update list from Telegram is
scanned BEFORE pydantic touches it.  Any update whose JSON depth exceeds
``max_depth`` (default 20) is replaced with a minimal ``{"update_id": N}``
stub — the offset still advances (so the bomb never re-arrives) but the stub
is a no-op through the dispatcher.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from aiogram import Bot, types
from aiogram.bot import api

logger = logging.getLogger(__name__)

# Real Telegram updates rarely go past 10 levels; 20 leaves generous headroom.
DEFAULT_MAX_DEPTH = 20


def _exceeds_depth(obj: Any, max_depth: int) -> bool:
    """Iteratively walk `obj`; return True if any path is deeper than `max_depth`."""
    stack: list[tuple[Any, int]] = [(obj, 0)]
    while stack:
        node, depth = stack.pop()
        if depth > max_depth:
            return True
        if isinstance(node, dict):
            for v in node.values():
                stack.append((v, depth + 1))
        elif isinstance(node, list):
            for v in node:
                stack.append((v, depth + 1))
    return False


def _from_id(upd: dict) -> Any:
    for key in ("message", "edited_message", "channel_post", "callback_query", "inline_query"):
        blk = upd.get(key)
        if isinstance(blk, dict):
            sender = blk.get("from")
            if isinstance(sender, dict):
                return sender.get("id")
    return None


def install_polling_safety(bot: Bot, max_depth: int = DEFAULT_MAX_DEPTH) -> None:
    """Monkey-patch `bot.get_updates` to drop JSON-bomb updates before pydantic runs."""

    async def safe_get_updates(
        offset=None,
        limit=None,
        timeout=None,
        allowed_updates=None,
    ):
        payload: dict[str, Any] = {}
        if offset is not None:
            payload["offset"] = offset
        if limit is not None:
            payload["limit"] = limit
        if timeout is not None:
            payload["timeout"] = timeout
        if allowed_updates is not None:
            payload["allowed_updates"] = json.dumps(allowed_updates)

        raw = await bot.request(api.Methods.GET_UPDATES, payload)
        if not raw:
            return []

        safe: list[types.Update] = []
        for upd in raw:
            if not isinstance(upd, dict):
                continue
            if _exceeds_depth(upd, max_depth):
                uid = upd.get("update_id")
                fid = _from_id(upd)
                logger.warning(
                    "JSON-bomb update dropped: update_id=%s from_id=%s (depth>%s)",
                    uid, fid, max_depth,
                )
                if uid is not None:
                    safe.append(types.Update(update_id=uid))
                continue
            try:
                safe.append(types.Update(**upd))
            except Exception as exc:  # noqa: BLE001 — protect the loop
                uid = upd.get("update_id")
                logger.warning(
                    "Malformed update dropped: update_id=%s error=%s", uid, exc,
                )
                if uid is not None:
                    safe.append(types.Update(update_id=uid))
        return safe

    bot.get_updates = safe_get_updates
