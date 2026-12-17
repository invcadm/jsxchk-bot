"""Per-chat outgoing Telegram throttle + progress-edit coalescer.

Telegram per-chat limits:
- ~1 message/second per chat (private and group)
- editMessageText shares the same per-chat budget

Under heavy load (50–100 users running mass checks at once) the per-card
``edit_text`` calls flood Telegram, causing RetryAfter to pile up and the
progress message to stall while card checks keep running in the background.

This module fixes that two ways:

1.  ``install_send_throttle(bot)`` wraps the bot's send/edit methods so every
    outbound API call to a given chat is serialised behind a per-chat lock with
    a ~1.05s minimum spacing.  RetryAfter is honoured automatically.

2.  ``ProgressEditor`` coalesces many fast progress updates into at most one
    edit per ``interval`` seconds.  Card workers call ``set_text(html)`` which
    is non-blocking; a background task does the actual edit.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Awaitable, Callable

from aiogram import Bot, types
from aiogram.utils.exceptions import (
    BadRequest,
    MessageNotModified,
    MessageToEditNotFound,
    RetryAfter,
)

logger = logging.getLogger(__name__)

# Min spacing between outbound API calls targeting the same chat.
# Telegram's documented limit is 1 message/sec per chat; a small safety margin
# avoids RetryAfter under burst conditions.
MIN_CHAT_INTERVAL = 1.05

# How often the progress-edit coalescer flushes pending text.
PROGRESS_FLUSH_INTERVAL = 2.5

# Per-chat throttle state.
_chat_locks: dict[int, asyncio.Lock] = {}
_chat_last_call: dict[int, float] = {}


def _get_chat_lock(chat_id: int) -> asyncio.Lock:
    lk = _chat_locks.get(chat_id)
    if lk is None:
        lk = asyncio.Lock()
        _chat_locks[chat_id] = lk
    return lk


async def _await_chat_slot(chat_id: int) -> None:
    """Acquire a send slot for the given chat, sleeping if needed."""
    lk = _get_chat_lock(chat_id)
    async with lk:
        next_ok = _chat_last_call.get(chat_id, 0.0)
        wait = next_ok - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        # Store the next-available time (not last-call time) so RetryAfter
        # backoffs set via _chat_last_call[cid] = now + wait are preserved
        # across parallel callers instead of getting clobbered here.
        _chat_last_call[chat_id] = max(
            _chat_last_call.get(chat_id, 0.0),
            time.monotonic() + MIN_CHAT_INTERVAL,
        )


async def _call_with_retry(
    chat_id: int,
    coro_fn: Callable[..., Awaitable[Any]],
    /,
    *args,
    **kwargs,
) -> Any:
    """Invoke a chat-bound API call, honouring per-chat spacing and RetryAfter.

    The first two parameters are positional-only (the ``/`` separator) so
    callers can pass ``chat_id`` / ``coro_fn`` through ``**kwargs`` to the
    wrapped function without colliding with our own parameter names.

    Returns the API call result, or ``None`` if it permanently failed.  Raises
    only ``asyncio.CancelledError``; all other exceptions are swallowed because
    callers (gate handlers) used to do the same with bare try/except.
    """
    for attempt in range(4):
        try:
            await _await_chat_slot(chat_id)
            return await coro_fn(*args, **kwargs)
        except asyncio.CancelledError:
            raise
        except RetryAfter as exc:
            wait = float(getattr(exc, "timeout", None) or 1.0) + 0.2
            logger.warning(
                "Telegram RetryAfter %.1fs on chat=%s attempt=%d", wait, chat_id, attempt + 1
            )
            _chat_last_call[chat_id] = max(
                _chat_last_call.get(chat_id, 0.0),
                time.monotonic() + wait,
            )
            await asyncio.sleep(wait)
        except MessageNotModified:
            return None
        except (MessageToEditNotFound,):
            return None
        except BadRequest as exc:
            # Unrecoverable per-call error (wrong markup, message deleted etc.)
            logger.debug("Telegram BadRequest on chat=%s: %s", chat_id, exc)
            return None
        except Exception as exc:  # noqa: BLE001 — match prior swallow-all behaviour
            logger.debug("Telegram send failed on chat=%s: %s", chat_id, exc)
            return None
    logger.warning("Telegram call exhausted retries on chat=%s", chat_id)
    return None


def install_send_throttle(bot: Bot) -> None:
    """Monkey-patch send/edit methods on ``bot`` to serialise per-chat traffic.

    Apply once after constructing the Bot.  Calls to ``message.reply``,
    ``message.reply_document`` and direct ``bot.send_*`` all funnel through
    these wrappers because aiogram's ``Message.reply*`` helpers delegate to the
    bot.

    The wrappers preserve the original async signatures and accept ``chat_id``
    either positionally or as a keyword.
    """
    orig_send_message = bot.send_message
    orig_send_document = bot.send_document
    orig_send_photo = bot.send_photo
    orig_edit_message_text = bot.edit_message_text
    orig_edit_message_caption = bot.edit_message_caption
    orig_edit_message_reply_markup = bot.edit_message_reply_markup

    def _resolve_chat_id(args: tuple, kwargs: dict) -> int | None:
        cid = kwargs.get("chat_id")
        if cid is None and args:
            cid = args[0]
        try:
            return int(cid) if cid is not None else None
        except (TypeError, ValueError):
            return None

    async def send_message(*args, **kwargs):
        cid = _resolve_chat_id(args, kwargs)
        if cid is None:
            return await orig_send_message(*args, **kwargs)
        return await _call_with_retry(cid, orig_send_message, *args, **kwargs)

    async def send_document(*args, **kwargs):
        cid = _resolve_chat_id(args, kwargs)
        if cid is None:
            return await orig_send_document(*args, **kwargs)
        return await _call_with_retry(cid, orig_send_document, *args, **kwargs)

    async def send_photo(*args, **kwargs):
        cid = _resolve_chat_id(args, kwargs)
        if cid is None:
            return await orig_send_photo(*args, **kwargs)
        return await _call_with_retry(cid, orig_send_photo, *args, **kwargs)

    async def edit_message_text(*args, **kwargs):
        cid = _resolve_chat_id(args, kwargs)
        if cid is None:
            return await orig_edit_message_text(*args, **kwargs)
        return await _call_with_retry(cid, orig_edit_message_text, *args, **kwargs)

    async def edit_message_caption(*args, **kwargs):
        cid = _resolve_chat_id(args, kwargs)
        if cid is None:
            return await orig_edit_message_caption(*args, **kwargs)
        return await _call_with_retry(cid, orig_edit_message_caption, *args, **kwargs)

    async def edit_message_reply_markup(*args, **kwargs):
        cid = _resolve_chat_id(args, kwargs)
        if cid is None:
            return await orig_edit_message_reply_markup(*args, **kwargs)
        return await _call_with_retry(cid, orig_edit_message_reply_markup, *args, **kwargs)

    bot.send_message = send_message
    bot.send_document = send_document
    bot.send_photo = send_photo
    bot.edit_message_text = edit_message_text
    bot.edit_message_caption = edit_message_caption
    bot.edit_message_reply_markup = edit_message_reply_markup


class ProgressEditor:
    """Coalesce many fast progress updates into a single edit per interval.

    Card workers call ``set_text(html)`` after each card finishes (non-blocking,
    no awaits).  A background task wakes either on the next ``set_text`` or
    after ``interval`` seconds and, if the pending text differs from what was
    last sent, performs one ``edit_message_text``.  Per-chat spacing is still
    enforced via the installed send throttle.

    Use ``finalize(text=None, reply_markup=None)`` to flush a final state and
    stop the background loop.
    """

    def __init__(
        self,
        message: types.Message,
        *,
        parse_mode: str | None = "HTML",
        reply_markup: types.InlineKeyboardMarkup | None = None,
        interval: float = PROGRESS_FLUSH_INTERVAL,
    ) -> None:
        self._bot = message.bot
        self._chat_id = message.chat.id
        self._message_id = message.message_id
        self._parse_mode = parse_mode
        self._reply_markup = reply_markup
        self._interval = max(0.5, interval)
        self._pending: str | None = None
        self._last_sent: str | None = None
        self._closed = False
        self._wakeup = asyncio.Event()
        self._task = asyncio.create_task(self._loop())

    def set_text(self, text: str) -> None:
        """Schedule ``text`` as the next progress snapshot.  Non-blocking."""
        if self._closed:
            return
        self._pending = text
        self._wakeup.set()

    async def _do_edit(self, text: str, reply_markup) -> bool:
        try:
            await self._bot.edit_message_text(
                chat_id=self._chat_id,
                message_id=self._message_id,
                text=text,
                parse_mode=self._parse_mode,
                reply_markup=reply_markup if reply_markup is not None else self._reply_markup,
            )
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.debug("ProgressEditor edit failed chat=%s: %s", self._chat_id, exc)
            return False

    async def _loop(self) -> None:
        try:
            while not self._closed:
                try:
                    await asyncio.wait_for(self._wakeup.wait(), timeout=self._interval)
                except asyncio.TimeoutError:
                    pass
                self._wakeup.clear()
                if self._closed:
                    break
                text = self._pending
                if text is None or text == self._last_sent:
                    continue
                ok = await self._do_edit(text, None)
                if ok:
                    self._last_sent = text
                # Always honour our own interval as a floor (the send throttle
                # also paces, but this keeps a steady visible cadence).
                await asyncio.sleep(self._interval)
        except asyncio.CancelledError:
            pass

    async def finalize(
        self,
        text: str | None = None,
        reply_markup: types.InlineKeyboardMarkup | None = None,
    ) -> None:
        """Flush final state and stop the background task."""
        if self._closed:
            return
        self._closed = True
        self._wakeup.set()
        try:
            await asyncio.wait_for(self._task, timeout=self._interval + 1.0)
        except asyncio.TimeoutError:
            self._task.cancel()
            try:
                await self._task
            except Exception:  # noqa: BLE001
                pass
        except Exception:  # noqa: BLE001
            pass

        final_text = text if text is not None else self._pending
        if final_text and final_text != self._last_sent:
            await self._do_edit(final_text, reply_markup)
            self._last_sent = final_text
