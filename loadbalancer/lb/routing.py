"""Stable, user-sticky update routing.

All updates from one Telegram user must reach the same worker process.  The
bot keeps per-process state that a round-robin balancer would split:

* ``MemoryStorage`` FSM state (shop, proxy, plan editor),
* ``_user_locks`` (one gated command per user),
* ``_msh_stop_flags`` / ``_msh_tasks`` / ``_msh_recheck_jobs``,
* the disposable progress-edit budget.

``zlib.crc32`` is used instead of ``hash()`` because Python randomises string
hashes per process; every ingress replica and worker must agree on the shard.
"""

from __future__ import annotations

import zlib
from typing import Any, Mapping

# Telegram update fields that carry a user/chat.  Order matters only for
# readable priority; a real update has exactly one of these top-level fields.
_CONTAINER_FIELDS = (
    "message",
    "edited_message",
    "channel_post",
    "edited_channel_post",
    "callback_query",
    "inline_query",
    "chosen_inline_result",
    "shipping_query",
    "pre_checkout_query",
    "poll_answer",
    "my_chat_member",
    "chat_member",
    "chat_join_request",
)


def _as_mapping(value: Any) -> Mapping[str, Any] | None:
    return value if isinstance(value, Mapping) else None


def routing_key(update: Mapping[str, Any]) -> str | None:
    """Return a stable routing key for an update.

    User id is preferred over chat id: private chats use the same number for
    both, group commands still need per-user locks and per-user FSM buckets.
    """

    for field in _CONTAINER_FIELDS:
        container = _as_mapping(update.get(field))
        if container is None:
            continue

        # Message/callback/inline updates carry the actor in ``from``;
        # poll_answer carries it in ``user``.
        for user_field in ("from", "user"):
            user = _as_mapping(container.get(user_field))
            if user is not None and user.get("id") is not None:
                return f"user:{user['id']}"

        chat = _as_mapping(container.get("chat"))
        if chat is not None and chat.get("id") is not None:
            return f"chat:{chat['id']}"

    return None


def shard_for_update(update: Mapping[str, Any], shards: int) -> int:
    """Map an update to ``0 .. shards-1`` with a process-independent hash."""

    if shards < 1:
        raise ValueError("shards must be >= 1")
    key = routing_key(update) or f"update:{update.get('update_id', '0')}"
    return zlib.crc32(key.encode("utf-8")) % shards
