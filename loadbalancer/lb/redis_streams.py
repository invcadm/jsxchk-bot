"""Redis stream naming and small shared helpers."""

from __future__ import annotations

import contextlib
import json
from typing import Any

from redis.exceptions import RedisError, ResponseError

PAYLOAD_FIELD = "payload"

# Dedupe marker and stream append must be one atomic step: with two round
# trips, a crash between SET and XADD leaves the marker behind, so Telegram's
# retry is answered "ok" as a duplicate and the update is lost forever.
_ENQUEUE_LUA = """
if redis.call('set', KEYS[1], '1', 'nx', 'ex', ARGV[1]) then
    redis.call('xadd', KEYS[2], 'maxlen', '~', ARGV[2], '*', ARGV[3], ARGV[4])
    return 1
end
return 0
"""


def stream_name(prefix: str, shard: int) -> str:
    return f"{prefix}:{shard}"


def seen_key(prefix: str, update_id: int) -> str:
    # Ingress idempotency: Telegram retries a webhook when the first response
    # was lost, even though Redis already accepted the update.
    return f"{prefix}:seen:{update_id}"


def done_key(prefix: str, update_id: int) -> str:
    # Worker idempotency: a pending message can be XCLAIMed after a crash or a
    # long handler.  The key is set before dispatch, so at-most-once wins over
    # double-charging a card run.
    return f"{prefix}:done:{update_id}"


def encode_update(update: dict[str, Any]) -> str:
    # Compact separators keep a 300-user burst inside the Redis stream budget.
    return json.dumps(update, ensure_ascii=False, separators=(",", ":"))


def enqueue_script(client):
    """Bind the enqueue script to a client; register_script uses EVALSHA so the
    body is not re-uploaded on every update."""

    return client.register_script(_ENQUEUE_LUA)


async def enqueue_update(
    script,
    client,
    prefix: str,
    shard: int,
    update: dict[str, Any],
    *,
    maxlen: int,
    ttl: int,
) -> bool:
    """Mark ``update_id`` seen and append the update to its shard, atomically.

    Returns False when the update was already enqueued.  On a Redis failure the
    dedupe marker is cleared before the error propagates, so the caller's retry
    can still enqueue the update instead of having it swallowed as a duplicate.
    """

    seen = seen_key(prefix, update["update_id"])
    try:
        return bool(
            await script(
                keys=[seen, stream_name(prefix, shard)],
                args=[ttl, maxlen, PAYLOAD_FIELD, encode_update(update)],
            )
        )
    except RedisError:
        # A failed XADD still leaves the SET applied: Redis does not roll a
        # script back on error.
        with contextlib.suppress(RedisError):
            await client.delete(seen)
        raise


async def ensure_consumer_group(client, stream: str, group: str) -> None:
    """Create the group at id 0 so updates queued before the first worker start
    are not silently skipped."""

    try:
        await client.xgroup_create(stream, group, id="0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise
