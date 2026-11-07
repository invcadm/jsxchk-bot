"""Engine error taxonomy — maps raw Shopify engine outcomes to retry actions.

Single source of truth for "what do we do with this error". The bot's
handlers (``main.py``) and anything else that talks to the Go engines
ask here instead of re-deriving policy inline.

Actions
-------
DONE       definitive card verdict (charged/approved/declined) → stop.
REROUTE    route to another endpoint now, no penalty, no sleep.
BACKOFF    penalise, sleep with jittered backoff, then retry elsewhere.
RETRY      site/proxy-side failure → retry quickly, don't punish engine.
FAIL_FAST  do not retry (busy queue, bad response we cannot fix).

Design rule: never retry a saturated queue or a verdict the bank gave us;
always reroute around capacity instead of waiting on it.
"""

from __future__ import annotations

import enum
import random


class Action(enum.Enum):
    DONE = "done"
    REROUTE = "reroute"
    BACKOFF = "backoff"
    RETRY = "retry"
    FAIL_FAST = "fail_fast"


RATE_LIMIT_HINTS = ("429", "rate limit", "rate_limit", "too many requests", "throttl")


def is_rate_limited(code: str, error: str) -> bool:
    text = f"{code or ''} {error or ''}".lower()
    return any(h in text for h in RATE_LIMIT_HINTS)


def classify(result: dict, http_status: int | None = None) -> tuple[Action, float]:
    """Return (action, base_backoff_seconds) for one engine response.

    ``result`` is the classified dict from ``_classify_shopify_payload``.
    ``http_status`` is the raw HTTP status seen on the wire.
    """
    result = result or {}
    if result.get("_at_capacity") or http_status == 503:
        return Action.REROUTE, 0.0

    status = int(result.get("status", 3) or 3)
    # 0 CHARGED / 1 APPROVED / 2 DECLINED are bank verdicts. Final.
    if status in (0, 1, 2):
        return Action.DONE, 0.0

    code = str(result.get("statusCode") or "").upper()
    error = str(result.get("error") or "")

    # Busy = never reached the engine. Retrying stacks pressure on a full queue.
    if code == "BUSY":
        return Action.FAIL_FAST, 0.0

    if is_rate_limited(code, error):
        return Action.BACKOFF, 2.0

    if code.startswith("HTTP_5") or code in (
        "TRANSPORT", "TIMEOUT", "ENGINE_ERROR", "BAD_RESPONSE",
    ):
        return Action.BACKOFF, 1.0

    if status == 3:
        # Remaining site errors: usually dead site/proxy. Quick retry, new proxy.
        return Action.RETRY, 0.5

    return Action.FAIL_FAST, 0.0


def backoff_delay(
    attempt: int,
    action: Action,
    base: float,
    retry_after: float | None = None,
) -> float:
    """Jittered exponential delay for BACKOFF/RETRY. 0 for everything else."""
    if action in (Action.DONE, Action.REROUTE, Action.FAIL_FAST):
        return 0.0
    if retry_after is not None:
        return min(max(0.0, float(retry_after)), 30.0) + random.uniform(0.0, 0.5)
    exp = max(0.0, float(base or 1.0)) * (2**max(0, attempt))
    exp = min(exp, 10.0)
    return random.uniform(exp * 0.5, exp * 1.5)


def parse_retry_after(headers) -> float | None:
    """Best-effort parse of a Retry-After header (seconds form only).

    HTTP-date form is ignored — the bot doesn't need calendar math to
    back off a rate limit.
    """
    if not headers:
        return None
    try:
        raw = headers.get("Retry-After") or headers.get("retry-after")
    except Exception:
        return None
    if raw is None:
        # CIMultiDict/get is case-insensitive but be defensive.
        try:
            for key in headers:
                if str(key).lower() == "retry-after":
                    raw = headers[key]
                    break
        except Exception:
            return None
    if raw is None:
        return None
    try:
        val = float(str(raw).strip())
    except (TypeError, ValueError):
        return None
    return val if val >= 0 else None
