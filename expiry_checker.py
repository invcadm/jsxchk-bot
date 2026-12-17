"""Background plan-expiry / low-credit alert loop.

Runs once every 15 minutes. Reads premium users from the active database
backend so it works with both MySQL and the JSON fallback.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from aiogram import Bot

from database import get_all_premium

logger = logging.getLogger(__name__)

E_WARN = '<tg-emoji emoji-id="5258165702707125574">⚠️</tg-emoji>'
SEP = "━━━━━━━━━━━━━━━━━━━━"

CHECK_INTERVAL = 900
EXPIRY_WARN_SECS = 172800
CREDIT_LOW_PERCENT = 0.10

_warned_expiry: dict[int, str] = {}
_notified_expired: dict[int, str] = {}
_warned_credits: dict[int, str] = {}

# Same sans-serif label style used by main.py's UI kit.
_SB = {}
for _i, _ch in enumerate("ABCDEFGHIJKLMNOPQRSTUVWXYZ"):
    _SB[_ch] = chr(0x1D5D4 + _i)
for _i, _ch in enumerate("abcdefghijklmnopqrstuvwxyz"):
    _SB[_ch] = chr(0x1D5EE + _i)
for _i, _ch in enumerate("0123456789"):
    _SB[_ch] = chr(0x1D7EC + _i)
del _i, _ch


def _sb(text: str) -> str:
    return "".join(_SB.get(c, c) for c in str(text))


def _ui_head(title: str) -> str:
    return f"<b>{_sb(title)}</b> {E_WARN}\n{SEP}"


def _ui_kv(label: str, value, mono: bool = True) -> str:
    val = f"<code>{value}</code>" if mono else str(value)
    return f"<b>{_sb(label)}</b>  {val}"


def _fmt_countdown(seconds: float) -> str:
    if seconds <= 0:
        return "Expired"
    d = int(seconds // 86400)
    h = int((seconds % 86400) // 3600)
    m = int((seconds % 3600) // 60)
    parts = []
    if d:
        parts.append(f"{d}d")
    if h:
        parts.append(f"{h}h")
    parts.append(f"{m}m")
    return " ".join(parts)


async def _handle_expired(bot: Bot, uid: int) -> None:
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if _notified_expired.get(uid) == today:
        return
    _notified_expired[uid] = today
    _warned_expiry.pop(uid, None)
    text = (
        f"{_ui_head('Plan Expired')}\n\n"
        f"{_ui_kv('Status', 'Expired', mono=False)}\n"
        f"Renew your plan to continue."
    )
    try:
        await bot.send_message(uid, text, parse_mode="HTML")
    except Exception as exc:
        logger.debug("Expiry notice failed for %s: %s", uid, exc)


async def _handle_expiry_warning(bot: Bot, uid: int, remaining: float, exp_ts: float) -> None:
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if _warned_expiry.get(uid) == today:
        return
    _warned_expiry[uid] = today
    countdown = _fmt_countdown(remaining)
    exp_str = datetime.fromtimestamp(exp_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    text = (
        f"{_ui_head('Plan Expiring Soon')}\n\n"
        f"{_ui_kv('Expires', exp_str)}\n"
        f"{_ui_kv('Time Left', countdown)}\n"
        f"Renew now to avoid interruption."
    )
    try:
        await bot.send_message(uid, text, parse_mode="HTML")
    except Exception as exc:
        logger.debug("Expiry warning failed for %s: %s", uid, exc)


async def _handle_credit_warning(bot: Bot, uid: int, pdata: dict) -> None:
    if "checks_remaining" not in pdata:
        return
    try:
        rem = int(pdata.get("checks_remaining") or 0)
    except (TypeError, ValueError):
        return
    if rem <= 0:
        return
    try:
        cap = int(pdata.get("credits") or 0)
    except (TypeError, ValueError):
        cap = 0
    if cap <= 0:
        return
    threshold = max(int(cap * CREDIT_LOW_PERCENT), 5)
    if rem > threshold:
        return
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if _warned_credits.get(uid) == today:
        return
    _warned_credits[uid] = today
    try:
        await bot.send_message(
            uid,
            f"{_ui_head('Credits Running Low')}\n\n"
            f"{_ui_kv('Remaining', f'{rem} / {cap}')}\n"
            "Top up credits or wait for daily reset.",
            parse_mode="HTML",
        )
    except Exception as exc:
        logger.debug("Credit warning failed for %s: %s", uid, exc)


async def _check_user(bot: Bot, uid: int, pdata: dict) -> None:
    try:
        exp = float(pdata.get("expiry") or 0)
    except (TypeError, ValueError):
        return
    if exp <= 0:
        return
    now_ts = datetime.now(timezone.utc).timestamp()
    remaining = exp - now_ts
    if remaining <= 0:
        await _handle_expired(bot, uid)
        return
    if remaining > EXPIRY_WARN_SECS:
        _warned_expiry.pop(uid, None)
        return
    await _handle_expiry_warning(bot, uid, remaining, exp)
    await _handle_credit_warning(bot, uid, pdata)


async def _checker_loop(bot: Bot) -> None:
    await asyncio.sleep(30)
    while True:
        try:
            prem = await asyncio.to_thread(get_all_premium)
            for uid, pdata in list(prem.items()):
                if not isinstance(pdata, dict):
                    continue
                try:
                    await _check_user(bot, int(uid), pdata)
                except Exception as exc:
                    logger.debug("Expiry checker error for %s: %s", uid, exc)
                await asyncio.sleep(0.05)
        except Exception as exc:
            logger.error("Expiry checker loop error: %s", exc)
        await asyncio.sleep(CHECK_INTERVAL)


def start_expiry_checker(bot: Bot):
    task = asyncio.ensure_future(_checker_loop(bot))
    logger.info("Expiry/credit checker started (interval=%ds)", CHECK_INTERVAL)
    return task
