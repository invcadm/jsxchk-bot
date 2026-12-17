"""Temporary mailbox API helpers backed by Guerrilla Mail (aiohttp)."""

from __future__ import annotations

import html
import logging
import time
from typing import Any

import aiohttp

logger = logging.getLogger(__name__)

_API_BASE = "https://api.guerrillamail.com/ajax.php"
_gen_rate_limit_until: float = 0.0


async def _api_get(params: dict[str, Any]) -> Any:
    global _gen_rate_limit_until
    try:
        timeout = aiohttp.ClientTimeout(total=12.0)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(_API_BASE, params=params) as resp:
                if resp.status == 429 and params.get("f") == "get_email_address":
                    _gen_rate_limit_until = max(_gen_rate_limit_until, time.time() + 65)
                resp.raise_for_status()
                return await resp.json(content_type=None)
    except Exception as exc:
        logger.warning("fakemail API error params=%s err=%s", params, exc)
        return None


def gen_rate_limit_remaining() -> int:
    rem = int(_gen_rate_limit_until - time.time())
    return rem if rem > 0 else 0


def normalize_msg(raw: dict[str, Any]) -> dict[str, Any]:
    try:
        uid = int(raw.get("mail_id") or raw.get("uid") or 0)
    except (TypeError, ValueError):
        uid = 0
    subject = str(raw.get("mail_subject") or raw.get("subject") or "—")
    frm = str(raw.get("mail_from") or raw.get("from_email") or "—")
    date = str(raw.get("mail_date") or raw.get("date") or raw.get("mail_timestamp") or "—")
    raw_body = str(raw.get("mail_body") or raw.get("body_html") or raw.get("body") or "").strip()
    excerpt = str(raw.get("mail_excerpt") or "").strip()
    looks_html = "<" in raw_body and ">" in raw_body
    body_html = raw_body if looks_html else ""
    body_text = excerpt or (raw_body if not looks_html else "")
    return {
        "uid": uid,
        "subject": subject,
        "from_email": frm,
        "date": date,
        "body_html": body_html,
        "body": body_text,
    }


async def generate_mailbox() -> dict[str, str] | None:
    if gen_rate_limit_remaining() > 0:
        return None
    data = await _api_get({"f": "get_email_address", "lang": "en"})
    if not isinstance(data, dict):
        return None
    email = str(data.get("email_addr") or "").strip()
    sid = str(data.get("sid_token") or "").strip()
    alias = str(data.get("alias") or "").strip()
    if not email or not sid:
        return None
    return {"email": email, "sid_token": sid, "alias": alias}


async def fetch_messages(session: dict[str, str]) -> list[dict[str, Any]]:
    sid = str(session.get("sid_token") or "").strip()
    if not sid:
        return []
    data = await _api_get({"f": "check_email", "sid_token": sid, "seq": 0})
    if not isinstance(data, dict):
        return []
    rows = data.get("list") or []
    if not isinstance(rows, list):
        return []
    msgs = [normalize_msg(m) for m in rows if isinstance(m, dict)]
    msgs.sort(key=lambda m: int(m.get("uid") or 0), reverse=True)
    return msgs


async def fetch_message(session: dict[str, str], uid: int) -> dict[str, Any] | None:
    sid = str(session.get("sid_token") or "").strip()
    if not sid:
        return None
    data = await _api_get({"f": "fetch_email", "sid_token": sid, "email_id": uid})
    if isinstance(data, dict):
        msg = normalize_msg(data)
        if int(msg.get("uid") or 0) == 0:
            msg["uid"] = uid
        return msg
    return None


def build_message_page(email: str, msg: dict[str, Any]) -> str:
    subj = str(msg.get("subject") or "No subject")
    frm = str(msg.get("from_email") or "Unknown")
    date = str(msg.get("date") or "")
    body_html = str(msg.get("body_html") or "").strip()
    body_text = str(msg.get("body") or "").strip()
    if body_html:
        content = body_html
    elif body_text:
        content = html.escape(body_text).replace("\n", "<br>")
    else:
        content = "<p><em>No body content available from API.</em></p>"
    return (
        "<!doctype html><html><head><meta charset=\"utf-8\">"
        f"<title>{html.escape(subj)}</title></head><body>"
        f"<h2>{html.escape(subj)}</h2>"
        f"<p><strong>From:</strong> {html.escape(frm)}<br>"
        f"<strong>Date:</strong> {html.escape(date)}<br>"
        f"<strong>To:</strong> {html.escape(email)}</p><hr>"
        f"{content}</body></html>"
    )
