"""
Plan-based system backed by MySQL on Railway.
All functions are synchronous — callers wrap with asyncio.to_thread if needed.
"""

import os
import gzip
import re
import time
import secrets
import string
import json
import logging
import shutil
import tempfile
import contextlib
from datetime import datetime, timezone
from urllib.parse import unquote, urlparse

import pymysql
from pymysql.cursors import DictCursor, SSCursor

logger = logging.getLogger(__name__)


def _load_dotenv() -> None:
    """Populate os.environ from a repo-root .env before any config is read.

    Lives here because database.py is the first module every entry path imports
    (main and the loadbalancer both import it), so this runs before any
    os.getenv below or in main. A real environment variable always wins
    (setdefault), so the host's environment variables override the file.
    """
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, val = line.partition("=")
                os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))
    except FileNotFoundError:
        pass


_load_dotenv()

MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql-sh36")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306") or 3306)
MYSQL_USER = os.getenv("MYSQL_USER", "bot")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")  # credential: set via env, no default in source
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "railway")
# Legacy single-DSN config. When set it wins over the discrete MYSQL_* vars so
# an old deploy keeps working unchanged.
MYSQL_URL = os.getenv("MYSQL_URL") or os.getenv("JAWSDB_URL", "")  # JawsDB (Heroku) sets JAWSDB_URL

KEY_PREFIX = "Null-"
# Format: Null-xxxx-xxxx (two groups of 4 random uppercase/digit chars).
KEY_GROUP_LEN = 4
KEY_GROUPS = 2
KEY_RANDOM_LEN = KEY_GROUP_LEN * KEY_GROUPS
_KEY_RE = re.compile(
    rf"^{re.escape(KEY_PREFIX)}[A-Z0-9]{{{KEY_GROUP_LEN}}}-[A-Z0-9]{{{KEY_GROUP_LEN}}}$"
)

DEFAULT_PLANS = {
    "1": {"name": "Basic",    "days": 7,  "workers": 3, "price": "$5"},
    "2": {"name": "Standard", "days": 15, "workers": 5, "price": "$10"},
    "3": {"name": "Premium",  "days": 30, "workers": 8, "price": "$20"},
}

# ---------------------------------------------------------------------------
# Connection helpers
# ---------------------------------------------------------------------------

_conn_kwargs: dict | None = None


def _parse_url() -> dict:
    global _conn_kwargs
    if _conn_kwargs is not None:
        return _conn_kwargs
    target = {
        "host": MYSQL_HOST,
        "port": MYSQL_PORT,
        "user": MYSQL_USER,
        "password": MYSQL_PASSWORD,
        "database": MYSQL_DATABASE,
    }
    if MYSQL_URL:
        parsed = urlparse(MYSQL_URL)
        target = {
            "host": parsed.hostname,
            "port": parsed.port or 3306,
            "user": unquote(parsed.username or ""),
            "password": unquote(parsed.password or ""),
            "database": unquote(parsed.path.lstrip("/")),
        }
    _conn_kwargs = {
        **target,
        "charset": "utf8mb4",
        "cursorclass": DictCursor,
        "connect_timeout": 10,
        "read_timeout": 30,
        "write_timeout": 30,
        "autocommit": True,
    }
    return _conn_kwargs


import threading
import queue

# Hard connection cap. Railway/MySQL becomes slower for every caller when a
# burst is allowed to create hundreds of sockets, so callers wait here instead.
_pool_size = int(os.getenv("DB_POOL_SIZE", "30"))
_pool_wait = float(os.getenv("DB_POOL_WAIT", "10"))
_pool: queue.Queue | None = None
_pool_lock = threading.Lock()
_pool_slots = threading.BoundedSemaphore(_pool_size)


def _init_pool():
    global _pool
    if _pool is not None:
        return
    with _pool_lock:
        if _pool is not None:
            return
        p: queue.Queue = queue.Queue(maxsize=_pool_size)
        # Pre-open only a few; the rest are created lazily on demand so startup
        # doesn't stall opening dozens of TCP connections to a remote MySQL.
        for _ in range(min(5, _pool_size)):
            try:
                p.put_nowait(pymysql.connect(**_parse_url()))
            except Exception:
                break
        _pool = p


def _get_conn() -> pymysql.Connection:
    """Get a connection from the pool, creating one on demand if the pool is empty.

    No ping-on-checkout: it burns a round-trip per query to Railway MySQL and
    _exec already catches OperationalError/InterfaceError and retries on a
    fresh connection. Skipping the ping saves ~50ms per DB call under load.
    """
    _init_pool()
    if not _pool_slots.acquire(timeout=_pool_wait):
        raise TimeoutError(f"database pool exhausted after {_pool_wait:g}s")
    try:
        return _pool.get_nowait()
    except queue.Empty:
        try:
            return pymysql.connect(**_parse_url())
        except Exception:
            _pool_slots.release()
            raise


def _put_conn(conn):
    """Return a connection to the idle pool, or close it if the pool is full."""
    if conn is None:
        return
    try:
        if _pool is not None:
            try:
                _pool.put_nowait(conn)
                return
            except queue.Full:
                pass
        try:
            conn.close()
        except Exception:
            pass
    finally:
        _pool_slots.release()


def _discard_conn(conn) -> None:
    """Close a checked-out broken connection and release its pool slot."""
    if conn is None:
        return
    try:
        conn.close()
    except Exception:
        pass
    finally:
        _pool_slots.release()


def _exec(query: str, args=None, *, fetch: str = "none", retries: int = 2):
    """
    Execute *query* with automatic retry on connection errors.
    fetch: "none" | "one" | "all"
    """
    last_err = None
    for attempt in range(retries + 1):
        conn = None
        try:
            conn = _get_conn()
            with conn.cursor() as cur:
                cur.execute(query, args)
                if fetch == "one":
                    result = cur.fetchone()
                elif fetch == "all":
                    result = cur.fetchall()
                else:
                    result = cur.lastrowid
            _put_conn(conn)
            conn = None
            return result
        except (pymysql.OperationalError, pymysql.InterfaceError) as exc:
            last_err = exc
            logger.warning("DB attempt %d failed: %s", attempt + 1, exc)
            if conn:
                _discard_conn(conn)
                conn = None
            if attempt < retries:
                time.sleep(0.3 * (attempt + 1))
        except Exception as exc:
            logger.error("DB error: %s", exc)
            if conn:
                _discard_conn(conn)
                conn = None
            raise
        finally:
            if conn:
                _put_conn(conn)
    raise last_err  # type: ignore[misc]


def _exec_many(query: str, args_list, *, retries: int = 2):
    last_err = None
    for attempt in range(retries + 1):
        conn = None
        try:
            conn = _get_conn()
            with conn.cursor() as cur:
                cur.executemany(query, args_list)
            _put_conn(conn)
            conn = None
            return
        except (pymysql.OperationalError, pymysql.InterfaceError) as exc:
            last_err = exc
            logger.warning("DB executemany attempt %d failed: %s", attempt + 1, exc)
            if conn:
                _discard_conn(conn)
                conn = None
            if attempt < retries:
                time.sleep(0.5 * (attempt + 1))
        except Exception as exc:
            logger.error("DB error: %s", exc)
            if conn:
                _discard_conn(conn)
                conn = None
            raise
        finally:
            if conn:
                _put_conn(conn)
    raise last_err  # type: ignore[misc]


# ---------------------------------------------------------------------------
# Initialisation
# ---------------------------------------------------------------------------


def init_db():
    """Create tables and seed default plans if the plans table is empty."""
    _exec(
        """
        CREATE TABLE IF NOT EXISTS plans (
            plan_key VARCHAR(32) PRIMARY KEY,
            name VARCHAR(64) NOT NULL,
            days INT NOT NULL,
            workers INT NOT NULL,
            price VARCHAR(16) NOT NULL
        )
        """
    )
    _exec(
        """
        CREATE TABLE IF NOT EXISTS redeem_keys (
            key_str VARCHAR(64) NOT NULL,
            plan_key VARCHAR(32) NOT NULL,
            used TINYINT(1) DEFAULT 0,
            used_by BIGINT DEFAULT NULL,
            used_at DOUBLE DEFAULT NULL,
            INDEX idx_key_str (key_str)
        )
        """
    )
    _exec(
        """
        CREATE TABLE IF NOT EXISTS premium_users (
            user_id BIGINT PRIMARY KEY,
            data JSON NOT NULL
        )
        """
    )
    _exec(
        """
        CREATE TABLE IF NOT EXISTS user_proxies (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            proxy VARCHAR(256) NOT NULL,
            UNIQUE KEY uq_user_proxy (user_id, proxy),
            INDEX idx_user_id (user_id)
        )
        """
    )
    _exec(
        """
        CREATE TABLE IF NOT EXISTS sk_keys (
            user_id BIGINT PRIMARY KEY,
            sk VARCHAR(512) NOT NULL,
            amount VARCHAR(16) NOT NULL DEFAULT '1.0'
        )
        """
    )
    _exec(
        """
        CREATE TABLE IF NOT EXISTS bot_settings (
            skey VARCHAR(64) PRIMARY KEY,
            sval TEXT NOT NULL
        )
        """
    )
    _exec(
        """
        CREATE TABLE IF NOT EXISTS charges (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            username VARCHAR(64) DEFAULT '',
            first_name VARCHAR(128) DEFAULT '',
            charged_at DOUBLE NOT NULL,
            INDEX idx_charged_at (charged_at)
        )
        """
    )

    _exec(
        """
        CREATE TABLE IF NOT EXISTS known_users (
            user_id BIGINT PRIMARY KEY,
            first_seen DOUBLE NOT NULL,
            last_seen DOUBLE NOT NULL,
            username VARCHAR(64) DEFAULT ''
        )
        """
    )

    _exec(
        """
        CREATE TABLE IF NOT EXISTS stealer_cards (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            card VARCHAR(128) NOT NULL,
            username VARCHAR(64) DEFAULT NULL,
            created_at DOUBLE NOT NULL,
            gate VARCHAR(16) DEFAULT NULL,
            status VARCHAR(16) DEFAULT NULL,
            INDEX idx_created (created_at),
            INDEX idx_gate (gate),
            INDEX idx_status (status)
        )
        """
    )

    # stealer_cards.gate was added after go-live; add the column idempotently.
    col = _exec(
        "SELECT 1 AS c FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'stealer_cards' AND COLUMN_NAME = 'gate'",
        fetch="one",
    )
    if col is None:
        _exec("ALTER TABLE stealer_cards ADD COLUMN gate VARCHAR(16) DEFAULT NULL")
        _exec("ALTER TABLE stealer_cards ADD INDEX idx_gate (gate)")
        # Backfill: all pre-existing cards (gate=NULL) were from Shopify gates.
        _exec("UPDATE stealer_cards SET gate = 'sh' WHERE gate IS NULL")

    # status (CHARGED / APPROVED / NULL for uploaded files) was added with the
    # /exp status filters; existing rows keep NULL and only show up in "All".
    col = _exec(
        "SELECT 1 AS c FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'stealer_cards' AND COLUMN_NAME = 'status'",
        fetch="one",
    )
    if col is None:
        _exec("ALTER TABLE stealer_cards ADD COLUMN status VARCHAR(16) DEFAULT NULL")
        _exec("ALTER TABLE stealer_cards ADD INDEX idx_status (status)")

    # plans.gates was added after go-live; CREATE TABLE IF NOT EXISTS won't
    # alter existing DBs, so add the column idempotently.
    col = _exec(
        "SELECT 1 AS c FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'plans' AND COLUMN_NAME = 'gates'",
        fetch="one",
    )
    if col is None:
        _exec("ALTER TABLE plans ADD COLUMN gates TEXT NULL")

    # redeem_keys.key_str was the primary key when one key meant one
    # redemption; a shared key now stores one row per redemption slot.
    pk = _exec(
        "SELECT 1 AS c FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'redeem_keys' "
        "AND INDEX_NAME = 'PRIMARY'",
        fetch="one",
    )
    if pk is not None:
        _exec("ALTER TABLE redeem_keys DROP PRIMARY KEY, ADD INDEX idx_key_str (key_str)")

    # plans.credits is gone: a plan now grants unlimited checks until expiry.
    col = _exec(
        "SELECT 1 AS c FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'plans' AND COLUMN_NAME = 'credits'",
        fetch="one",
    )
    if col is not None:
        _exec("ALTER TABLE plans DROP COLUMN credits")

    # Seed default plans if table is empty
    row = _exec("SELECT COUNT(*) AS cnt FROM plans", fetch="one")
    if row and row["cnt"] == 0:
        for pk, p in DEFAULT_PLANS.items():
            _exec(
                "INSERT INTO plans (plan_key, name, days, workers, price) "
                "VALUES (%s, %s, %s, %s, %s)",
                (pk, p["name"], p["days"], p["workers"], p["price"]),
            )
    logger.info("database.init_db complete")


# ---------------------------------------------------------------------------
# Plans
# ---------------------------------------------------------------------------


# ponytail: per-table 10s cache for plans. Gate-allowed checks run on every
# gated command, so an uncached get_plan would add a Railway round-trip per
# command. Writes (save_plan/delete_plan/set_plan_gate) invalidate the cache.
_plans_cache: tuple[float, dict[str, dict]] | None = None
_PLANS_TTL = 10.0


def _invalidate_plans() -> None:
    global _plans_cache
    _plans_cache = None


def _parse_plan_row(r: dict) -> dict:
    g = r.get("gates")
    if isinstance(g, str):
        try:
            r["gates"] = json.loads(g) or {}
        except Exception:
            r["gates"] = {}
    elif not isinstance(g, dict):
        r["gates"] = {}
    return r


def get_all_plans() -> dict[str, dict]:
    global _plans_cache
    now = time.monotonic()
    if _plans_cache and now - _plans_cache[0] < _PLANS_TTL:
        return _plans_cache[1]
    rows = _exec("SELECT * FROM plans", fetch="all") or []
    result: dict[str, dict] = {}
    for r in rows:
        pk = r.pop("plan_key")
        result[pk] = _parse_plan_row(r)
    _plans_cache = (now, result)
    return result


def get_plan(plan_key: str) -> dict | None:
    return get_all_plans().get(str(plan_key))


def save_plan(plan_key: str, plan: dict):
    if "gates" in plan:
        gates_json = json.dumps(plan["gates"]) if plan["gates"] else None
    else:
        # Partial update (e.g. plan-edit field save): preserve existing gates.
        existing = get_plan(plan_key)
        gates_json = (
            json.dumps(existing["gates"]) if existing and existing.get("gates") else None
        )
    _exec(
        "INSERT INTO plans (plan_key, name, days, workers, price, gates) "
        "VALUES (%s, %s, %s, %s, %s, %s) "
        "ON DUPLICATE KEY UPDATE name=%s, days=%s, workers=%s, price=%s, gates=%s",
        (
            plan_key,
            plan["name"], plan["days"], plan["workers"], plan["price"],
            gates_json,
            plan["name"], plan["days"], plan["workers"], plan["price"],
            gates_json,
        ),
    )
    _invalidate_plans()


def delete_plan(plan_key: str):
    _exec("DELETE FROM plans WHERE plan_key = %s", (plan_key,))
    _invalidate_plans()


def set_plan_gate(plan_key: str, gate: str, enabled: bool) -> bool:
    plan = get_plan(plan_key)
    if plan is None:
        return False
    gates = dict(plan.get("gates") or {})
    gates[gate] = bool(enabled)
    plan["gates"] = gates
    save_plan(plan_key, plan)
    return True


# ---------------------------------------------------------------------------
# Redeem Keys
# ---------------------------------------------------------------------------


def _make_key(plan_tag: str = "") -> str:
    # The plan tag is deliberately not part of the key: format is Null-xxxx-xxxx.
    # The parameter stays so generate_key's signature is unchanged.
    alphabet = string.ascii_uppercase + string.digits
    groups = [
        "".join(secrets.choice(alphabet) for _ in range(KEY_GROUP_LEN))
        for _ in range(KEY_GROUPS)
    ]
    return KEY_PREFIX + "-".join(groups)


def generate_key(uses: int, plan_key: str, plan_name: str = "") -> str:
    """One key redeemable by *uses* different users — one row per free slot."""
    for _ in range(5):
        key = _make_key(plan_name)
        # key_str is no longer unique, so a collision would silently merge the
        # two keys' slots; re-roll instead.
        if not _exec(
            "SELECT 1 AS c FROM redeem_keys WHERE key_str = %s LIMIT 1", (key,), fetch="one"
        ):
            break
    _exec_many(
        "INSERT INTO redeem_keys (key_str, plan_key) VALUES (%s, %s)",
        [(key, plan_key)] * uses,
    )
    return key


def redeem_key(user_id: int, key_text: str) -> tuple[bool, str, dict | None]:
    """
    Validate and redeem a key for *user_id*.

    Returns (ok, code, extra):
      ok    — True on success
      code  — "ok" | "invalid_format" | "not_found" | "used" | "already" |
              "bad_plan" | "error"
      extra — on success: {"plan": plan_dict, "expiry": datetime, "canonical_key": key_str}
    """
    key_text = key_text.strip()
    if not _KEY_RE.match(key_text):
        return False, "invalid_format", None

    conn = None
    try:
        conn = _get_conn()
        conn.autocommit(False)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM redeem_keys WHERE key_str = %s FOR UPDATE",
                (key_text,),
            )
            slots = cur.fetchall() or []
            if not slots:
                conn.rollback()
                return False, "not_found", None
            if any(int(r["used_by"] or 0) == int(user_id) for r in slots):
                conn.rollback()
                return False, "already", None
            if all(r["used"] for r in slots):
                conn.rollback()
                return False, "used", None

            plan_key = slots[0]["plan_key"]
            cur.execute("SELECT * FROM plans WHERE plan_key = %s", (plan_key,))
            plan_row = cur.fetchone()
            if plan_row is None:
                conn.rollback()
                return False, "bad_plan", None

            plan_row.pop("plan_key", None)
            now = time.time()

            # Claim one free slot (every slot for this key is locked above)
            cur.execute(
                "UPDATE redeem_keys SET used=1, used_by=%s, used_at=%s "
                "WHERE key_str=%s AND used=0 LIMIT 1",
                (user_id, now, key_text),
            )

            # Calculate expiry — stack on existing active plan
            days = plan_row["days"]
            base_ts = now
            cur.execute(
                "SELECT data FROM premium_users WHERE user_id = %s",
                (user_id,),
            )
            prem = cur.fetchone()
            if prem:
                existing = json.loads(prem["data"]) if isinstance(prem["data"], str) else prem["data"]
                old_expiry = existing.get("expiry", 0)
                if old_expiry > now:
                    base_ts = old_expiry  # stack days on top

            expiry_ts = base_ts + days * 86400
            payload = premium_payload_from_plan(plan_row, expiry_ts, plan_key)
            data_json = json.dumps(payload)

            cur.execute(
                "INSERT INTO premium_users (user_id, data) VALUES (%s, %s) "
                "ON DUPLICATE KEY UPDATE data = %s",
                (user_id, data_json, data_json),
            )
            conn.commit()
            _invalidate_premium(user_id)

            expiry_dt = datetime.fromtimestamp(expiry_ts, tz=timezone.utc)
            return True, "ok", {
                "plan": plan_row,
                "expiry": expiry_dt,
                "canonical_key": key_text,
            }
    except Exception as exc:
        logger.error("redeem_key error: %s", exc)
        if conn:
            try:
                conn.rollback()
            except Exception:
                pass
        if _mysql_unavailable(exc):
            raise
        return False, "error", None
    finally:
        if conn:
            try:
                conn.autocommit(True)
                _put_conn(conn)
            except Exception:
                _discard_conn(conn)


# ---------------------------------------------------------------------------
# Premium Users
# ---------------------------------------------------------------------------


# ponytail: per-user 10s cache for the premium/plan record. _require_plan
# runs on every gated command; under 20 concurrent users a burst of /sh was
# 20 round-trips to Railway MySQL just to prove "you have a plan". Writes
# (save_premium/delete_premium/redeem_key) invalidate the entry so the same
# user's next command sees fresh state immediately. Stale-across-processes
# reads are bounded to 10s.
_premium_cache: dict[int, tuple[float, dict | None]] = {}
_PREMIUM_TTL = 10.0


def _invalidate_premium(user_id: int) -> None:
    _premium_cache.pop(int(user_id), None)


def get_premium(user_id: int) -> dict | None:
    uid = int(user_id)
    now = time.monotonic()
    entry = _premium_cache.get(uid)
    if entry and now - entry[0] < _PREMIUM_TTL:
        return entry[1]
    row = _exec(
        "SELECT data FROM premium_users WHERE user_id = %s", (uid,), fetch="one"
    )
    if row is None:
        _premium_cache[uid] = (now, None)
        return None
    d = row["data"]
    val = json.loads(d) if isinstance(d, str) else d
    _premium_cache[uid] = (now, val)
    return val


def save_premium(user_id: int, data: dict):
    data_json = json.dumps(data)
    _exec(
        "INSERT INTO premium_users (user_id, data) VALUES (%s, %s) "
        "ON DUPLICATE KEY UPDATE data = %s",
        (user_id, data_json, data_json),
    )
    _premium_cache[int(user_id)] = (time.monotonic(), data)


def delete_premium(user_id: int):
    _exec("DELETE FROM premium_users WHERE user_id = %s", (user_id,))
    _invalidate_premium(user_id)


def get_all_premium() -> dict[int, dict]:
    rows = _exec("SELECT * FROM premium_users", fetch="all") or []
    result: dict[int, dict] = {}
    for r in rows:
        d = r["data"]
        result[int(r["user_id"])] = json.loads(d) if isinstance(d, str) else d
    return result


def track_user(user_id: int, username: str = "") -> None:
    """Remember a user that interacted with the bot (any chat type).

    Never raises: a tracking failure must not break update processing.
    """
    try:
        now = time.time()
        _exec(
            "INSERT INTO known_users (user_id, first_seen, last_seen, username) "
            "VALUES (%s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE last_seen=VALUES(last_seen), "
            "username=IF(VALUES(username)='', username, VALUES(username))",
            (int(user_id), now, now, (username or "")[:64]),
        )
    except Exception as exc:
        logger.warning("track_user(%s) failed: %s", user_id, exc)


def get_all_known_users() -> list[int]:
    """Every user the bot has ever seen a message from."""
    rows = _exec("SELECT user_id FROM known_users", fetch="all") or []
    return [int(r["user_id"]) for r in rows]


def premium_payload_from_plan(
    plan: dict, expiry_ts: float, plan_key: str | None = None
) -> dict:
    return {
        "plan": plan["name"],
        "plan_key": plan_key,
        "days": plan["days"],
        "workers": plan["workers"],
        "price": plan["price"],
        "expiry": expiry_ts,
    }


# ---------------------------------------------------------------------------
# Charges (for /top leaderboard)
# ---------------------------------------------------------------------------

def record_charge(user_id: int, username: str | None, first_name: str | None):
    _exec(
        "INSERT INTO charges (user_id, username, first_name, charged_at) "
        "VALUES (%s, %s, %s, %s)",
        (user_id, username or "", first_name or "", time.time()),
    )


def get_user_charges(user_id: int) -> dict:
    total = _exec(
        "SELECT COUNT(*) AS cnt FROM charges WHERE user_id = %s",
        (user_id,), fetch="one",
    )
    today_cutoff = time.time() - 86400
    today = _exec(
        "SELECT COUNT(*) AS cnt FROM charges WHERE user_id = %s AND charged_at >= %s",
        (user_id, today_cutoff), fetch="one",
    )
    return {
        "total": total["cnt"] if total else 0,
        "today": today["cnt"] if today else 0,
    }


def get_top_chargers(days: int) -> list[dict]:
    cutoff = time.time() - days * 86400
    rows = _exec(
        "SELECT user_id, username, first_name, COUNT(*) AS hits "
        "FROM charges WHERE charged_at >= %s "
        "GROUP BY user_id, username, first_name "
        "ORDER BY hits DESC LIMIT 5",
        (cutoff,),
        fetch="all",
    )
    return rows or []


# ---------------------------------------------------------------------------
# Proxies (persistent across deploys)
# ---------------------------------------------------------------------------

# ponytail: per-user 15s cache for the proxy list. _user_has_valid_proxy runs
# on every /sh (and per-card on /msh — that path fetches the list once at
# entry now that it's cached). Writes invalidate the entry immediately.
_user_proxy_cache: dict[int, tuple[float, list[str]]] = {}
_USER_PROXY_TTL = 15.0


def db_get_user_proxies(user_id: int) -> list[str]:
    uid = int(user_id)
    now = time.monotonic()
    entry = _user_proxy_cache.get(uid)
    if entry and now - entry[0] < _USER_PROXY_TTL:
        return list(entry[1])
    rows = _exec(
        "SELECT proxy FROM user_proxies WHERE user_id = %s",
        (uid,),
        fetch="all",
    )
    proxies = [r["proxy"] for r in rows] if rows else []
    _user_proxy_cache[uid] = (now, proxies)
    return list(proxies)


def db_add_user_proxy(user_id: int, proxy: str):
    _exec(
        "INSERT IGNORE INTO user_proxies (user_id, proxy) VALUES (%s, %s)",
        (user_id, proxy),
    )
    _user_proxy_cache.pop(int(user_id), None)


def db_remove_user_proxy(user_id: int, proxy: str | None = None):
    if proxy is None or proxy.lower() == "all":
        _exec("DELETE FROM user_proxies WHERE user_id = %s", (user_id,))
    else:
        _exec(
            "DELETE FROM user_proxies WHERE user_id = %s AND proxy = %s",
            (user_id, proxy),
        )
    _user_proxy_cache.pop(int(user_id), None)


# ---------------------------------------------------------------------------
# Sk Charge keys (one per user — a new key replaces the old one)
# ---------------------------------------------------------------------------

def db_get_user_sk(user_id: int) -> dict | None:
    """Return {"sk": str, "amount": str} for the user, or None if unset."""
    return _exec(
        "SELECT sk, amount FROM sk_keys WHERE user_id = %s", (int(user_id),),
        fetch="one",
    )


def db_set_user_sk(user_id: int, sk: str, amount: str) -> None:
    """Upsert the user's single sk key; a new sk overwrites the old one."""
    _exec(
        "INSERT INTO sk_keys (user_id, sk, amount) VALUES (%s, %s, %s) "
        "ON DUPLICATE KEY UPDATE sk = %s, amount = %s",
        (int(user_id), sk, amount, sk, amount),
    )


# ---------------------------------------------------------------------------
# Bot Settings (persistent key-value)
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Stealer Cards
# ---------------------------------------------------------------------------

def save_stealer_card(card: str, username: str | None, gate: str | None = None,
                      status: str | None = None):
    _exec(
        "INSERT INTO stealer_cards (card, username, created_at, gate, status) "
        "VALUES (%s, %s, %s, %s, %s)",
        (card, username, time.time(), gate, status),
    )


def save_stealer_cards_bulk(cards: list[str], username: str | None, gate: str | None = None,
                            status: str | None = None):
    """One round-trip for uploaded files, which can hold thousands of cards."""
    rows = [(c, username, time.time(), gate, status) for c in cards if c]
    if rows:
        _exec_many(
            "INSERT INTO stealer_cards (card, username, created_at, gate, status) "
            "VALUES (%s, %s, %s, %s, %s)",
            rows,
        )


def _stealer_filter(gate: str | None, status: str | None) -> tuple[str, list]:
    clauses: list[str] = []
    params: list = []
    if gate:
        clauses.append("gate = %s")
        params.append(gate)
    if status:
        clauses.append("status = %s")
        params.append(status)
    return (" WHERE " + " AND ".join(clauses)) if clauses else "", params


def get_stealer_cards(limit: int = 0, gate: str | None = None,
                      status: str | None = None) -> list[dict]:
    where, params = _stealer_filter(gate, status)
    sql = "SELECT card, username, created_at, gate, status FROM stealer_cards" + where + " ORDER BY id DESC"
    if limit > 0:
        sql += " LIMIT %s"
        params.append(limit)
    return _exec(sql, tuple(params), fetch="all") or []


def get_stealer_count(gate: str | None = None, status: str | None = None) -> int:
    where, params = _stealer_filter(gate, status)
    row = _exec("SELECT COUNT(*) AS cnt FROM stealer_cards" + where, tuple(params), fetch="one")
    return row["cnt"] if row else 0


# ---------------------------------------------------------------------------
# Bot Settings (persistent key-value)
# ---------------------------------------------------------------------------

_settings_cache: dict[str, tuple[float, str | None]] = {}
_SETTINGS_TTL = 30.0


def db_get_setting(key: str, default: str | None = None) -> str | None:
    # ponytail: 30s in-process TTL. sys_proxies + mass_limit + shopify_sites
    # are hit on every gated command; caching removes ~2 MySQL RTTs per /sh.
    # Writes invalidate via db_set_setting so admin changes propagate now.
    now = time.monotonic()
    entry = _settings_cache.get(key)
    if entry and now - entry[0] < _SETTINGS_TTL:
        v = entry[1]
        return v if v is not None else default
    row = _exec("SELECT sval FROM bot_settings WHERE skey = %s", (key,), fetch="one")
    v = row["sval"] if row else None
    _settings_cache[key] = (now, v)
    return v if v is not None else default


def db_set_setting(key: str, value: str):
    _exec(
        "INSERT INTO bot_settings (skey, sval) VALUES (%s, %s) "
        "ON DUPLICATE KEY UPDATE sval = %s",
        (key, value, value),
    )
    _settings_cache.pop(key, None)


# ---------------------------------------------------------------------------
# Full DB dump / restore (for /export and /import commands)
# ---------------------------------------------------------------------------

DUMP_VERSION = 1

_DIR = os.path.dirname(os.path.abspath(__file__))
_DATA_DIR = "/data" if os.path.isdir("/data") else _DIR

# File-backed state embedded in the dump. credits/settings/orders follow the
# same /data resolution as credits.py; proxies.json lives next to the code
# (main.py reads it via _BOT_DIR).
_DUMP_FILES = {
    "settings.json": os.path.join(_DATA_DIR, "settings.json"),
    "orders.json": os.path.join(_DATA_DIR, "orders.json"),
    "proxies.json": os.path.join(_DIR, "proxies.json"),
}

_DUMP_TABLES = (
    "plans", "redeem_keys", "premium_users", "user_proxies",
    "bot_settings", "charges", "stealer_cards", "known_users",
)


# Per-table SELECTs shared by dump_all_to_dict() and the streaming dumper
# below, so both snapshots always contain the same columns.
_DUMP_QUERIES: dict[str, str] = {
    "plans": "SELECT plan_key, name, days, workers, price, gates FROM plans",
    "redeem_keys": "SELECT key_str, plan_key, used, used_by, used_at FROM redeem_keys",
    "premium_users": "SELECT user_id, data FROM premium_users",
    "user_proxies": "SELECT user_id, proxy FROM user_proxies ORDER BY id",
    "bot_settings": "SELECT skey, sval FROM bot_settings",
    "charges": "SELECT user_id, username, first_name, charged_at FROM charges ORDER BY id",
    "stealer_cards": "SELECT card, username, created_at, gate, status FROM stealer_cards ORDER BY id DESC",
    "known_users": "SELECT user_id, first_seen, last_seen, username FROM known_users ORDER BY user_id",
}

def _dump_row(table: str, row: dict):
    """Same value shapes dump_all_to_dict() produces, applied on one row."""
    if table == "premium_users":
        data = row.get("data")
        return {"user_id": row.get("user_id"),
                "data": json.loads(data) if isinstance(data, str) else data}
    if table == "redeem_keys":
        return {"key_str": row.get("key_str"), "plan_key": row.get("plan_key"),
                "used": int(row.get("used") or 0), "used_by": row.get("used_by"),
                "used_at": row.get("used_at")}
    if table == "stealer_cards":
        return {"card": row.get("card"), "username": row.get("username"),
                "created_at": row.get("created_at"), "gate": row.get("gate"),
                "status": row.get("status")}
    return dict(row)


def stream_dump_to_json_gz(path: str, *, stealer_cap: int = 1_500_000,
                           raw_cap: int = 200_000_000) -> dict:
    """Stream the exact dump_all_to_dict() payload into a .json.gz file.

    MySQL's SSCursor keeps one fetched block at a time in memory, so a
    multi-million-row stealer_cards table never sits in the heap. The output
    file is a plain (gzip-compressed) JSON object: read it with
    gzip.decompress() and json.loads(), and you get the same structure
    dump_all_to_dict() returns - /import accepts both without changes.

    stealer_cap bounds the giant table (newest rows first via ORDER BY id
    DESC). raw_cap stops mid-table once uncompressed JSON passes the limit,
    keeping the file inside Telegram's 50 MB document budget. Returns a
    {"tables": {name: {rows, capped, total}}, "files": [...], "path": ...}
    meta dict for the export caption.
    """
    meta: dict = {"tables": {}, "files": [], "bytes": 0}
    conn = _get_conn()
    try:
        cur = conn.cursor(SSCursor)
        try:
            with gzip.open(path, "wt", encoding="utf-8", compresslevel=6) as gz:
                first = True

                def key(name: str) -> None:
                    nonlocal first
                    # Emits '{' before the first key and ':' after every key,
                    # so the file stays exactly one JSON object.
                    gz.write(("{" if first else ",")
                             + json.dumps(name, ensure_ascii=False) + ":")
                    first = False

                for table in _DUMP_TABLES:
                    total_row = _exec(
                        f"SELECT COUNT(*) AS c FROM {table}", fetch="one")
                    total = int(total_row["c"]) if total_row else 0
                    capped = False
                    sql = _DUMP_QUERIES[table]
                    if table == "stealer_cards":
                        # ~120 raw bytes per row keeps the gzip well inside the
                        # Telegram document limit even at full cap.
                        if total > stealer_cap:
                            sql += f" LIMIT {stealer_cap}"
                            capped = True
                    key(table)
                    cur.execute(sql)
                    cols = None
                    n = 0
                    raw = 0
                    gz.write("[")
                    while True:
                        block = cur.fetchmany(2000)
                        if not block:
                            break
                        if cols is None:
                            cols = [d[0] for d in cur.description]
                        chunk = ",".join(
                            json.dumps(_dump_row(table, dict(zip(cols, r))),
                                       ensure_ascii=False,
                                       separators=(",", ":"),
                                       default=str)
                            for r in block)
                        gz.write(("," if n else "") + chunk)
                        n += len(block)
                        raw += len(chunk) + 1
                        if raw > raw_cap:
                            capped = True
                            break
                    gz.write("]")
                    meta["tables"][table] = (
                        {"rows": n, "capped": capped, "total": total})

                files: dict = {}
                for name, fpath in _DUMP_FILES.items():
                    try:
                        if os.path.exists(fpath):
                            with open(fpath, "r") as fh:
                                files[name] = json.load(fh)
                                meta["files"].append(name)
                    except Exception as exc:
                        logger.warning("dump: skipping %s: %s", name, exc)
                key("files")
                # Same shape as dump_all_to_dict(): a {name: contents} object,
                # NOT an array — restore_all_from_dict() calls files.items().
                gz.write(json.dumps(files, ensure_ascii=False,
                                    separators=(",", ":"), default=str))

                key("__version__")
                gz.write(json.dumps(DUMP_VERSION))
                gz.write("}")
        finally:
            cur.close()
    finally:
        _put_conn(conn)

    meta["bytes"] = os.path.getsize(path)
    return meta



def dump_all_to_dict() -> dict:
    """Snapshot every persisted table + JSON state files into one dict."""
    dump: dict = {"__version__": DUMP_VERSION}

    rows = _exec("SELECT plan_key, name, days, workers, price, gates FROM plans", fetch="all") or []
    dump["plans"] = [
        {"plan_key": r["plan_key"], "name": r["name"], "days": r["days"],
         "workers": r["workers"], "price": r["price"],
         "gates": r["gates"]}
        for r in rows
    ]

    rows = _exec("SELECT key_str, plan_key, used, used_by, used_at FROM redeem_keys", fetch="all") or []
    dump["redeem_keys"] = [
        {"key_str": r["key_str"], "plan_key": r["plan_key"], "used": int(r["used"]),
         "used_by": r["used_by"], "used_at": r["used_at"]}
        for r in rows
    ]

    rows = _exec("SELECT user_id, data FROM premium_users", fetch="all") or []
    dump["premium_users"] = [
        {"user_id": r["user_id"],
         "data": json.loads(r["data"]) if isinstance(r["data"], str) else r["data"]}
        for r in rows
    ]

    rows = _exec("SELECT user_id, proxy FROM user_proxies ORDER BY id", fetch="all") or []
    dump["user_proxies"] = [{"user_id": r["user_id"], "proxy": r["proxy"]} for r in rows]

    rows = _exec("SELECT skey, sval FROM bot_settings", fetch="all") or []
    dump["bot_settings"] = [{"skey": r["skey"], "sval": r["sval"]} for r in rows]

    rows = _exec(
        "SELECT user_id, username, first_name, charged_at FROM charges ORDER BY id",
        fetch="all",
    ) or []
    dump["charges"] = [
        {"user_id": r["user_id"], "username": r["username"],
         "first_name": r["first_name"], "charged_at": r["charged_at"]}
        for r in rows
    ]

    rows = _exec(
        "SELECT card, username, created_at, gate, status FROM stealer_cards ORDER BY id",
        fetch="all",
    ) or []
    dump["stealer_cards"] = [
        {"card": r["card"], "username": r["username"], "created_at": r["created_at"],
         "gate": r.get("gate"), "status": r.get("status")}
        for r in rows
    ]

    rows = _exec(
        "SELECT user_id, first_seen, last_seen, username FROM known_users ORDER BY user_id",
        fetch="all",
    ) or []
    dump["known_users"] = [
        {"user_id": r["user_id"], "first_seen": r["first_seen"],
         "last_seen": r["last_seen"], "username": r["username"]}
        for r in rows
    ]

    files: dict = {}
    for name, path in _DUMP_FILES.items():
        try:
            if os.path.exists(path):
                with open(path, "r") as f:
                    files[name] = json.load(f)
        except Exception as exc:
            logger.warning("dump: skipping %s: %s", name, exc)
    dump["files"] = files

    return dump


def restore_all_from_dict(dump: dict) -> dict:
    """Wipe every table and repopulate from a dump produced by dump_all_to_dict.

    Also rewrites the JSON state files embedded in dump["files"] and clears
    the in-process caches so the running bot sees the imported state.
    Returns per-table row counts of what was restored.
    """
    counts: dict = {}

    for tbl in _DUMP_TABLES:
        _exec(f"DELETE FROM {tbl}")

    def _rows(key):
        return dump.get(key) or []

    r = [
        (row["plan_key"], row["name"], int(row["days"]), int(row["workers"]),
         row["price"], row.get("gates"))
        for row in _rows("plans")
    ]
    if r:
        _exec_many(
            "INSERT INTO plans (plan_key, name, days, workers, price, gates) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            r,
        )
    counts["plans"] = len(r)

    r = [
        (row["key_str"], row["plan_key"], int(bool(row.get("used"))),
         row.get("used_by"), row.get("used_at"))
        for row in _rows("redeem_keys")
    ]
    if r:
        _exec_many(
            "INSERT INTO redeem_keys (key_str, plan_key, used, used_by, used_at) "
            "VALUES (%s, %s, %s, %s, %s)",
            r,
        )
    counts["redeem_keys"] = len(r)

    r = [(int(row["user_id"]), json.dumps(row["data"])) for row in _rows("premium_users")]
    if r:
        _exec_many(
            "INSERT INTO premium_users (user_id, data) VALUES (%s, %s)",
            r,
        )
    counts["premium_users"] = len(r)

    r = [(int(row["user_id"]), row["proxy"]) for row in _rows("user_proxies")]
    if r:
        _exec_many(
            "INSERT IGNORE INTO user_proxies (user_id, proxy) VALUES (%s, %s)",
            r,
        )
    counts["user_proxies"] = len(r)

    r = [(row["skey"], row["sval"]) for row in _rows("bot_settings")]
    if r:
        _exec_many(
            "INSERT INTO bot_settings (skey, sval) VALUES (%s, %s)",
            r,
        )
    counts["bot_settings"] = len(r)

    r = [
        (int(row["user_id"]), row.get("username") or "", row.get("first_name") or "",
         float(row["charged_at"]))
        for row in _rows("charges")
    ]
    if r:
        _exec_many(
            "INSERT INTO charges (user_id, username, first_name, charged_at) "
            "VALUES (%s, %s, %s, %s)",
            r,
        )
    counts["charges"] = len(r)

    r = [
        (row["card"], row.get("username"), float(row["created_at"]), row.get("gate"),
         row.get("status"))
        for row in _rows("stealer_cards")
    ]
    if r:
        _exec_many(
            "INSERT INTO stealer_cards (card, username, created_at, gate, status) "
            "VALUES (%s, %s, %s, %s, %s)",
            r,
        )
    counts["stealer_cards"] = len(r)

    r = [
        (int(row["user_id"]), float(row.get("first_seen") or 0),
         float(row.get("last_seen") or 0), row.get("username") or "")
        for row in _rows("known_users")
    ]
    if r:
        _exec_many(
            "INSERT IGNORE INTO known_users (user_id, first_seen, last_seen, username) "
            "VALUES (%s, %s, %s, %s)",
            r,
        )
    counts["known_users"] = len(r)

    # Rewrite JSON state files embedded in the dump (atomic, same pattern as
    # credits.py). Missing keys leave existing files untouched.
    files = dump.get("files") or {}
    written = 0
    for name, content in files.items():
        path = _DUMP_FILES.get(name)
        if not path:
            continue
        try:
            with tempfile.NamedTemporaryFile(
                "w", delete=False, suffix=".json", dir=os.path.dirname(path) or None
            ) as tmp:
                json.dump(content, tmp, indent=2)
            shutil.move(tmp.name, path)
            written += 1
        except Exception as exc:
            logger.error("restore: failed writing %s: %s", name, exc)
    counts["files"] = written

    # Drop in-process caches so subsequent reads see the imported state.
    _premium_cache.clear()
    _user_proxy_cache.clear()
    _settings_cache.clear()
    _invalidate_plans()

    return counts


# redeem_key re-raises connection errors instead of masking them as "invalid key".
def _mysql_unavailable(exc: Exception) -> bool:
    return isinstance(exc, (pymysql.OperationalError, pymysql.InterfaceError)) and (
        not exc.args or exc.args[0] in {1045, 1049, 2002, 2003, 2006, 2013, 2055}
    )


# ── File-backed state (settings.json / orders.json) ───────────────────────────
#
# Moved from credits.py so the bot has one persistence module: MySQL tables
# above, plus the JSON state files the shop and /spoiler commands write.
# `_DIR` / `_DATA_DIR` are reused from the dump/restore section (identical
# definitions), and the mtime cache is `_file_settings_*` because `_settings_cache`
# already belongs to the bot_settings TTL cache.

SETTINGS_FILE = os.path.join(_DATA_DIR, "settings.json")


def _seed_data_dir() -> None:
    """Copy the shipped state files into the volume on first boot.

    With a volume mounted at /data the container starts with an empty volume,
    which shadows the settings.json baked into the image — the shop screen would
    then render with no USDT address (nothing in the bot writes `wallets`, only
    `bot_enabled` is toggled at runtime). Only missing targets are copied, so the
    volume stays authoritative for every boot after the first.
    """
    if _DATA_DIR == _DIR:
        return
    for name in ("settings.json", "orders.json"):
        dst = os.path.join(_DATA_DIR, name)
        src = os.path.join(_DIR, name)
        if os.path.exists(dst) or not os.path.exists(src):
            continue
        try:
            shutil.copyfile(src, dst)
        except Exception:
            pass


def describe_state() -> str:
    """One-line summary of the state dir, for the startup log.

    Import-time logging here would be lost (main.py configures logging after
    importing this module), so the caller reports it once the log is live.
    """
    try:
        return f"{_DATA_DIR} holds: {', '.join(sorted(os.listdir(_DATA_DIR))) or 'nothing'}"
    except Exception as exc:
        return f"{_DATA_DIR} unreadable: {exc}"


_seed_data_dir()


_file_settings_cache: dict = {}
_file_settings_mtime: float = -1.0


def get_settings() -> dict:
    # ponytail: mtime-cached — settings.json was being re-read on every gated
    # command (main.py: sh/msh/broadcast/menu). Under 20 concurrent
    # users that's 20 blocking disk reads per second on the event loop.
    global _file_settings_cache, _file_settings_mtime
    try:
        m = os.path.getmtime(SETTINGS_FILE)
        if m != _file_settings_mtime:
            with open(SETTINGS_FILE, "r") as f:
                _file_settings_cache = json.load(f)
            _file_settings_mtime = m
        return _file_settings_cache
    except Exception:
        return _file_settings_cache or {}


def _atomic_write_json(path: str, data: dict) -> None:
    # The temp file must sit next to the target: tempfile defaults to /tmp,
    # which is a different device from the /data volume, so shutil.move there
    # degrades to copy+unlink and a concurrent reader sees a half-written file.
    # _load_orders() treats that as corrupt and returns next_id=1, wiping every
    # order. os.replace in the same directory is atomic.
    tmp_path = f"{path}.{os.getpid()}.tmp"
    try:
        with open(tmp_path, "w") as tmp:
            json.dump(data, tmp, indent=2)
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise


def set_setting(key: str, value) -> None:
    global _file_settings_cache, _file_settings_mtime
    settings = get_settings()
    settings[key] = value
    _atomic_write_json(SETTINGS_FILE, settings)
    _file_settings_cache = settings
    try:
        _file_settings_mtime = os.path.getmtime(SETTINGS_FILE)
    except Exception:
        _file_settings_mtime = -1.0


# ── Orders ────────────────────────────────────────────────────────────────────

ORDERS_FILE = os.path.join(_DATA_DIR, "orders.json")


def _load_orders() -> dict:
    try:
        if os.path.exists(ORDERS_FILE):
            with open(ORDERS_FILE, "r") as f:
                return json.load(f)
    except Exception:
        pass
    return {"next_id": 1, "orders": {}}


def _save_orders(data: dict):
    _atomic_write_json(ORDERS_FILE, data)


def create_order(user_id: int, plan_price: int, plan_tries: int, tx_id: str, user_info: dict) -> dict:
    data = _load_orders()
    oid = data["next_id"]
    data["next_id"] = oid + 1
    order = {
        "id": oid, "user_id": user_id, "price": plan_price, "tries": plan_tries,
        "tx_id": tx_id, "status": "pending", "user_info": user_info,
    }
    data["orders"][str(oid)] = order
    _save_orders(data)
    return order


def get_order(oid: int) -> dict | None:
    data = _load_orders()
    return data["orders"].get(str(oid))


def update_order_status(oid: int, status: str):
    data = _load_orders()
    if str(oid) in data["orders"]:
        data["orders"][str(oid)]["status"] = status
        _save_orders(data)


def is_spoiler_enabled(user_id: int) -> bool:
    settings = get_settings()
    return int(user_id) in settings.get("spoiler_users", [])


def set_spoiler(user_id: int, enabled: bool) -> None:
    settings = get_settings()
    users = settings.get("spoiler_users", [])
    uid = int(user_id)
    if enabled and uid not in users:
        users.append(uid)
        set_setting("spoiler_users", users)
    elif not enabled and uid in users:
        users.remove(uid)
        set_setting("spoiler_users", users)
