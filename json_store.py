"""Local JSON-file storage used as a fallback when MySQL is unavailable.

Synchronous API matching the public data functions in database.py. Files live
next to database.py (or under /data on the server) and writes are atomic and
serialized by one process lock.
"""

from __future__ import annotations

import copy
import json
import os
import tempfile
import threading

_DIR = os.path.dirname(os.path.abspath(__file__))
_DATA_DIR = "/data" if os.path.isdir("/data") else _DIR
DEFAULT_PATH = os.getenv("JSON_DB_PATH") or os.path.join(_DATA_DIR, "json_db.json")

_LOCK = threading.RLock()


def _default_data() -> dict:
    return {
        "plans": {},
        "redeem_keys": [],
        "premium_users": {},
        "user_proxies": {},
        "bot_settings": {},
        "charges": [],
        "stealer_cards": [],
        "known_users": {},
    }


def _path() -> str:
    return os.getenv("JSON_DB_PATH") or DEFAULT_PATH


class JsonStore:
    def __init__(self, path: str | None = None) -> None:
        self._explicit = path

    def path(self) -> str:
        return self._explicit or _path()

    def load(self) -> dict:
        p = self.path()
        with _LOCK:
            try:
                with open(p, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if not isinstance(data, dict):
                    data = {}
            except Exception:
                data = {}
        base = _default_data()
        for k, v in base.items():
            data.setdefault(k, copy.deepcopy(v))
        return data

    def save(self, data: dict) -> None:
        p = self.path()
        with _LOCK:
            d = os.path.dirname(os.path.abspath(p))
            os.makedirs(d, exist_ok=True)
            fd, tmp = tempfile.mkstemp(prefix=".json_db_", suffix=".tmp", dir=d)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, p)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise

    def mutate(self, fn):
        with _LOCK:
            data = self.load()
            result = fn(data)
            self.save(data)
            return result


store = JsonStore()
