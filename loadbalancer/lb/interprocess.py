"""Cross-process locks for the bot's file-backed JSON state.

After sharding, different users are handled by different processes, but
``orders.json`` and ``settings.json`` are still read-modify-write files.  Two
workers can otherwise allocate the same order id or drop a spoiler toggle.

The handlers in ``main.py`` import these functions directly, so patching the
``database`` module is not enough: the ``main`` module globals must point at
the locked wrappers too.

This protects one host / one shared volume.  With workers on different hosts,
put ``/data`` on a filesystem with working ``flock`` (NFSv4 is usually fine).
"""

from __future__ import annotations

import functools
import logging
import os
import threading
import time
from typing import Any, Callable

logger = logging.getLogger(__name__)

fcntl = None
msvcrt = None
try:  # POSIX (Docker/Linux)
    import fcntl  # type: ignore[no-redef]
except ImportError:  # Windows: standalone mode runs the workers here too
    try:
        import msvcrt  # type: ignore[no-redef]
    except ImportError:
        pass


class FileLock:
    """Advisory lock backed by ``flock``/``msvcrt`` plus a thread lock.

    Not reentrant across the file lock: ``flock`` is per file descriptor, so a
    wrapped function that called another wrapped function sharing this lock
    would block on itself.  Keep the wrapped set in ``install_shared_json_locks``
    free of such nesting.
    """

    def __init__(self, path: str) -> None:
        self.path = path
        self._thread_lock = threading.RLock()
        self._handle = None

    def _acquire_file_lock(self) -> None:
        if fcntl is not None:
            fcntl.flock(self._handle.fileno(), fcntl.LOCK_EX)
            return
        if msvcrt is None:
            return
        # msvcrt locks a byte range at the current offset and gives up after
        # ~10s, so retry instead of failing an order write under contention.
        self._handle.seek(0)
        deadline = time.monotonic() + 60.0
        while True:
            try:
                msvcrt.locking(self._handle.fileno(), msvcrt.LK_LOCK, 1)
                return
            except OSError:
                if time.monotonic() >= deadline:
                    raise

    def _release_file_lock(self) -> None:
        if fcntl is not None:
            fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
        elif msvcrt is not None:
            self._handle.seek(0)
            try:
                msvcrt.locking(self._handle.fileno(), msvcrt.LK_UNLCK, 1)
            except OSError:
                logger.warning("could not unlock %s", self.path)

    def __enter__(self) -> "FileLock":
        self._thread_lock.acquire()
        try:
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            self._handle = open(self.path, "a+")
            try:
                self._acquire_file_lock()
            except BaseException:
                self._handle.close()
                self._handle = None
                raise
            return self
        except BaseException:
            self._thread_lock.release()
            raise

    def __exit__(self, exc_type, exc, tb) -> None:
        try:
            if self._handle is not None:
                self._release_file_lock()
                self._handle.close()
        finally:
            self._handle = None
            self._thread_lock.release()


def _locked(func: Callable[..., Any], lock: FileLock) -> Callable[..., Any]:
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        with lock:
            return func(*args, **kwargs)

    return wrapper


def install_shared_json_locks(main_module, database_module) -> None:
    """Wrap order/settings writers in ``main`` with shared-volume locks.

    ``get_order`` is not wrapped: writes use ``os.replace`` through a temp file,
    so a reader always sees a complete previous or next version.
    """

    data_dir = os.path.dirname(database_module.ORDERS_FILE) or "."
    orders_lock = FileLock(os.path.join(data_dir, ".lb-orders.lock"))
    settings_lock = FileLock(os.path.join(data_dir, ".lb-settings.lock"))

    main_module.create_order = _locked(database_module.create_order, orders_lock)
    main_module.update_order_status = _locked(
        database_module.update_order_status, orders_lock
    )
    main_module.set_setting = _locked(database_module.set_setting, settings_lock)
    main_module.set_spoiler = _locked(database_module.set_spoiler, settings_lock)

    if fcntl is None and msvcrt is None:
        logger.warning(
            "no file locking on this platform: JSON writes are only protected "
            "inside one process. Keep LB_SHARDS=1 here."
        )
