"""Load balancer with no infrastructure: ``python main.py``, nothing else.

Telegram allows one consumer per bot token, so the process you start stays the
only one polling.  It routes each update onto a child process using the same
sticky user hash as the Redis path (``routing.shard_for_update``), and the
children run the handlers.

The transport is the child's **stdin**: one compact JSON line per update.  That
is the whole queue — no Redis, no broker, no extra ports, no new dependency.
The trade is durability: updates sitting in a pipe or in a dying child's memory
are lost.  When that matters, use the Redis path (``LB_MODE=redis``, or the
webhook ingress under docker-compose), which acks and can replay every update.

One process tree on one filesystem is also what a single host with a persistent
disk is, so this is the shape that deploys there: the disk attaches to one
machine only, which the multi-service compose layout cannot satisfy.

Updates are read as raw Bot API JSON rather than through aiogram, because
``types.Update(...).to_python()`` shifts ``date`` by the local UTC offset and
would hand handlers a corrupted timestamp.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import queue
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import aiohttp

from .routing import shard_for_update

logger = logging.getLogger(__name__)

_ROOT = Path(__file__).resolve().parents[2]

# Must match main.py's start_polling(allowed_updates=...).
_ALLOWED_UPDATES = ["message", "callback_query"]
_LONG_POLL_SECONDS = 25


def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    raw = (os.getenv(name) or "").strip()
    value = int(raw) if raw else default
    if value < minimum:
        raise RuntimeError(f"{name} must be >= {minimum}, got {value}")
    return value


# ── child side ───────────────────────────────────────────────────────────────


def _parse_line(line: str) -> dict[str, Any] | None:
    """One stdin line -> one update, or None if it is not usable."""

    line = line.strip()
    if not line:
        return None
    try:
        payload = json.loads(line)
    except ValueError:
        logger.error("child got a line that is not JSON (%d bytes)", len(line))
        return None
    if not isinstance(payload, dict) or not isinstance(payload.get("update_id"), int):
        logger.error("child got JSON that is not a Telegram update")
        return None
    return payload


async def _child_serve(bot_app, concurrency: int, shutdown_timeout: float) -> None:
    from aiogram import types

    # Installs the fast/heavy pools on the loop this child really uses, exactly
    # like main.py's polling startup callback.
    await bot_app._on_startup(bot_app.dp)

    slots = asyncio.Semaphore(concurrency)
    tasks: set[asyncio.Task] = set()

    async def dispatch(payload: dict[str, Any]) -> None:
        try:
            await bot_app.dp.process_update(types.Update(**payload))
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("update %s failed", payload.get("update_id"))
        finally:
            slots.release()

    while True:
        line = await asyncio.to_thread(sys.stdin.readline)
        if not line:  # parent closed the pipe: time to drain and go
            break
        payload = _parse_line(line)
        if payload is None:
            continue
        # Blocking here is the backpressure: stdin stops being read, the pipe
        # fills, and the parent's writer thread waits instead of this child
        # queueing an unbounded backlog in memory.
        await slots.acquire()
        task = asyncio.create_task(dispatch(payload))
        tasks.add(task)
        task.add_done_callback(tasks.discard)

    if tasks:
        logger.info("draining %d update(s)", len(tasks))
        _done, pending = await asyncio.wait(set(tasks), timeout=shutdown_timeout)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)


def _child_main(shard: int) -> None:
    # The owner panel's restart button runs os.execl(python, python, *sys.argv).
    # Point it at the module form so the exec restarts this child the same way
    # the parent started it; the inherited stdin pipe survives the exec.
    sys.argv = ["-m", "loadbalancer.lb.simple", "--child", str(shard)]

    logging.basicConfig(
        level=(os.getenv("LB_LOG_LEVEL") or "INFO").upper(),
        format=f"%(asctime)s - shard{shard} - %(name)s - %(levelname)s - %(message)s",
        force=True,
    )
    logging.getLogger("aiogram").setLevel(logging.WARNING)

    if str(_ROOT) not in sys.path:
        sys.path.insert(0, str(_ROOT))

    import database as bot_db
    import main as bot_app

    from .interprocess import install_shared_json_locks

    # orders.json / settings.json are read-modify-write files shared by every
    # child. Install the locks before any update can run.
    install_shared_json_locks(bot_app, bot_db)

    from aiogram import Bot, Dispatcher

    # aiogram's executor does this itself; without it message.bot inside a
    # handler raises "Can't get bot instance from context".
    Bot.set_current(bot_app.bot)
    Dispatcher.set_current(bot_app.dp)

    concurrency = _env_int("LB_WORKER_CONCURRENCY", 48)
    shutdown_timeout = float(os.getenv("LB_SHUTDOWN_TIMEOUT") or 30.0)
    logger.info("child ready (concurrency %d)", concurrency)
    try:
        asyncio.run(_child_serve(bot_app, concurrency, shutdown_timeout))
    except KeyboardInterrupt:
        pass


# ── parent side ──────────────────────────────────────────────────────────────


class _Child:
    """One handler process plus the thread that feeds its stdin."""

    def __init__(self, shard: int) -> None:
        self.shard = shard
        self.outbox: queue.Queue = queue.Queue()
        self.proc: subprocess.Popen | None = None
        self._pump: threading.Thread | None = None
        self.start()

    def start(self) -> None:
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "loadbalancer.lb.simple", "--child", str(self.shard)],
            stdin=subprocess.PIPE,
            cwd=str(_ROOT),
            text=True,
            bufsize=1,
        )
        self._pump = threading.Thread(
            target=self._pump_loop, args=(self.proc,), daemon=True
        )
        self._pump.start()
        logger.info("shard %d started (pid %d)", self.shard, self.proc.pid)

    def _pump_loop(self, proc: subprocess.Popen) -> None:
        """Write updates from a thread so a full pipe never stalls polling."""

        while True:
            update = self.outbox.get()
            if update is None:
                with contextlib.suppress(Exception):
                    proc.stdin.close()
                return
            try:
                proc.stdin.write(json.dumps(update, separators=(",", ":")) + "\n")
                proc.stdin.flush()
            except (BrokenPipeError, ValueError, OSError):
                # shortcut: the update in hand is lost when a child dies, and so
                # is whatever is still queued for it. Move to LB_MODE=redis if
                # that is not acceptable.
                logger.error(
                    "shard %d pipe closed; update %s lost",
                    self.shard,
                    update.get("update_id"),
                )
                return

    def send(self, update: dict[str, Any]) -> None:
        self.outbox.put(update)

    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def close_stdin(self) -> None:
        """Graceful stop: EOF makes the child drain and exit on its own."""

        self.outbox.put(None)


class Supervisor:
    def __init__(self, token: str, shards: int) -> None:
        self.token = token
        self.shards = shards
        self.children: dict[int, _Child] = {}
        self._offset: int | None = None
        self._stop = False
        self.skip_backlog = (os.getenv("LB_SKIP_UPDATES") or "1").strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }

    # ── children ─────────────────────────────────────────────────────────────

    def _reap(self) -> None:
        """A shard with no child is a shard whose users get no replies."""

        for shard, child in self.children.items():
            if child.alive():
                continue
            logger.error("shard %d died (code %s); restarting", shard, child.proc.poll())
            child.start()

    def _stop_children(self) -> None:
        for child in self.children.values():
            child.close_stdin()
        grace = float(os.getenv("LB_SHUTDOWN_TIMEOUT") or 30.0) + 10.0
        for shard, child in self.children.items():
            try:
                child.proc.wait(timeout=grace)
            except subprocess.TimeoutExpired:
                logger.warning("shard %d did not stop in %.0fs; killing", shard, grace)
                with contextlib.suppress(Exception):
                    child.proc.kill()

    # ── polling ──────────────────────────────────────────────────────────────

    async def _call(self, session: aiohttp.ClientSession, method: str, **params) -> Any:
        url = f"https://api.telegram.org/bot{self.token}/{method}"
        async with session.post(url, json=params) as resp:
            body = await resp.json()
        if not body.get("ok"):
            raise RuntimeError(
                f"{method} failed: {body.get('error_code')} {body.get('description')}"
            )
        return body.get("result")

    async def _prepare(self, session: aiohttp.ClientSession) -> None:
        # getUpdates returns 409 while a webhook is registered, and a webhook
        # left by scripts/set_webhook.py is the likeliest reason for no traffic.
        await self._call(session, "deleteWebhook", drop_pending_updates=False)
        me = await self._call(session, "getMe")
        logger.info("polling as @%s (id %s)", me.get("username"), me.get("id"))

        if self.skip_backlog:
            # offset=-1 returns only the newest queued update; starting one past
            # it drops the backlog, like start_polling(skip_updates=True).
            latest = await self._call(session, "getUpdates", offset=-1, timeout=0)
            if latest:
                self._offset = latest[-1]["update_id"] + 1
                logger.info("skipped the backlog up to %s", self._offset - 1)

    async def _poll_loop(self, session: aiohttp.ClientSession) -> None:
        backoff = 1.0
        while not self._stop:
            try:
                updates = await self._call(
                    session,
                    "getUpdates",
                    offset=self._offset,
                    limit=100,
                    timeout=_LONG_POLL_SECONDS,
                    allowed_updates=_ALLOWED_UPDATES,
                )
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("getUpdates failed (%s); retrying in %.0fs", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
                continue

            for update in updates or []:
                if not isinstance(update, dict) or not isinstance(
                    update.get("update_id"), int
                ):
                    logger.error("skipping malformed update: %r", update)
                    continue
                shard = shard_for_update(update, self.shards)
                self.children[shard].send(update)
                self._offset = update["update_id"] + 1

            self._reap()

    async def run(self) -> None:
        timeout = aiohttp.ClientTimeout(total=_LONG_POLL_SECONDS + 20)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await self._prepare(session)
            for shard in range(self.shards):
                self.children[shard] = _Child(shard)
            logger.info("load balancer up: %d shard(s), stdin transport", self.shards)
            try:
                await self._poll_loop(session)
            finally:
                self._stop = True
                logger.info("stopping %d child process(es)", len(self.children))
                await asyncio.to_thread(self._stop_children)


def _resolve_shards(bot_db) -> int:
    """Sharding across processes needs a database they genuinely share."""

    shards = _env_int("LB_SHARDS", 4)
    if shards > 1 and getattr(bot_db, "_local_mode", False):
        logger.warning(
            "local JSON database in use: running 1 shard instead of %d. Separate "
            "processes would each get their own copy of credits, plans and users. "
            "Set MYSQL_URL to shard for real.",
            shards,
        )
        return 1
    return shards


def main() -> None:
    token = (os.getenv("BOT_TOKEN") or "").strip()
    if not token:
        raise RuntimeError("BOT_TOKEN is required")

    import database as bot_db

    shards = _resolve_shards(bot_db)
    logger.info("LB_ENABLED=1: simple mode (no Redis), %d shard(s)", shards)
    try:
        asyncio.run(Supervisor(token, shards).run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "--child":
        _child_main(int(sys.argv[2]))
    else:
        logging.basicConfig(
            level=(os.getenv("LB_LOG_LEVEL") or "INFO").upper(),
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            force=True,
        )
        main()
