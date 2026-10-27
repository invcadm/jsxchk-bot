"""One-command load balancer: ``python main.py`` with ``LB_ENABLED=1``.

The webhook ingress needs a public HTTPS domain and a reverse proxy.  This mode
needs neither.  The process you start is the supervisor:

* it is the **only** Telegram consumer (long-polling ``getUpdates``; Telegram
  allows exactly one per bot token),
* it routes each update onto a Redis shard with the same sticky router the
  webhook ingress uses, so one user always lands on one worker,
* it starts and restarts one worker subprocess per shard, and those workers run
  the handlers.

The supervisor never dispatches an update itself, so a busy handler cannot stall
polling.  Redis is required: it is the queue, and it is what keeps the shards and
the first-boot database lease consistent across the workers.

Updates are read as raw Bot API JSON instead of through aiogram, because
``types.Update(...).to_python()`` shifts ``date`` by the local UTC offset and
would hand handlers a corrupted timestamp.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any

import aiohttp
import redis.asyncio as aioredis
from redis.exceptions import RedisError

from .config import IngressConfig
from .metrics import Metrics
from .redis_streams import enqueue_script, enqueue_update
from .routing import shard_for_update

logger = logging.getLogger(__name__)

_ROOT = Path(__file__).resolve().parents[2]

# Must match main.py's start_polling(allowed_updates=...): asking for update
# types no handler is registered for only wastes bandwidth and queue space.
_ALLOWED_UPDATES = ["message", "callback_query"]

_LONG_POLL_SECONDS = 25


class Supervisor:
    def __init__(self, cfg: IngressConfig, token: str) -> None:
        self.cfg = cfg
        self.token = token
        self.metrics = Metrics()
        self.redis: aioredis.Redis | None = None
        self.procs: dict[int, subprocess.Popen] = {}
        self._stop = asyncio.Event()
        self._offset: int | None = None
        self.health_port_base = int(os.getenv("LB_WORKER_HEALTH_PORT", "8080"))
        self.skip_backlog = os.getenv("LB_SKIP_UPDATES", "1").strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }

    # ── workers ──────────────────────────────────────────────────────────────

    def _spawn(self, shard: int) -> None:
        env = os.environ.copy()
        env["LB_SHARD_INDEX"] = str(shard)
        env["LB_SHARDS"] = str(self.cfg.shards)
        env["LB_REDIS_URL"] = self.cfg.redis_url
        env["LB_STREAM_PREFIX"] = self.cfg.stream_prefix
        env["LB_WORKER_NAME"] = f"worker-{shard}"
        # One host, one port each: every worker runs its own /readyz server.
        env["LB_WORKER_HEALTH_PORT"] = str(self.health_port_base + shard)
        # The supervisor owns Ctrl-C; see _signal_worker for the Windows half.
        env.pop("LB_ENABLED", None)

        creationflags = (
            subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
        )
        proc = subprocess.Popen(
            [sys.executable, "-m", "loadbalancer.lb.worker"],
            cwd=str(_ROOT),
            env=env,
            creationflags=creationflags,
        )
        self.procs[shard] = proc
        logger.info(
            "worker-%d started (pid %d, health :%d)",
            shard,
            proc.pid,
            self.health_port_base + shard,
        )

    def _reap(self) -> None:
        """Restart any worker that died.

        A shard with no worker is a shard whose users get no replies at all, so
        this is not optional: the stream just grows until someone notices.
        """

        for shard, proc in list(self.procs.items()):
            code = proc.poll()
            if code is None:
                continue
            logger.error("worker-%d exited with code %s; restarting", shard, code)
            self.metrics.inc("lb_supervisor_worker_restarts_total")
            self._spawn(shard)

    def _signal_worker(self, proc: subprocess.Popen) -> None:
        # Windows has no SIGTERM: TerminateProcess would kill a worker
        # mid-handler. CTRL_BREAK reaches the new process group and lets the
        # worker's own handler drain its in-flight updates.
        if os.name == "nt":
            with contextlib.suppress(Exception):
                proc.send_signal(signal.CTRL_BREAK_EVENT)
            return
        with contextlib.suppress(Exception):
            proc.terminate()

    def _stop_workers(self) -> None:
        for proc in self.procs.values():
            self._signal_worker(proc)

        # The workers drain for LB_SHUTDOWN_TIMEOUT; give them that plus slack
        # before resorting to a kill.
        grace = float(os.getenv("LB_SHUTDOWN_TIMEOUT", "30")) + 10.0
        for shard, proc in self.procs.items():
            try:
                proc.wait(timeout=grace)
            except subprocess.TimeoutExpired:
                logger.warning("worker-%d did not stop in %.0fs; killing", shard, grace)
                with contextlib.suppress(Exception):
                    proc.kill()
        self.procs.clear()

    # ── polling ──────────────────────────────────────────────────────────────

    async def _call(
        self, session: aiohttp.ClientSession, method: str, **params: Any
    ) -> Any:
        url = f"https://api.telegram.org/bot{self.token}/{method}"
        async with session.post(url, json=params) as resp:
            body = await resp.json()
        if not body.get("ok"):
            raise RuntimeError(
                f"{method} failed: {body.get('error_code')} "
                f"{body.get('description')}"
            )
        return body.get("result")

    async def _prepare(self, session: aiohttp.ClientSession) -> None:
        # getUpdates returns 409 while a webhook is registered, and a stale
        # webhook from `scripts/set_webhook.py` is the likeliest reason this
        # mode sees no traffic at all.
        await self._call(session, "deleteWebhook", drop_pending_updates=False)

        me = await self._call(session, "getMe")
        logger.info("polling as @%s (id %s)", me.get("username"), me.get("id"))

        if self.skip_backlog:
            # offset=-1 returns only the newest queued update; starting one past
            # it drops the backlog, like start_polling(skip_updates=True).
            latest = await self._call(session, "getUpdates", offset=-1, timeout=0)
            if latest:
                self._offset = latest[-1]["update_id"] + 1
                logger.info("skipped the queued backlog up to %s", self._offset - 1)

    async def _poll_loop(self, session: aiohttp.ClientSession) -> None:
        assert self.redis is not None
        script = enqueue_script(self.redis)
        backoff = 1.0

        while not self._stop.is_set():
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
                self.metrics.inc("lb_supervisor_poll_errors_total")
                logger.warning("getUpdates failed (%s); retrying in %.0fs", exc, backoff)
                await self._sleep(backoff)
                backoff = min(backoff * 2, 30.0)
                continue

            for update in updates or []:
                if self._stop.is_set():
                    return
                if not isinstance(update, dict) or not isinstance(
                    update.get("update_id"), int
                ):
                    logger.error("skipping malformed update: %r", update)
                    continue

                shard = shard_for_update(update, self.cfg.shards)
                try:
                    first = await enqueue_update(
                        script,
                        self.redis,
                        self.cfg.stream_prefix,
                        shard,
                        update,
                        maxlen=self.cfg.stream_maxlen,
                        ttl=self.cfg.dedupe_ttl,
                    )
                except RedisError:
                    self.metrics.inc("lb_supervisor_redis_errors_total")
                    logger.exception(
                        "could not enqueue update %s; leaving the offset so "
                        "Telegram redelivers it",
                        update["update_id"],
                    )
                    # Breaking without advancing _offset past this update is the
                    # whole retry mechanism: Telegram resends from _offset, and
                    # the updates already enqueued in this batch are dropped by
                    # their dedupe markers.
                    await self._sleep(backoff)
                    backoff = min(backoff * 2, 30.0)
                    break

                self.metrics.inc(
                    "lb_supervisor_enqueued_total"
                    if first
                    else "lb_supervisor_duplicates_total"
                )
                self._offset = update["update_id"] + 1

            self._reap()

    async def _sleep(self, seconds: float) -> None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)

    # ── lifecycle ────────────────────────────────────────────────────────────

    async def run(self) -> None:
        self._install_signal_handlers()

        self.redis = aioredis.from_url(
            self.cfg.redis_url,
            decode_responses=True,
            socket_connect_timeout=self.cfg.redis_timeout,
            socket_timeout=self.cfg.redis_timeout,
            health_check_interval=30,
        )
        try:
            await self.redis.ping()
        except (RedisError, OSError) as exc:
            raise RuntimeError(
                f"LB_ENABLED=1 needs Redis, but {self.cfg.redis_url} is not "
                f"reachable ({exc}). Start one (docker run -p 6379:6379 "
                f"redis:7-alpine) or unset LB_ENABLED to go back to "
                f"single-process polling."
            ) from exc

        # aiohttp's total timeout must outlast the long poll, or every
        # getUpdates would be cancelled at the 25s mark.
        timeout = aiohttp.ClientTimeout(total=_LONG_POLL_SECONDS + 20)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await self._prepare(session)

            for shard in range(self.cfg.shards):
                self._spawn(shard)
            logger.info(
                "load balancer up: %d shards -> %s, redis %s",
                self.cfg.shards,
                self.cfg.stream_prefix,
                self.cfg.redis_url,
            )

            try:
                await self._poll_loop(session)
            finally:
                self._stop.set()
                logger.info("stopping workers")
                await asyncio.to_thread(self._stop_workers)
                closer = getattr(self.redis, "aclose", None) or self.redis.close
                with contextlib.suppress(Exception):
                    await closer()

    def _install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._stop.set)
            except (NotImplementedError, RuntimeError, AttributeError):
                with contextlib.suppress(ValueError, OSError, AttributeError):
                    signal.signal(
                        sig, lambda *_a: loop.call_soon_threadsafe(self._stop.set)
                    )


def main() -> None:
    token = os.getenv("BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError("BOT_TOKEN is required")

    # The packaged default points at the compose service name; standalone runs
    # next to a local Redis.
    os.environ.setdefault("LB_REDIS_URL", "redis://127.0.0.1:6379/0")
    cfg = IngressConfig.from_env(webhook_required=False)

    logging.getLogger("aiohttp").setLevel(logging.WARNING)
    logger.info("LB_ENABLED=1: starting in load-balanced mode")

    supervisor = Supervisor(cfg, token)
    try:
        asyncio.run(supervisor.run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LB_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        force=True,
    )
    main()
