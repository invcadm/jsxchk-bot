"""One sticky shard consumer for the existing aiogram Dispatcher.

The worker deliberately does not change any handler.  It imports ``main`` (which
builds ``bot``/``dp`` but does not start polling), installs the same thread pools
and dispatches updates with ``dp.process_update`` exactly like aiogram's own
webhook/polling executor.

Each Redis stream is consumed by **one** worker.  Running two workers on the
same ``LB_SHARD_INDEX`` would put the same user on two processes and split the
in-memory FSM/locks, so keep one replica per shard.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
import sys
from pathlib import Path
from typing import Any

import redis.asyncio as aioredis
from aiohttp import web
from aiogram import Bot, Dispatcher, types
from redis.exceptions import RedisError

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import database as bot_db  # noqa: E402
import main as bot_app  # noqa: E402

from .config import WorkerConfig  # noqa: E402
from .interprocess import install_shared_json_locks  # noqa: E402
from .metrics import Metrics  # noqa: E402
from .redis_streams import (  # noqa: E402
    PAYLOAD_FIELD,
    done_key,
    ensure_consumer_group,
    stream_name,
)

logger = logging.getLogger(__name__)

_UNLOCK_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""


def _text(value: Any) -> str:
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)


class WorkerRuntime:
    def __init__(self, cfg: WorkerConfig) -> None:
        self.cfg = cfg
        self.stream = stream_name(cfg.stream_prefix, cfg.shard_index)
        self.redis: aioredis.Redis | None = None
        self.bot: Bot = bot_app.bot
        self.dp: Dispatcher = bot_app.dp
        self.metrics = Metrics()

        self._stop = asyncio.Event()
        self._ready = asyncio.Event()
        self._fatal: BaseException | None = None
        self._tasks: set[asyncio.Task] = set()
        self._active_ids: set[str] = set()
        self._in_flight = 0
        self._inflight = asyncio.Semaphore(cfg.concurrency)
        self._consumer_task: asyncio.Task | None = None
        self._claim_task: asyncio.Task | None = None
        self._health_runner: web.AppRunner | None = None

    # ── startup ──────────────────────────────────────────────────────────────

    async def serve(self) -> None:
        loop = asyncio.get_running_loop()
        self._install_signal_handlers(loop)
        try:
            await self._start()
            self._ready.set()
            self.metrics.set("lb_worker_ready", 1)
            logger.info(
                "worker ready: shard=%d/%d stream=%s consumer=%s concurrency=%d",
                self.cfg.shard_index,
                self.cfg.shards,
                self.stream,
                self.cfg.worker_name,
                self.cfg.concurrency,
            )
            await self._stop.wait()
        except asyncio.CancelledError:
            raise
        except BaseException as exc:  # startup failure or consumer crash
            self._fatal = exc
            logger.exception("worker stopped with an error")
        finally:
            self._ready.clear()
            self.metrics.set("lb_worker_ready", 0)
            await self._shutdown()

        if self._fatal is not None:
            raise self._fatal

    async def _start(self) -> None:
        self.redis = aioredis.from_url(
            self.cfg.redis_url,
            decode_responses=True,
            socket_connect_timeout=self.cfg.redis_timeout,
            socket_timeout=self.cfg.redis_timeout,
            health_check_interval=30,
        )
        await self._wait_for_redis()

        # Both stores are shared by every worker.  Install the lock wrappers
        # before init_db (which snapshots settings/orders) and before any update
        # can run.
        install_shared_json_locks(bot_app, bot_db)
        await self._init_database()
        self._assert_required_state()

        # aiogram's own executor does this in Executor.__init__/start_polling.
        # Without it, message.bot inside a handler raises "Can't get bot
        # instance from context" because Bot is a ContextVar.
        Bot.set_current(self.bot)
        Dispatcher.set_current(self.dp)

        # Installs the fast pool on the real loop and logs DB/state wiring,
        # exactly like main.py's polling startup callback.
        await bot_app._on_startup(self.dp)
        await ensure_consumer_group(self.redis, self.stream, self.cfg.group)
        await self._start_health()

        self._consumer_task = asyncio.create_task(
            self._consumer_wrapper(), name=f"consume-{self.cfg.shard_index}"
        )
        self._claim_task = asyncio.create_task(
            self._claim_wrapper(), name=f"claim-{self.cfg.shard_index}"
        )

    async def _wait_for_redis(self) -> None:
        assert self.redis is not None
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.cfg.startup_timeout
        delay = 1.0
        while True:
            try:
                await self.redis.ping()
                return
            except (RedisError, OSError) as exc:
                if loop.time() >= deadline:
                    raise RuntimeError(
                        f"Redis not reachable at {self.cfg.redis_url} "
                        f"after {self.cfg.startup_timeout:g}s"
                    ) from exc
                logger.warning("Redis not ready (%s); retrying in %.0fs", exc, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10.0)

    async def _init_database(self) -> None:
        """Run init_db once per deployment, not once per worker.

        CREATE TABLE IF NOT EXISTS is safe, but the default-plan seed is a
        check-then-insert.  A Redis lease serialises the first boot and lets the
        other workers wait for the done marker instead of racing the seed.
        """

        assert self.redis is not None
        loop = asyncio.get_running_loop()
        lock_key = f"{self.cfg.stream_prefix}:init:lock"
        done_key_ = f"{self.cfg.stream_prefix}:init:done"
        token = f"{self.cfg.worker_name}:{os.getpid()}"
        deadline = loop.time() + self.cfg.startup_timeout

        while True:
            try:
                if await self.redis.get(done_key_):
                    logger.info("database already initialised by another worker")
                    return
                acquired = await self.redis.set(
                    lock_key, token, nx=True, ex=180
                )
            except RedisError as exc:
                if loop.time() >= deadline:
                    raise
                logger.warning("init lock unavailable (%s); retrying", exc)
                await asyncio.sleep(1.0)
                continue

            if acquired:
                logger.info("initialising database (startup lease acquired)")
                try:
                    await asyncio.to_thread(bot_db.init_db)
                    # Short TTL: the marker only needs to cover the deploy burst
                    # that starts every worker at once.  A long TTL would make
                    # workers skip init_db for a day after the MySQL database is
                    # recreated, leaving the tables missing.
                    await self.redis.set(done_key_, "1", ex=600)
                    return
                finally:
                    with contextlib.suppress(RedisError):
                        await self.redis.eval(_UNLOCK_LUA, 1, lock_key, token)

            if loop.time() >= deadline:
                logger.warning(
                    "database init marker not observed in %.0fs; "
                    "running init_db without the lease",
                    self.cfg.startup_timeout,
                )
                await asyncio.to_thread(bot_db.init_db)
                return
            await asyncio.sleep(1.0)

    def _assert_required_state(self) -> None:
        if not self.cfg.require_mysql:
            return
        if getattr(bot_db, "_local_mode", False):
            raise RuntimeError(
                "Refusing to start a sharded worker: database.py fell back to "
                "local JSON. Every worker would get its own copy and credits/"
                "plans would diverge. Fix MYSQL_URL/MySQL, or set "
                "LB_REQUIRE_MYSQL=0 for a single-worker test run."
            )

    # ── Redis consumption ────────────────────────────────────────────────────

    async def _consumer_wrapper(self) -> None:
        """A crashed consume loop must stop the process, not hang it silently."""

        try:
            await self._consume_loop()
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._fatal = exc
            logger.exception("consumer loop crashed")
            self._stop.set()

    async def _claim_wrapper(self) -> None:
        try:
            await self._claim_loop()
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._fatal = exc
            logger.exception("claim loop crashed")
            self._stop.set()

    async def _consume_loop(self) -> None:
        assert self.redis is not None
        backoff = 1.0
        while not self._stop.is_set():
            try:
                response = await self.redis.xreadgroup(
                    self.cfg.group,
                    self.cfg.worker_name,
                    {self.stream: ">"},
                    count=self.cfg.read_count,
                    block=self.cfg.block_ms,
                )
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except RedisError as exc:
                self.metrics.inc("lb_worker_redis_errors_total")
                if "NOGROUP" in str(exc):
                    with contextlib.suppress(RedisError):
                        await ensure_consumer_group(
                            self.redis, self.stream, self.cfg.group
                        )
                    continue
                logger.warning("XREADGROUP failed (%s); retrying in %.0fs", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
                continue

            if not response:
                continue

            for _stream_name, messages in response:
                for msg_id, fields in messages:
                    if self._stop.is_set():
                        return
                    if not await self._spawn(msg_id, fields):
                        return

    async def _claim_loop(self) -> None:
        """Recover messages left pending by a crashed/restarted worker.

        A message is claimed only after ``LB_CLAIM_IDLE_MS`` and only when it is
        not active in this process.  The done key makes the eventual duplicate
        delivery harmless.
        """

        while not self._stop.is_set():
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self.cfg.claim_interval
                )
                return
            except asyncio.TimeoutError:
                pass
            await self._claim_pending()

    async def _claim_pending(self) -> None:
        assert self.redis is not None
        try:
            pending = await self.redis.xpending_range(
                self.stream,
                self.cfg.group,
                min="-",
                max="+",
                count=64,
                idle=self.cfg.claim_idle_ms,
            )
        except RedisError as exc:
            self.metrics.inc("lb_worker_redis_errors_total")
            logger.warning("XPENDING failed: %s", exc)
            return

        ids: list[str] = []
        for item in pending or []:
            msg_id = _text(item.get("message_id", ""))
            if not msg_id or msg_id in self._active_ids:
                continue
            ids.append(msg_id)
        if not ids:
            return

        try:
            claimed = await self.redis.xclaim(
                name=self.stream,
                groupname=self.cfg.group,
                consumername=self.cfg.worker_name,
                min_idle_time=self.cfg.claim_idle_ms,
                message_ids=ids,
            )
        except RedisError as exc:
            self.metrics.inc("lb_worker_redis_errors_total")
            logger.warning("XCLAIM failed: %s", exc)
            return

        for msg_id, fields in claimed or []:
            if fields is None:  # entry was trimmed out of the stream
                continue
            if self._stop.is_set():
                return
            await self._spawn(_text(msg_id), fields, reclaimed=True)

    async def _spawn(
        self, msg_id: str, fields: dict[str, Any], *, reclaimed: bool = False
    ) -> bool:
        """Bound concurrency, then dispatch one update in its own task."""

        if msg_id in self._active_ids:
            return True
        # Reserve before the await so the claim loop cannot start the same id
        # while this coroutine waits for a free slot.
        self._active_ids.add(msg_id)
        await self._inflight.acquire()
        if self._stop.is_set():
            self._active_ids.discard(msg_id)
            self._inflight.release()
            return False

        self._in_flight += 1
        self.metrics.inc("lb_worker_messages_total")
        if reclaimed:
            self.metrics.inc("lb_worker_reclaimed_total")
        self.metrics.set("lb_worker_in_flight", self._in_flight)

        task = asyncio.create_task(
            self._handle(msg_id, fields), name=f"update-{msg_id}"
        )
        self._tasks.add(task)
        task.add_done_callback(self._on_task_done)
        return True

    def _on_task_done(self, task: asyncio.Task) -> None:
        self._tasks.discard(task)
        self._in_flight = max(0, self._in_flight - 1)
        self.metrics.set("lb_worker_in_flight", self._in_flight)
        self._inflight.release()
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error(
                "update task crashed",
                exc_info=(type(exc), exc, exc.__traceback__),
            )

    async def _handle(self, msg_id: str, fields: dict[str, Any]) -> None:
        try:
            await self._process_update(msg_id, fields)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("unhandled error for stream message %s", msg_id)
        finally:
            self._active_ids.discard(msg_id)

    async def _process_update(self, msg_id: str, fields: dict[str, Any]) -> None:
        assert self.redis is not None

        raw = fields.get(PAYLOAD_FIELD)
        if raw is None:
            logger.error("stream message %s has no %s field", msg_id, PAYLOAD_FIELD)
            await self._ack(msg_id)
            return
        raw = _text(raw)

        try:
            payload = json.loads(raw)
        except (ValueError, TypeError):
            logger.error("stream message %s is not valid JSON", msg_id)
            await self._ack(msg_id)
            return
        if not isinstance(payload, dict):
            logger.error("stream message %s is not an update object", msg_id)
            await self._ack(msg_id)
            return

        update_id = payload.get("update_id")
        if not isinstance(update_id, int):
            logger.error("stream message %s has no integer update_id", msg_id)
            await self._ack(msg_id)
            return

        marker = done_key(self.cfg.stream_prefix, update_id)
        try:
            first_delivery = await self.redis.set(
                marker, "1", nx=True, ex=self.cfg.dedupe_ttl
            )
        except RedisError:
            # Redis is already degraded; dropping the update because the
            # dedupe marker failed would be worse than a rare duplicate.
            logger.warning("dedupe marker unavailable for update %s", update_id)
            first_delivery = True

        if not first_delivery:
            self.metrics.inc("lb_worker_duplicates_total")
            logger.warning("duplicate update %s skipped", update_id)
            await self._ack(msg_id)
            return

        try:
            update = types.Update(**payload)
            await self.dp.process_update(update)
            self.metrics.inc("lb_worker_processed_total")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.metrics.inc("lb_worker_failed_total")
            logger.exception("update %s failed", update_id)
            await self._dead_letter(msg_id, raw, exc)
        finally:
            await self._ack(msg_id)

    async def _ack(self, msg_id: str) -> None:
        assert self.redis is not None
        for attempt in range(3):
            try:
                await self.redis.xack(self.stream, self.cfg.group, msg_id)
                return
            except RedisError:
                if attempt == 2:
                    logger.exception("XACK failed for %s", msg_id)
                    return
                await asyncio.sleep(0.5 * (attempt + 1))

    async def _dead_letter(
        self, msg_id: str, raw: str, exc: BaseException
    ) -> None:
        assert self.redis is not None
        try:
            await self.redis.xadd(
                self.cfg.dead_stream,
                {
                    "payload": raw,
                    "error": f"{type(exc).__name__}: {exc}",
                    "shard": str(self.cfg.shard_index),
                    "message_id": msg_id,
                },
                maxlen=10_000,
                approximate=True,
            )
            self.metrics.inc("lb_worker_dead_lettered_total")
        except RedisError:
            logger.exception("could not write %s to the dead-letter stream", msg_id)

    # ── health / shutdown ────────────────────────────────────────────────────

    async def _start_health(self) -> None:
        app = web.Application()
        app.router.add_get("/healthz", self._health)
        app.router.add_get("/readyz", self._readyz)
        app.router.add_get("/metrics", self._metrics)
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        site = web.TCPSite(runner, self.cfg.health_host, self.cfg.health_port)
        await site.start()
        self._health_runner = runner
        logger.info(
            "worker health on :%d (shard %d)",
            self.cfg.health_port,
            self.cfg.shard_index,
        )

    async def _health(self, _request: web.Request) -> web.Response:
        return web.json_response(
            {
                "ok": True,
                "shard": self.cfg.shard_index,
                "consumer": self.cfg.worker_name,
            }
        )

    async def _readyz(self, _request: web.Request) -> web.Response:
        if not self._ready.is_set() or self._fatal is not None:
            return web.json_response({"ok": False, "ready": False}, status=503)
        assert self.redis is not None
        try:
            await asyncio.wait_for(self.redis.ping(), timeout=2.0)
        except Exception:
            return web.json_response(
                {"ok": False, "ready": True, "redis": False}, status=503
            )
        return web.json_response({"ok": True, "ready": True, "redis": True})

    async def _metrics(self, _request: web.Request) -> web.Response:
        assert self.redis is not None
        self.metrics.set("lb_worker_in_flight", self._in_flight)
        self.metrics.set("lb_worker_ready", 1 if self._ready.is_set() else 0)
        self.metrics.set("lb_worker_shard_index", self.cfg.shard_index)
        try:
            await asyncio.wait_for(self.redis.ping(), timeout=2.0)
            self.metrics.set("lb_worker_redis_up", 1)
        except Exception:
            self.metrics.set("lb_worker_redis_up", 0)
        return web.Response(
            text=self.metrics.render(),
            content_type="text/plain",
            headers={"Cache-Control": "no-store"},
        )

    def _install_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> None:
        def _request_stop(*_args: Any) -> None:
            loop.call_soon_threadsafe(self._stop.set)

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._stop.set)
            except (NotImplementedError, RuntimeError):
                try:
                    signal.signal(sig, _request_stop)
                except (ValueError, OSError):
                    pass

    async def _shutdown(self) -> None:
        self._stop.set()

        # Let a blocked XREADGROUP return naturally, then cancel if it does not.
        if self._consumer_task is not None and not self._consumer_task.done():
            try:
                await asyncio.wait_for(
                    self._consumer_task,
                    timeout=max(5.0, self.cfg.block_ms / 1000.0 + 2.0),
                )
            except (asyncio.TimeoutError, asyncio.CancelledError, Exception):
                self._consumer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._consumer_task

        if self._claim_task is not None and not self._claim_task.done():
            self._claim_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._claim_task

        await self._drain()

        if self._health_runner is not None:
            with contextlib.suppress(Exception):
                await self._health_runner.cleanup()
            self._health_runner = None

        with contextlib.suppress(Exception):
            await self.bot.close()

        if self.redis is not None:
            closer = getattr(self.redis, "aclose", None) or self.redis.close
            with contextlib.suppress(Exception):
                await closer()

        # Do not wait for long gate threads on the way out; Docker's grace
        # period is the hard stop.  Queued work is already lost either way.
        for pool in (bot_app._FAST_WORKER_POOL, bot_app._HEAVY_WORKER_POOL):
            with contextlib.suppress(Exception):
                pool.shutdown(wait=False, cancel_futures=True)

    async def _drain(self) -> None:
        if not self._tasks:
            return
        logger.info(
            "draining %d in-flight update(s), timeout %.0fs",
            len(self._tasks),
            self.cfg.shutdown_timeout,
        )
        done, pending = await asyncio.wait(
            set(self._tasks), timeout=self.cfg.shutdown_timeout
        )
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        logger.info(
            "drained: completed=%d cancelled=%d", len(done), len(pending)
        )


def main() -> None:
    cfg = WorkerConfig.from_env()

    # The owner panel's restart button runs os.execl(python, python, *sys.argv).
    # Under `python -m loadbalancer.lb.worker`, sys.argv[0] is the module file,
    # and executing it directly would break the package-relative imports.  Make
    # the exec restart this worker the same way Docker started it.
    sys.argv = ["-m", "loadbalancer.lb.worker"]

    logging.basicConfig(
        level=getattr(logging, cfg.log_level, logging.INFO),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        force=True,
    )
    logging.getLogger().setLevel(getattr(logging, cfg.log_level, logging.INFO))
    # aiogram logs every handled update at INFO; that is log flood at scale.
    logging.getLogger("aiogram").setLevel(logging.WARNING)
    logging.getLogger("aiohttp").setLevel(logging.WARNING)

    runtime = WorkerRuntime(cfg)
    try:
        asyncio.run(runtime.serve())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
