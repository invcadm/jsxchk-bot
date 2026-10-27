"""Stateless Telegram webhook receiver.

Telegram posts one update per request.  The ingress does only three things:

1. validate the secret path/header,
2. de-duplicate ``update_id`` (Telegram retries lost 200s),
3. XADD the raw update to the shard selected by the sender's user id.

It never imports aiogram and never calls the Bot API, so it stays responsive
even when every handler is busy.  A slow/offline worker only grows its Redis
stream; it cannot make Telegram time out the webhook.
"""

from __future__ import annotations

import hmac
import logging
import os
from typing import Any

import redis.asyncio as aioredis
from aiohttp import web
from redis.exceptions import RedisError

from .config import IngressConfig
from .metrics import Metrics
from .redis_streams import enqueue_script, enqueue_update
from .routing import shard_for_update

logger = logging.getLogger(__name__)

_METRIC_RECEIVED = "lb_ingress_updates_total"
_METRIC_ENQUEUED = "lb_ingress_enqueued_total"
_METRIC_DUPLICATE = "lb_ingress_duplicates_total"
_METRIC_BAD = "lb_ingress_bad_requests_total"
_METRIC_REDIS_ERROR = "lb_ingress_redis_errors_total"
_GAUGE_REDIS_UP = "lb_ingress_redis_up"


class IngressApp:
    def __init__(self, cfg: IngressConfig) -> None:
        self.cfg = cfg
        self.metrics = Metrics()
        self.redis: aioredis.Redis | None = None
        self._enqueue = None
        # compare_digest rejects str with non-ASCII, so a request to /tg/<é>
        # would 500 instead of 404.  Compare bytes and the secret is matched
        # against anything Telegram (or a scanner) can put in the path.
        self._path_secret = cfg.webhook_path_secret.encode("utf-8")
        self._header_secret = cfg.webhook_header_secret.encode("utf-8")
        # IngressConfig.from_env(webhook_required=False) exists for standalone
        # mode; reaching the webhook with it would make /tg/ match everything.
        if not self._path_secret:
            raise RuntimeError("LB_WEBHOOK_PATH_SECRET is required for the ingress")

        app = web.Application(client_max_size=4 * 1024 * 1024)
        app.router.add_post("/tg/{secret}", self.handle_webhook)
        app.router.add_get("/healthz", self.handle_health)
        app.router.add_get("/readyz", self.handle_ready)
        app.router.add_get("/metrics", self.handle_metrics)
        app.on_startup.append(self.startup)
        app.on_cleanup.append(self.cleanup)
        self.app = app

    # ── lifecycle ────────────────────────────────────────────────────────────

    async def startup(self, _app: web.Application) -> None:
        self.redis = aioredis.from_url(
            self.cfg.redis_url,
            decode_responses=True,
            socket_connect_timeout=self.cfg.redis_timeout,
            socket_timeout=self.cfg.redis_timeout,
            health_check_interval=30,
        )
        self._enqueue = enqueue_script(self.redis)
        await self.redis.ping()
        logger.info(
            "ingress ready on :%s -> %s (%d shards, maxlen %d)",
            self.cfg.port,
            self.cfg.stream_prefix,
            self.cfg.shards,
            self.cfg.stream_maxlen,
        )

    async def cleanup(self, _app: web.Application) -> None:
        if self.redis is None:
            return
        closer = getattr(self.redis, "aclose", None) or self.redis.close
        try:
            await closer()
        except Exception:
            logger.exception("failed to close Redis client")

    # ── webhook ──────────────────────────────────────────────────────────────

    async def handle_webhook(self, request: web.Request) -> web.Response:
        supplied = request.match_info.get("secret", "").encode("utf-8")
        if not hmac.compare_digest(supplied, self._path_secret):
            self.metrics.inc(_METRIC_BAD)
            # 404, not 403: do not confirm that the path exists.
            raise web.HTTPNotFound()

        if self._header_secret:
            supplied_header = request.headers.get(
                "X-Telegram-Bot-Api-Secret-Token", ""
            ).encode("utf-8")
            if not hmac.compare_digest(supplied_header, self._header_secret):
                self.metrics.inc(_METRIC_BAD)
                raise web.HTTPForbidden()

        try:
            payload: Any = await request.json()
        except (ValueError, TypeError):
            self.metrics.inc(_METRIC_BAD)
            raise web.HTTPBadRequest(text="invalid json")

        if not isinstance(payload, dict) or not isinstance(
            payload.get("update_id"), int
        ):
            self.metrics.inc(_METRIC_BAD)
            raise web.HTTPBadRequest(text="not a telegram update")

        self.metrics.inc(_METRIC_RECEIVED)
        update_id: int = payload["update_id"]
        assert self.redis is not None and self._enqueue is not None

        # Route by sender, not by round-robin.  See routing.py for why the
        # bot's in-process state requires stickiness.
        shard = shard_for_update(payload, self.cfg.shards)

        try:
            first_delivery = await enqueue_update(
                self._enqueue,
                self.redis,
                self.cfg.stream_prefix,
                shard,
                payload,
                maxlen=self.cfg.stream_maxlen,
                ttl=self.cfg.dedupe_ttl,
            )
            if not first_delivery:
                self.metrics.inc(_METRIC_DUPLICATE)
                return web.Response(text="ok")
        except RedisError:
            self.metrics.inc(_METRIC_REDIS_ERROR)
            logger.exception("failed to enqueue update %s", update_id)
            # 503 makes Telegram retry instead of treating the update as lost.
            return web.Response(
                status=503, text="queue unavailable", headers={"Retry-After": "1"}
            )

        self.metrics.inc(_METRIC_ENQUEUED)
        logger.debug("update %s -> shard %d", update_id, shard)
        return web.Response(text="ok")

    # ── health / metrics ─────────────────────────────────────────────────────

    async def handle_health(self, _request: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def handle_ready(self, _request: web.Request) -> web.Response:
        assert self.redis is not None
        try:
            await self.redis.ping()
        except Exception:
            return web.json_response(
                {"ok": False, "redis": False}, status=503
            )
        return web.json_response({"ok": True, "redis": True})

    async def handle_metrics(self, _request: web.Request) -> web.Response:
        assert self.redis is not None
        try:
            await self.redis.ping()
            self.metrics.set(_GAUGE_REDIS_UP, 1)
        except Exception:
            self.metrics.set(_GAUGE_REDIS_UP, 0)
        return web.Response(
            text=self.metrics.render(),
            content_type="text/plain",
            headers={"Cache-Control": "no-store"},
        )


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LB_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        force=True,
    )
    cfg = IngressConfig.from_env()
    app = IngressApp(cfg)
    # Access logs at 300 users are pure noise; errors still reach the logger.
    web.run_app(
        app.app,
        host=cfg.host,
        port=cfg.port,
        access_log=None,
        print=None,
        shutdown_timeout=10.0,
    )


if __name__ == "__main__":
    main()
