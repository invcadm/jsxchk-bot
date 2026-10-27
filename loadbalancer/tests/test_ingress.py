"""Regression tests for ingress secret matching and the metrics renderer."""

from __future__ import annotations

import asyncio
import json
import unittest

from aiohttp import web
from redis.exceptions import RedisError

from loadbalancer.lb.config import IngressConfig
from loadbalancer.lb.ingress import IngressApp
from loadbalancer.lb.metrics import Metrics
from loadbalancer.lb.redis_streams import enqueue_update


def _cfg(**over) -> IngressConfig:
    base = dict(
        redis_url="redis://127.0.0.1:6379/0",
        shards=4,
        stream_prefix="lb:updates",
        stream_maxlen=1_000,
        dedupe_ttl=60,
        webhook_path_secret="s" * 24,
        webhook_header_secret="",
        host="127.0.0.1",
        port=8080,
        redis_timeout=5.0,
        log_level="INFO",
    )
    base.update(over)
    return IngressConfig(**base)


class _Request:
    """The three bits of web.Request that handle_webhook touches."""

    def __init__(self, secret: str, headers: dict | None = None) -> None:
        self.match_info = {"secret": secret}
        self.headers = headers or {}

    async def json(self):  # pragma: no cover - never reached in these tests
        return {"update_id": 1}


class SecretMatchingTests(unittest.TestCase):
    def test_non_ascii_path_is_404_not_500(self) -> None:
        # compare_digest raises TypeError on non-ASCII str; before the byte
        # comparison this leaked a 500 and skipped the bad-request counter.
        app = IngressApp(_cfg())
        with self.assertRaises(web.HTTPNotFound):
            asyncio.run(app.handle_webhook(_Request("tgé中")))
        self.assertEqual(app.metrics._counters["lb_ingress_bad_requests_total"], 1)

    def test_empty_secret_is_refused_at_construction(self) -> None:
        # Otherwise /tg/ would compare equal to "" and accept any caller.
        with self.assertRaises(RuntimeError):
            IngressApp(_cfg(webhook_path_secret=""))

    def test_wrong_path_is_404(self) -> None:
        app = IngressApp(_cfg())
        with self.assertRaises(web.HTTPNotFound):
            asyncio.run(app.handle_webhook(_Request("x" * 24)))

    def test_non_ascii_header_is_403_not_500(self) -> None:
        secret = "s" * 24
        app = IngressApp(_cfg(webhook_header_secret="h" * 24))
        request = _Request(
            secret, {"X-Telegram-Bot-Api-Secret-Token": "héllo"}
        )
        with self.assertRaises(web.HTTPForbidden):
            asyncio.run(app.handle_webhook(request))

    def test_correct_secrets_get_past_the_check(self) -> None:
        # Redis is never connected here, so the assert in handle_webhook marks
        # the end of the auth path: reaching it means both secrets matched.
        app = IngressApp(_cfg(webhook_header_secret="h" * 24))
        request = _Request(
            "s" * 24, {"X-Telegram-Bot-Api-Secret-Token": "h" * 24}
        )
        with self.assertRaises(AssertionError):
            asyncio.run(app.handle_webhook(request))


class EnqueueTests(unittest.TestCase):
    """The atomic dedupe+XADD shared by the webhook and standalone ingress."""

    class _Client:
        def __init__(self) -> None:
            self.deleted: list[str] = []

        async def delete(self, key):
            self.deleted.append(key)
            return 1

    def test_passes_keys_and_args_in_script_order(self) -> None:
        calls = []

        async def script(*, keys, args):
            calls.append((keys, args))
            return 1

        first = asyncio.run(
            enqueue_update(
                script,
                self._Client(),
                "lb:updates",
                3,
                {"update_id": 99},
                maxlen=1_000,
                ttl=60,
            )
        )
        self.assertTrue(first)
        keys, args = calls[0]
        self.assertEqual(keys, ["lb:updates:seen:99", "lb:updates:3"])
        self.assertEqual(args[:3], [60, 1_000, "payload"])
        self.assertEqual(json.loads(args[3]), {"update_id": 99})

    def test_duplicate_returns_false(self) -> None:
        async def script(*, keys, args):
            return 0

        self.assertFalse(
            asyncio.run(
                enqueue_update(
                    script,
                    self._Client(),
                    "lb:updates",
                    0,
                    {"update_id": 1},
                    maxlen=10,
                    ttl=60,
                )
            )
        )

    def test_failure_clears_the_marker_so_a_retry_can_enqueue(self) -> None:
        client = self._Client()

        async def script(*, keys, args):
            raise RedisError("down")

        with self.assertRaises(RedisError):
            asyncio.run(
                enqueue_update(
                    script,
                    client,
                    "lb:updates",
                    0,
                    {"update_id": 42},
                    maxlen=10,
                    ttl=60,
                )
            )
        # Without this the SET survives and the retry is answered as a dupe,
        # losing the update for good.
        self.assertEqual(client.deleted, ["lb:updates:seen:42"])


class MetricsRenderTests(unittest.TestCase):
    def test_large_counter_keeps_every_digit(self) -> None:
        m = Metrics()
        m.inc("lb_ingress_updates_total", 1_234_567)
        self.assertIn("lb_ingress_updates_total 1234567\n", m.render())

    def test_gauge_keeps_a_fraction(self) -> None:
        m = Metrics()
        m.set("lb_worker_lag_seconds", 0.25)
        self.assertIn("lb_worker_lag_seconds 0.25\n", m.render())


if __name__ == "__main__":
    unittest.main()
