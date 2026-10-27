"""The poll offset is the only thing standing between a Redis blip and a lost
update, so it gets its own tests."""

from __future__ import annotations

import asyncio
import unittest

from redis.exceptions import RedisError

from loadbalancer.lb.config import IngressConfig
from loadbalancer.lb.standalone import Supervisor


def _cfg() -> IngressConfig:
    return IngressConfig(
        redis_url="redis://127.0.0.1:6379/0",
        shards=4,
        stream_prefix="lb:updates",
        stream_maxlen=1_000,
        dedupe_ttl=60,
        webhook_path_secret="",
        webhook_header_secret="",
        host="127.0.0.1",
        port=8080,
        redis_timeout=5.0,
        log_level="INFO",
    )


def _update(update_id: int, user_id: int = 7) -> dict:
    return {
        "update_id": update_id,
        "message": {
            "message_id": update_id,
            "date": 1_761_000_000,
            "chat": {"id": user_id, "type": "private"},
            "from": {"id": user_id, "is_bot": False, "first_name": "U"},
            "text": "/start",
        },
    }


class _FakeRedis:
    async def delete(self, *_keys):
        return 1


class PollOffsetTests(unittest.TestCase):
    """_poll_loop is driven by stubbing _call and the enqueue helper."""

    def _run(self, batches, enqueue):
        sup = Supervisor(_cfg(), token="t")
        sup.redis = _FakeRedis()
        sup._reap = lambda: None
        queue = list(batches)
        seen_offsets: list[int | None] = []

        async def fake_call(_session, method, **params):
            if method != "getUpdates":
                return {}
            seen_offsets.append(params.get("offset"))
            if not queue:
                sup._stop.set()
                return []
            return queue.pop(0)

        sup._call = fake_call
        sup._sleep = lambda _s: asyncio.sleep(0)

        import loadbalancer.lb.standalone as mod

        real_script, real_enqueue = mod.enqueue_script, mod.enqueue_update
        mod.enqueue_script = lambda _client: object()
        mod.enqueue_update = enqueue
        try:
            asyncio.run(sup._poll_loop(session=None))
        finally:
            mod.enqueue_script, mod.enqueue_update = real_script, real_enqueue
        return sup, seen_offsets

    def test_offset_advances_past_enqueued_updates(self) -> None:
        enqueued: list[int] = []

        async def ok(_script, _client, _prefix, _shard, update, **_kw):
            enqueued.append(update["update_id"])
            return True

        sup, offsets = self._run([[_update(10), _update(11)]], ok)
        self.assertEqual(enqueued, [10, 11])
        self.assertEqual(sup._offset, 12)
        # First poll starts unbounded, the next resumes past the batch.
        self.assertEqual(offsets[:2], [None, 12])

    def test_failed_enqueue_leaves_the_offset_for_redelivery(self) -> None:
        async def fail_on_second(_script, _client, _prefix, _shard, update, **_kw):
            if update["update_id"] == 11:
                raise RedisError("down")
            return True

        sup, _ = self._run([[_update(10), _update(11), _update(12)]], fail_on_second)
        # 10 was enqueued, 11 was not: Telegram must resend from 11, and 12
        # must not be skipped either.
        self.assertEqual(sup._offset, 11)

    def test_malformed_update_does_not_stall_the_batch(self) -> None:
        enqueued: list[int] = []

        async def ok(_script, _client, _prefix, _shard, update, **_kw):
            enqueued.append(update["update_id"])
            return True

        sup, _ = self._run([[{"no_update_id": True}, _update(5)]], ok)
        self.assertEqual(enqueued, [5])
        self.assertEqual(sup._offset, 6)

    def test_duplicate_still_advances_the_offset(self) -> None:
        async def dupe(_script, _client, _prefix, _shard, _update, **_kw):
            return False

        sup, _ = self._run([[_update(20)]], dupe)
        self.assertEqual(sup._offset, 21)
        self.assertEqual(sup.metrics._counters["lb_supervisor_duplicates_total"], 1)


class WorkerEnvTests(unittest.TestCase):
    def test_each_shard_gets_its_own_health_port(self) -> None:
        sup = Supervisor(_cfg(), token="t")
        spawned: list[dict] = []
        import loadbalancer.lb.standalone as mod

        real_popen = mod.subprocess.Popen

        class _P:
            pid = 1

            def __init__(self, *_a, **kw):
                spawned.append(kw["env"])

        mod.subprocess.Popen = _P
        try:
            for shard in range(sup.cfg.shards):
                sup._spawn(shard)
        finally:
            mod.subprocess.Popen = real_popen

        ports = [env["LB_WORKER_HEALTH_PORT"] for env in spawned]
        self.assertEqual(len(set(ports)), sup.cfg.shards)
        self.assertEqual([env["LB_SHARD_INDEX"] for env in spawned], ["0", "1", "2", "3"])
        # A worker inheriting LB_ENABLED would recurse into another supervisor.
        self.assertNotIn("LB_ENABLED", spawned[0])

    def test_reap_restarts_only_the_dead_shard(self) -> None:
        sup = Supervisor(_cfg(), token="t")

        class _P:
            pid = 1

            def __init__(self, code=None):
                self.code = code

            def poll(self):
                return self.code

        alive, dead = _P(None), _P(1)
        sup.procs = {0: alive, 1: dead}
        respawned: list[int] = []
        sup._spawn = respawned.append

        sup._reap()
        self.assertEqual(respawned, [1])
        self.assertIs(sup.procs[0], alive)


if __name__ == "__main__":
    unittest.main()
