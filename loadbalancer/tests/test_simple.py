"""Tests for the no-infrastructure load balancer (lb/simple.py)."""

from __future__ import annotations

import asyncio
import json
import unittest

from loadbalancer.lb.simple import Supervisor, _Child, _parse_line, _resolve_shards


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


class ParseLineTests(unittest.TestCase):
    def test_accepts_an_update(self) -> None:
        self.assertEqual(_parse_line(json.dumps(_update(3)))["update_id"], 3)

    def test_blank_and_garbage_are_ignored(self) -> None:
        for line in ("", "   \n", "not json", "[1,2]", '{"no":"id"}'):
            self.assertIsNone(_parse_line(line))

    def test_non_integer_update_id_is_rejected(self) -> None:
        self.assertIsNone(_parse_line('{"update_id":"3"}'))


class ShardResolutionTests(unittest.TestCase):
    class _Db:
        def __init__(self, local: bool) -> None:
            self._local_mode = local

    def test_local_database_is_clamped_to_one_shard(self) -> None:
        # Four processes on local_db.json would each hold their own credits.
        self.assertEqual(_resolve_shards(self._Db(local=True)), 1)

    def test_mysql_keeps_the_requested_shards(self) -> None:
        self.assertEqual(_resolve_shards(self._Db(local=False)), 4)


class _FakeStdin:
    def __init__(self) -> None:
        self.lines: list[str] = []
        self.closed = False

    def write(self, text: str) -> None:
        if self.closed:
            raise ValueError("closed")
        self.lines.append(text)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True


class _FakeProc:
    pid = 123

    def __init__(self) -> None:
        self.stdin = _FakeStdin()
        self.code = None

    def poll(self):
        return self.code


def _child_with_fake_proc(shard: int = 0) -> tuple[_Child, _FakeProc]:
    """Build a _Child without touching the real subprocess machinery."""

    child = _Child.__new__(_Child)
    child.shard = shard
    import queue as _q

    child.outbox = _q.Queue()
    proc = _FakeProc()
    child.proc = proc
    child._pump = None
    return child, proc


class PumpTests(unittest.TestCase):
    def test_each_update_is_one_json_line(self) -> None:
        child, proc = _child_with_fake_proc()
        child.send(_update(1))
        child.send(_update(2))
        child.close_stdin()
        child._pump_loop(proc)  # returns at the None sentinel

        self.assertEqual(len(proc.stdin.lines), 2)
        for line in proc.stdin.lines:
            self.assertTrue(line.endswith("\n"))
            # A framing bug here would merge two updates into one unparsable
            # line, so assert the child can read back exactly what was written.
            self.assertIsNotNone(_parse_line(line))
        self.assertEqual(
            [_parse_line(l)["update_id"] for l in proc.stdin.lines], [1, 2]
        )
        self.assertTrue(proc.stdin.closed)

    def test_a_dead_pipe_stops_the_pump_without_raising(self) -> None:
        child, proc = _child_with_fake_proc()
        proc.stdin.closed = True
        child.send(_update(9))
        child._pump_loop(proc)  # must return, not raise
        self.assertEqual(proc.stdin.lines, [])


class RoutingTests(unittest.TestCase):
    def _supervisor(self, shards: int) -> Supervisor:
        sup = Supervisor(token="t", shards=shards)
        for shard in range(shards):
            child, _ = _child_with_fake_proc(shard)
            sup.children[shard] = child
        return sup

    def _run_batch(self, sup: Supervisor, batch: list[dict]) -> None:
        async def fake_call(_session, method, **params):
            if method != "getUpdates":
                return {}
            if sup._offset is not None or not batch:
                sup._stop = True
                return []
            return batch

        sup._call = fake_call
        sup._reap = lambda: None
        asyncio.run(sup._poll_loop(session=None))

    def test_one_user_always_lands_on_one_shard(self) -> None:
        sup = self._supervisor(4)
        self._run_batch(sup, [_update(i, user_id=42) for i in range(1, 6)])

        used = [s for s, c in sup.children.items() if not c.outbox.empty()]
        self.assertEqual(len(used), 1, "a user's updates were split across shards")
        self.assertEqual(sup.children[used[0]].outbox.qsize(), 5)

    def test_offset_advances_past_the_batch(self) -> None:
        sup = self._supervisor(2)
        self._run_batch(sup, [_update(10), _update(11)])
        self.assertEqual(sup._offset, 12)

    def test_malformed_update_is_skipped_without_stalling(self) -> None:
        sup = self._supervisor(2)
        self._run_batch(sup, [{"junk": True}, _update(5)])
        total = sum(c.outbox.qsize() for c in sup.children.values())
        self.assertEqual(total, 1)
        self.assertEqual(sup._offset, 6)


if __name__ == "__main__":
    unittest.main()
