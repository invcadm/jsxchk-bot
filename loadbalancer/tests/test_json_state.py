"""The JSON state writes that loadbalancer/lb/interprocess.py assumes are atomic.

Two sharded workers read and write the same orders.json on a shared volume.  A
reader that catches a half-written file falls back to ``next_id: 1``, which
wipes every order, so the write must be a same-directory rename.
"""

from __future__ import annotations

import json
import os
import tempfile
import unittest

import database


class AtomicWriteTests(unittest.TestCase):
    def setUp(self) -> None:
        self._dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self._dir.name, "orders.json")
        self.addCleanup(self._dir.cleanup)

    def test_temp_file_is_created_next_to_the_target(self) -> None:
        real_replace = os.replace
        seen: list[str] = []

        def spy(src, dst):
            seen.append(os.path.dirname(os.path.abspath(src)))
            return real_replace(src, dst)

        os.replace = spy
        try:
            database._atomic_write_json(self.path, {"next_id": 2, "orders": {}})
        finally:
            os.replace = real_replace

        self.assertEqual(seen, [os.path.dirname(os.path.abspath(self.path))])

    def test_previous_content_survives_a_failed_write(self) -> None:
        database._atomic_write_json(self.path, {"next_id": 7, "orders": {}})

        class Unserialisable:
            pass

        with self.assertRaises(TypeError):
            database._atomic_write_json(self.path, {"bad": Unserialisable()})

        with open(self.path) as fh:
            self.assertEqual(json.load(fh)["next_id"], 7)
        self.assertEqual(os.listdir(self._dir.name), ["orders.json"])


if __name__ == "__main__":
    unittest.main()
