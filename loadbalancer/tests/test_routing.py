"""Unit tests for the sticky shard router."""

from __future__ import annotations

import unittest

from loadbalancer.lb.routing import routing_key, shard_for_update


def _private_message(user_id: int, update_id: int = 1) -> dict:
    return {
        "update_id": update_id,
        "message": {
            "message_id": 10,
            "date": 1_700_000_000,
            "chat": {"id": user_id, "type": "private"},
            "from": {"id": user_id, "is_bot": False, "first_name": "U"},
            "text": "/start",
        },
    }


class RoutingKeyTests(unittest.TestCase):
    def test_private_message_uses_user_id(self) -> None:
        self.assertEqual(routing_key(_private_message(42)), "user:42")

    def test_callback_uses_clicking_user(self) -> None:
        update = {
            "update_id": 2,
            "callback_query": {
                "id": "cb",
                "from": {"id": 77, "is_bot": False, "first_name": "U"},
                "chat_instance": "x",
                "data": "joined_tools",
                "message": {
                    "message_id": 1,
                    "date": 1,
                    "chat": {"id": -100, "type": "supergroup"},
                },
            },
        }
        self.assertEqual(routing_key(update), "user:77")

    def test_channel_post_falls_back_to_chat(self) -> None:
        update = {
            "update_id": 3,
            "channel_post": {
                "message_id": 1,
                "date": 1,
                "chat": {"id": -1009, "type": "channel"},
                "text": "hello",
            },
        }
        self.assertEqual(routing_key(update), "chat:-1009")

    def test_poll_answer_uses_user_field(self) -> None:
        update = {
            "update_id": 4,
            "poll_answer": {
                "poll_id": "p",
                "user": {"id": 55, "is_bot": False, "first_name": "U"},
                "option_ids": [0],
            },
        }
        self.assertEqual(routing_key(update), "user:55")

    def test_unknown_update_has_no_key(self) -> None:
        self.assertIsNone(routing_key({"update_id": 5}))


class ShardTests(unittest.TestCase):
    def test_same_user_is_stable_across_calls(self) -> None:
        update = _private_message(123456789)
        first = shard_for_update(update, 4)
        for _ in range(20):
            self.assertEqual(shard_for_update(update, 4), first)
        self.assertIn(first, range(4))

    def test_different_users_spread(self) -> None:
        shards = {shard_for_update(_private_message(uid), 4) for uid in range(200)}
        # Not a distribution proof, just a guard against a constant router.
        self.assertGreater(len(shards), 1)

    def test_groups_keep_per_user_stickiness(self) -> None:
        a = _private_message(10, update_id=1)
        b = _private_message(10, update_id=2)
        b["message"]["chat"] = {"id": -100123, "type": "supergroup"}
        self.assertEqual(shard_for_update(a, 8), shard_for_update(b, 8))

    def test_unknown_update_still_routes(self) -> None:
        update = {"update_id": 987654321}
        self.assertIn(shard_for_update(update, 3), range(3))

    def test_rejects_zero_shards(self) -> None:
        with self.assertRaises(ValueError):
            shard_for_update(_private_message(1), 0)


if __name__ == "__main__":
    unittest.main()
