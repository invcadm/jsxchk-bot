"""Unit tests for the Shopify engine least-connections pool."""

from __future__ import annotations

import time
import unittest

from loadbalancer.engine_pool import ShopifyEnginePool


def _pool(count: int = 3, *, limit: int = 200) -> ShopifyEnginePool:
    urls = [f"https://engine-{i}.example.com/" for i in range(count)]
    return ShopifyEnginePool(urls, per_endpoint_limit=limit)


class EnginePoolTests(unittest.TestCase):
    def test_pool_sizes_each_endpoint_and_the_global_cap(self) -> None:
        pool = _pool(16)
        self.assertEqual(len(pool.endpoints), 16)
        self.assertEqual(pool.per_endpoint_limit, 200)
        self.assertEqual(pool.total_limit, 3200)
        self.assertEqual(pool.summary()["inflight"], 0)

    def test_pick_prefers_the_least_loaded_endpoint(self) -> None:
        pool = _pool(3)
        pool.endpoints[0].inflight = 10
        pool.endpoints[1].inflight = 4
        self.assertEqual(pool.pick().url, pool.endpoints[2].url)

    def test_ties_fill_endpoints_in_round_robin_order(self) -> None:
        pool = _pool(3)
        picked = [pool.pick().url for _ in range(6)]
        self.assertEqual(picked.count(pool.endpoints[0].url), 2)
        self.assertEqual(picked.count(pool.endpoints[1].url), 2)
        self.assertEqual(picked.count(pool.endpoints[2].url), 2)

    def test_failed_endpoint_is_parked_and_skipped(self) -> None:
        pool = _pool(3)
        bad = pool.endpoints[0]
        self.assertFalse(pool.note_failure(bad, "timeout"))
        self.assertFalse(pool.note_failure(bad, "timeout"))
        self.assertTrue(pool.note_failure(bad, "timeout"))
        self.assertGreater(bad.cooldown_remaining(), 0)
        for _ in range(10):
            self.assertIsNot(pool.pick(), bad)

    def test_when_every_endpoint_is_cooling_the_earliest_is_probed(self) -> None:
        pool = _pool(3)
        now = time.monotonic()
        pool.endpoints[0].cooldown_until = now + 30
        pool.endpoints[1].cooldown_until = now + 10
        pool.endpoints[2].cooldown_until = now + 20
        self.assertIs(pool.pick(), pool.endpoints[1])

    def test_success_resets_failure_state_and_tracks_latency(self) -> None:
        pool = _pool(1)
        endpoint = pool.endpoints[0]
        pool.note_failure(endpoint, "HTTP_502")
        pool.note_success(endpoint, 100)
        self.assertEqual(endpoint.failures, 0)
        self.assertEqual(endpoint.cooldown_until, 0)
        pool.note_success(endpoint, 200)
        self.assertAlmostEqual(endpoint.latency_ewma_ms, 120.0)
        self.assertEqual(endpoint.successes, 2)

    def test_duplicate_and_empty_urls_are_rejected(self) -> None:
        pool = ShopifyEnginePool(
            ["https://a.example/", "https://a.example/", "https://b.example/"],
            per_endpoint_limit=10,
        )
        self.assertEqual(pool.urls, ["https://a.example/", "https://b.example/"])
        with self.assertRaises(ValueError):
            ShopifyEnginePool([], per_endpoint_limit=10)


if __name__ == "__main__":
    unittest.main()
