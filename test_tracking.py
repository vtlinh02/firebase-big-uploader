"""Offline tests for the tracking write path with fake DynamoDB clients."""

import collections
import threading
import unittest
from unittest.mock import patch

import tracking


FOLDER = "export-data-buckets-colony-flow/2026-12-08/com.abi.colony.flow/"


def shard_names(size):
    return [f"events_{i:012d}.gz" for i in range(size)]


class BatchClient:
    def __init__(self, expected_in_flight):
        self.lock = threading.Lock()
        self.initial_wave = threading.Barrier(expected_in_flight, timeout=5)
        self.expected_in_flight = expected_in_flight
        self.requests = []
        self.in_flight = 0
        self.peak = 0

    def batch_write_item(self, *, RequestItems):
        with self.lock:
            self.requests.append(RequestItems[tracking.TABLE])
            first_wave = len(self.requests) <= self.expected_in_flight
            self.in_flight += 1
            self.peak = max(self.peak, self.in_flight)
        try:
            if first_wave:
                self.initial_wave.wait()
            return {"UnprocessedItems": {}}
        finally:
            with self.lock:
                self.in_flight -= 1


class TrackingTests(unittest.TestCase):
    def test_batch_size_concurrency_and_ttl(self):
        for count, parallel in ((50, 2), (1573, 16)):
            with self.subTest(count=count):
                names = shard_names(count)
                client = BatchClient(parallel)
                with patch("tracking.time.time", return_value=1_700_000_000):
                    self.assertEqual(tracking.write_tracked(client, FOLDER, names), [])

                self.assertEqual(client.peak, parallel)
                full, tail = divmod(count, 25)
                expected = {25: full}
                if tail:
                    expected[tail] = 1
                self.assertEqual(collections.Counter(map(len, client.requests)), expected)
                items = [request["PutRequest"]["Item"] for batch in client.requests for request in batch]
                self.assertCountEqual([item["fileName"]["S"] for item in items], names)
                self.assertTrue(all(item["folder"] == {"S": FOLDER} for item in items))
                self.assertTrue(all(item["timeToLive"] == {"N": "1700604800"} for item in items))

    def test_retries_only_unprocessed_items(self):
        class PartialClient:
            def __init__(self):
                self.requests = []

            def batch_write_item(self, *, RequestItems):
                batch = RequestItems[tracking.TABLE]
                self.requests.append(batch)
                return {"UnprocessedItems": {tracking.TABLE: batch[-1:]}}

        client = PartialClient()
        with patch("tracking.time.sleep") as sleep:
            pending = tracking.write_tracked(client, FOLDER, shard_names(3))
        self.assertEqual(list(map(len, client.requests)), [3, 1, 1, 1, 1])
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["item"]["fileName"], {"S": shard_names(3)[-1]})
        self.assertEqual(pending[0]["item"], client.requests[0][-1]["PutRequest"]["Item"])
        self.assertEqual(sleep.call_count, 4)


if __name__ == "__main__":
    unittest.main()
