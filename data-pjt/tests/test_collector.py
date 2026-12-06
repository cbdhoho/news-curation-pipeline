"""F605: 오류 항목 격리, 카운터 집계와 실행 로그 저장을 모의 검증."""
import unittest
from pathlib import Path
from unittest.mock import patch

from producer.collector import collect_source
from producer.config import ROOT, FeedSource

FEED = (ROOT / "tests/fixtures/sample_feed.xml").read_bytes()


class FakeCursor:
    def __init__(self, parent):
        self.parent = parent

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, command, params=None):
        pass


class FakeConnection:
    def __init__(self):
        self.stats = None

    def cursor(self):
        return FakeCursor(self)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class CollectorTests(unittest.TestCase):
    def test_counters_and_invalid_item(self):
        conn = FakeConnection()
        source = FeedSource("테스트 RSS", "https://example.com/rss")
        with patch("producer.collector.save_article", return_value="inserted") as saver, \
             patch("producer.collector.save_run", side_effect=lambda cur, result: setattr(conn, "stats", result)):
            result = collect_source(conn, source, lambda s: FEED)
        self.assertEqual(result["fetched_count"], 4)
        self.assertEqual(result["inserted_count"], 3)
        self.assertEqual(result["skipped_count"], 1)
        self.assertEqual(result["failed_count"], 0)
        self.assertEqual(result["status"], "partial")
        self.assertEqual(saver.call_count, 3)
        self.assertEqual(conn.stats["source"], "테스트 RSS")

    def test_feed_failure_recorded(self):
        conn = FakeConnection()
        source = FeedSource("테스트 RSS", "https://example.com/rss")
        with patch("producer.collector.save_run", side_effect=lambda cur, result: setattr(conn, "stats", result)):
            result = collect_source(conn, source, lambda s: (_ for _ in ()).throw(TimeoutError("timeout")))
        self.assertEqual(result["status"], "failed")
        self.assertIn("timeout", result["error_message"])
        self.assertIsNotNone(conn.stats)


if __name__ == "__main__":
    unittest.main()
