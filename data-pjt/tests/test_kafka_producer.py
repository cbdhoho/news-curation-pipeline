"""F701: 공통 JSON 변환과 Kafka 전송 로직 (브로커 없이 검증).

Producer가 만든 메시지를 Consumer의 검증 규칙에 그대로 통과시켜, 두 모듈이 같은
입출력 계약을 지키는지도 함께 확인한다.
"""
import io
import json
import random
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from consumer import flink_state as fs
from consumer.events import EVENT_REQUIRED_FIELDS, validate_event
from consumer.settings import load_domain
from producer.config import ROOT, FeedSource
from producer.event_producer import feed_urls, make_event
from producer.kafka_io import JsonLinesSink, KafkaSink
from producer.kafka_producer import publish_raw, publish_source
from producer.messages import (article_id_for, article_to_message, check_message, encode_key,
                               encode_value, iso_utc)
from producer.rss import Article

FEED = (ROOT / "tests/fixtures/sample_feed.xml").read_bytes()
NOW = datetime(2026, 11, 13, 1, 0, tzinfo=timezone.utc)


def article(**over):
    base = dict(title="AI 뉴스", content="요약", writer="기자 A",
                published_at=datetime(2026, 11, 12, 23, 15, tzinfo=timezone.utc),
                source="경향신문", category="기술", url="https://example.com/news/1", collected_at=NOW)
    base.update(over)
    return Article(**base)


class FakeFuture:
    def __init__(self, error=None):
        self.error = error

    def get(self, timeout=None):
        if self.error:
            raise self.error


class FakeKafkaProducer:
    def __init__(self, fail_urls=()):
        self.sent, self.flushed, self.closed = [], False, False
        self.fail_urls = set(fail_urls)

    def send(self, topic, key=None, value=None):
        self.sent.append((topic, key, value))
        failed = key is not None and key.decode() in self.fail_urls
        return FakeFuture(TimeoutError("broker timeout") if failed else None)

    def flush(self, timeout=None):
        self.flushed = True

    def close(self, timeout=None):
        self.closed = True


class MessageTests(unittest.TestCase):
    def test_common_json_fields_and_time_format(self):
        message = article_to_message(article())
        self.assertEqual(set(message), {"schema_version", "message_type", "article_id", "url",
                                        "title", "content", "source", "writer", "source_category",
                                        "published_at", "collected_at"})
        self.assertEqual(message["published_at"], "2026-11-12T23:15:00Z")
        self.assertEqual(message["collected_at"], "2026-11-13T01:00:00Z")
        self.assertEqual(message["article_id"], article_id_for("https://example.com/news/1"))
        check_message(message)

    def test_missing_publish_time_and_category_become_null(self):
        message = article_to_message(article(published_at=None, category="미분류"))
        self.assertIsNone(message["published_at"])
        self.assertIsNone(message["source_category"])
        check_message(message)

    def test_naive_datetime_is_treated_as_utc(self):
        self.assertEqual(iso_utc(datetime(2026, 11, 13, 1, 0, 0, 250000)), "2026-11-13T01:00:00.250000Z")

    def test_contract_violation_is_caught_before_sending(self):
        message = article_to_message(article())
        for change in ({"title": " "}, {"collected_at": "2026-11-13 01:00"}, {"article_id": "0" * 64},
                       {"schema_version": 2}):
            with self.assertRaises(ValueError):
                check_message({**message, **change})

    def test_key_and_value_encoding(self):
        message = article_to_message(article())
        self.assertEqual(encode_key(message), b"https://example.com/news/1")
        self.assertEqual(json.loads(encode_value(message).decode("utf-8")), message)
        self.assertIn("경향신문".encode("utf-8"), encode_value(message))   # 한글을 이스케이프하지 않음

    def test_producer_output_passes_consumer_validation(self):
        raw = encode_value(article_to_message(article())).decode("utf-8")
        validated = fs.validate_article(fs.parse_message(raw))
        self.assertEqual(validated["url"], "https://example.com/news/1")
        self.assertEqual(validated["source_category"], "기술")


class PublishTests(unittest.TestCase):
    source = FeedSource("테스트 RSS", "https://example.com/rss")

    def test_feed_is_sent_with_counters(self):
        producer = FakeKafkaProducer()
        sink = KafkaSink(servers="fake:9092", producer=producer)
        result = publish_source(sink, "news-articles", self.source, lambda s: FEED)
        self.assertEqual((result["fetched_count"], result["sent_count"], result["skipped_count"],
                          result["failed_count"], result["status"]), (4, 3, 1, 0, "partial"))
        self.assertTrue(producer.flushed)
        topic, key, value = producer.sent[0]
        self.assertEqual(topic, "news-articles")
        self.assertEqual(key, b"https://example.com/news/1?id=1")       # 추적 파라미터 제거된 URL
        self.assertEqual(json.loads(value)["source"], "테스트 RSS")

    def test_every_sent_message_passes_consumer_validation(self):
        producer = FakeKafkaProducer()
        publish_source(KafkaSink(servers="fake:9092", producer=producer), "news-articles",
                       self.source, lambda s: FEED)
        for _, _, value in producer.sent:
            fs.validate_article(fs.parse_message(value.decode("utf-8")))

    def test_broker_failures_are_counted(self):
        producer = FakeKafkaProducer(fail_urls={"https://example.com/news/2"})
        result = publish_source(KafkaSink(servers="fake:9092", producer=producer), "news-articles",
                                self.source, lambda s: FEED)
        self.assertEqual((result["sent_count"], result["failed_count"], result["status"]),
                         (2, 1, "partial"))

    def test_feed_failure_is_reported(self):
        def broken(_source):
            raise TimeoutError("timeout")
        result = publish_source(KafkaSink(servers="fake:9092", producer=FakeKafkaProducer()),
                                "news-articles", self.source, broken)
        self.assertEqual(result["status"], "failed")
        self.assertIn("timeout", result["error_message"])

    def test_dry_run_sink_writes_json_lines(self):
        stream = io.StringIO()
        result = publish_source(JsonLinesSink(stream=stream), "news-articles", self.source,
                                lambda s: FEED)
        lines = stream.getvalue().splitlines()
        self.assertEqual((result["sent_count"], len(lines)), (3, 3))
        self.assertEqual(json.loads(lines[2])["published_at"], None)

    def test_output_file_sink_appends(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "out" / "messages.jsonl"
            for _ in range(2):
                sink = JsonLinesSink(path)
                publish_source(sink, "news-articles", self.source, lambda s: FEED)
                sink.close()
            self.assertEqual(len(path.read_text(encoding="utf-8").splitlines()), 6)

    def test_raw_file_is_sent_unchanged(self):
        producer = FakeKafkaProducer()
        path = ROOT / "tests/fixtures/bad_messages.txt"
        result = publish_raw(KafkaSink(servers="fake:9092", producer=producer), "news-articles", path)
        self.assertEqual(result["sent_count"], 6)
        self.assertEqual(producer.sent[0], ("news-articles", None, b"this is not json"))


class EventProducerTests(unittest.TestCase):
    def test_simulated_events_pass_consumer_validation(self):
        urls = feed_urls(FEED)
        self.assertEqual(len(urls), 3)
        rng = random.Random(7)
        domain = load_domain()["events"]
        kinds = set()
        for _ in range(200):
            raw = json.dumps(make_event(rng, urls, users=5, now=NOW), ensure_ascii=False)
            event = validate_event(fs.parse_message(raw, EVENT_REQUIRED_FIELDS), domain)
            kinds.add(event["event_type"])
        self.assertEqual(kinds, set(domain["event_types"]))

    def test_same_seed_reproduces_events(self):
        first = make_event(random.Random(1), ["https://example.com/a"], 3, NOW)
        second = make_event(random.Random(1), ["https://example.com/a"], 3, NOW)
        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
