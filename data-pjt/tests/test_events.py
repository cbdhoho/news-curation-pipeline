"""F706: 사용자 행동 이벤트 검증 (뉴스와 다른 필수 필드·식별 기준)."""
import hashlib
import json
import unittest

from consumer import flink_state as fs
from consumer.events import EVENT_REQUIRED_FIELDS, validate_event
from consumer.settings import load_domain

EVENTS = load_domain()["events"]
URL = "https://example.com/stream/1"


def event(**over):
    base = {"schema_version": 1, "message_type": "user_event", "event_id": "evt-0001",
            "user_id": "user-001", "event_type": "view", "article_url": URL,
            "occurred_at": "2026-11-13T10:20:00+09:00", "properties": {"dwell_seconds": 42}}
    base.update(over)
    return base


def error_code(**over):
    with unittest.TestCase().assertRaises(fs.StreamError) as caught:
        validate_event(event(**over), EVENTS)
    return caught.exception.code


class EventValidationTests(unittest.TestCase):
    def test_valid_event_is_normalized(self):
        result = validate_event(event(), EVENTS)
        self.assertEqual(result["occurred_at"], "2026-11-13T01:20:00Z")
        self.assertEqual(result["article_id"], hashlib.sha256(URL.encode()).hexdigest())
        self.assertEqual(result["properties"], {"dwell_seconds": 42})

    def test_structure_is_checked_with_event_fields(self):
        with self.assertRaises(fs.StreamError) as caught:
            fs.parse_message(json.dumps({"schema_version": 1, "user_id": "u"}), EVENT_REQUIRED_FIELDS)
        self.assertEqual(caught.exception.code, "MISSING_FIELD")
        self.assertIn("event_id", caught.exception.message)

    def test_search_event_may_omit_article(self):
        result = validate_event(event(event_type="search", article_url=None,
                                      properties={"query": "반도체"}), EVENTS)
        self.assertIsNone(result["article_id"])

    def test_article_is_required_for_other_types(self):
        self.assertEqual(error_code(article_url=None), "MISSING_ARTICLE_URL")

    def test_invalid_values(self):
        self.assertEqual(error_code(event_type="purchase"), "INVALID_EVENT_TYPE")
        self.assertEqual(error_code(event_id="has space"), "INVALID_EVENT_ID")
        self.assertEqual(error_code(event_id="x" * 65), "INVALID_EVENT_ID")
        self.assertEqual(error_code(user_id=""), "INVALID_USER_ID")
        self.assertEqual(error_code(occurred_at="yesterday"), "INVALID_OCCURRED_AT")
        self.assertEqual(error_code(article_url="not-a-url"), "INVALID_ARTICLE_URL")
        self.assertEqual(error_code(properties=[1]), "INVALID_PROPERTIES")
        self.assertEqual(error_code(properties={"blob": "x" * 5000}), "INVALID_PROPERTIES")
        self.assertEqual(error_code(article_id="0" * 64), "ARTICLE_ID_MISMATCH")

    def test_missing_properties_defaults_to_empty_object(self):
        raw = event()
        del raw["properties"]
        self.assertEqual(validate_event(raw, EVENTS)["properties"], {})


if __name__ == "__main__":
    unittest.main()
