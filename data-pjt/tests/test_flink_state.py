"""F702·F703: 파싱 오류 분리, 필드 검증·정제, URL별 상태 판단 (Flink·Kafka 불필요)."""
import hashlib
import json
import unittest

from consumer import flink_state as fs

URL = "https://example.com/stream/1"


def message(**over):
    base = {
        "schema_version": 1, "message_type": "news_article",
        "article_id": hashlib.sha256(URL.encode()).hexdigest(), "url": URL,
        "title": "AI 반도체 수출 사상 최대", "content": "<p>본문 &amp; 요약</p>",
        "source": "경향신문", "writer": "기자 A", "source_category": "기술",
        "published_at": "2026-11-13T08:15:00+09:00", "collected_at": "2026-11-13T01:00:00Z",
    }
    base.update(over)
    return base


def parse_error(raw):
    with unittest.TestCase().assertRaises(fs.StreamError) as caught:
        fs.parse_message(raw)
    return caught.exception


def validate_error(**over):
    with unittest.TestCase().assertRaises(fs.StreamError) as caught:
        fs.validate_article(message(**over))
    return caught.exception


class ParseTests(unittest.TestCase):
    def test_valid_message_is_parsed(self):
        self.assertEqual(fs.parse_message(json.dumps(message()))["url"], URL)

    def test_broken_json_is_separated(self):
        error = parse_error("this is not json")
        self.assertEqual((error.stage, error.code), ("parse", "JSON_PARSE_ERROR"))

    def test_empty_message(self):
        self.assertEqual(parse_error("   ").code, "EMPTY_MESSAGE")

    def test_non_object_json(self):
        self.assertEqual(parse_error("[1, 2, 3]").code, "NOT_JSON_OBJECT")
        self.assertEqual(parse_error('"text"').code, "NOT_JSON_OBJECT")

    def test_missing_required_keys_are_listed(self):
        error = parse_error('{"schema_version": 1, "title": "x"}')
        self.assertEqual(error.code, "MISSING_FIELD")
        self.assertIn("article_id", error.message)
        self.assertIn("collected_at", error.message)

    def test_null_published_at_key_is_still_required(self):
        raw = message()
        del raw["published_at"]
        self.assertEqual(parse_error(json.dumps(raw)).code, "MISSING_FIELD")

    def test_unsupported_schema_version(self):
        self.assertEqual(parse_error(json.dumps(message(schema_version=2))).code,
                         "UNSUPPORTED_SCHEMA_VERSION")
        self.assertEqual(parse_error(json.dumps(message(schema_version="1"))).code,
                         "UNSUPPORTED_SCHEMA_VERSION")

    def test_non_standard_constants_rejected(self):
        self.assertEqual(parse_error('{"schema_version": NaN}').code, "JSON_PARSE_ERROR")


class ValidateTests(unittest.TestCase):
    def test_valid_article_is_normalized(self):
        article = fs.validate_article(message())
        self.assertEqual(article["content"], "본문 & 요약")
        self.assertEqual(article["published_at"], "2026-11-12T23:15:00Z")  # UTC로 통일
        self.assertEqual(article["collected_at"], "2026-11-13T01:00:00Z")
        self.assertEqual(len(article["content_hash"]), 64)

    def test_published_at_null_is_allowed(self):
        self.assertIsNone(fs.validate_article(message(published_at=None))["published_at"])

    def test_optional_fields_get_defaults(self):
        article = fs.validate_article(message(writer=None, source_category="  "))
        self.assertEqual(article["writer"], "미상")
        self.assertIsNone(article["source_category"])

    def test_boilerplate_is_removed_from_content(self):
        patterns = fs.compile_patterns([r"무단\s*전재\s*및\s*재배포\s*금지"])
        article = fs.validate_article(message(content="핵심 내용. 무단 전재 및 재배포 금지"), patterns)
        self.assertEqual(article["content"], "핵심 내용.")

    def test_script_and_control_characters_removed(self):
        article = fs.validate_article(message(content="가<script>x()</script>나\x00​ 다"))
        self.assertEqual(article["content"], "가 나 다")

    def test_less_than_sign_in_text_is_kept(self):
        self.assertEqual(fs.clean_text("a < b and c > d"), "a < b and c > d")

    def test_missing_and_empty_values(self):
        self.assertEqual(validate_error(title="   ").code, "EMPTY_FIELD")
        self.assertEqual(validate_error(content="<p> </p>").code, "EMPTY_FIELD")
        self.assertEqual(validate_error(source=None).code, "MISSING_VALUE")
        self.assertEqual(validate_error(title=123).code, "INVALID_TYPE")

    def test_invalid_url(self):
        for bad in ("", "ftp://example.com/a", "/relative/path", "https://example.com/a#frag",
                    "https://exa mple.com/", None, 5):
            self.assertEqual(validate_error(url=bad).code, "INVALID_URL", bad)

    def test_article_id_format_and_consistency(self):
        self.assertEqual(validate_error(article_id="abc").code, "INVALID_ARTICLE_ID")
        other = hashlib.sha256(b"https://example.com/other").hexdigest()
        self.assertEqual(validate_error(article_id=other).code, "ARTICLE_ID_MISMATCH")

    def test_time_format_is_checked(self):
        self.assertEqual(validate_error(published_at="2026/11/13 10:00").code, "INVALID_PUBLISHED_AT")
        self.assertEqual(validate_error(published_at="2026-11-13T10:00:00").code,
                         "INVALID_PUBLISHED_AT")  # 시간대 없음
        self.assertEqual(validate_error(published_at="2026-02-30T10:00:00Z").code,
                         "INVALID_PUBLISHED_AT")  # 없는 날짜
        self.assertEqual(validate_error(collected_at=None).code, "INVALID_COLLECTED_AT")
        self.assertEqual(validate_error(collected_at=1731460000).code, "INVALID_COLLECTED_AT")

    def test_published_far_in_future_rejected(self):
        self.assertEqual(validate_error(published_at="2026-11-20T00:00:00Z").code,
                         "INVALID_PUBLISHED_AT")

    def test_all_problems_are_reported_together(self):
        error = validate_error(title="", published_at="bad")
        self.assertIn("title", error.message)
        self.assertIn("published_at", error.message)

    def test_content_hash_ignores_collection_time_and_source(self):
        first = fs.validate_article(message())
        again = fs.validate_article(message(collected_at="2026-11-13T02:00:00Z", source="BBC News"))
        edited = fs.validate_article(message(title="AI 반도체 수출 사상 최대 (정정)"))
        self.assertEqual(first["content_hash"], again["content_hash"])
        self.assertNotEqual(first["content_hash"], edited["content_hash"])


class TimeTests(unittest.TestCase):
    def test_iso_variants(self):
        self.assertEqual(fs.to_iso_utc(fs.parse_iso8601("2026-11-13T10:00:00.5+0900")),
                         "2026-11-13T01:00:00.500000Z")
        self.assertEqual(fs.to_iso_utc(fs.parse_iso8601("2026-11-13 01:00:00z")),
                         "2026-11-13T01:00:00Z")
        self.assertEqual(fs.to_iso_utc(fs.parse_iso8601("2026-11-12T20:00:00-05:00")),
                         "2026-11-13T01:00:00Z")


class StateTests(unittest.TestCase):
    def decide(self, state, content_hash="h1", collected_at="2026-11-13T01:10:00Z", gms=True, limit=3):
        return fs.decide_action(state, content_hash, collected_at, gms_enabled=gms,
                                max_attempts=limit)

    def test_first_sight_is_new(self):
        self.assertEqual(self.decide(None), fs.ACTION_NEW)

    def test_same_content_already_enriched_is_unchanged(self):
        self.assertEqual(self.decide(fs.UrlState("h1", "gms", 1)), fs.ACTION_UNCHANGED)

    def test_changed_content(self):
        self.assertEqual(self.decide(fs.UrlState("h0", "gms", 1, "2026-11-13T01:00:00Z")),
                         fs.ACTION_CHANGED)

    def test_older_version_arriving_late_is_stale(self):
        state = fs.UrlState("h0", "gms", 1, "2026-11-13T01:30:00Z")
        self.assertEqual(self.decide(state), fs.ACTION_STALE)
        # 내용이 같으면 수집 시각이 앞서도 stale 이 아니다 (같은 메시지의 재처리)
        self.assertEqual(self.decide(state, content_hash="h0"), fs.ACTION_UNCHANGED)

    def test_fallback_is_retried_until_limit(self):
        self.assertEqual(self.decide(fs.UrlState("h1", "fallback", 2)), fs.ACTION_RETRY)
        self.assertEqual(self.decide(fs.UrlState("h1", "fallback", 3)), fs.ACTION_UNCHANGED)

    def test_fallback_not_retried_when_gms_disabled(self):
        self.assertEqual(self.decide(fs.UrlState("h1", "fallback", 0), gms=False),
                         fs.ACTION_UNCHANGED)

    def test_attempt_counter_restarts_for_new_content(self):
        state = fs.UrlState("h0", "fallback", 3)
        self.assertEqual(fs.previous_attempts(state, fs.ACTION_CHANGED), 0)
        self.assertEqual(fs.previous_attempts(state, fs.ACTION_RETRY), 3)

    def test_latest_seen_time_only_moves_forward(self):
        self.assertEqual(fs.later(None, "2026-11-13T01:00:00Z"), "2026-11-13T01:00:00Z")
        self.assertEqual(fs.later("2026-11-13T01:00:00Z", "2026-11-13T00:59:59.5Z"),
                         "2026-11-13T01:00:00Z")
        self.assertEqual(fs.later("2026-11-13T01:00:00Z", "2026-11-13T01:05:00Z"),
                         "2026-11-13T01:05:00Z")

    def test_state_round_trip_and_corruption(self):
        state = fs.UrlState("h1", "gms", 2, "2026-11-13T01:00:00Z")
        self.assertEqual(fs.UrlState.loads(state.dumps()), state)
        self.assertEqual(fs.UrlState.loads('{"h":"h1","s":"gms","a":2}'), fs.UrlState("h1", "gms", 2))
        self.assertIsNone(fs.UrlState.loads(None))
        self.assertIsNone(fs.UrlState.loads("not json"))
        self.assertIsNone(fs.UrlState.loads("[1]"))


class ErrorRecordTests(unittest.TestCase):
    def test_same_payload_has_same_hash_and_is_truncated(self):
        raw = "x" * 20000
        first = fs.error_record("news-articles", "parse", "JSON_PARSE_ERROR", "m" * 5000, raw)
        second = fs.error_record("news-articles", "parse", "JSON_PARSE_ERROR", "other", raw)
        self.assertEqual(first["payload_hash"], second["payload_hash"])
        self.assertEqual(len(first["raw_payload"]), fs.MAX_RAW_PAYLOAD_CHARS)
        self.assertEqual(len(first["error_message"]), fs.MAX_ERROR_MESSAGE_CHARS)


if __name__ == "__main__":
    unittest.main()
