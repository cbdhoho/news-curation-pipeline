"""F704: 저장·중복 방지·갱신 정책.

- PlanWriteTests : DB 없이 갱신 정책(plan_write)만 검증
- PgWriterTests  : 실제 PostgreSQL에 임시 스키마를 만들어 SQL까지 검증 (접속할 수 없으면 건너뜀)
"""
import os
import unittest
import uuid
from datetime import datetime, timedelta, timezone

from consumer import db_sink
from consumer.db_sink import PgWriter, SinkDataError, plan_write, vector_literal
from consumer.flink_state import UrlState, article_id_for, compute_content_hash
from consumer.settings import Settings, load_env_file

T0 = datetime(2026, 11, 13, 1, 0, tzinfo=timezone.utc)
DIM = 1536


def iso(moment: datetime) -> str:
    return moment.isoformat().replace("+00:00", "Z")


def article(n=1, title="제목", content="본문", collected=T0, source="경향신문"):
    url = f"https://example.com/sink/{n}"
    return {"article_id": article_id_for(url), "url": url, "title": title, "content": content,
            "source": source, "writer": "미상", "source_category": None, "published_at": None,
            "collected_at": iso(collected),
            "content_hash": compute_content_hash(title, content, "미상", None, None)}


def enrichment(status="gms", attempts=1, category="경제", model="text-embedding-3-small"):
    return {"category": category, "keywords": ["수출", "금리"], "embedding": [0.0] * (DIM - 1) + [1.0],
            "embedding_model": model, "enrich_status": status, "enrich_attempts": attempts,
            "enrich_error": None if status == "gms" else "GMS_DISABLED"}


class PlanWriteTests(unittest.TestCase):
    def existing(self, item, status="gms", last_seen=T0, with_hash=True):
        return {"title": item["title"], "content": item["content"],
                "content_hash": item["content_hash"] if with_hash else None,
                "enrich_status": status, "last_seen_at": last_seen}

    def test_new_url_is_inserted(self):
        self.assertEqual(plan_write(None, article(), T0), "insert")

    def test_same_content_already_enriched_only_touches(self):
        item = article()
        self.assertEqual(plan_write(self.existing(item), item, T0 + timedelta(minutes=5)), "touch")

    def test_fallback_row_is_reenriched(self):
        item = article()
        self.assertEqual(plan_write(self.existing(item, "fallback"), item, T0), "reenrich")

    def test_changed_content_updates(self):
        old, new = article(), article(content="정정된 본문", collected=T0 + timedelta(minutes=5))
        self.assertEqual(plan_write(self.existing(old), new, T0 + timedelta(minutes=5)), "update")

    def test_older_version_does_not_overwrite(self):
        stored = article(content="최신 본문")
        late = article(content="예전 본문")
        self.assertEqual(plan_write(self.existing(stored, last_seen=T0 + timedelta(minutes=10)),
                                    late, T0), "stale")

    def test_round1_row_without_hash_compares_text(self):
        item = article()
        legacy = self.existing(item, status="pending", with_hash=False)
        self.assertEqual(plan_write(legacy, item, T0), "reenrich")
        self.assertEqual(plan_write(legacy, article(content="달라진 본문"), T0), "update")

    def test_vector_literal(self):
        self.assertEqual(vector_literal([0.5, -1.0, 0.123456789]), "[0.5,-1,0.12345679]")


def _test_settings():
    load_env_file()
    try:
        base = Settings.from_env()
    except Exception:
        return None
    return base if base.pg_password else None


def _connect_factory(schema):
    def connect(settings):
        conn = db_sink.default_connect(settings)
        with conn.cursor() as cursor:
            cursor.execute(f'SET search_path TO "{schema}", public')
        conn.commit()
        return conn
    return connect


class PgWriterTests(unittest.TestCase):
    """실제 PostgreSQL 통합 검증. 임시 스키마에서 실행하고 끝나면 지운다(운영 테이블 미변경)."""

    @classmethod
    def setUpClass(cls):
        if os.getenv("SKIP_DB_TESTS") == "1":
            raise unittest.SkipTest("SKIP_DB_TESTS=1")
        cls.settings = _test_settings()
        if cls.settings is None:
            raise unittest.SkipTest("PostgreSQL 설정(.env)이 없어 DB 통합 테스트를 건너뜁니다")
        try:
            admin = db_sink.default_connect(cls.settings)
        except Exception as exc:
            raise unittest.SkipTest(f"PostgreSQL에 접속할 수 없어 건너뜁니다: {exc}")
        cls.schema = f"test_stream_{uuid.uuid4().hex[:12]}"
        with admin, admin.cursor() as cursor:
            cursor.execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public")
            cursor.execute(f'CREATE SCHEMA "{cls.schema}"')
        admin.close()
        cls.connect = staticmethod(_connect_factory(cls.schema))

    @classmethod
    def tearDownClass(cls):
        admin = db_sink.default_connect(cls.settings)
        with admin, admin.cursor() as cursor:
            cursor.execute(f'DROP SCHEMA IF EXISTS "{cls.schema}" CASCADE')
        admin.close()

    def setUp(self):
        self.writer = PgWriter(self.settings, connect=self.connect, sleep=lambda _: None)
        self.writer.ensure_schema()
        self.writer._run(lambda cur: cur.execute(
            "TRUNCATE news_article, stream_error, user_event RESTART IDENTITY"))

    def tearDown(self):
        self.writer.close()

    def row(self, url):
        def work(cursor):
            cursor.execute(
                "SELECT title, content, category, keywords::text, enrich_status, enrich_attempts, "
                "seen_count, sources, collected_at, last_seen_at, updated_at, embedding_model, "
                "vector_dims(embedding), article_id FROM news_article WHERE url = %s", (url,))
            found = cursor.fetchone()
            keys = ("title", "content", "category", "keywords", "enrich_status", "enrich_attempts",
                    "seen_count", "sources", "collected_at", "last_seen_at", "updated_at",
                    "embedding_model", "dims", "article_id")
            return dict(zip(keys, found)) if found else None
        return self.writer._run(work)

    def count(self, table):
        def work(cursor):
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            return cursor.fetchone()[0]
        return self.writer._run(work)

    def test_schema_is_applied_once(self):
        self.assertFalse(self.writer.ensure_schema())  # 이미 준비됨 → 다시 실행하지 않음

    def test_insert_stores_all_processed_fields(self):
        item = article()
        self.assertEqual(self.writer.write_article(item, enrichment()), "inserted")
        row = self.row(item["url"])
        self.assertEqual((row["category"], row["keywords"], row["enrich_status"], row["dims"]),
                         ("경제", '["수출", "금리"]', "gms", DIM))
        self.assertEqual(row["article_id"], item["article_id"])
        self.assertEqual(row["sources"], ["경향신문"])
        self.assertEqual(row["seen_count"], 1)

    def test_repeated_input_does_not_add_rows(self):
        item = article()
        self.writer.write_article(item, enrichment())
        again = article(collected=T0 + timedelta(minutes=5))
        self.assertEqual(self.writer.write_article(again, enrichment()), "unchanged")
        self.assertTrue(self.writer.touch_article(article(collected=T0 + timedelta(minutes=10))))
        row = self.row(item["url"])
        self.assertEqual(self.count("news_article"), 1)
        self.assertEqual(row["seen_count"], 3)
        self.assertEqual(row["collected_at"], T0)                       # 최초 수집 시각 유지
        self.assertEqual(row["last_seen_at"], T0 + timedelta(minutes=10))
        self.assertEqual(row["updated_at"], T0)

    def test_replayed_message_is_not_counted_twice(self):
        item = article()
        self.writer.write_article(item, enrichment())
        self.writer.write_article(item, enrichment())    # 같은 메시지 재처리 (at-least-once)
        self.writer.touch_article(item)
        self.assertEqual(self.row(item["url"])["seen_count"], 1)

    def test_changed_content_updates_existing_row(self):
        self.writer.write_article(article(), enrichment())
        edited = article(title="제목 (정정)", content="정정된 본문", collected=T0 + timedelta(minutes=5))
        self.assertEqual(self.writer.write_article(edited, enrichment(category="사회")), "updated")
        row = self.row(edited["url"])
        self.assertEqual(self.count("news_article"), 1)
        self.assertEqual((row["title"], row["content"], row["category"]),
                         ("제목 (정정)", "정정된 본문", "사회"))
        self.assertEqual(row["updated_at"], T0 + timedelta(minutes=5))
        self.assertEqual(row["collected_at"], T0)
        self.assertEqual(row["seen_count"], 2)

    def test_older_version_arriving_late_is_ignored(self):
        self.writer.write_article(article(content="최신", collected=T0 + timedelta(minutes=10)),
                                  enrichment())
        self.assertEqual(self.writer.write_article(article(content="예전"), enrichment()), "stale")
        self.assertEqual(self.row(article()["url"])["content"], "최신")

    def test_fallback_row_is_upgraded_without_touching_updated_at(self):
        item = article()
        self.writer.write_article(item, enrichment("fallback", 0, "미분류", "local-hash-v1"))
        later = article(collected=T0 + timedelta(minutes=5))
        self.assertEqual(self.writer.write_article(later, enrichment("gms", 1)), "reenriched")
        row = self.row(item["url"])
        self.assertEqual((row["enrich_status"], row["category"], row["embedding_model"]),
                         ("gms", "경제", "text-embedding-3-small"))
        self.assertEqual(row["updated_at"], T0)
        self.assertEqual(row["seen_count"], 2)

    def test_completed_row_is_not_downgraded(self):
        item = article()
        self.writer.write_article(item, enrichment("gms", 1))
        self.assertEqual(self.writer.write_article(item, enrichment("fallback", 0, "미분류")), "unchanged")
        self.assertEqual(self.row(item["url"])["category"], "경제")

    def test_other_source_is_merged_into_same_row(self):
        self.writer.write_article(article(), enrichment())
        self.writer.touch_article(article(collected=T0 + timedelta(minutes=1), source="BBC News"))
        self.assertEqual(self.row(article()["url"])["sources"], ["경향신문", "BBC News"])
        self.assertEqual(self.count("news_article"), 1)

    def test_touch_returns_false_when_row_is_missing_or_different(self):
        self.assertFalse(self.writer.touch_article(article()))
        self.writer.write_article(article(), enrichment())
        self.assertFalse(self.writer.touch_article(article(content="다른 내용")))

    def test_round1_row_gets_enriched_in_place(self):
        item = article()
        def seed(cursor):
            cursor.execute(
                "INSERT INTO news_article (title, writer, collected_at, source, category, content, "
                "url, sources, last_seen_at, updated_at) VALUES (%s, '미상', %s, %s, '미분류', %s, %s, "
                "ARRAY[%s], %s, %s)",
                (item["title"], T0, item["source"], item["content"], item["url"], item["source"],
                 T0, T0))
        self.writer._run(seed)
        self.assertIsNone(self.writer.lookup_state(item["url"]))   # 해시가 없으면 상태 없음으로 본다
        later = article(collected=T0 + timedelta(minutes=5))
        self.assertEqual(self.writer.write_article(later, enrichment()), "reenriched")
        row = self.row(item["url"])
        self.assertEqual((row["enrich_status"], row["dims"], row["updated_at"]), ("gms", DIM, T0))
        self.assertEqual(self.count("news_article"), 1)

    def test_lookup_state_matches_stored_row(self):
        item = article()
        self.writer.write_article(item, enrichment("fallback", 2))
        self.assertEqual(self.writer.lookup_state(item["url"]),
                         UrlState(item["content_hash"], "fallback", 2, "2026-11-13T01:00:00Z"))
        self.assertIsNone(self.writer.lookup_state("https://example.com/none"))

    def test_value_rejected_by_database_becomes_sink_data_error(self):
        with self.assertRaises(SinkDataError):
            self.writer.write_article(article(title="NUL\x00문자"), enrichment())
        bad = enrichment()
        bad["embedding"] = [0.1, 0.2]                                  # 차원 불일치
        with self.assertRaises(SinkDataError):
            self.writer.write_article(article(), bad)
        self.assertEqual(self.writer.write_article(article(), enrichment()), "inserted")  # 이후 정상 동작

    def test_error_log_counts_repeats_instead_of_adding_rows(self):
        error = {"topic": "news-articles", "stage": "parse", "error_code": "JSON_PARSE_ERROR",
                 "error_message": "JSON 파싱 실패", "payload_hash": "a" * 64, "raw_payload": "oops"}
        self.writer.write_error(error)
        self.writer.write_error(error)
        self.writer.write_error({**error, "topic": "user-events"})
        self.assertEqual(self.count("stream_error"), 2)
        def work(cursor):
            cursor.execute("SELECT seen_count FROM stream_error WHERE topic = 'news-articles'")
            return cursor.fetchone()[0]
        self.assertEqual(self.writer._run(work), 2)

    def test_event_is_stored_once_per_event_id(self):
        event = {"event_id": "evt-1", "user_id": "user-001", "event_type": "view",
                 "article_id": "b" * 64, "article_url": "https://example.com/sink/1",
                 "occurred_at": iso(T0), "properties": {"dwell_seconds": 12}}
        self.assertEqual(self.writer.write_event(event), "inserted")
        self.assertEqual(self.writer.write_event(event), "duplicate")
        self.assertEqual(self.writer.write_event({**event, "event_id": "evt-2", "article_id": None,
                                                  "article_url": None, "event_type": "search"}),
                         "inserted")
        self.assertEqual(self.count("user_event"), 2)

    def test_reconnects_after_connection_loss(self):
        self.writer.write_article(article(), enrichment())
        self.writer._conn.close()                     # 연결이 끊긴 상황
        self.assertTrue(self.writer.touch_article(article(collected=T0 + timedelta(minutes=1))))


if __name__ == "__main__":
    unittest.main()
