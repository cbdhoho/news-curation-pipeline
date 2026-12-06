"""PostgreSQL Sink (F704): 가공 결과 저장, 중복 방지, 변경 갱신, 오류·이벤트 기록.

기사 식별 기준은 정규화 URL(UNIQUE)이다. 같은 URL이 다시 들어오면 행을 늘리지 않는다.

갱신 정책 (plan_write)
- insert   : 처음 보는 URL
- update   : 내용 해시가 달라짐 → 제목·본문·가공 결과를 최신본으로 덮어쓰고 updated_at 갱신
- reenrich : 내용은 같고 가공 결과만 보강됨(기본값 → GMS, 1회차 행의 첫 가공) → updated_at 유지
- touch    : 내용·가공 모두 그대로 → last_seen_at, seen_count, sources 만 갱신
- stale    : 저장된 것보다 이전에 수집된 다른 내용 → 덮어쓰지 않음 (순서가 뒤바뀐 재처리 보호)

재처리 안전성: Flink는 장애 후 같은 메시지를 다시 보낼 수 있다(at-least-once).
seen_count 는 collected_at 이 저장된 last_seen_at 보다 뒤일 때만 올리므로 같은 메시지가
두 번 저장돼도 값이 달라지지 않는다.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime
from typing import Any, Callable

from .flink_state import STATUS_GMS, UrlState, parse_iso8601, to_iso_utc
from .settings import Settings

LOG = logging.getLogger("consumer.db_sink")
SCHEMA_LOCK_KEY = 7260701  # 여러 Job·서브태스크가 동시에 DDL을 실행하지 않도록 잡는 advisory lock

PLAN_INSERT = "insert"
PLAN_UPDATE = "update"
PLAN_REENRICH = "reenrich"
PLAN_TOUCH = "touch"
PLAN_STALE = "stale"

OUTCOME = {PLAN_INSERT: "inserted", PLAN_UPDATE: "updated", PLAN_REENRICH: "reenriched",
           PLAN_TOUCH: "unchanged", PLAN_STALE: "stale"}


class SinkDataError(Exception):
    """DB가 이 메시지를 받아들이지 못함(자료형·제약 위반 등). 재시도해도 같으므로 오류로 기록한다."""


def plan_write(existing: dict | None, article: dict, collected_at: datetime) -> str:
    """저장된 행과 새로 가공한 기사를 비교해 무엇을 할지 정한다."""
    if existing is None:
        return PLAN_INSERT
    if existing.get("content_hash"):
        same_content = existing["content_hash"].strip() == article["content_hash"]
    else:  # 1회차(직접 저장)로 들어온 행: 해시가 없으므로 제목·본문으로 비교한다
        same_content = (existing.get("title") == article["title"]
                        and existing.get("content") == article["content"])
    if same_content:
        if existing.get("content_hash") and existing.get("enrich_status") == STATUS_GMS:
            return PLAN_TOUCH  # 이미 GMS 가공이 끝난 행은 재처리로 덮어쓰거나 낮추지 않는다
        return PLAN_REENRICH
    if existing.get("last_seen_at") is not None and collected_at < existing["last_seen_at"]:
        return PLAN_STALE
    return PLAN_UPDATE


def vector_literal(values: list[float]) -> str:
    return "[" + ",".join(f"{value:.8g}" for value in values) + "]"


_INSERT_ARTICLE = """
INSERT INTO news_article
    (article_id, url, title, content, writer, source, sources, source_category, category,
     keywords, embedding, embedding_model, published_at, collected_at, last_seen_at,
     updated_at, processed_at, seen_count, content_hash, enrich_status, enrich_attempts,
     enrich_error)
VALUES
    (%(article_id)s, %(url)s, %(title)s, %(content)s, %(writer)s, %(source)s,
     ARRAY[%(source)s]::TEXT[], %(source_category)s, %(category)s, %(keywords)s::json,
     %(embedding)s::vector, %(embedding_model)s, %(published_at)s, %(collected_at)s,
     %(collected_at)s, %(collected_at)s, NOW(), 1, %(content_hash)s, %(enrich_status)s,
     %(enrich_attempts)s, %(enrich_error)s)
ON CONFLICT (url) DO NOTHING
RETURNING id
"""

_SELECT_FOR_UPDATE = """
SELECT id, title, content, content_hash, enrich_status, last_seen_at, sources
  FROM news_article WHERE url = %s FOR UPDATE
"""

_UPDATE_ARTICLE = """
UPDATE news_article
   SET article_id = %(article_id)s, title = %(title)s, content = %(content)s,
       writer = %(writer)s, source_category = %(source_category)s, category = %(category)s,
       keywords = %(keywords)s::json, embedding = %(embedding)s::vector,
       embedding_model = %(embedding_model)s, published_at = %(published_at)s,
       content_hash = %(content_hash)s, enrich_status = %(enrich_status)s,
       enrich_attempts = %(enrich_attempts)s, enrich_error = %(enrich_error)s,
       sources = %(sources)s,
       last_seen_at = GREATEST(last_seen_at, %(collected_at)s::timestamptz),
       updated_at = CASE WHEN %(content_changed)s THEN %(collected_at)s::timestamptz
                         ELSE updated_at END,
       processed_at = NOW(),
       seen_count = seen_count
                    + CASE WHEN %(collected_at)s::timestamptz > last_seen_at THEN 1 ELSE 0 END
 WHERE id = %(id)s
"""

_TOUCH_ARTICLE = """
UPDATE news_article
   SET last_seen_at = GREATEST(last_seen_at, %(collected_at)s::timestamptz),
       seen_count = seen_count
                    + CASE WHEN %(collected_at)s::timestamptz > last_seen_at THEN 1 ELSE 0 END,
       sources = CASE WHEN %(source)s::text = ANY(sources) THEN sources
                      ELSE ARRAY_APPEND(sources, %(source)s::text) END,
       article_id = COALESCE(article_id, %(article_id)s)
 WHERE url = %(url)s AND content_hash = %(content_hash)s
"""

_UPSERT_ERROR = """
INSERT INTO stream_error (topic, stage, error_code, error_message, payload_hash, raw_payload)
VALUES (%(topic)s, %(stage)s, %(error_code)s, %(error_message)s, %(payload_hash)s, %(raw_payload)s)
ON CONFLICT (topic, stage, error_code, payload_hash)
DO UPDATE SET last_seen_at = NOW(),
              seen_count = stream_error.seen_count + 1,
              error_message = EXCLUDED.error_message
"""

_INSERT_EVENT = """
INSERT INTO user_event (event_id, user_id, event_type, article_id, article_url, occurred_at,
                        properties)
VALUES (%(event_id)s, %(user_id)s, %(event_type)s, %(article_id)s, %(article_url)s,
        %(occurred_at)s, %(properties)s::json)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id
"""

_SCHEMA_READY = """
SELECT to_regclass('stream_error') IS NOT NULL
   AND to_regclass('user_event') IS NOT NULL
   AND EXISTS (SELECT 1 FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'news_article' AND column_name = 'processed_at')
"""


def default_connect(settings: Settings):
    try:
        import psycopg2
    except ImportError as exc:
        raise RuntimeError("DB 드라이버가 없습니다: pip install psycopg2-binary") from exc
    return psycopg2.connect(
        host=settings.pg_host, port=settings.pg_port, dbname=settings.pg_db,
        user=settings.pg_user, password=settings.pg_password, connect_timeout=10,
        application_name="news-stream-consumer")


def _is_connection_error(exc: BaseException) -> bool:
    try:
        import psycopg2
    except ImportError:
        return False
    return isinstance(exc, (psycopg2.OperationalError, psycopg2.InterfaceError))


def _is_data_error(exc: BaseException) -> bool:
    """이 메시지의 값 때문에 난 오류인지. (드라이버가 값을 SQL로 바꾸다 내는 ValueError 포함:
    예) 문자열 안의 NUL 문자)"""
    if isinstance(exc, (ValueError, TypeError)):
        return True
    try:
        import psycopg2
    except ImportError:
        return False
    return isinstance(exc, psycopg2.Error) and not _is_connection_error(exc)


class PgWriter:
    """연결 하나를 유지하며 기사·오류·이벤트를 저장한다. 연결 오류는 다시 연결해 재시도한다."""

    def __init__(self, settings: Settings, connect: Callable[[Settings], Any] | None = None,
                 max_retries: int = 3, sleep: Callable[[float], None] = time.sleep):
        self.settings = settings
        self._connect = connect or default_connect
        self._max_retries = max_retries
        self._sleep = sleep
        self._conn = None

    # ------------------------------------------------------------------ 연결·트랜잭션
    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def _run(self, work: Callable[[Any], Any]) -> Any:
        """work(cursor)를 한 트랜잭션으로 실행한다. 연결 문제면 다시 연결해 처음부터 재시도."""
        attempt = 0
        while True:
            try:
                if self._conn is None or getattr(self._conn, "closed", 0):
                    self._conn = self._connect(self.settings)
                with self._conn:  # 정상 종료 시 COMMIT, 예외 시 ROLLBACK
                    with self._conn.cursor() as cursor:
                        return work(cursor)
            except Exception as exc:
                if _is_data_error(exc):
                    raise SinkDataError(f"{type(exc).__name__}: {str(exc).strip()}"[:900]) from exc
                if not _is_connection_error(exc):
                    raise
                self.close()
                if attempt >= self._max_retries:
                    LOG.error("PostgreSQL 연결 재시도 한도 초과: %s", exc)
                    raise
                delay = min(2 ** attempt, 10)
                attempt += 1
                LOG.warning("PostgreSQL 연결 오류, %d/%d차 재시도 (%s초 후): %s",
                            attempt, self._max_retries, delay, str(exc).strip())
                self._sleep(delay)

    # ------------------------------------------------------------------ 스키마
    def ensure_schema(self) -> bool:
        """기존 볼륨(1회차 스키마)에도 7회차 컬럼·테이블을 준비한다. 적용했으면 True."""
        if not self.settings.schema_sql:
            return False

        def work(cursor) -> bool:
            cursor.execute(_SCHEMA_READY)
            if cursor.fetchone()[0]:
                return False
            cursor.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK_KEY,))
            cursor.execute(_SCHEMA_READY)  # 락을 기다리는 동안 다른 작업자가 끝냈을 수 있다
            if cursor.fetchone()[0]:
                return False
            cursor.execute(self.settings.schema_sql)
            return True

        applied = self._run(work)
        if applied:
            LOG.info("PostgreSQL 스키마를 7회차 구조로 준비했습니다")
        return applied

    # ------------------------------------------------------------------ 기사
    def lookup_state(self, url: str) -> UrlState | None:
        """Flink 상태가 비어 있을 때(Job 재시작 직후 등) DB에 저장된 상태를 읽어 온다."""
        def work(cursor):
            cursor.execute("SELECT content_hash, enrich_status, enrich_attempts, last_seen_at "
                           "FROM news_article WHERE url = %s", (url,))
            return cursor.fetchone()

        row = self._run(work)
        if not row or not row[0]:
            return None
        return UrlState(row[0].strip(), row[1], int(row[2]),
                        to_iso_utc(row[3]) if row[3] is not None else None)

    def write_article(self, article: dict, enrichment: dict) -> str:
        """가공된 기사 한 건을 저장하고 결과(inserted/updated/reenriched/unchanged/stale)를 돌려준다."""
        collected_at = parse_iso8601(article["collected_at"])
        params = {
            **{key: article[key] for key in ("article_id", "url", "title", "content", "writer",
                                             "source", "source_category", "published_at",
                                             "collected_at", "content_hash")},
            "category": enrichment["category"],
            "keywords": json.dumps(enrichment["keywords"], ensure_ascii=False),
            "embedding": vector_literal(enrichment["embedding"]),
            "embedding_model": enrichment["embedding_model"],
            "enrich_status": enrichment["enrich_status"],
            "enrich_attempts": enrichment["enrich_attempts"],
            "enrich_error": enrichment.get("enrich_error"),
        }

        def work(cursor) -> str:
            cursor.execute(_INSERT_ARTICLE, params)
            if cursor.fetchone() is not None:
                return PLAN_INSERT
            cursor.execute(_SELECT_FOR_UPDATE, (article["url"],))
            row = cursor.fetchone()
            if row is None:
                raise RuntimeError(f"중복 확인 중 기사가 사라졌습니다: {article['url']}")
            existing = dict(zip(("id", "title", "content", "content_hash", "enrich_status",
                                 "last_seen_at", "sources"), row))
            plan = plan_write(existing, article, collected_at)
            if plan in (PLAN_UPDATE, PLAN_REENRICH):
                sources = list(existing["sources"] or [])
                if article["source"] not in sources:
                    sources.append(article["source"])
                cursor.execute(_UPDATE_ARTICLE, {**params, "id": existing["id"],
                                                 "sources": sources,
                                                 "content_changed": plan == PLAN_UPDATE})
            elif plan == PLAN_TOUCH:
                cursor.execute(_TOUCH_ARTICLE, params)
            return plan

        return OUTCOME[self._run(work)]

    def touch_article(self, article: dict) -> bool:
        """내용이 그대로인 기사의 확인 시각만 갱신한다. 대상 행이 없으면 False."""
        def work(cursor) -> bool:
            cursor.execute(_TOUCH_ARTICLE, {key: article[key] for key in (
                "collected_at", "source", "article_id", "url", "content_hash")})
            return cursor.rowcount > 0

        return self._run(work)

    # ------------------------------------------------------------------ 오류·이벤트
    def write_error(self, error: dict) -> None:
        self._run(lambda cursor: cursor.execute(_UPSERT_ERROR, error))

    def write_event(self, event: dict) -> str:
        params = {**event, "properties": json.dumps(event.get("properties") or {},
                                                    ensure_ascii=False)}

        def work(cursor) -> str:
            cursor.execute(_INSERT_EVENT, params)
            return "inserted" if cursor.fetchone() is not None else "duplicate"

        return self._run(work)
