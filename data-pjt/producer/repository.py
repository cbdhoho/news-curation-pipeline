"""PostgreSQL 연동: idempotent URL 저장 및 변경 감지와 실행 이력."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from .config import ROOT
from .rss import Article

WriteResult = Literal["inserted", "updated", "unchanged"]


def get_connection():
    # 오프라인 단위 테스트는 DB 클라이언트 설치 없이도 실행 가능.
    try:
        import psycopg2
    except ImportError as exc:
        raise RuntimeError("DB 드라이버가 없습니다: python -m pip install -r requirements.txt") from exc
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "news"),
        user=os.environ.get("POSTGRES_USER", "newsuser"),
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )


def ensure_schema(conn) -> None:
    """신규/기존 제공 예제의 news_article 구조를 안전하게 준비."""
    sql = (ROOT / "postgres" / "init.sql").read_text(encoding="utf-8")
    with conn:
        with conn.cursor() as cursor:
            cursor.execute(sql)


def save_article(cursor, item: Article) -> WriteResult:
    """같은 URL: 기존 행 유지, 변경 필드 갱신, 출처 추가, 본문 변경 없으면 상태 unchanged."""
    params = {
        "title": item.title, "writer": item.writer,
        "published_at": item.published_at, "collected_at": item.collected_at,
        "source": item.source, "category": item.category,
        "content": item.content, "url": item.url,
    }
    cursor.execute(
        """
        INSERT INTO news_article
            (title, writer, published_at, collected_at, source, category,
             content, url, sources, last_seen_at, updated_at, seen_count)
        VALUES
            (%(title)s, %(writer)s, %(published_at)s, %(collected_at)s,
             %(source)s, %(category)s, %(content)s, %(url)s,
             ARRAY[%(source)s]::TEXT[], %(collected_at)s, %(collected_at)s, 1)
        ON CONFLICT (url) DO NOTHING
        RETURNING id
        """, params,
    )
    if cursor.fetchone() is not None:
        return "inserted"

    # 잠금으로 동일 URL 동시 수집 시 유실 없이 순차 갱신.
    cursor.execute(
        """SELECT id, title, writer, published_at, category, content, sources
           FROM news_article WHERE url = %s FOR UPDATE""", (item.url,),
    )
    previous = cursor.fetchone()
    if previous is None:
        # 서로 다른 worker가 동시에 동일 URL을 처음 저장한 경우, 상위 회차에서 재시도.
        raise RuntimeError(f"중복 확인 중 기사가 사라졌습니다: {item.url}")
    article_id, title, writer, published, category, content, sources = previous
    sources = list(sources or [])
    new_sources = sources if item.source in sources else sources + [item.source]
    changed = (
        (title, writer, published, category, content) !=
        (item.title, item.writer, item.published_at, item.category, item.content)
        or len(new_sources) != len(sources)
    )
    if changed:
        cursor.execute(
            """
            UPDATE news_article
               SET title = %(title)s, writer = %(writer)s,
                   published_at = %(published_at)s, category = %(category)s,
                   content = %(content)s, sources = %(sources)s,
                   last_seen_at = %(collected_at)s,
                   updated_at = %(collected_at)s,
                   seen_count = seen_count + 1
             WHERE id = %(id)s
            """,
            {**params, "sources": new_sources, "id": article_id},
        )
        return "updated"
    cursor.execute(
        """UPDATE news_article SET last_seen_at = %s,
                  seen_count = seen_count + 1 WHERE id = %s""",
        (item.collected_at, article_id),
    )
    return "unchanged"


def save_run(cursor, result: dict) -> None:
    cursor.execute(
        """
        INSERT INTO collection_run
           (source, feed_url, started_at, finished_at, fetched_count,
            inserted_count, updated_count, unchanged_count, skipped_count,
            failed_count, status, error_message)
        VALUES (%(source)s, %(feed_url)s, %(started_at)s, %(finished_at)s,
                %(fetched_count)s, %(inserted_count)s, %(updated_count)s,
                %(unchanged_count)s, %(skipped_count)s, %(failed_count)s,
                %(status)s, %(error_message)s)
        """, result,
    )
