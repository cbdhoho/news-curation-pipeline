"""실제 PostgreSQL에서 INSERT→반복 실행→수정→다중 출처 동작을 롤백 검증."""
from __future__ import annotations

import argparse
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .config import ROOT, load_env_file
from .repository import ensure_schema, get_connection, save_article
from .rss import Article


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="실제 PostgreSQL 연동 검증 (데이터는 롤백)")
    parser.add_argument("--output", type=Path, help="검증 성공/실패 JSON 보관 위치")
    args = parser.parse_args(argv)
    load_env_file()
    now = datetime.now(timezone.utc)
    url = f"https://example.com/integration-check/{uuid.uuid4()}"
    report = {"test_url": url, "checked_at": now.isoformat(), "checks": {}}
    conn = None
    success = False
    try:
        conn = get_connection()
        ensure_schema(conn)
        article = Article(title="통합 검증", content="최초 기사 내용", writer="검증자",
                          published_at=None, source="검증A", category="테스트",
                          url=url, collected_at=now)
        with conn.cursor() as cursor:
            first = save_article(cursor, article)
            second = save_article(cursor, article)
            from dataclasses import replace
            third = save_article(cursor, replace(article, content="변경된 기사 내용"))
            fourth = save_article(cursor, replace(article, content="변경된 기사 내용", source="검증B"))
            cursor.execute("SELECT COUNT(*) FROM news_article WHERE url=%s", (url,))
            count = cursor.fetchone()[0]
            cursor.execute("SELECT content, sources, seen_count FROM news_article WHERE url=%s", (url,))
            content, sources, seen_count = cursor.fetchone()
            report["checks"] = {
                "first_insert": first == "inserted",
                "repeat_unchanged": second == "unchanged",
                "changed_article_updated": third == "updated",
                "another_source_merged": fourth == "updated" and set(sources) == {"검증A", "검증B"},
                "duplicate_count_stays_one": count == 1,
                "content_is_latest": content == "변경된 기사 내용",
                "seen_count_increments": seen_count == 4,
            }
        success = all(report["checks"].values())
        report["result"] = "PASS" if success else "FAIL"
    except Exception as exc:
        report["result"] = "ERROR"
        report["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        # 통합 검증 기사는 정상이어도 항상 롤백 (실서비스 데이터 오염 방지).
        if conn:
            try:
                conn.rollback()
            finally:
                conn.close()
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if args.output:
        path = args.output if args.output.is_absolute() else ROOT / args.output
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return 0 if success else 1


if __name__ == "__main__":
    raise SystemExit(main())
