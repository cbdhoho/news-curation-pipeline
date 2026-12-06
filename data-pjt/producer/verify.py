"""SQL 검증 결과를 화면과 JSON 파일로 제공한다 (실제 PostgreSQL 조회)."""
from __future__ import annotations

import argparse
import json
from datetime import date, datetime
from pathlib import Path

from .config import ROOT, load_env_file
from .repository import get_connection

QUERIES = {
    "article_count": "SELECT COUNT(*) FROM news_article",
    "duplicate_url_groups": "SELECT COUNT(*) FROM (SELECT url FROM news_article GROUP BY url HAVING COUNT(*) > 1) AS duplicates",
    "missing_required_rows": "SELECT COUNT(*) FROM news_article WHERE TRIM(title) = '' OR TRIM(content) = '' OR TRIM(url) = '' OR TRIM(source) = '' OR collected_at IS NULL",
    "run_count": "SELECT COUNT(*) FROM collection_run",
    "latest_articles": "SELECT id, source, title, url, published_at, collected_at, last_seen_at, seen_count, sources FROM news_article ORDER BY last_seen_at DESC LIMIT 5",
    "source_counts": "SELECT src.name, COUNT(*) FROM news_article CROSS JOIN LATERAL UNNEST(sources) AS src(name) GROUP BY src.name ORDER BY src.name",
    "latest_runs": "SELECT source, status, fetched_count, inserted_count, updated_count, unchanged_count, skipped_count, failed_count, started_at, error_message FROM collection_run ORDER BY id DESC LIMIT 10",
    "multi_source_articles": "SELECT COUNT(*) FROM news_article WHERE CARDINALITY(sources) >= 2",
}


def serialize(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def main(argv=None):
    parser = argparse.ArgumentParser(description="PostgreSQL 데이터/중복/수집 이력 검사")
    parser.add_argument("--output", type=Path,
                        help="실제 조회 결과를 JSON으로 저장 (예: artifacts/verification.json)")
    parser.add_argument("--strict", action="store_true", help="기사가 0건이거나 오류가 있으면 실패 코드 반환")
    args = parser.parse_args(argv)
    load_env_file()
    try:
        conn = get_connection()
        try:
            with conn.cursor() as cursor:
                report = {}
                for label, sql in QUERIES.items():
                    cursor.execute(sql)
                    rows = cursor.fetchall()
                    report[label] = rows[0][0] if label in {
                        "article_count", "duplicate_url_groups", "missing_required_rows",
                        "run_count", "multi_source_articles",
                    } else rows
        finally:
            conn.close()
    except Exception as exc:
        print(f"DB 검증 불가: {type(exc).__name__}: {exc}")
        return 1
    text = json.dumps(report, ensure_ascii=False, indent=2, default=serialize)
    print(text)
    if args.output:
        output_path = args.output if args.output.is_absolute() else ROOT / args.output
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(text + "\n", encoding="utf-8")
        print(f"검증 결과 저장: {output_path}")
    if args.strict and (report["article_count"] == 0 or report["run_count"] == 0
                        or report["duplicate_url_groups"] > 0 or report["missing_required_rows"] > 0):
        print("필수 검증 기준 미충족")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
