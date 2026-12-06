"""저장된 추천 결과 검증 (F904). Airflow 갱신 뒤에 실행하거나 수동으로 실행한다.

    python verify_related_news.py --batch-id <Airflow run_id 또는 refresh-...>
    python verify_related_news.py --as-of "2026-12-04 09:00"
    python verify_related_news.py                      # 가장 최근 평가 시각

검사 항목
  1. 자기 자신을 추천하지 않음
  2. 평가 시각 이후 발행·수집된 기사가 없음
  3. 기준 기사와 임베딩 모델이 같은 기사만 추천 (GMS ↔ local-hash-v1 섞임 없음)
  4. 같은 기준 기사 안에서 추천 기사 중복 없음
  5. 순위가 1부터 빈칸 없이 이어짐
  6. 순위가 높을수록 종합 점수가 같거나 큼
  7. 기사별 추천 수가 상위 N 이하
  8. 실행 이력(ok/empty)과 저장된 행 수가 일치 (빈 결과는 0행)
  9. 기준 기사와 같은 제목의 기사가 없음
  + 상태별 집계, 실패 기사의 기존 결과 유지 여부
종료 코드: 0 모두 통과 / 1 실패 항목 있음
"""
from __future__ import annotations

import argparse
import sys

import rec_db
import recommender as rec


def resolve_evaluations(conn, batch_id, as_of) -> list:
    with conn.cursor() as cur:
        if batch_id:
            cur.execute("SELECT DISTINCT evaluated_at FROM related_news_runs WHERE batch_id = %s", (batch_id,))
        elif as_of:
            return [as_of]
        else:
            cur.execute("SELECT max(evaluated_at) FROM related_news_runs WHERE status IN ('ok', 'empty')")
        return [row[0] for row in cur.fetchall() if row[0] is not None]


CHECKS = {
    "자기 자신 추천 없음": """
        SELECT count(*) FROM related_news
        WHERE evaluated_at = ANY(%(evals)s) AND base_article_id = related_article_id""",
    "평가 시각 이후 기사 없음": f"""
        SELECT count(*) FROM related_news r JOIN {rec.INPUT_VIEW} a ON a.article_id = r.related_article_id
        WHERE r.evaluated_at = ANY(%(evals)s)
          AND (a.published_at > r.evaluated_at OR a.collected_at > r.evaluated_at)""",
    "임베딩 모델 일치": f"""
        SELECT count(*) FROM related_news r
        JOIN {rec.INPUT_VIEW} b ON b.article_id = r.base_article_id
        JOIN {rec.INPUT_VIEW} a ON a.article_id = r.related_article_id
        WHERE r.evaluated_at = ANY(%(evals)s) AND a.embedding_model IS DISTINCT FROM b.embedding_model""",
    "추천 기사 중복 없음": """
        SELECT count(*) FROM (
            SELECT 1 FROM related_news WHERE evaluated_at = ANY(%(evals)s)
            GROUP BY base_article_id, evaluated_at, related_article_id HAVING count(*) > 1) d""",
    "순위 연속 (1..k)": """
        SELECT count(*) FROM (
            SELECT 1 FROM related_news WHERE evaluated_at = ANY(%(evals)s)
            GROUP BY base_article_id, evaluated_at
            HAVING min(rank) <> 1 OR max(rank) <> count(*)) d""",
    "순위별 점수 내림차순": """
        SELECT count(*) FROM (
            SELECT total_score,
                   lag(total_score) OVER (PARTITION BY base_article_id, evaluated_at ORDER BY rank) AS prev
            FROM related_news WHERE evaluated_at = ANY(%(evals)s)) d
        WHERE prev IS NOT NULL AND total_score > prev + 1e-9""",
    "상위 N 이하": """
        SELECT count(*) FROM (
            SELECT r.base_article_id, r.evaluated_at, count(*) AS n, max((u.params->>'top_n')::int) AS top_n
            FROM related_news r JOIN related_news_runs u ON u.run_id = r.run_id
            WHERE r.evaluated_at = ANY(%(evals)s)
            GROUP BY r.base_article_id, r.evaluated_at) d
        WHERE n > top_n""",
    "실행 이력과 저장 행 수 일치": """
        WITH last_success AS (
            SELECT DISTINCT ON (base_article_id, evaluated_at) base_article_id, evaluated_at, status, result_count
            FROM related_news_runs
            WHERE evaluated_at = ANY(%(evals)s) AND status IN ('ok', 'empty') AND base_article_id IS NOT NULL
            ORDER BY base_article_id, evaluated_at, run_id DESC
        )
        SELECT count(*) FROM last_success l
        LEFT JOIN LATERAL (
            SELECT count(*) AS n FROM related_news r
            WHERE r.base_article_id = l.base_article_id AND r.evaluated_at = l.evaluated_at) c ON true
        WHERE (l.status = 'empty' AND c.n <> 0) OR (l.status = 'ok' AND c.n <> l.result_count)""",
}


def same_title_violations(conn, evals) -> int:
    with rec_db.dict_cursor(conn) as cur:
        cur.execute(
            f"""
            SELECT b.title AS base_title, a.title AS related_title
            FROM related_news r
            JOIN {rec.INPUT_VIEW} b ON b.article_id = r.base_article_id
            JOIN {rec.INPUT_VIEW} a ON a.article_id = r.related_article_id
            WHERE r.evaluated_at = ANY(%(evals)s)
            """,
            {"evals": evals},
        )
        return sum(
            1 for row in cur.fetchall()
            if rec.normalize_title(row["base_title"]) == rec.normalize_title(row["related_title"])
        )


def status_summary(conn, evals, batch_id):
    run_filter = "batch_id = %(batch)s" if batch_id else "evaluated_at = ANY(%(evals)s)"
    failed_filter = "f.batch_id = %(batch)s" if batch_id else "f.evaluated_at = ANY(%(evals)s)"
    with rec_db.dict_cursor(conn) as cur:
        cur.execute(
            f"""
            SELECT status, coalesce(error_code, '') AS code, count(*) AS n
            FROM related_news_runs WHERE {run_filter}
            GROUP BY 1, 2 ORDER BY 1, 2
            """,
            {"batch": batch_id, "evals": evals},
        )
        counts = cur.fetchall()
        # 갱신에 실패한 기사가 이전에 성공한 결과로 계속 서비스되는지 (기존 결과 유지)
        cur.execute(
            f"""
            SELECT f.base_article_id,
                   (SELECT count(*) FROM related_news_current c
                    WHERE c.base_article_id = f.base_article_id) AS current_rows,
                   EXISTS (SELECT 1 FROM related_news_runs s
                           WHERE s.base_article_id = f.base_article_id AND s.status IN ('ok', 'empty')
                             AND s.run_id < f.run_id) AS had_success
            FROM related_news_runs f
            WHERE f.status = 'failed' AND f.base_article_id IS NOT NULL AND {failed_filter}
            """,
            {"batch": batch_id, "evals": evals},
        )
        failed = cur.fetchall()
    return counts, failed


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="추천 결과 검증")
    parser.add_argument("--batch-id", help="검증할 갱신 묶음 ID")
    parser.add_argument("--as-of", help="검증할 평가 시각")
    args = parser.parse_args(argv)

    conn = rec_db.connect()
    try:
        evals = resolve_evaluations(conn, args.batch_id, rec_db.parse_as_of(args.as_of) if args.as_of else None)
        if not evals:
            print("검증할 평가 결과가 없습니다.")
            return 1
        print("[검증 대상 평가 시각]", ", ".join(e.isoformat() for e in evals))

        failed_checks = 0
        with conn.cursor() as cur:
            for name, query in CHECKS.items():
                cur.execute(query, {"evals": evals})
                violations = cur.fetchone()[0]
                failed_checks += violations > 0
                print(f"  [{'통과' if violations == 0 else '실패'}] {name}" + (f" (위반 {violations}건)" if violations else ""))
        violations = same_title_violations(conn, evals)
        failed_checks += violations > 0
        print(f"  [{'통과' if violations == 0 else '실패'}] 기준 기사와 같은 제목 없음"
              + (f" (위반 {violations}건)" if violations else ""))

        counts, failed = status_summary(conn, evals, args.batch_id)
        print("[실행 상태]")
        for row in counts:
            code = f" ({row['code']})" if row["code"] else ""
            print(f"  {row['status']}{code}: {row['n']}건")
        if failed:
            print(f"[갱신 실패 기사] {len(failed)}건")
            for f in failed[:10]:
                state = (f"이전 성공 결과 {f['current_rows']}건으로 계속 서비스" if f["had_success"]
                         else "이전에 성공한 결과 없음")
                print(f"  기사 {rec_db.short_id(f['base_article_id'])}: {state}")
        print("결과:", "모두 통과" if failed_checks == 0 else f"실패 항목 {failed_checks}개")
        return 0 if failed_checks == 0 else 1
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
