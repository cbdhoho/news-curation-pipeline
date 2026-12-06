"""추천 결과 정기 갱신 (최초 설정 이후에는 이 스크립트만 주기적으로 실행).

    python refresh_related_news.py                               # 현재 시각 기준, 최근 7일 발행 기사
    python refresh_related_news.py --as-of "2026-12-04 09:00"    # 평가 시각 고정 (같은 시각 재실행 확인용)
    python refresh_related_news.py --window-days 0               # 전체 기사
    python refresh_related_news.py --article-id <article_id> --article-id <article_id>

정책
  - 한 번의 갱신에서 모든 기사는 같은 평가 시각을 쓴다 (F901 평가 시각 고정).
  - 기사마다 트랜잭션을 따로 잡는다. 같은 평가 시각의 결과는 통째로 교체되므로 재실행해도 중복이 없다.
  - 갱신 중 오류가 나면 그 기사만 롤백되고 기존 결과가 유지된다. 실행 이력에 failed로 남는다.
  - 입력 오류(임베딩 결측 등)는 input_error로, 후보 0건은 empty로 기록한다.
  - 실패 비율이 REC_MAX_FAILURE_RATIO(기본 0.2)를 넘으면 종료 코드 1 (Airflow 태스크 실패).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter

import rec_config as cfg
import rec_db
import recommender as rec
from rec_config import RecParams


def select_base_articles(conn, as_of, window_days: int, article_ids=None) -> list:
    if article_ids:
        return [rec.coerce_article_id(conn, a) if isinstance(a, str) else a for a in article_ids]
    query = f"""
        SELECT article_id FROM {rec.INPUT_VIEW}
        WHERE published_at <= %(as_of)s AND collected_at <= %(as_of)s
    """
    if window_days > 0:
        query += " AND published_at >= %(as_of)s - make_interval(days => %(days)s)"
    query += " ORDER BY published_at DESC, article_id"
    with conn.cursor() as cur:
        cur.execute(query, {"as_of": as_of, "days": window_days})
        return [row[0] for row in cur.fetchall()]


def prune_history(conn, keep_evaluations: int, runs_retention_days: int) -> tuple[int, int]:
    """기사별로 최근 평가 결과 몇 벌만 남기고, 오래된 실행 이력을 지운다.

    서비스가 쓰는 '마지막 성공 결과'와 그 실행 이력은 지우지 않는다.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            DELETE FROM related_news r
            USING (
                SELECT base_article_id, evaluated_at,
                       dense_rank() OVER (PARTITION BY base_article_id ORDER BY evaluated_at DESC) AS rk
                FROM (SELECT DISTINCT base_article_id, evaluated_at FROM related_news) d
            ) old
            WHERE r.base_article_id = old.base_article_id
              AND r.evaluated_at = old.evaluated_at
              AND old.rk > %s
            """,
            (keep_evaluations,),
        )
        deleted_rows = cur.rowcount
        cur.execute(
            """
            DELETE FROM related_news_runs
            WHERE started_at < now() - make_interval(days => %s)
              AND run_id NOT IN (
                  SELECT DISTINCT ON (base_article_id) run_id
                  FROM related_news_runs
                  WHERE status IN ('ok', 'empty') AND base_article_id IS NOT NULL
                  ORDER BY base_article_id, evaluated_at DESC, run_id DESC
              )
            """,
            (runs_retention_days,),
        )
        deleted_runs = cur.rowcount
    return deleted_rows, deleted_runs


def refresh(conn, as_of, params: RecParams, batch_id: str, window_days: int,
            article_ids=None, simulate_failure=()) -> dict:
    ids = select_base_articles(conn, as_of, window_days, article_ids)
    conn.rollback()
    status = Counter()
    rows_saved = 0
    input_errors, failures = [], []
    started = time.monotonic()

    for base_id in ids:
        started_at = rec_db.utcnow()
        try:
            result = rec.recommend(conn, base_id, as_of, params)
        except rec.RecommendationInputError as err:
            conn.rollback()
            with conn:
                rec.record_run(conn, batch_id=batch_id, requested_id=base_id, base_id=base_id,
                               evaluated_at=as_of, status="input_error", error_code=err.code,
                               error_message=err.message, params=params, started_at=started_at)
            status["input_error"] += 1
            input_errors.append(f"{rec_db.short_id(base_id)}({err.code})")
            continue
        except Exception as err:  # 계산 중 예기치 못한 오류
            conn.rollback()
            _record_failure(conn, batch_id, base_id, as_of, params, started_at, "compute_failed", err)
            status["failed"] += 1
            failures.append(f"{rec_db.short_id(base_id)}({type(err).__name__}: {err})")
            continue

        try:
            with conn:  # 성공하면 커밋, 예외가 나면 롤백 → 기존 결과 유지
                rec.save_result(conn, result, batch_id, started_at)
                if str(base_id) in simulate_failure:
                    raise RuntimeError("검증용 갱신 실패 (--simulate-failure)")
            status[result.status] += 1
            rows_saved += len(result.items)
        except Exception as err:
            _record_failure(conn, batch_id, base_id, as_of, params, started_at, "save_failed", err)
            status["failed"] += 1
            failures.append(f"{rec_db.short_id(base_id)}({type(err).__name__}: {err})")

    with conn:
        pruned_rows, pruned_runs = prune_history(conn, cfg.KEEP_EVALUATIONS, cfg.RUNS_RETENTION_DAYS)

    return {
        "batch_id": batch_id,
        "evaluated_at": as_of.isoformat(),
        "targets": len(ids),
        "ok": status["ok"],
        "empty": status["empty"],
        "input_error": status["input_error"],
        "failed": status["failed"],
        "rows_saved": rows_saved,
        "pruned_rows": pruned_rows,
        "pruned_runs": pruned_runs,
        "elapsed_sec": round(time.monotonic() - started, 2),
        "input_error_examples": input_errors[:10],
        "failure_examples": failures[:10],
    }


def _record_failure(conn, batch_id, base_id, as_of, params, started_at, code, err):
    conn.rollback()
    with conn:
        rec.record_run(conn, batch_id=batch_id, requested_id=base_id, base_id=base_id,
                       evaluated_at=as_of, status="failed", error_code=code,
                       error_message=f"{type(err).__name__}: {err}"[:2000],
                       params=params, started_at=started_at)


def print_summary(s: dict) -> None:
    print(f"[갱신 요약] batch={s['batch_id']}")
    print(f"  평가 시각   : {s['evaluated_at']}")
    print(f"  대상 기사   : {s['targets']}건 (소요 {s['elapsed_sec']}초)")
    print(f"  결과        : 정상 {s['ok']} / 빈 결과 {s['empty']} / 입력 오류 {s['input_error']} / 실패 {s['failed']}")
    print(f"  저장한 추천 : {s['rows_saved']}행")
    print(f"  이력 정리   : 이전 평가 결과 {s['pruned_rows']}행, 오래된 실행 이력 {s['pruned_runs']}건 삭제")
    if s["input_error_examples"]:
        print(f"  입력 오류 예: {', '.join(s['input_error_examples'])}")
    if s["failure_examples"]:
        print("  실패 예     : " + "; ".join(s["failure_examples"]))
        print("  → 실패한 기사는 이전에 성공한 추천 결과가 그대로 서비스됩니다.")


def missing_objects(conn) -> list:
    """setup_schema.py 가 만드는 테이블·뷰 중 없는 것."""
    names = [rec.INPUT_VIEW, "related_news", "related_news_runs", "related_news_current"]
    with conn.cursor() as cur:
        cur.execute("SELECT name FROM unnest(%s::text[]) AS name WHERE to_regclass(name) IS NULL", (names,))
        missing = [row[0] for row in cur.fetchall()]
    conn.rollback()
    return missing


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="관련 기사 추천 결과 정기 갱신")
    parser.add_argument("--as-of", help="평가 시각 (Airflow: data_interval_end). 비우면 현재 시각(분 단위)")
    parser.add_argument("--batch-id", help="실행 묶음 ID (Airflow: run_id)")
    parser.add_argument("--window-days", type=int, default=cfg.REFRESH_WINDOW_DAYS,
                        help="최근 n일 안에 발행된 기사만 갱신 (0이면 전체)")
    parser.add_argument("--article-id", action="append", help="특정 기사만 갱신 (여러 번 지정 가능)")
    parser.add_argument("--top-n", type=int, help="추천 개수")
    parser.add_argument("--max-failure-ratio", type=float, default=cfg.MAX_FAILURE_RATIO)
    parser.add_argument("--simulate-failure", default="",
                        help="검증용: 쉼표로 구분한 기사 ID의 저장 단계에서 일부러 실패시킨다")
    args = parser.parse_args(argv)

    as_of = rec_db.parse_as_of(args.as_of)
    params = RecParams.from_env(top_n=args.top_n)
    batch_id = args.batch_id or rec.new_batch_id("refresh")
    simulate = {s.strip() for s in args.simulate_failure.split(",") if s.strip()}

    conn = rec_db.connect()
    try:
        missing = missing_objects(conn)
        if missing:
            print(f"추천 테이블·뷰가 없습니다: {', '.join(missing)}. "
                  f"data-pjt/recommendation 에서 python setup_schema.py 를 먼저 한 번 실행하세요.", file=sys.stderr)
            return 2
        summary = refresh(conn, as_of, params, batch_id, args.window_days, args.article_id, simulate)
    finally:
        conn.close()

    print_summary(summary)
    if summary["targets"] and summary["input_error"] / summary["targets"] > 0.5:
        print("  경고: 입력 오류가 절반을 넘습니다. 임베딩이 아직 없는 기사(enrich_status=pending)가 많은지, "
              "입력 뷰의 컬럼 매핑(특히 임베딩)이 맞는지 확인하세요.")
    # Airflow BashOperator는 마지막 줄을 XCom으로 남긴다.
    print("SUMMARY_JSON " + json.dumps(summary, ensure_ascii=False))

    if summary["targets"] and summary["failed"] / summary["targets"] > args.max_failure_ratio:
        print(f"실패 비율이 {args.max_failure_ratio:.0%}를 넘어 작업을 실패로 처리합니다.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
