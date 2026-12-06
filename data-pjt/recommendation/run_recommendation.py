"""기사 하나의 관련 기사를 계산해 명령줄에서 확인한다 (F904).

    python run_recommendation.py --recent 5                  # 최근 기사와 article_id 확인
    python run_recommendation.py --article-id <article_id>
    python run_recommendation.py --article-id <article_id> --as-of "2026-12-04 09:00" --explain
    python run_recommendation.py --article-id <article_id> --as-of "2026-12-04 09:00" --save
    python run_recommendation.py --article-id <article_id> --as-of "2026-12-04 09:00" --compare-db

article_id 는 news_article.article_id (url 의 sha256 64자)다. 표에는 앞 12자만 보인다.
종료 코드: 0 정상·빈 결과 / 2 입력 오류 / 3 DB 결과와 불일치
"""
from __future__ import annotations

import argparse
import json
import sys

import rec_db
import recommender as rec
from rec_config import SCORE_KEYS, RecParams

REASON_LABELS = {
    "same_title": "동일 제목",
    "duplicate_of_base": "기준 기사와 중복",
    "low_relevance": "낮은 관련도",
    "duplicate_title": "후보끼리 제목 중복",
    "invalid_embedding": "유사도 계산 불가",
    "beyond_top_n": "상위 N 밖",
}
SCORE_LABELS = {"semantic": "의미", "keyword": "키워드", "title": "제목",
                "category": "분류", "freshness": "최신성", "proximity": "근접도"}


def _fmt_time(dt):
    return dt.strftime("%Y-%m-%d %H:%M") if dt else "-"


COLUMNS = [("순위", 10, False), ("기사ID", 12, False), ("종합", 6, True)] + \
          [(None, 6, True)] * len(SCORE_KEYS) + [("후보군", 16, False), ("발행시각", 16, False)]


def _line(values) -> str:
    return "  ".join(rec_db.pad(v, w, r) for v, (_, w, r) in zip(values, COLUMNS))


def _row(item, rank_label):
    a = item.article
    values = [rank_label, rec_db.short_id(a.article_id), f"{item.total:.3f}"]
    values += [f"{item.scores[k]:.3f}" for k in SCORE_KEYS]
    values += [",".join(item.candidate.pools), _fmt_time(a.published_at)]
    return _line(values) + "  " + a.title


def print_result(result: rec.RecommendationResult, explain: bool) -> None:
    b = result.base
    p = result.params
    print(f"[기준 기사] {b.article_id}  {b.title}")
    print(f"  분류 {', '.join(sorted(b.category)) or '-'} | 키워드 {', '.join(sorted(b.keywords)) or '-'} | "
          f"발행 {_fmt_time(b.published_at)} | 임베딩 {b.embedding_model or '-'}")
    print(f"[평가 시각] {result.evaluated_at.isoformat()}")
    print(f"[후보] 의미 상위 {p.semantic_k}개 + 최근 {p.recent_days}일 최신 {p.recent_k}개 → "
          f"합집합 {result.candidate_count}건 → 추천 {len(result.items)}건 (상위 {p.top_n}개 기준)")
    weights = ", ".join(f"{SCORE_LABELS[k]} {p.weights[k]:.2f}" for k in SCORE_KEYS)
    print(f"[가중치] {weights}")
    header = ["순위", "기사ID", "종합"] + [SCORE_LABELS[k] for k in SCORE_KEYS] + ["후보군", "발행시각"]
    print("\n" + _line(header) + "  제목")
    if not result.items:
        print("  (빈 결과: 기준을 통과한 후보가 없습니다)")
    for item in result.items:
        print(_row(item, str(item.rank)))

    counts = ", ".join(f"{REASON_LABELS.get(k, k)} {v}" for k, v in sorted(result.excluded.items())) or "없음"
    print(f"\n[제외] {counts}")
    if result.prefilter:
        pf = result.prefilter
        print(f"[후보 조회 전 제외(전체 기사 기준)] 평가 시각 이후 {pf['future_article']}, "
              f"임베딩 없음 {pf['no_embedding']}, 영벡터 {pf['zero_embedding']}, 차원 불일치 {pf['other_dims']}, "
              f"다른 임베딩 모델 {pf['other_model']}")
    if explain and result.excluded_items:
        print("\n[제외된 후보 상세] (최대 30건)")
        for item in result.excluded_items[:30]:
            print(_row(item, REASON_LABELS.get(item.reason, item.reason)))


def result_to_dict(result: rec.RecommendationResult) -> dict:
    return {
        "base_article_id": result.base.article_id,
        "evaluated_at": result.evaluated_at.isoformat(),
        "status": result.status,
        "candidate_count": result.candidate_count,
        "excluded": dict(result.excluded),
        "items": [
            {"rank": i.rank, "article_id": i.article.article_id, "title": i.article.title,
             "total": i.total, "scores": i.scores, "pools": i.candidate.pools,
             "published_at": i.article.published_at.isoformat()}
            for i in result.items
        ],
    }


def compare_with_db(conn, result: rec.RecommendationResult) -> bool:
    """명령줄 계산 결과와 추천 결과 테이블을 기사 ID·순위·점수 단위로 대조한다."""
    run, rows = rec.fetch_stored(conn, result.base.article_id, result.evaluated_at)
    print("\n[DB 대조]", end=" ")
    if run is None:
        print("이 평가 시각으로 저장된 결과가 없습니다. 먼저 --save 또는 refresh_related_news.py를 실행하세요.")
        return False
    mismatches = []
    if run["status"] != result.status:
        mismatches.append(f"상태: DB {run['status']} / 계산 {result.status}")
    if len(rows) != len(result.items):
        mismatches.append(f"개수: DB {len(rows)} / 계산 {len(result.items)}")
    for db_row, item in zip(rows, result.items):
        if db_row["related_article_id"] != item.article.article_id or db_row["rank"] != item.rank:
            mismatches.append(f"{item.rank}위: DB {db_row['related_article_id']} / 계산 {item.article.article_id}")
            continue
        for key in ("total",) + SCORE_KEYS:
            db_value = db_row["total_score" if key == "total" else f"{key}_score"]
            value = item.total if key == "total" else item.scores[key]
            if abs(db_value - value) > 1e-6:
                mismatches.append(f"{item.rank}위 {key}: DB {db_value} / 계산 {value}")
    if mismatches:
        print("불일치")
        for m in mismatches:
            print("  -", m)
        return False
    print(f"일치 (상태 {run['status']}, {len(rows)}건)")
    return True


def print_recent(conn, limit: int, as_of) -> None:
    """기준 기사로 쓸 수 있는 최근 기사와 전체 article_id 를 보여 준다."""
    with rec_db.dict_cursor(conn) as cur:
        cur.execute(
            f"""
            SELECT article_id, title, published_at, embedding_model, embedding IS NULL AS no_embedding
            FROM {rec.INPUT_VIEW}
            WHERE published_at <= %(as_of)s AND collected_at <= %(as_of)s
            ORDER BY published_at DESC, article_id LIMIT %(limit)s
            """,
            {"as_of": as_of, "limit": limit},
        )
        rows = cur.fetchall()
    if not rows:
        print("평가 시각 이전 기사가 없습니다.")
    for r in rows:
        model = "임베딩 없음" if r["no_embedding"] else (r["embedding_model"] or "-")
        print(f"{r['article_id']}  {_fmt_time(r['published_at'])}  [{model}]  {r['title']}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="기사별 관련 기사 추천 실행·확인")
    parser.add_argument("--article-id", help="기준 기사 ID (news_article.article_id)")
    parser.add_argument("--recent", type=int, metavar="N", help="최근 기사 N건의 article_id 를 출력하고 끝낸다")
    parser.add_argument("--as-of", help="평가 시각 (기본: 현재 시각, 분 단위)")
    parser.add_argument("--top-n", type=int, help="추천 개수 (기본: REC_TOP_N 또는 10)")
    parser.add_argument("--save", action="store_true", help="결과를 추천 결과 테이블에 저장")
    parser.add_argument("--compare-db", action="store_true", help="저장된 결과와 대조")
    parser.add_argument("--explain", action="store_true", help="제외된 후보와 사유까지 출력")
    parser.add_argument("--json", action="store_true", help="JSON으로 출력")
    args = parser.parse_args(argv)
    if not args.article_id and not args.recent:
        parser.error("--article-id 가 필요합니다 (기사 ID 확인: --recent 5)")

    as_of = rec_db.parse_as_of(args.as_of)
    params = RecParams.from_env(top_n=args.top_n)
    conn = rec_db.connect()
    try:
        if args.recent:
            print_recent(conn, args.recent, as_of)
            return 0
        article_id = rec.coerce_article_id(conn, args.article_id)
        try:
            result = rec.recommend(conn, article_id, as_of, params, with_prefilter=not args.json)
        except rec.RecommendationInputError as err:
            print(f"[입력 오류: {err.code}] {err.message}", file=sys.stderr)
            if args.save:
                with conn:
                    rec.record_run(conn, batch_id=rec.new_batch_id(), requested_id=args.article_id,
                                   base_id=article_id, evaluated_at=as_of, status="input_error",
                                   error_code=err.code, error_message=err.message, params=params)
                print("실행 이력에 input_error로 기록했습니다.", file=sys.stderr)
            return 2

        if args.json:
            print(json.dumps(result_to_dict(result), ensure_ascii=False, indent=2, default=str))
        else:
            print_result(result, args.explain)

        if args.save:
            with conn:
                run_id = rec.save_result(conn, result, rec.new_batch_id())
            print(f"\n[저장] run_id={run_id}, 상태 {result.status}, {len(result.items)}건")
        if args.compare_db and not compare_with_db(conn, result):
            return 3
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
