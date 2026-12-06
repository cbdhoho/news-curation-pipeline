"""(심화 F905) 사용자별 추천을 계산해 근거와 함께 확인한다.

    python run_user_recommendation.py --list-users
    python run_user_recommendation.py --user-id demo-user-1 --as-of "2026-12-04 09:00"
    python run_user_recommendation.py --user-id user-001 --compute-missing   # 기사별 결과가 없으면 즉석 계산
"""
from __future__ import annotations

import argparse
import json
import sys

import psycopg2

import rec_config as cfg
import rec_db
import recommender as rec
import user_recommender as urec
from rec_config import RecParams


def _actions(actions) -> str:
    return "+".join(cfg.ACTION_LABELS.get(a, a) for a in urec.sort_actions(actions))


def print_result(conn, r: urec.UserRecResult) -> None:
    weights = ", ".join(f"{cfg.ACTION_LABELS.get(k, k)}({k}) {v:g}" for k, v in cfg.ACTION_WEIGHTS.items())
    print(f"[사용자] {r.user_id}   [평가 시각] {r.evaluated_at.isoformat()}")
    if r.status == "no_history":
        if r.consumed:
            print(f"  가중치가 있는 이벤트가 없습니다 (이벤트가 있는 기사 {len(r.consumed)}건, 가중치: {weights}).")
        else:
            print("  평가 시각 이전 이벤트가 없습니다.")
        return
    titles = urec.article_titles(conn, r.consumed)
    print(f"[행동 이력] 기사 {len(r.consumed)}건 (가중치: {weights})")
    for article_id, actions in sorted(r.consumed.items(),
                                      key=lambda kv: (-r.source_weights.get(kv[0], 0), str(kv[0]))):
        weight = r.source_weights.get(article_id, 0)
        print(f"  {rec_db.short_id(article_id)}  {rec_db.pad(_actions(actions), 22)} 가중치 "
              f"{weight:g}  {titles.get(article_id, '(기사 테이블에 없음)')}")

    print(f"\n[추천] 상위 {len(r.items)}건 (선호 점수 = Σ 가중치 × 관련 점수)")
    if not r.items:
        print("  (빈 결과: 소비 기사들의 관련 기사가 없거나 모두 이미 본 기사입니다)")
    for item in r.items:
        when = item.published_at.strftime("%Y-%m-%d %H:%M") if item.published_at else "-"
        print(f"  {item.rank:>2}. {rec_db.short_id(item.article_id)}  점수 {item.score:.3f}  ({when})  {item.title}")
        for c in item.contributions[:3]:
            print(f"        ← {rec_db.short_id(c.source_article_id)} [{_actions(c.actions)} {c.weight:g}] "
                  f"× 관련 {c.related_score:.3f} = {c.value:.3f}")
        if len(item.contributions) > 3:
            print(f"        ← 그 밖에 {len(item.contributions) - 3}건")

    print(f"\n[제외] 이미 본 기사 {r.excluded_consumed}건은 후보에서 뺐습니다.")
    if r.computed_sources:
        print("[참고] 기사별 추천 결과가 없어 즉석 계산한 소비 기사: "
              + ", ".join(rec_db.short_id(a) for a in r.computed_sources))
    if r.missing_sources:
        print(f"[참고] 기사별 추천 결과가 없는 소비 기사 {len(r.missing_sources)}건: "
              f"{', '.join(rec_db.short_id(a) for a in r.missing_sources[:10])} "
              f"(--compute-missing으로 즉석 계산 가능)")


def to_dict(r: urec.UserRecResult) -> dict:
    return {
        "user_id": r.user_id, "evaluated_at": r.evaluated_at.isoformat(), "status": r.status,
        "weights": cfg.ACTION_WEIGHTS,
        "consumed": {str(k): v for k, v in r.consumed.items()},
        "source_weights": {str(k): v for k, v in r.source_weights.items()},
        "items": [
            {"rank": i.rank, "article_id": i.article_id, "title": i.title, "score": i.score,
             "contributions": [{"source": c.source_article_id, "actions": c.actions, "weight": c.weight,
                                "related_score": c.related_score, "value": c.value} for c in i.contributions]}
            for i in r.items
        ],
        "excluded_consumed": r.excluded_consumed,
        "missing_sources": r.missing_sources,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="사용자 행동 기반 추천 실행·확인")
    parser.add_argument("--user-id")
    parser.add_argument("--as-of", help="평가 시각 (기본: 현재 시각)")
    parser.add_argument("--top-n", type=int, default=10)
    parser.add_argument("--compute-missing", action="store_true",
                        help="기사별 추천 결과가 없는 소비 기사는 즉석에서 계산해 쓴다 (저장하지 않음)")
    parser.add_argument("--list-users", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    conn = rec_db.connect()
    try:
        if args.list_users or not args.user_id:
            users = urec.list_users(conn)
            if not users:
                print("이벤트가 있는 사용자가 없습니다. seed_user_actions.py로 가정한 사용자 이벤트를 만들 수 있습니다.")
            for u in users:
                detail = ", ".join(f"{cfg.ACTION_LABELS.get(k, k)} {u['by_type'][k]}"
                                   for k in urec.sort_actions(u["by_type"]))
                print(f"{u['user_id']}: 기사 {u['articles']}건 ({detail}), 마지막 이벤트 {u['last_action']:%Y-%m-%d %H:%M}")
            return 0
        result = urec.recommend_for_user(
            conn, args.user_id, rec_db.parse_as_of(args.as_of), args.top_n,
            compute_missing=args.compute_missing, params=RecParams.from_env(),
        )
        if args.json:
            print(json.dumps(to_dict(result), ensure_ascii=False, indent=2, default=str))
        else:
            print_result(conn, result)
        return 0
    except psycopg2.errors.UndefinedTable:
        print(f"{rec.USER_ACTIONS_VIEW} 뷰가 없습니다. setup_schema.py 를 먼저 실행하세요 "
              f"({cfg.USER_EVENT_TABLE} 테이블이 있어야 만들어집니다).", file=sys.stderr)
        return 2
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
