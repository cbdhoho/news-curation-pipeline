"""(심화 F905) 가정한 사용자의 행동 이벤트를 user_event 테이블에 만든다.

실제 이벤트(7회차 Producer → Kafka → Flink → user_event)가 아직 없거나 적을 때 연습용으로 쓴다.
사용자마다 선호 분류를 하나씩 정해 그 분류 기사 위주로 조회하고, 일부는 클릭·좋아요·스크랩(bookmark)·
공유한 것으로 기록한다 (다른 분류 기사도 조금 섞는다). 평가 시각 이후의 이벤트는 만들지 않는다.
만든 사용자는 demo-user-N 이고 --reset 으로 그 사용자들의 이벤트만 지운다.

    python seed_user_actions.py --as-of "2026-12-04 09:00" --reset
    python seed_user_actions.py --users 4 --per-user 10 --seed 7
"""
from __future__ import annotations

import argparse
import json
import random
import sys
from datetime import timedelta

from psycopg2.extras import execute_values

import rec_config as cfg
import rec_db
import recommender as rec
from setup_schema import _quote_ident as q
from setup_schema import _table_info

USER_PREFIX = "demo-user-"
EVENT_PREFIX = "rec-seed-"
# (이벤트 종류, 확률). 조회는 고른 기사마다 항상 남긴다.
EXTRA_EVENTS = [("click", 0.3), ("like", 0.4), ("bookmark", 0.2), ("share", 0.1)]


def _event_refs(cur, article_ids) -> dict:
    """기사 ID → (이벤트에 넣을 기사 값, 기사 URL). 기본 설정에서는 기사 값 = article_id (sha256(url))."""
    news_qualified, _, news_cols = _table_info(cur, cfg.NEWS_TABLE)
    key = cfg.NEWS_COLUMNS["article_id"]
    url = "url" if "url" in news_cols else None
    cur.execute(
        f"SELECT n.{q(key)}, n.{q(cfg.USER_EVENT_NEWS_COLUMN)}, {f'n.{q(url)}' if url else 'NULL'} "
        f"FROM {news_qualified} n WHERE n.{q(key)} = ANY(%s)",
        (list(article_ids),),
    )
    return {row[0]: (row[1], row[2]) for row in cur.fetchall()}


def seed(conn, as_of, users: int, per_user: int, seed_value: int, reset: bool) -> list:
    rng = random.Random(seed_value)
    c = cfg.USER_EVENT_COLUMNS
    with conn.cursor() as cur:
        ev_qualified, _, ev_cols = _table_info(cur, cfg.USER_EVENT_TABLE)
        if reset:
            cur.execute(f"DELETE FROM {ev_qualified} WHERE {q(c['user_id'])} LIKE %s", (USER_PREFIX + "%",))
        cur.execute(
            f"""
            SELECT article_id, category, published_at
            FROM {rec.INPUT_VIEW}
            WHERE published_at <= %(as_of)s AND collected_at <= %(as_of)s AND embedding IS NOT NULL
            ORDER BY article_id
            """,
            {"as_of": as_of},
        )
        articles = cur.fetchall()
        refs = _event_refs(cur, [a[0] for a in articles])

    by_category = {}
    for article_id, category, published_at in articles:
        labels = rec.parse_category(category)
        if isinstance(category, str) and labels:
            label = category.strip()                       # 화면에는 원래 분류 이름 그대로 (IT·과학)
        else:
            label = ", ".join(sorted(labels)) or "(분류 없음)"
        by_category.setdefault(label, []).append((article_id, published_at))
    categories = sorted(by_category, key=lambda name: (-len(by_category[name]), name))[:users]
    if not categories:
        raise SystemExit("평가 시각 이전에 임베딩이 있는 기사가 없어 이벤트를 만들 수 없습니다.")

    # user_event 의 다른 컬럼: event_id(PK)·article_url·properties 가 있으면 함께 채운다.
    extra_cols = [name for name in ("event_id", "article_url", "properties") if name in ev_cols]
    columns = [c["user_id"], c["event_type"], c["article_ref"], c["occurred_at"]] + extra_cols

    rows, personas = [], []
    for i, category in enumerate(categories, start=1):
        user_id = f"{USER_PREFIX}{i}"
        pool = by_category[category]
        others = [a for name, items in by_category.items() if name != category for a in items]
        picked = rng.sample(pool, k=min(per_user, len(pool)))
        if others:
            picked += rng.sample(others, k=min(2, len(others)))  # 관심 밖 기사도 조금
        counts = {"view": 0, **{event: 0 for event, _ in EXTRA_EVENTS}}
        for article_id, published_at in picked:
            acted = min(as_of, published_at + timedelta(minutes=rng.randint(10, 60 * 48)))
            events = ["view"] + [event for event, p in EXTRA_EVENTS if rng.random() < p]
            ref, url = refs.get(article_id, (article_id, None))
            for event in events:
                counts[event] += 1
                extra = {
                    "event_id": f"{EVENT_PREFIX}{user_id}-{len(rows) + 1:05d}",
                    "article_url": url,
                    "properties": json.dumps({"source": "seed_user_actions"}),
                }
                rows.append((user_id, event, ref, acted, *[extra[name] for name in extra_cols]))
        personas.append((user_id, category, len(picked), counts))

    with conn.cursor() as cur:
        execute_values(
            cur,
            f"INSERT INTO {ev_qualified} ({', '.join(q(col) for col in columns)}) VALUES %s",
            rows,
        )
    conn.commit()
    return personas


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="가정한 사용자 행동 이벤트 생성 (user_event)")
    parser.add_argument("--as-of", help="평가 시각 (이 시각 이전 기사·이벤트만 만든다)")
    parser.add_argument("--users", type=int, default=3)
    parser.add_argument("--per-user", type=int, default=6, help="사용자별 선호 분류 기사 수")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--reset", action="store_true", help=f"{USER_PREFIX}* 사용자의 기존 이벤트 삭제")
    args = parser.parse_args(argv)

    conn = rec_db.connect()
    try:
        personas = seed(conn, rec_db.parse_as_of(args.as_of), args.users, args.per_user, args.seed, args.reset)
    finally:
        conn.close()
    print(f"가정한 사용자 이벤트를 {cfg.USER_EVENT_TABLE} 에 만들었습니다.")
    for user_id, category, n, counts in personas:
        detail = ", ".join(f"{cfg.ACTION_LABELS.get(k, k)} {v}" for k, v in counts.items())
        print(f"  {user_id}: 선호 분류 '{category}', 기사 {n}건 ({detail})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
