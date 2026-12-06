"""(심화 F905) 사용자 행동 기반 추천.

입력: 7회차 user_event 테이블 (뷰 rec_user_actions, setup_schema.py 가 만든다)

계산 방식
  1. 평가 시각 이전의 사용자 이벤트를 기사별로 모은다.
     같은 기사에 같은 이벤트를 여러 번 해도 한 번으로 센다 (조회 10번 = 조회 1번).
  2. 기사별 가중치 = 그 기사에 한 이벤트 가중치의 합 (기본: 조회·클릭 1, 좋아요 2, 스크랩(bookmark) 3)
     예) 조회 + 좋아요 → 3.  공유(share)처럼 가중치가 없는 이벤트는 점수에 넣지 않는다.
  3. 가중치가 있는 기사마다 기사별 추천 결과(평가 시각 이전 마지막 성공 결과)의 관련 기사 점수에
     그 가중치를 곱해 후보별로 합산한다.  선호 점수(r) = Σ 가중치(a) × 관련 점수(a → r)
  4. 이벤트가 하나라도 있는 기사(이미 본 기사)는 제외하고 상위 N개를 돌려준다. 후보별로 어떤 기사에서
     점수가 왔는지(근거)를 함께 남겨 이력과 결과의 관계를 확인할 수 있게 한다.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime

import rec_config as cfg
import rec_db
import recommender as rec

ACTION_ORDER = ["view", "click", "like", "bookmark", "scrap", "share", "search"]


def sort_actions(actions) -> list:
    return sorted(actions, key=lambda a: (ACTION_ORDER.index(a) if a in ACTION_ORDER else 99, a))


@dataclass
class Contribution:
    source_article_id: object
    actions: list
    weight: float
    related_score: float

    @property
    def value(self) -> float:
        return round(self.weight * self.related_score, 6)


@dataclass
class UserRecItem:
    rank: int
    article_id: object
    title: str
    published_at: datetime
    score: float
    contributions: list


@dataclass
class UserRecResult:
    user_id: str
    evaluated_at: datetime
    items: list = field(default_factory=list)
    consumed: dict = field(default_factory=dict)        # 기사 ID → 이벤트 종류 목록 (이미 본 기사 전체)
    source_weights: dict = field(default_factory=dict)  # 기사 ID → 가중치 (가중치가 있는 기사만)
    missing_sources: list = field(default_factory=list) # 기사별 추천 결과가 없는 소비 기사
    computed_sources: list = field(default_factory=list)
    excluded_consumed: int = 0

    @property
    def status(self) -> str:
        if not self.source_weights:
            return "no_history"
        return "ok" if self.items else "empty"


def load_user_actions(conn, user_id: str, as_of: datetime) -> dict:
    """평가 시각 이전 이벤트를 기사별로 모은다 (기사에 대한 이벤트 전체 = 이미 본 기사)."""
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT article_id, array_agg(DISTINCT action_type ORDER BY action_type)
            FROM {rec.USER_ACTIONS_VIEW}
            WHERE user_id = %s AND acted_at <= %s
            GROUP BY article_id
            """,
            (user_id, as_of),
        )
        return {article_id: sort_actions(actions) for article_id, actions in cur.fetchall()}


def load_related(conn, source_ids: list, as_of: datetime) -> tuple[dict, set]:
    """소비 기사별로 평가 시각 이전에 마지막으로 성공한 기사별 추천 결과를 읽는다."""
    related = defaultdict(list)
    found = set()
    if not source_ids:
        return related, found
    with conn.cursor() as cur:
        cur.execute(
            """
            WITH latest AS (
                SELECT DISTINCT ON (base_article_id) base_article_id, evaluated_at
                FROM related_news_runs
                WHERE base_article_id = ANY(%(ids)s) AND status IN ('ok', 'empty') AND evaluated_at <= %(as_of)s
                ORDER BY base_article_id, evaluated_at DESC, run_id DESC
            )
            SELECT l.base_article_id, r.related_article_id, r.total_score
            FROM latest l
            LEFT JOIN related_news r
              ON r.base_article_id = l.base_article_id AND r.evaluated_at = l.evaluated_at
            ORDER BY l.base_article_id, r.rank
            """,
            {"ids": list(source_ids), "as_of": as_of},
        )
        for base_id, related_id, score in cur.fetchall():
            found.add(base_id)
            if related_id is not None:
                related[base_id].append((related_id, float(score)))
    return related, found


def recommend_for_user(conn, user_id: str, as_of: datetime, top_n: int = 10, weights: dict | None = None,
                       compute_missing: bool = False, params=None) -> UserRecResult:
    weights = weights or cfg.ACTION_WEIGHTS
    result = UserRecResult(user_id=user_id, evaluated_at=as_of)
    result.consumed = load_user_actions(conn, user_id, as_of)
    for article_id, actions in result.consumed.items():
        weight = sum(weights.get(action, 0.0) for action in actions)
        if weight > 0:
            result.source_weights[article_id] = weight
    if not result.source_weights:
        return result

    related, found = load_related(conn, list(result.source_weights), as_of)
    result.missing_sources = [a for a in result.source_weights if a not in found]
    if compute_missing:
        for source_id in list(result.missing_sources):
            try:
                rec_result = rec.recommend(conn, source_id, as_of, params)
            except rec.RecommendationInputError:
                continue
            related[source_id] = [(i.article.article_id, i.total) for i in rec_result.items]
            result.computed_sources.append(source_id)
            result.missing_sources.remove(source_id)

    scores = defaultdict(float)
    contributions = defaultdict(list)
    consumed_hits = set()
    for source_id, weight in result.source_weights.items():
        for related_id, related_score in related.get(source_id, []):
            if related_id in result.consumed:   # 이미 본 기사는 다시 추천하지 않는다
                consumed_hits.add(related_id)
                continue
            contrib = Contribution(source_id, result.consumed[source_id], weight, related_score)
            scores[related_id] += contrib.value
            contributions[related_id].append(contrib)
    result.excluded_consumed = len(consumed_hits)

    ranked = sorted(scores, key=lambda r: (-round(scores[r], 6), -len(contributions[r]), rec._id_key(r)))
    top = ranked[:top_n]
    info = _article_info(conn, top)
    for i, article_id in enumerate(top, start=1):
        title, published_at = info.get(article_id, ("", None))
        result.items.append(UserRecItem(
            rank=i, article_id=article_id, title=title, published_at=published_at,
            score=round(scores[article_id], 6),
            contributions=sorted(contributions[article_id], key=lambda c: -c.value),
        ))
    return result


def _article_info(conn, ids: list) -> dict:
    if not ids:
        return {}
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT article_id, title, published_at FROM {rec.INPUT_VIEW} WHERE article_id = ANY(%s)",
            (list(ids),),
        )
        return {row[0]: (row[1], row[2]) for row in cur.fetchall()}


def article_titles(conn, ids) -> dict:
    return {k: v[0] for k, v in _article_info(conn, list(ids)).items()}


def list_users(conn, limit: int = 50) -> list:
    """이벤트가 있는 사용자와 이벤트 종류별 건수."""
    with rec_db.dict_cursor(conn) as cur:
        cur.execute(
            f"""
            WITH by_type AS (
                SELECT user_id, action_type, count(*) AS n FROM {rec.USER_ACTIONS_VIEW} GROUP BY 1, 2
            ), by_user AS (
                SELECT user_id, count(DISTINCT article_id) AS articles, max(acted_at) AS last_action
                FROM {rec.USER_ACTIONS_VIEW} GROUP BY 1
            )
            SELECT u.user_id, u.articles, u.last_action, json_object_agg(t.action_type, t.n) AS by_type
            FROM by_user u JOIN by_type t USING (user_id)
            GROUP BY u.user_id, u.articles, u.last_action
            ORDER BY u.user_id
            LIMIT %s
            """,
            (limit,),
        )
        return cur.fetchall()
