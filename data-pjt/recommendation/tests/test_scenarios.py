"""DB 시나리오 테스트: 정상·빈 결과·입력 오류·미래 기사·임베딩 모델·재실행·갱신 실패·사용자 추천.

rec_test 스키마에 7회차 스키마(postgres/init.sql)를 그대로 만들고 실행한다 (conftest.py).
"""
import json

import pytest

import rec_db
import recommender as rec
import refresh_related_news as refresh_mod
import run_recommendation
import seed_user_actions
import user_recommender as urec
import verify_related_news
from conftest import TEST_SCHEMA
from rec_config import RecParams


def _stored(conn, as_of):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT base_article_id, related_article_id, rank, total_score FROM related_news "
            "WHERE evaluated_at = %s ORDER BY 1, 3", (as_of,))
        rows = cur.fetchall()
    conn.rollback()
    return rows


def test_input_view_matches_round7_schema(db, ids):
    with rec_db.dict_cursor(db) as cur:
        cur.execute("SELECT format_type(atttypid, atttypmod) AS t FROM pg_attribute "
                    "WHERE attrelid = 'rec_article_input'::regclass AND attname = 'article_id'")
        id_type = cur.fetchone()["t"]
        cur.execute("SELECT published_at, collected_at, keywords FROM rec_article_input WHERE article_id = %s",
                    (ids["null_published"],))
        row = cur.fetchone()
    db.rollback()
    assert id_type == "character(64)"                       # sha256(url)
    assert row["published_at"] == row["collected_at"]       # 발행 시각 NULL → 수집 시각
    assert isinstance(row["keywords"], list)                # JSON 배열 그대로


def test_normal_recommendation(db, ids, as_of):
    result = rec.recommend(db, ids["base"], as_of, RecParams(top_n=5))
    db.rollback()
    assert result.status == "ok"
    assert 1 <= len(result.items) <= 5
    totals = [i.total for i in result.items]
    assert totals == sorted(totals, reverse=True)
    related = {i.article.article_id for i in result.items}
    assert ids["base"] not in related
    assert ids["breaking_dup"] not in related            # 동일 제목 제외
    assert ids["future"] not in related                  # 평가 시각 이후 발행
    assert ids["collected_late"] not in related          # 평가 시각 이후 수집
    assert result.excluded["same_title"] >= 1
    assert all(i.article.published_at <= as_of for i in result.items)


def test_embedding_models_are_not_mixed(db, ids, as_of):
    # GMS 임베딩 기준 기사: 벡터가 가까워도 local-hash-v1 기사는 후보에서 빠진다.
    gms = rec.recommend(db, ids["base"], as_of, RecParams(top_n=20), with_prefilter=True)
    candidates = {i.article.article_id for i in gms.items + gms.excluded_items}
    assert not candidates & {ids["local_a"], ids["local_b"]}
    assert gms.prefilter["other_model"] == 2
    # local-hash-v1 기준 기사: 같은 모델 기사끼리만 비교한다.
    local = rec.recommend(db, ids["local_a"], as_of)
    db.rollback()
    assert local.base.embedding_model == "local-hash-v1"
    assert [i.article.article_id for i in local.items] == [ids["local_b"]]


@pytest.mark.parametrize("key, code", [
    ("no_embedding", "no_embedding"),
    ("zero_vector", "invalid_embedding"),
    ("future", "future_article"),
    ("collected_late", "future_article"),
])
def test_input_errors(db, ids, as_of, key, code):
    with pytest.raises(rec.RecommendationInputError) as err:
        rec.recommend(db, ids[key], as_of)
    db.rollback()
    assert err.value.code == code


def test_unknown_or_malformed_id(db, as_of):
    for raw in ("999999", "abc", "f" * 64):
        with pytest.raises(rec.RecommendationInputError) as err:
            rec.recommend(db, rec.coerce_article_id(db, raw), as_of)
        db.rollback()
        assert err.value.code == "not_found"


def test_empty_result(db, ids, as_of):
    result = rec.recommend(db, ids["lonely"], as_of)
    db.rollback()
    assert result.status == "empty" and result.items == []
    assert result.excluded["low_relevance"] >= 1


def test_null_published_and_unclassified_articles(db, ids, as_of):
    result = rec.recommend(db, ids["null_published"], as_of)
    assert result.status == "ok"
    unclassified = rec.recommend(db, ids["unclassified"], as_of, RecParams(top_n=20))
    db.rollback()
    assert unclassified.base.category == set()           # '미분류'는 분류 없음
    for item in unclassified.items + unclassified.excluded_items:
        assert item.scores["category"] == 0.0            # '미분류'끼리 같은 분류로 보지 않음


def test_refresh_rerun_is_idempotent_and_verified(db, as_of):
    params = RecParams()
    first = refresh_mod.refresh(db, as_of, params, "test-A", window_days=0)
    rows_a = _stored(db, as_of)
    second = refresh_mod.refresh(db, as_of, params, "test-B", window_days=0)
    rows_b = _stored(db, as_of)
    assert first["failed"] == second["failed"] == 0
    assert first["input_error"] == 2 and first["empty"] >= 1   # 임베딩 결측·영벡터 / 고립 기사
    assert rows_a == rows_b and len(rows_a) == first["rows_saved"]   # 같은 시각 재실행 → 같은 결과, 중복 없음
    assert verify_related_news.main(["--batch-id", "test-B"]) == 0
    # 명령줄 결과와 DB 대조
    assert run_recommendation.main(["--article-id", str(rows_a[0][0]), "--as-of", as_of.isoformat(),
                                    "--compare-db"]) == 0


def test_failed_refresh_keeps_previous_results(db, ids, as_of):
    refresh_mod.refresh(db, as_of, RecParams(), "test-base", window_days=0)
    later = rec_db.parse_as_of("2026-12-04 10:00")
    summary = refresh_mod.refresh(db, later, RecParams(), "test-fail", window_days=0,
                                  simulate_failure={str(ids["base"])})
    assert summary["failed"] == 1
    with db.cursor() as cur:
        cur.execute("SELECT DISTINCT evaluated_at FROM related_news_current WHERE base_article_id = %s",
                    (ids["base"],))
        kept = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT DISTINCT evaluated_at FROM related_news_current WHERE base_article_id = %s",
                    (ids["ai_chip"],))
        refreshed = [r[0] for r in cur.fetchall()]
    db.rollback()
    assert kept == [as_of]          # 실패한 기사: 이전 결과 유지
    assert refreshed == [later]     # 나머지: 새 결과


def _insert_events(conn, user_id, events):
    """user_event 에 7회차 Flink 가 저장하는 형태 그대로 넣는다: (event_type, article_id 또는 None, 시각)."""
    with conn.cursor() as cur:
        cur.execute(f"DELETE FROM {TEST_SCHEMA}.user_event WHERE user_id = %s", (user_id,))
        for n, (event_type, article_id, occurred_at) in enumerate(events, start=1):
            cur.execute(
                f"INSERT INTO {TEST_SCHEMA}.user_event (event_id, user_id, event_type, article_id, occurred_at, "
                f"properties) VALUES (%s, %s, %s, %s, %s, %s)",
                (f"evt-{user_id}-{n}", user_id, event_type, article_id, occurred_at, json.dumps({})),
            )
    conn.commit()


def test_user_recommendation_weights_and_exclusions(db, ids, as_of):
    refresh_mod.refresh(db, as_of, RecParams(), "test-user", window_days=0)
    related = rec.recommend(db, ids["base"], as_of).items
    shared = related[0].article.article_id          # 공유만 한 기사: 점수엔 없지만 이미 본 기사
    t = rec_db.parse_as_of("2026-12-04 08:00")
    _insert_events(db, "user-test", [
        ("view", ids["base"], t), ("like", ids["base"], t), ("view", ids["base"], t),
        ("share", shared, t),
        ("search", None, t),                                    # 기사 없는 이벤트는 무시
        ("bookmark", ids["ai_chip"], rec_db.parse_as_of("2026-12-04 12:00")),  # 평가 시각 이후 → 무시
    ])
    result = urec.recommend_for_user(db, "user-test", as_of, top_n=5)
    db.rollback()
    assert result.status == "ok"
    assert result.source_weights == {ids["base"]: 3.0}      # 조회 1 + 좋아요 2 (중복 조회는 한 번)
    assert set(result.consumed) == {ids["base"], shared}
    recommended = {i.article_id for i in result.items}
    assert shared not in recommended and ids["base"] not in recommended
    assert result.excluded_consumed == 1
    for item in result.items:                               # 근거 합 = 선호 점수
        assert abs(sum(c.value for c in item.contributions) - item.score) < 1e-5


def test_seeded_users_get_recommendations(db, as_of):
    refresh_mod.refresh(db, as_of, RecParams(), "test-seed", window_days=0)
    personas = seed_user_actions.seed(db, as_of, users=2, per_user=5, seed_value=1, reset=True)
    assert [p[0] for p in personas] == ["demo-user-1", "demo-user-2"]
    result = urec.recommend_for_user(db, "demo-user-1", as_of, top_n=5)
    db.rollback()
    assert result.status == "ok"
    assert not {i.article_id for i in result.items} & set(result.consumed)   # 이미 본 기사 제외
    scores = [i.score for i in result.items]
    assert scores == sorted(scores, reverse=True)


def test_user_without_history(db, as_of):
    result = urec.recommend_for_user(db, "nobody", as_of)
    db.rollback()
    assert result.status == "no_history" and result.items == []
