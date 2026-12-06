"""점수·제외·순위 단위 테스트 (DB 없이 실행)."""
from datetime import datetime, timedelta, timezone

import pytest

import recommender as rec
from rec_config import RecParams

KST = timezone(timedelta(hours=9))
AS_OF = datetime(2026, 12, 4, 9, 0, tzinfo=KST)


def article(i, title, hours_ago=10, category="경제", keywords=("금리", "한국은행")):
    t = AS_OF - timedelta(hours=hours_ago)
    return rec.Article(i, title, "테스트", {category}, set(keywords), t, t)


def cand(i, title, cosine, **kw):
    return rec.Candidate(article(i, title, **kw), cosine, ["semantic"])


def test_normalize_title_removes_tags_and_punctuation():
    assert rec.normalize_title("[속보] 한은, 기준금리 동결(종합)") == rec.normalize_title("한은 기준금리 동결")
    assert rec.normalize_title("【단독】 AI 반도체…수요 급증!") == "ai반도체수요급증"
    assert rec.normalize_title(None) == ""


@pytest.mark.parametrize("value, expected", [
    (["금리", " 한국은행 ", "#물가"], {"금리", "한국은행", "물가"}),
    ("금리, 한국은행;물가", {"금리", "한국은행", "물가"}),
    ('["금리", "한국은행"]', {"금리", "한국은행"}),
    ({"금리": 0.8, "물가": 0.5}, {"금리", "물가"}),
    ([["금리", 0.71], ["환율", 0.55]], {"금리", "환율"}),
    ([{"keyword": "AI", "score": 0.9}], {"ai"}),
    ("{금리,물가}", {"금리", "물가"}),
    (None, set()),
])
def test_parse_labels_accepts_common_formats(value, expected):
    assert rec.parse_labels(value) == expected


def test_weights_are_normalized_and_validated():
    params = RecParams(weights={"semantic": 2, "keyword": 1, "title": 1, "category": 0,
                                "freshness": 0, "proximity": 0})
    assert abs(sum(params.weights.values()) - 1) < 1e-6
    assert params.weights["semantic"] == 0.5
    with pytest.raises(ValueError):
        RecParams(top_n=0)


def test_scores_are_between_zero_and_one():
    base = article(1, "한은 기준금리 동결")
    params = RecParams()
    scores, total = rec.score_candidate(base, rec.title_bigrams(rec.normalize_title(base.title)),
                                        cand(2, "기준금리 동결 배경", 1.0000001), AS_OF, params)
    assert all(0 <= v <= 1 for v in scores.values())
    assert 0 <= total <= 1
    assert scores["semantic"] == 1.0 and scores["category"] == 1.0


def test_exclusions_dedup_and_top_n():
    base = article(1, "한은, 기준금리 동결…물가 경계")
    params = RecParams(top_n=2)
    candidates = [
        cand(2, "[속보] 한은, 기준금리 동결…물가 경계", 0.99),          # 동일 제목
        cand(3, "기준금리 동결 배경엔 환율 불안", 0.90),
        cand(4, "기준금리 동결 배경엔 환율 불안!", 0.88),               # 3번과 제목 중복
        cand(5, "프로야구 FA 시장 개막", 0.05, category="스포츠", keywords=("야구",)),  # 낮은 관련도
        cand(6, "금통위 의사록 공개", 0.85),
        cand(7, "대출금리 향방은", 0.80),                               # 상위 N 밖
    ]
    selected, excluded = rec.rank_candidates(base, candidates, AS_OF, params)
    assert [i.article.article_id for i in selected] == [3, 6]
    assert [i.rank for i in selected] == [1, 2]
    reasons = {i.article.article_id: i.reason for i in excluded}
    assert reasons == {2: "same_title", 4: "duplicate_title", 5: "low_relevance", 7: "beyond_top_n"}


def test_tie_break_is_deterministic():
    base = article(1, "기준 기사", keywords=())
    params = RecParams()
    same = [cand(i, f"후보 기사 {chr(65 + i)}", 0.8, keywords=()) for i in (9, 3, 5)]
    first, _ = rec.rank_candidates(base, same, AS_OF, params)
    second, _ = rec.rank_candidates(base, list(reversed(same)), AS_OF, params)
    assert [i.article.article_id for i in first] == [i.article.article_id for i in second] == [3, 5, 9]


def test_empty_candidates_give_empty_result():
    selected, excluded = rec.rank_candidates(article(1, "기준"), [], AS_OF, RecParams())
    assert selected == [] and excluded == []


def test_unclassified_category_is_not_a_match():
    assert rec.parse_category("미분류") == set()
    assert rec.parse_category("경제") == {"경제"}
    base = rec.Article(1, "지하철 파업", "테스트", rec.parse_category("미분류"), {"파업"}, AS_OF, AS_OF)
    other = rec.Candidate(rec.Article(2, "버스 파업", "테스트", rec.parse_category("미분류"), {"파업"},
                                      AS_OF, AS_OF), 0.8, ["semantic"])
    scores, _ = rec.score_candidate(base, rec.title_bigrams(rec.normalize_title(base.title)), other,
                                    AS_OF, RecParams())
    assert scores["category"] == 0.0


def test_action_weights_follow_round7_event_types():
    import rec_config as cfg

    assert cfg.DEFAULT_ACTION_WEIGHTS == {"view": 1.0, "click": 1.0, "like": 2.0, "bookmark": 3.0}
    assert cfg._parse_pairs("view=1, like=2,bookmark=3") == {"view": 1.0, "like": 2.0, "bookmark": 3.0}
    with pytest.raises(ValueError):
        cfg._parse_pairs("view")
