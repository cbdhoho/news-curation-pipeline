"""기사 간 관련 콘텐츠 추천 (F901~F904).

흐름
  1. 기준 기사 확인        : 없음·임베딩 결측·영벡터·평가 시각 이후 기사 → 입력 오류
  2. 후보 검색 (SQL)       : 의미 유사도 상위 K개 + 최근 D일 발행 기사 M개 → 합집합(중복 제거)
                            평가 시각 이후 발행·수집, 임베딩 결측·영벡터·차원 불일치 기사와
                            기준 기사와 임베딩 모델이 다른 기사(GMS ↔ local-hash-v1)는 후보에서 뺀다.
  3. 점수 계산 (파이썬)    : 두 후보군에 같은 점수 함수 적용
                            의미·키워드·제목·분류·최신성·발행 시점 근접도 → 가중합
  4. 제외                  : 동일 제목, 기준 기사와 사실상 같은 기사, 낮은 관련도, 후보끼리 제목 중복
  5. 순위                  : 종합 점수 → 의미 점수 → 최신 발행 → 기사 ID 순으로 동점 처리, 상위 N개
  6. 저장 (save_result)    : 같은 기준 기사·평가 시각의 결과를 한 트랜잭션에서 교체 + 실행 이력 기록
"""
from __future__ import annotations

import json
import math
import re
import unicodedata
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime

from psycopg2.extras import Json, execute_values

import rec_db
from rec_config import SCORE_KEYS, UNKNOWN_CATEGORIES, RecParams

INPUT_VIEW = "rec_article_input"
USER_ACTIONS_VIEW = "rec_user_actions"

# ── 입력 오류 ──────────────────────────────────────────────────────────────
ERROR_MESSAGES = {
    "not_found": "기준 기사가 없습니다.",
    "no_embedding": "기준 기사의 임베딩이 없습니다.",
    "invalid_embedding": "기준 기사의 임베딩이 영벡터라 유사도를 계산할 수 없습니다.",
    "future_article": "기준 기사가 평가 시각 이후에 발행 또는 수집되었습니다.",
}


class RecommendationInputError(Exception):
    """기준 기사 자체로는 추천을 계산할 수 없는 경우 (F903 입력 오류)."""

    def __init__(self, code: str, detail: str = ""):
        self.code = code
        self.message = ERROR_MESSAGES.get(code, code) + (f" ({detail})" if detail else "")
        super().__init__(self.message)


# ── 데이터 구조 ────────────────────────────────────────────────────────────
@dataclass
class Article:
    article_id: object
    title: str
    source: str | None
    category: set
    keywords: set
    published_at: datetime
    collected_at: datetime
    embedding_model: str | None = None


@dataclass
class Candidate:
    article: Article
    cosine: float
    pools: list


@dataclass
class ScoredCandidate:
    candidate: Candidate
    scores: dict
    total: float
    reason: str | None = None   # 제외 사유 (None이면 통과)
    rank: int | None = None

    @property
    def article(self) -> Article:
        return self.candidate.article


@dataclass
class RecommendationResult:
    base: Article
    evaluated_at: datetime
    params: RecParams
    items: list = field(default_factory=list)            # 최종 추천 (순위순)
    candidate_count: int = 0                              # 두 후보군 합집합 크기
    excluded: Counter = field(default_factory=Counter)    # 사유별 제외 개수
    excluded_items: list = field(default_factory=list)    # --explain 용
    prefilter: dict = field(default_factory=dict)         # 후보 조회 단계에서 빠진 기사 수 (선택)

    @property
    def status(self) -> str:
        return "ok" if self.items else "empty"


EXCLUDE_REASONS = {
    "same_title": "기준 기사와 제목이 같음",
    "duplicate_of_base": "기준 기사와 사실상 같은 기사 (제목·의미 유사도 기준 초과)",
    "low_relevance": "관련도가 낮음 (의미 유사도 또는 종합 점수 기준 미달)",
    "duplicate_title": "이미 추천한 기사와 제목이 겹침",
    "invalid_embedding": "유사도 계산 불가",
    "beyond_top_n": "상위 N개 밖 (제외가 아니라 개수 제한)",
}


# ── 텍스트 정규화 ──────────────────────────────────────────────────────────
_TITLE_TAGS = re.compile(
    r"\[[^\]]*\]|【[^】]*】|<[^>]*>"
    r"|\((?:종합|속보|단독|상보|사진|영상|그래픽|\d+보|종합\d*보)\)"
)
_NON_WORD = re.compile(r"[\W_]+")


def normalize_title(title: str | None) -> str:
    """[속보]·(종합) 같은 말머리와 공백·문장부호를 지운 비교용 제목."""
    text = unicodedata.normalize("NFKC", title or "")
    text = _TITLE_TAGS.sub(" ", text).lower()
    return _NON_WORD.sub("", text)


def title_bigrams(normalized: str) -> set:
    """한국어 제목은 조사가 붙어 띄어쓰기 단위 비교가 약하므로 글자 2-gram을 쓴다."""
    if len(normalized) < 2:
        return {normalized} if normalized else set()
    return {normalized[i:i + 2] for i in range(len(normalized) - 1)}


def _normalize_label(text: str) -> str:
    text = unicodedata.normalize("NFKC", str(text)).strip().lstrip("#").strip().lower()
    return re.sub(r"\s+", " ", text)


def parse_labels(value) -> set:
    """키워드·분류 값을 집합으로 만든다.

    text[] 리스트, "a, b, c" 문자열, JSON 배열 문자열, jsonb 객체({키워드: 점수}),
    KeyBERT 형식([["키워드", 0.7], ...]) 등을 모두 받는다.
    """
    if value is None:
        return set()
    if isinstance(value, dict):
        items = list(value.keys())
    elif isinstance(value, (list, tuple, set)):
        items = list(value)
    elif isinstance(value, str):
        text = value.strip()
        if text[:1] in ("[", "{"):
            try:
                return parse_labels(json.loads(text))
            except json.JSONDecodeError:
                if text.startswith("{") and text.endswith("}"):  # '{a,b}' 배열 리터럴
                    text = text[1:-1]
        items = re.split(r"[,;|\n]+", text)
    else:
        items = [value]

    labels = set()
    for item in items:
        if isinstance(item, (list, tuple)) and item:
            item = item[0]
        elif isinstance(item, dict):
            item = item.get("keyword") or item.get("word") or item.get("text") or item.get("name")
        if item is None:
            continue
        label = _normalize_label(item).strip("\"'")
        if label:
            labels.add(label)
    return labels


_UNKNOWN_CATEGORY_LABELS = {_normalize_label(c) for c in UNKNOWN_CATEGORIES}


def parse_category(value) -> set:
    """분류 집합. '미분류'처럼 분류가 없다는 뜻의 값은 빼서 '미분류'끼리 같은 분류로 보지 않게 한다."""
    return parse_labels(value) - _UNKNOWN_CATEGORY_LABELS


def jaccard(a: set, b: set) -> float:
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


# ── 점수 ───────────────────────────────────────────────────────────────────
def score_candidate(base: Article, base_bigrams: set, cand: Candidate,
                    as_of: datetime, params: RecParams) -> tuple[dict, float]:
    """두 후보군 모두에 같은 점수 함수를 적용한다. 모든 항목은 0~1."""
    art = cand.article
    semantic = min(1.0, max(0.0, cand.cosine))
    keyword = jaccard(base.keywords, art.keywords)
    title = jaccard(base_bigrams, title_bigrams(normalize_title(art.title)))
    category = 1.0 if base.category and (base.category & art.category) else 0.0
    age_h = max(0.0, (as_of - art.published_at).total_seconds() / 3600)
    freshness = 0.5 ** (age_h / params.freshness_half_life_h)
    gap_h = abs((art.published_at - base.published_at).total_seconds()) / 3600
    proximity = 0.5 ** (gap_h / params.proximity_half_life_h)

    scores = {
        "semantic": semantic, "keyword": keyword, "title": title,
        "category": category, "freshness": freshness, "proximity": proximity,
    }
    scores = {k: round(v, 6) for k, v in scores.items()}
    total = round(sum(params.weights[k] * scores[k] for k in SCORE_KEYS), 6)
    return scores, total


def _id_key(article_id):
    return (0, article_id, "") if isinstance(article_id, int) else (1, 0, str(article_id))


def _sort_key(item: ScoredCandidate):
    # 동점 기준: 종합 점수 → 의미 점수 → 최신 발행 → 기사 ID (항상 같은 순서가 나오게)
    return (-item.total, -item.scores["semantic"], -item.article.published_at.timestamp(),
            _id_key(item.article.article_id))


def rank_candidates(base: Article, candidates: list, as_of: datetime, params: RecParams):
    """점수 계산 → 제외 → 정렬 → 후보끼리 중복 제거 → 상위 N개."""
    base_norm = normalize_title(base.title)
    base_bigrams = title_bigrams(base_norm)
    passed, excluded = [], []

    for cand in candidates:
        if cand.cosine is None or math.isnan(cand.cosine):
            excluded.append(ScoredCandidate(cand, {k: 0.0 for k in SCORE_KEYS}, 0.0, "invalid_embedding"))
            continue
        scores, total = score_candidate(base, base_bigrams, cand, as_of, params)
        item = ScoredCandidate(cand, scores, total)
        cand_norm = normalize_title(cand.article.title)
        if cand_norm and cand_norm == base_norm:
            item.reason = "same_title"
        elif scores["title"] >= params.dup_title or cand.cosine >= params.dup_semantic:
            item.reason = "duplicate_of_base"
        elif scores["semantic"] < params.min_semantic or total < params.min_total:
            item.reason = "low_relevance"
        (excluded if item.reason else passed).append(item)

    passed.sort(key=_sort_key)
    selected, selected_titles = [], []
    for item in passed:
        norm = normalize_title(item.article.title)
        bigrams = title_bigrams(norm)
        if any(norm == t or jaccard(bigrams, b) >= params.dup_title for t, b in selected_titles):
            item.reason = "duplicate_title"
            excluded.append(item)
            continue
        if len(selected) >= params.top_n:
            item.reason = "beyond_top_n"
            excluded.append(item)
            continue
        item.rank = len(selected) + 1
        selected.append(item)
        selected_titles.append((norm, bigrams))

    excluded.sort(key=_sort_key)
    return selected, excluded


# ── DB 조회 ────────────────────────────────────────────────────────────────
def _to_article(row) -> Article:
    return Article(
        article_id=row["article_id"],
        title=row["title"] or "",
        source=row["source"],
        category=parse_category(row["category"]),
        keywords=parse_labels(row["keywords"]),
        published_at=row["published_at"],
        collected_at=row["collected_at"],
        embedding_model=row.get("embedding_model"),
    )


def coerce_article_id(conn, raw):
    """명령줄에서 받은 문자열 ID를 입력 뷰의 기사 ID 타입에 맞춘다. 맞출 수 없으면 None."""
    if not isinstance(raw, str):
        return raw
    with conn.cursor() as cur:
        cur.execute(
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute "
            "WHERE attrelid = to_regclass(%s) AND attname = 'article_id'",
            (INPUT_VIEW,),
        )
        row = cur.fetchone()
    id_type = row[0] if row else "text"
    raw = raw.strip()
    if id_type in ("bigint", "integer", "smallint"):
        return int(raw) if re.fullmatch(r"-?\d+", raw) else None
    if id_type == "uuid":
        try:
            return str(uuid.UUID(raw))
        except ValueError:
            return None
    return raw


def load_base(conn, article_id, as_of: datetime) -> tuple[Article, int]:
    """기준 기사를 읽고 입력 오류를 구분한다. (기사, 임베딩 차원)을 돌려준다."""
    if article_id is None:
        raise RecommendationInputError("not_found", "기사 ID 형식이 맞지 않음")
    with rec_db.dict_cursor(conn) as cur:
        cur.execute(
            f"""
            SELECT article_id, title, source, category, keywords, published_at, collected_at,
                   embedding_model,
                   embedding IS NULL AS no_embedding,
                   CASE WHEN embedding IS NOT NULL THEN vector_dims(embedding) END AS dims,
                   CASE WHEN embedding IS NOT NULL THEN vector_norm(embedding) END AS norm
            FROM {INPUT_VIEW}
            WHERE article_id = %s
            LIMIT 1
            """,
            (article_id,),
        )
        row = cur.fetchone()
    if row is None:
        raise RecommendationInputError("not_found", f"article_id={article_id}")
    if row["no_embedding"]:
        raise RecommendationInputError("no_embedding", f"article_id={article_id}")
    if not row["norm"]:
        raise RecommendationInputError("invalid_embedding", f"article_id={article_id}")
    if row["published_at"] is None:
        raise RecommendationInputError("not_found", "발행·수집 시각이 없음")
    if row["published_at"] > as_of or (row["collected_at"] and row["collected_at"] > as_of):
        raise RecommendationInputError(
            "future_article",
            f"발행 {row['published_at']:%Y-%m-%d %H:%M}, 수집 {row['collected_at']:%Y-%m-%d %H:%M}, "
            f"평가 시각 {as_of:%Y-%m-%d %H:%M}",
        )
    return _to_article(row), row["dims"]


# 후보 조건: 평가 시각 이전에 발행·수집됐고, 기준 기사와 같은 구조(차원)·같은 모델의 유효한 임베딩이 있는 기사
_ELIGIBLE = """
      a.article_id <> %(base_id)s
      AND a.embedding IS NOT NULL
      AND vector_dims(a.embedding) = %(dims)s
      AND vector_norm(a.embedding) > 0
      AND a.embedding_model IS NOT DISTINCT FROM %(model)s
      AND a.published_at <= %(as_of)s
      AND a.collected_at <= %(as_of)s"""
# 기사 테이블을 한 번만 읽고 거리도 기사마다 한 번만 계산한 뒤(1536차원은 읽는 비용이 크다),
# 두 후보군을 각각 골라 이어 붙인다. 같은 기사는 파이썬에서 하나로 합친다.
CANDIDATE_SQL = f"""
WITH base AS (
    SELECT embedding FROM {INPUT_VIEW} WHERE article_id = %(base_id)s LIMIT 1
),
eligible AS MATERIALIZED (
    SELECT a.article_id, a.title, a.source, a.category, a.keywords, a.published_at, a.collected_at,
           a.embedding <=> b.embedding AS distance
    FROM {INPUT_VIEW} a CROSS JOIN base b
    WHERE {_ELIGIBLE}
)
(   -- 의미 유사도 상위 K개 (pgvector 코사인 거리 <=>)
    SELECT 'semantic' AS pool, e.*, 1 - e.distance AS cosine
    FROM eligible e
    ORDER BY e.distance, e.article_id
    LIMIT %(semantic_k)s
)
UNION ALL
(   -- 평가 시각 기준 최근 D일 안에 발행된 기사 중 최신 M개
    SELECT 'recent' AS pool, e.*, 1 - e.distance AS cosine
    FROM eligible e
    WHERE e.published_at >= %(as_of)s - make_interval(days => %(recent_days)s)
    ORDER BY e.published_at DESC, e.article_id
    LIMIT %(recent_k)s
)
"""

PREFILTER_SQL = f"""
SELECT count(*) FILTER (WHERE published_at > %(as_of)s OR collected_at > %(as_of)s) AS future_article,
       count(*) FILTER (WHERE embedding IS NULL)                                     AS no_embedding,
       count(*) FILTER (WHERE embedding IS NOT NULL AND vector_norm(embedding) = 0)  AS zero_embedding,
       count(*) FILTER (WHERE embedding IS NOT NULL AND vector_dims(embedding) <> %(dims)s) AS other_dims,
       count(*) FILTER (WHERE embedding IS NOT NULL
                          AND embedding_model IS DISTINCT FROM %(model)s)            AS other_model
FROM {INPUT_VIEW}
WHERE article_id <> %(base_id)s
"""


def fetch_candidates(conn, base: Article, dims: int, as_of: datetime, params: RecParams) -> list:
    with rec_db.dict_cursor(conn) as cur:
        cur.execute(CANDIDATE_SQL, {
            "base_id": base.article_id, "dims": dims, "model": base.embedding_model, "as_of": as_of,
            "semantic_k": params.semantic_k, "recent_days": params.recent_days,
            "recent_k": params.recent_k,
        })
        rows = cur.fetchall()
    merged = {}  # 두 후보군에 모두 있는 기사는 한 번만 (중복 제거)
    for r in rows:
        if r["article_id"] in merged:
            if r["pool"] not in merged[r["article_id"]].pools:
                merged[r["article_id"]].pools.append(r["pool"])
            continue
        cosine = float(r["cosine"]) if r["cosine"] is not None else float("nan")
        merged[r["article_id"]] = Candidate(_to_article(r), cosine, [r["pool"]])
    for cand in merged.values():
        cand.pools.sort()
    return list(merged.values())


def recommend(conn, article_id, as_of: datetime, params: RecParams | None = None,
              with_prefilter: bool = False) -> RecommendationResult:
    """기준 기사 하나의 관련 기사 상위 N개를 계산한다 (저장은 하지 않음)."""
    params = params or RecParams.from_env()
    base, dims = load_base(conn, article_id, as_of)
    candidates = fetch_candidates(conn, base, dims, as_of, params)
    selected, excluded = rank_candidates(base, candidates, as_of, params)
    result = RecommendationResult(
        base=base, evaluated_at=as_of, params=params, items=selected,
        candidate_count=len(candidates),
        excluded=Counter(item.reason for item in excluded),
        excluded_items=excluded,
    )
    if with_prefilter:
        with rec_db.dict_cursor(conn) as cur:
            cur.execute(PREFILTER_SQL, {"as_of": as_of, "dims": dims, "model": base.embedding_model,
                                        "base_id": base.article_id})
            result.prefilter = dict(cur.fetchone())
    return result


# ── 저장 ───────────────────────────────────────────────────────────────────
def record_run(conn, *, batch_id: str, requested_id, base_id, evaluated_at: datetime, status: str,
               error_code: str | None = None, error_message: str | None = None,
               candidate_count: int | None = None, result_count: int | None = None,
               excluded: dict | None = None, params: RecParams | None = None,
               started_at: datetime | None = None) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO related_news_runs
                (batch_id, base_article_id, requested_id, evaluated_at, status, error_code,
                 error_message, candidate_count, result_count, excluded, params, started_at, finished_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, now()), now())
            RETURNING run_id
            """,
            (batch_id, base_id, str(requested_id), evaluated_at, status, error_code, error_message,
             candidate_count, result_count, Json(excluded) if excluded is not None else None,
             Json(json.loads(params.to_json())) if params else None, started_at),
        )
        return cur.fetchone()[0]


def save_result(conn, result: RecommendationResult, batch_id: str,
                started_at: datetime | None = None) -> int:
    """같은 기준 기사·평가 시각의 기존 결과를 지우고 새 결과를 넣는다 (재실행해도 중복 없음).

    트랜잭션 커밋·롤백은 호출하는 쪽에서 한다. 실패하면 롤백되어 기존 결과가 그대로 남는다.
    """
    base_id = result.base.article_id
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM related_news WHERE base_article_id = %s AND evaluated_at = %s",
            (base_id, result.evaluated_at),
        )
    run_id = record_run(
        conn, batch_id=batch_id, requested_id=base_id, base_id=base_id,
        evaluated_at=result.evaluated_at, status=result.status,
        candidate_count=result.candidate_count, result_count=len(result.items),
        excluded=dict(result.excluded), params=result.params, started_at=started_at,
    )
    if result.items:
        rows = [
            (base_id, item.article.article_id, result.evaluated_at, item.rank, item.total,
             item.scores["semantic"], item.scores["keyword"], item.scores["title"],
             item.scores["category"], item.scores["freshness"], item.scores["proximity"],
             item.candidate.pools, run_id)
            for item in result.items
        ]
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO related_news
                    (base_article_id, related_article_id, evaluated_at, rank, total_score,
                     semantic_score, keyword_score, title_score, category_score,
                     freshness_score, proximity_score, candidate_pools, run_id)
                VALUES %s
                """,
                rows,
            )
    return run_id


def fetch_stored(conn, base_id, evaluated_at: datetime):
    """저장된 결과와 그 평가 시각의 마지막 실행 상태를 읽는다 (명령줄 결과와 대조할 때 사용)."""
    with rec_db.dict_cursor(conn) as cur:
        cur.execute(
            """
            SELECT status, error_code, result_count FROM related_news_runs
            WHERE base_article_id = %s AND evaluated_at = %s AND status IN ('ok', 'empty')
            ORDER BY run_id DESC LIMIT 1
            """,
            (base_id, evaluated_at),
        )
        run = cur.fetchone()
        cur.execute(
            """
            SELECT related_article_id, rank, total_score, semantic_score, keyword_score, title_score,
                   category_score, freshness_score, proximity_score
            FROM related_news WHERE base_article_id = %s AND evaluated_at = %s ORDER BY rank
            """,
            (base_id, evaluated_at),
        )
        rows = cur.fetchall()
    return run, rows


def new_batch_id(prefix: str = "cli") -> str:
    return f"{prefix}-{datetime.now():%Y%m%d%H%M%S}-{uuid.uuid4().hex[:6]}"
