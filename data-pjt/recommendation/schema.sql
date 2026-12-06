-- ============================================================================
-- 9회차 추천 모듈 스키마
--   기사 ID 컬럼의 타입 자리는 setup_schema.py가 news_article.article_id 의 타입
--   (character(64), url 의 sha256)으로 바꿔서 실행한다. IF NOT EXISTS로 만들어 여러 번 실행해도 안전하다.
--   원본 기사 테이블과의 외래 키는 setup_schema.py가 따로 추가한다.
--   입력 뷰(rec_article_input, rec_user_actions)도 setup_schema.py가 만든다.
-- ============================================================================

-- 1) 기사별 추천 결과 ---------------------------------------------------------
--    같은 기준 기사·같은 평가 시각에는 한 벌의 결과만 존재한다.
--    재실행하면 그 평가 시각의 결과를 통째로 교체한다 (refresh_related_news.py).
CREATE TABLE IF NOT EXISTS related_news (
    base_article_id     {{ARTICLE_ID_TYPE}} NOT NULL,    -- 기준 기사
    related_article_id  {{ARTICLE_ID_TYPE}} NOT NULL,    -- 추천 기사
    evaluated_at        TIMESTAMPTZ NOT NULL,            -- 평가 시각: 이 시각 이전 기사만 후보
    rank                SMALLINT NOT NULL CHECK (rank >= 1),
    total_score         DOUBLE PRECISION NOT NULL,       -- 종합 점수 (0~1)
    semantic_score      DOUBLE PRECISION NOT NULL,       -- 임베딩 코사인 유사도
    keyword_score       DOUBLE PRECISION NOT NULL,       -- 키워드 겹침
    title_score         DOUBLE PRECISION NOT NULL,       -- 제목 겹침
    category_score      DOUBLE PRECISION NOT NULL,       -- 같은 분류 여부
    freshness_score     DOUBLE PRECISION NOT NULL,       -- 후보 최신성
    proximity_score     DOUBLE PRECISION NOT NULL,       -- 기준 기사와 발행 시점 근접도
    candidate_pools     TEXT[] NOT NULL,                 -- 후보군 출처 {semantic, recent}
    run_id              BIGINT,                          -- related_news_runs.run_id
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (base_article_id, evaluated_at, rank),
    CONSTRAINT related_news_no_dup UNIQUE (base_article_id, evaluated_at, related_article_id),
    CONSTRAINT related_news_not_self CHECK (base_article_id <> related_article_id)
);
CREATE INDEX IF NOT EXISTS idx_related_news_related ON related_news (related_article_id);

-- 2) 실행 이력 -----------------------------------------------------------------
--    정상(ok)·빈 결과(empty)·입력 오류(input_error)·갱신 실패(failed)를 모두 남긴다.
--    빈 결과는 related_news에 행이 없으므로, "계산했는데 0건"과 "아직 계산 안 함"을
--    이 테이블로 구분한다.
CREATE TABLE IF NOT EXISTS related_news_runs (
    run_id          BIGSERIAL PRIMARY KEY,
    batch_id        TEXT NOT NULL,                       -- Airflow run_id 또는 cli-...
    base_article_id {{ARTICLE_ID_TYPE}},                 -- 타입이 맞지 않는 입력이면 NULL
    requested_id    TEXT NOT NULL,                       -- 요청받은 그대로의 기사 ID
    evaluated_at    TIMESTAMPTZ NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('ok', 'empty', 'input_error', 'failed')),
    error_code      TEXT,                                -- not_found, no_embedding, future_article ...
    error_message   TEXT,
    candidate_count INTEGER,                             -- 후보 수 (중복 제거 후)
    result_count    INTEGER,                             -- 저장한 추천 수
    excluded        JSONB,                               -- 제외 사유별 개수
    params          JSONB,                               -- 이번 계산에 쓴 파라미터
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_related_news_runs_base
    ON related_news_runs (base_article_id, evaluated_at DESC);
CREATE INDEX IF NOT EXISTS idx_related_news_runs_batch ON related_news_runs (batch_id);

-- 3) 서비스가 조회할 현재 추천 ----------------------------------------------------
--    기사별로 가장 최근에 "성공"(ok 또는 empty)한 평가 시각의 결과만 보여 준다.
--    갱신이 실패하면 실패한 시각은 무시되므로 기존 결과가 그대로 유지된다.
CREATE OR REPLACE VIEW related_news_current AS
WITH latest AS (
    SELECT DISTINCT ON (base_article_id) base_article_id, evaluated_at
    FROM related_news_runs
    WHERE status IN ('ok', 'empty') AND base_article_id IS NOT NULL
    ORDER BY base_article_id, evaluated_at DESC, run_id DESC
)
SELECT r.*
FROM latest l
JOIN related_news r
  ON r.base_article_id = l.base_article_id
 AND r.evaluated_at = l.evaluated_at;

-- (심화 F905) 사용자 행동은 7회차 user_event 테이블을 그대로 읽는다 (뷰 rec_user_actions).
