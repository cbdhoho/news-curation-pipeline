-- 뉴스 데이터 저장 구조: 1회차(RSS 직접 저장) + 7회차(Kafka → Flink 가공 저장).
-- 신규 데이터베이스 / 기존 DB 볼륨 모두에 반복 실행할 수 있는 DDL (idempotent).
-- 7회차부터 임베딩을 저장하므로 pgvector 확장이 필요하다 (이미지: pgvector/pgvector:pg16).

CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS news_article (
    id BIGSERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    writer VARCHAR(255),
    published_at TIMESTAMPTZ,
    collected_at TIMESTAMPTZ NOT NULL,
    source TEXT NOT NULL,
    category VARCHAR(50) NOT NULL DEFAULT '미분류',
    content TEXT NOT NULL,
    url TEXT NOT NULL UNIQUE,
    keywords JSON DEFAULT '[]'::json,
    sources TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    seen_count INTEGER NOT NULL DEFAULT 1
);

-- 제공 예제의 구 스키마가 이미 존재하는 경우 (DB 볼륨 유지 가능)
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS sources TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[];
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS seen_count INTEGER NOT NULL DEFAULT 1;
ALTER TABLE news_article ALTER COLUMN writer DROP NOT NULL;
ALTER TABLE news_article ALTER COLUMN published_at DROP NOT NULL;
UPDATE news_article
SET sources = ARRAY[source]
WHERE CARDINALITY(sources) = 0;

-- 7회차: 스트리밍 가공 결과 컬럼 (1회차로 만든 테이블에도 그대로 추가된다)
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS article_id CHAR(64);            -- sha256(url) 16진수
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS source_category VARCHAR(50);     -- 수집원이 준 원래 분야
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS embedding VECTOR(1536);          -- 제목+본문 임베딩
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS embedding_model TEXT;            -- 임베딩을 만든 모델 이름
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS content_hash CHAR(64);           -- 변경 감지용 내용 해시
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS enrich_status TEXT NOT NULL DEFAULT 'pending';
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS enrich_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS enrich_error TEXT;
ALTER TABLE news_article ADD COLUMN IF NOT EXISTS processed_at TIMESTAMPTZ;        -- Flink가 마지막으로 가공한 시각

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                    WHERE conname = 'news_article_enrich_status_check'
                      AND conrelid = 'news_article'::regclass) THEN
        ALTER TABLE news_article ADD CONSTRAINT news_article_enrich_status_check
            CHECK (enrich_status IN ('pending', 'gms', 'fallback'));
    END IF;
END $$;

-- 1회차에 저장된 행: 식별값을 채우고, RSS가 준 분야를 원 분야 컬럼으로 보존한다.
UPDATE news_article
   SET article_id = ENCODE(SHA256(CONVERT_TO(url, 'UTF8')), 'hex')
 WHERE article_id IS NULL;
UPDATE news_article
   SET source_category = category
 WHERE source_category IS NULL AND enrich_status = 'pending' AND category <> '미분류';

CREATE TABLE IF NOT EXISTS collection_run (
    id BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    feed_url TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    fetched_count INTEGER NOT NULL DEFAULT 0,
    inserted_count INTEGER NOT NULL DEFAULT 0,
    updated_count INTEGER NOT NULL DEFAULT 0,
    unchanged_count INTEGER NOT NULL DEFAULT 0,
    skipped_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('success', 'partial', 'failed')),
    error_message TEXT
);

-- 7회차: 처리하지 못한 메시지 기록 (파싱 실패·구조 불일치·검증 실패·저장 실패).
-- 같은 원문이 반복 유입되면 행을 늘리지 않고 seen_count만 올린다.
CREATE TABLE IF NOT EXISTS stream_error (
    id BIGSERIAL PRIMARY KEY,
    topic TEXT NOT NULL,
    stage TEXT NOT NULL CHECK (stage IN ('parse', 'validate', 'process', 'sink')),
    error_code TEXT NOT NULL,
    error_message TEXT NOT NULL,
    payload_hash CHAR(64) NOT NULL,
    raw_payload TEXT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    seen_count INTEGER NOT NULL DEFAULT 1,
    UNIQUE (topic, stage, error_code, payload_hash)
);

-- 7회차 선택(F706): 사용자 행동 이벤트. 뉴스 기사 흐름과 토픽·테이블을 분리한다.
CREATE TABLE IF NOT EXISTS user_event (
    event_id VARCHAR(64) PRIMARY KEY,
    user_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(20) NOT NULL,
    article_id CHAR(64),
    article_url TEXT,
    occurred_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    properties JSON NOT NULL DEFAULT '{}'::json
);

CREATE INDEX IF NOT EXISTS idx_news_article_published_at ON news_article (published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_article_last_seen_at ON news_article (last_seen_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS uq_news_article_article_id ON news_article (article_id);
CREATE INDEX IF NOT EXISTS idx_news_article_category ON news_article (category);
CREATE INDEX IF NOT EXISTS idx_collection_run_started_at ON collection_run (started_at DESC);
CREATE INDEX IF NOT EXISTS idx_stream_error_last_seen_at ON stream_error (last_seen_at DESC);
CREATE INDEX IF NOT EXISTS idx_user_event_user_time ON user_event (user_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_user_event_article ON user_event (article_id, event_type);
