-- 7회차 저장 결과 점검 SQL (F703·F704·F706). 실행 예 (Git Bash 등 입력 리다이렉션 가능한 셸):
--   docker compose -f docker-compose-postgres.yml exec -T postgres psql -U newsuser -d news < postgres/verify_stream.sql
\echo '1. 행 수 / 중복 URL / 가공되지 않은 행'
SELECT COUNT(*) AS total_articles,
       COUNT(*) FILTER (WHERE enrich_status = 'gms')      AS enriched_by_gms,
       COUNT(*) FILTER (WHERE enrich_status = 'fallback') AS enriched_by_default,
       COUNT(*) FILTER (WHERE enrich_status = 'pending')  AS not_processed_yet
  FROM news_article;
SELECT url, COUNT(*) AS duplicate_rows FROM news_article GROUP BY url HAVING COUNT(*) > 1;

\echo '2. 가공 결과: 분야, 키워드, 임베딩 차원·모델'
SELECT id, LEFT(title, 40) AS title, source_category, category, keywords::text AS keywords,
       vector_dims(embedding) AS embedding_dims, embedding_model, enrich_status, enrich_attempts
  FROM news_article
 WHERE processed_at IS NOT NULL
 ORDER BY processed_at DESC LIMIT 10;

\echo '3. 반복·변경 입력의 흔적: 같은 URL 은 한 행, seen_count 와 updated_at 으로 구분'
SELECT id, LEFT(title, 40) AS title, seen_count, collected_at, last_seen_at, updated_at,
       (updated_at > collected_at) AS content_was_updated, sources
  FROM news_article
 ORDER BY seen_count DESC, last_seen_at DESC LIMIT 10;

\echo '4. 분야별·가공 상태별 기사 수'
SELECT category, enrich_status, COUNT(*) AS articles
  FROM news_article GROUP BY category, enrich_status ORDER BY articles DESC;

\echo '5. 가공 실패(기본값 적용) 사유'
SELECT LEFT(enrich_error, 80) AS reason, COUNT(*) AS articles, MAX(enrich_attempts) AS max_attempts
  FROM news_article WHERE enrich_status = 'fallback'
 GROUP BY 1 ORDER BY articles DESC LIMIT 10;

\echo '6. 분리된 오류 메시지 (토픽·단계·코드별)'
SELECT topic, stage, error_code, COUNT(*) AS distinct_messages, SUM(seen_count) AS total_seen,
       MAX(last_seen_at) AS last_seen_at
  FROM stream_error GROUP BY topic, stage, error_code ORDER BY topic, stage, error_code;
SELECT id, topic, stage, error_code, LEFT(error_message, 70) AS message, LEFT(raw_payload, 60) AS raw
  FROM stream_error ORDER BY last_seen_at DESC LIMIT 10;

\echo '7. 사용자 이벤트 (F706): 종류별 건수와 최근 이벤트'
SELECT event_type, COUNT(*) AS events, COUNT(DISTINCT user_id) AS users
  FROM user_event GROUP BY event_type ORDER BY events DESC;
SELECT e.event_id, e.user_id, e.event_type, e.occurred_at, LEFT(a.title, 30) AS article_title
  FROM user_event e LEFT JOIN news_article a ON a.article_id = e.article_id
 ORDER BY e.occurred_at DESC LIMIT 10;

\echo '8. 임베딩 활용 예: 가장 최근 기사와 비슷한 기사 (같은 모델로 만든 벡터끼리만 비교)'
WITH target AS (
    SELECT id, embedding, embedding_model FROM news_article
     WHERE embedding IS NOT NULL ORDER BY last_seen_at DESC, id DESC LIMIT 1)
SELECT a.id, LEFT(a.title, 40) AS title, a.category,
       ROUND((1 - (a.embedding <=> t.embedding))::numeric, 4) AS cosine_similarity
  FROM news_article a, target t
 WHERE a.id <> t.id AND a.embedding_model = t.embedding_model
 ORDER BY a.embedding <=> t.embedding LIMIT 5;
