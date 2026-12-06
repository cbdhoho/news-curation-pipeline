-- 실제 DB가 가동된 후 저장 결과 SQL 점검 (F603/F604/F605/F606)
\echo '1. 총 저장 기사 / 중복 URL / 필수값 누락'
SELECT COUNT(*) AS total_articles FROM news_article;
SELECT url, COUNT(*) AS duplicate_rows FROM news_article GROUP BY url HAVING COUNT(*) > 1;
SELECT COUNT(*) AS missing_required
  FROM news_article
 WHERE TRIM(title)='' OR TRIM(content)='' OR TRIM(source)='' OR TRIM(url)=''
    OR collected_at IS NULL;
\echo '2. 원문 제목, 날짜(UTC timestamptz), 최근 확인 시각'
SELECT id, LEFT(title,50) AS title, source, published_at,
       collected_at, last_seen_at, seen_count, url
  FROM news_article ORDER BY last_seen_at DESC LIMIT 10;
\echo '3. 수집원별 누적 기사 수'
SELECT src.name AS source, COUNT(*) AS articles
  FROM news_article CROSS JOIN LATERAL UNNEST(sources) AS src(name)
 GROUP BY src.name ORDER BY articles DESC;
\echo '4. 수집 회차별 결과와 실패 원인'
SELECT id, source, status, fetched_count, inserted_count, updated_count,
       unchanged_count, skipped_count, failed_count, error_message, started_at
  FROM collection_run ORDER BY id DESC LIMIT 10;
