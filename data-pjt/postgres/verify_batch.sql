-- 8회차 배치 입력 조회값 점검 SQL (F802·F803·F805·F806).
-- 리포트(batch/output/daily/dt=<날짜>/metrics.json, PDF)의 수치를 DB 에서 직접 다시 세어 대조한다.
-- 기간 경계는 배치와 같다: [처리 날짜 00:00, 다음 날 00:00) 서울 시간, collected_at 기준.
--
-- 실행 예 (Git Bash 등 입력 리다이렉션이 되는 셸). 날짜를 생략하면 어제(서울 시간)를 쓴다.
--   docker compose -f docker-compose-postgres.yml exec -T postgres psql -U newsuser -d news -v target_date=2026-11-26 < postgres/verify_batch.sql
-- PowerShell:
--   Get-Content postgres/verify_batch.sql | docker compose -f docker-compose-postgres.yml exec -T postgres psql -U newsuser -d news -v target_date=2026-11-26
\if :{?target_date}
\else
SELECT ((NOW() AT TIME ZONE 'Asia/Seoul')::date - 1)::text AS target_date \gset
\endif
\echo '처리 날짜:' :target_date
SELECT (:'target_date'::date)::timestamp AT TIME ZONE 'Asia/Seoul'     AS window_start,
       (:'target_date'::date + 1)::timestamp AT TIME ZONE 'Asia/Seoul' AS window_end \gset

\echo '1. 입력 행 수 (metrics.json 의 input.row_count, Airflow check_input 로그의 row_count 와 같아야 함)'
SELECT COUNT(*) AS input_rows, COUNT(DISTINCT url) AS distinct_urls,
       MIN(collected_at AT TIME ZONE 'Asia/Seoul') AS first_collected_kst,
       MAX(collected_at AT TIME ZONE 'Asia/Seoul') AS last_collected_kst
  FROM news_article
 WHERE collected_at >= :'window_start' AND collected_at < :'window_end';

\echo '2. 분야별 기사 수 (category_counts.csv 와 같아야 함. 빈 분야는 미분류로 센다)'
SELECT category, COUNT(*) AS article_count
  FROM (SELECT COALESCE(NULLIF(BTRIM(category), ''), '미분류') AS category
          FROM news_article
         WHERE collected_at >= :'window_start' AND collected_at < :'window_end') AS cleaned
 GROUP BY category ORDER BY article_count DESC, category COLLATE "C";

\echo '3. 수집원별 · 가공 상태별 기사 수 (source_counts.csv, metrics.json 의 enrich_status_counts)'
SELECT source, COUNT(*) AS article_count
  FROM news_article
 WHERE collected_at >= :'window_start' AND collected_at < :'window_end'
 GROUP BY source ORDER BY article_count DESC, source COLLATE "C";
SELECT enrich_status, COUNT(*) AS article_count
  FROM news_article
 WHERE collected_at >= :'window_start' AND collected_at < :'window_end'
 GROUP BY enrich_status ORDER BY article_count DESC, enrich_status;

\echo '4. 반복 키워드 상위 15개 (keyword_counts.csv 의 앞부분과 같아야 함. 기사마다 한 번, 2건 이상)'
SELECT keyword, COUNT(*) AS article_count
  FROM (SELECT DISTINCT a.id, LOWER(BTRIM(REGEXP_REPLACE(k.value, '\s+', ' ', 'g'))) AS keyword
          FROM news_article a
         CROSS JOIN LATERAL json_array_elements_text(
               CASE WHEN json_typeof(a.keywords) = 'array' THEN a.keywords ELSE '[]'::json END) AS k(value)
         WHERE a.collected_at >= :'window_start' AND a.collected_at < :'window_end') AS per_article
 WHERE keyword <> ''
 GROUP BY keyword HAVING COUNT(*) >= 2
 ORDER BY article_count DESC, keyword COLLATE "C" LIMIT 15;

\echo '5. 최근 7일의 날짜별 입력 행 수 (기간 비교 리포트의 "DB 조회 건수" 열과 같아야 함)'
SELECT (collected_at AT TIME ZONE 'Asia/Seoul')::date AS dt, COUNT(*) AS input_rows
  FROM news_article
 WHERE collected_at >= (:'target_date'::date - 6)::timestamp AT TIME ZONE 'Asia/Seoul'
   AND collected_at < :'window_end'
 GROUP BY 1 ORDER BY 1;

\echo '6. 기간 경계 확인: 처리 날짜의 첫 행·마지막 행과 바로 앞뒤 행'
(SELECT '기간 직전' AS position, id, collected_at AT TIME ZONE 'Asia/Seoul' AS collected_kst, LEFT(title, 30) AS title
   FROM news_article WHERE collected_at < :'window_start' ORDER BY collected_at DESC LIMIT 1)
UNION ALL
(SELECT '기간 첫 행', id, collected_at AT TIME ZONE 'Asia/Seoul', LEFT(title, 30)
   FROM news_article WHERE collected_at >= :'window_start' AND collected_at < :'window_end'
  ORDER BY collected_at, id LIMIT 1)
UNION ALL
(SELECT '기간 마지막 행', id, collected_at AT TIME ZONE 'Asia/Seoul', LEFT(title, 30)
   FROM news_article WHERE collected_at >= :'window_start' AND collected_at < :'window_end'
  ORDER BY collected_at DESC, id DESC LIMIT 1)
UNION ALL
(SELECT '기간 직후', id, collected_at AT TIME ZONE 'Asia/Seoul', LEFT(title, 30)
   FROM news_article WHERE collected_at >= :'window_end' ORDER BY collected_at LIMIT 1);
