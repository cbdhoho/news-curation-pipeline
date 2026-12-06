# 1회차 뉴스 수집·PostgreSQL 실제 실행 검증 보고서

- 실행 시작(UTC): 2026-11-06T04:34:07.860811+00:00
- 보고서 작성(UTC): 2026-11-06T04:34:44.376189+00:00
- **종합 판정: PASS**
- 설정: 새 .env 생성(무작위 DB 비밀번호 사용, Git 제외)
- 본 문서는 실행 프로그램이 실제 실행과 SQL 조회값을 근거로 생성함. 미실행은 성공으로 표시하지 않음.

## 단계별 실행

| 단계 | 결과 |
|---|---|
| 단위 테스트 | PASS |
| Python 의존성 | PASS |
| Docker 실행 | PASS |
| PostgreSQL 연결 | PASS |
| RSS 실수집 2회 | PASS |
| PostgreSQL 통합 검증 | PASS |
| PostgreSQL SQL 조회 | PASS |

## 이번 실행에서 수집된 RSS 회차별 결과

| 수집원 | 상태 | 읽은 수 | 신규 | 변경 | 중복확인 | 건너뜀 | 저장 실패 | 오류 |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 경향신문 | success | 50 | 50 | 0 | 0 | 0 | 0 |  |
| BBC News | success | 35 | 35 | 0 | 0 | 0 | 0 |  |
| 경향신문 | success | 50 | 0 | 0 | 50 | 0 | 0 |  |
| BBC News | success | 35 | 0 | 0 | 35 | 0 | 0 |  |

## SQL 저장 결과 (실제 PostgreSQL)

- article_count: **85**
- duplicate_url_groups: **0**
- missing_required_rows: **0**
- run_count: **4**
- multi_source_articles: **0**

### 수집원별 기사 수

| 수집원 | 기사 수 |
|---|---:|
| 경향신문 | 50 |
| BBC News | 35 |

### 저장 기사 예시 (SQL SELECT)

| 출처 | 제목 | URL |
|---|---|---|
| BBC News | Russell Brand found guilty of rape and sexual assault | https://www.bbc.co.uk/news/articles/ckyvrze96y70o?at_medium=RSS&at_campaign=rss |
| BBC News | Global tech stocks plunge as US midterms add to AI slowdown fears | https://www.bbc.co.uk/news/articles/cmn04705rd8jo?at_medium=RSS&at_campaign=rss |
| BBC News | Met chief warns policing 'heading for failure' without reform | https://www.bbc.co.uk/news/articles/cvglww2r307ko?at_medium=RSS&at_campaign=rss |
| BBC News | Firms told to publish salaries in job adverts ahead of new law | https://www.bbc.co.uk/news/articles/cmd9343z3zw2o?at_medium=RSS&at_campaign=rss |
| BBC News | California governor commutes sentences for state's 548 death row inmates | https://www.bbc.co.uk/news/articles/cqrkyyd2j8mvo?at_medium=RSS&at_campaign=rss |

### 조회 SQL

```sql
SELECT COUNT(*) FROM news_article;
SELECT COUNT(*) FROM (SELECT url FROM news_article GROUP BY url HAVING COUNT(*) > 1) AS duplicates;
SELECT COUNT(*) FROM news_article WHERE TRIM(title) = '' OR TRIM(content) = '' OR TRIM(url) = '' OR TRIM(source) = '' OR collected_at IS NULL;
SELECT id, source, title, url, published_at, collected_at FROM news_article ORDER BY last_seen_at DESC LIMIT 5;
SELECT source, status, fetched_count, inserted_count, updated_count, unchanged_count, skipped_count, failed_count, error_message FROM collection_run ORDER BY id DESC LIMIT 10;
```

## 판정 기준

- 2개 수집원/2회 수집: PASS
- 저장 기사 존재/SQL 무결성: PASS
- 수집원별 기사 실제 저장: PASS

단위 테스트만 성공했거나 샘플 RSS로만 수집된 결과는 **실제 RSS 뉴스 수집 완료**를 의미하지 않습니다.
문서가 PASS인지 확인하고 제출하세요.
