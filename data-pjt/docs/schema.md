# DB 저장 구조와 정제·처리 기준

> 1회차(RSS → DB 직접 저장) 기준으로 쓴 문서에 **7회차(Kafka → Flink → DB)** 내용을 더했습니다. 7회차에서 추가·변경된 부분은 아래 [7회차 추가 사항](#7회차-추가-사항-kafka-flink-가공-저장)에 모았고, 메시지와 컬럼의 전체 계약은 [`stream_contract.md`](stream_contract.md)에 있습니다.

## ERD (논리 구조)

```text
news_article                        collection_run
+--------------------------+        +----------------------------+
| PK id BIGSERIAL          |        | PK id BIGSERIAL            |
| UNIQUE url TEXT          |        | source TEXT                |
| title TEXT               |        | feed_url TEXT              |
| content TEXT             |        | started_at TIMESTAMPTZ     |
| writer VARCHAR(255)      |        | finished_at TIMESTAMPTZ    |
| category VARCHAR(50)     |        | fetched_count INTEGER      |
| source TEXT              |        | inserted_count INTEGER     |
| sources TEXT[]           |        | updated_count INTEGER      |
| published_at TIMESTAMPTZ |        | unchanged_count INTEGER    |
| collected_at TIMESTAMPTZ |        | skipped_count INTEGER      |
| last_seen_at TIMESTAMPTZ |        | failed_count INTEGER       |
| updated_at TIMESTAMPTZ   |        | status TEXT                |
| seen_count INTEGER       |        | error_message TEXT         |
| keywords JSON            |        +----------------------------+
+--------------------------+
```

`news_article`는 URL 하나에 기사 한 행, `collection_run`은 **RSS 수집원별 실행 1회에 행 1건**입니다. 두 테이블은 집계 기록과 기사 본문을 독립적으로 보존하고, 직접 FK는 사용하지 않습니다. SQL DDL 원본은 `postgres/init.sql`입니다.

## 저장 항목 정책

- `url`: https/http URL만 허용, host 소문자, URL fragment 제거, `utm_*`/`fbclid` 등 추적 파라미터 제거. 나머지 쿼리스트링은 유지. 고유 식별자이므로 `UNIQUE`.
- `title`, `content`: RSS에서 제공한 제목과 HTML 제거한 **내용 또는 요약**. 둘 중 하나가 비면 건너뜀.
- `writer`: 없으면 문자열 `미상`, 255자 한도. `category`: 없으면 `미분류`, 50자 한도.
- `source`: **최초 저장한 뉴스 수집원**. `sources`: 동일 URL을 제공한 **모든 수집원**의 중복 없는 배열. 실제 원문 출처와 RSS 수집 채널은 반드시 일치하지 않을 수 있음.
- `published_at`: RSS pubDate/published/updated/date를 UTC로 정규화해 `TIMESTAMPTZ`에 저장. 누락·해석 불가 → `NULL`. 타임존이 표시되지 않은 날짜는 UTC로 가정하는 팀 정책.
- `collected_at`: **최초 성공 저장 시각**. 재수집 시 유지. `last_seen_at`: **가장 최근 확인 시각**. `updated_at`: 마지막 핵심 필드 변경 시각. `seen_count`: DB에 해당 URL이 성공적으로 관측된 누적 횟수.
- `keywords`: 1회차에서는 비워 둔 예비 JSON 컬럼. **7회차부터 Flink가 가공한 키워드 배열을 저장**한다.

## 중복·변경 정책

1. 정규화 URL로 `INSERT ... ON CONFLICT(url) DO NOTHING`.
2. 처음 등록되는 URL이면 `inserted`.
3. 존재하면 `SELECT ... FOR UPDATE`로 잠그고 제목·요약·기자·분야·발행 시각·추가 출처 여부 비교.
4. 변경이면 `updated`, 동일하면 `unchanged`로 집계하되 `seen_count`/`last_seen_at` 업데이트.
5. 한 URL이 다른 RSS에도 실리면 신규 기사로 중복 저장하지 않고 `sources` 배열에 이름을 추가. 단, 기사 제목/요약이 다를 때는 **마지막 정상 수집본으로 업데이트**한다.

## 예외·오류 정책

- RSS 통신: 타임아웃, HTTP 429/500/502/503/504이면 1, 2초(최대 4초) 간격으로 `HTTP_RETRIES`만큼 재시도. 그 외 4xx는 즉시 실패로 기록.
- 10MB보다 큰 응답이나 XML 파싱 실패는 해당 수집원 실행 전체 실패로 `collection_run.status='failed'` 및 `error_message` 기록.
- 한 RSS 항목에 필수 URL/제목/요약이 없으면 `skipped_count` 증가, 다른 기사는 정상 진행.
- DB 저장 시 개별 항목 오류는 SQL SAVEPOINT로 격리해 `failed_count` 증가, 다른 항목 계속 진행. 연결 자체의 오류는 파일 로그에 남김. DB가 다운된 경우 DB 안에 실패 기록을 남길 수 없으므로 **콘솔/파일 로그가 기준 증거**.
- 수집 회차 종료 시 `fetched`, `inserted`, `updated`, `unchanged`, `skipped`, `failed` 개별 카운터 기록. 실패가 없는 부분 누락은 `partial`, 네트워크 전체 실패는 `failed`.

## 초기화·기존 볼륨 대응

- 새 DB 컨테이너는 `postgres/init.sql`을 실행.
- 제공 예제로 만든 기존 `news_article` 테이블이라도 수집기가 실행될 때 `ensure_schema()`가 누락 컬럼을 추가하고 `writer/published_at` NOT NULL 제약을 완화.
- 기존 볼륨에서 DDL만 수동 적용하려면 `postgres/migrate.sql`을 실행. **볼륨 삭제를 기본 해결책으로 쓰지 않음.**
- PostgreSQL의 `TIMESTAMPTZ`는 세션 타임존에 따라 출력이 달라질 수 있으나 날짜 비교는 UTC 기준 정규화한 인스턴트로 수행함.

## 7회차 추가 사항 (Kafka → Flink 가공 저장)

### 구조

```text
news_article (7회차에 추가된 컬럼)        stream_error                         user_event
+------------------------------+        +---------------------------------+  +---------------------------+
| UNIQUE article_id CHAR(64)   |        | PK id BIGSERIAL                 |  | PK event_id VARCHAR(64)   |
| source_category VARCHAR(50)  |        | topic TEXT                      |  | user_id VARCHAR(64)       |
| embedding VECTOR(1536)       |        | stage TEXT (parse/validate/     |  | event_type VARCHAR(20)    |
| embedding_model TEXT         |        |             process/sink)       |  | article_id CHAR(64)       |
| content_hash CHAR(64)        |        | error_code TEXT                 |  | article_url TEXT          |
| enrich_status TEXT           |        | error_message TEXT              |  | occurred_at TIMESTAMPTZ   |
|   (pending/gms/fallback)     |        | payload_hash CHAR(64)           |  | received_at TIMESTAMPTZ   |
| enrich_attempts INTEGER      |        | raw_payload TEXT                |  | properties JSON           |
| enrich_error TEXT            |        | first_seen_at / last_seen_at    |  +---------------------------+
| processed_at TIMESTAMPTZ     |        | seen_count INTEGER              |
+------------------------------+        | UNIQUE(topic, stage, error_code,|
                                        |        payload_hash)            |
                                        +---------------------------------+
```

- `news_article` 은 테이블을 새로 만들지 않고 컬럼을 더했다. 1회차에 저장한 행은 `enrich_status = 'pending'` 으로 남아 있다가 같은 URL이 Kafka로 다시 들어오면 **그 행에서** 가공된다(행이 늘지 않음).
- `category` 의 의미가 바뀐다. 1회차에는 RSS가 준 분야를 그대로 넣었지만, 7회차부터는 서비스 분야(`config/domain.json` 의 목록)이고 RSS가 준 값은 `source_category` 에 보존한다.
- `embedding` 을 위해 `vector` 확장이 필요하다(`CREATE EXTENSION IF NOT EXISTS vector`, 이미지 `pgvector/pgvector:pg16`).
- `user_event` 는 `news_article` 과 외래 키로 묶지 않는다. 두 흐름이 독립적이어서 이벤트가 기사보다 먼저 도착할 수 있기 때문이다.

### 저장 항목 정책 (7회차)

- `article_id`: `url` 의 sha256. 고정 길이 식별값으로, 이벤트(`user_event.article_id`)와 조인할 때 쓴다. 기존 행은 스키마 적용 때 채워진다.
- `content_hash`: 제목·본문·기자·수집원 분야·발행 시각의 sha256. 수집 시각과 수집원은 넣지 않으므로 재수집이나 다른 수집원의 같은 기사는 "변경"이 아니다.
- `collected_at` 은 최초 수집 시각으로 고정, `last_seen_at` 은 가장 늦은 수집 시각, `updated_at` 은 내용이 마지막으로 바뀐 수집 시각이다. 세 값 모두 **메시지의 `collected_at`** 에서 오므로 Flink가 언제 처리했는지(`processed_at`)와 구분된다.
- `seen_count` 는 메시지의 수집 시각이 저장된 `last_seen_at` 보다 늦을 때만 1 증가한다. 같은 메시지가 재처리되어도 값이 변하지 않는다.
- `enrich_status`: `gms`(모델 가공 완료), `fallback`(기본값 적용, `enrich_error` 에 사유), `pending`(아직 Flink가 처리하지 않음).

### 중복·변경 정책 (7회차)

1. Flink가 URL별 상태(`content_hash`, `enrich_status`, `enrich_attempts`, 최근 수집 시각)로 신규·변경·재시도·동일·역순을 먼저 가린다. 상태가 없으면(Job 재시작 직후) DB의 같은 값을 읽어 온다.
2. Sink는 `INSERT … ON CONFLICT (url) DO NOTHING` 후, 이미 있으면 `SELECT … FOR UPDATE` 로 잠그고 저장된 `content_hash` 와 비교해 `update` / `reenrich` / `touch` / `stale` 중 하나를 수행한다(`consumer/db_sink.py` 의 `plan_write`).
3. 이미 `gms` 로 가공된 행은 같은 내용의 재처리로 덮어쓰거나 `fallback` 으로 낮추지 않는다.
4. 저장된 것보다 먼저 수집된 다른 내용은 반영하지 않는다(`stale`).

### 초기화·기존 볼륨 대응 (7회차)

- `postgres/init.sql` 은 반복 실행할 수 있다. 새 볼륨에서는 컨테이너 초기화 때, 기존 볼륨에서는 Flink Job의 연산자가 시작할 때(`PgWriter.ensure_schema`) 또는 1회차 수집기가 시작할 때 적용된다.
- 여러 Job·서브태스크가 동시에 시작해도 DDL이 겹치지 않도록 advisory lock 을 잡고, 이미 적용돼 있으면 건너뛴다.
- 수동 적용: `docker compose -f docker-compose-postgres.yml exec -T postgres psql -U newsuser -d news < postgres/migrate.sql`
