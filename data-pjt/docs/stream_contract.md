# 스트리밍 파이프라인 입력·출력 계약 (7회차)

Producer와 Consumer는 서로의 코드를 import 하지 않고 **이 계약만 공유**합니다. 계약은 `producer/messages.py`(쓰는 쪽)와 `consumer/flink_state.py`·`consumer/events.py`(읽는 쪽)에 구현되어 있고, `tests/test_kafka_producer.py` 가 Producer 출력이 Consumer 검증을 통과하는지 확인합니다.

- 인코딩: UTF-8 JSON, 메시지 하나에 JSON 객체 하나
- 시각: UTC ISO 8601, 끝에 `Z` (예: `2026-11-13T01:25:48Z`, 소수 초 허용). Consumer는 `+09:00` 같은 오프셋 표기도 받아 UTC로 바꾸지만, 시간대가 없는 값은 거부합니다.
- 버전: `schema_version` 정수. 현재 `1`. 호환되지 않는 변경은 값을 올리고, Consumer는 모르는 버전을 `UNSUPPORTED_SCHEMA_VERSION` 으로 분리합니다.

## 1. 입력: 토픽 `news-articles`

| 항목 | 값 |
|---|---|
| key | 정규화 URL (UTF-8). 같은 기사는 같은 파티션으로 가서 기사 단위 순서가 보장됨 |
| value | 아래 JSON |
| 파티션 / 복제 | 3 / 1 (단일 브로커) |
| 보존 | 7일 (`KAFKA_LOG_RETENTION_HOURS=168`) |

| 필드 | 자료형 | 필수 | 규칙 |
|---|---|---|---|
| `schema_version` | integer | 키·값 필수 | `1` |
| `message_type` | string | 선택 | `"news_article"` (사람이 토픽을 볼 때 구분용) |
| `article_id` | string | 키·값 필수 | 기사 식별값. `url` 의 UTF-8 바이트에 대한 sha256 16진수 64자. `url` 과 일치해야 함 |
| `url` | string | 키·값 필수 | http(s) 절대 URL, 2048자 이하, 공백·fragment 없음. Producer가 추적 파라미터(`utm_*`, `fbclid` 등)와 fragment를 제거해 정규화 |
| `title` | string | 키·값 필수 | 정제 후 1~500자 |
| `content` | string | 키·값 필수 | 본문 또는 요약. 정제 후 1~100,000자 |
| `source` | string | 키·값 필수 | 수집원 이름. 1~100자 |
| `writer` | string / null | 선택 | 없으면 `"미상"`. 255자까지 저장 |
| `source_category` | string / null | 선택 | 수집원이 준 분야. 50자까지 저장 |
| `published_at` | string / null | 키 필수, 값은 null 허용 | 발행 시각. null 은 "발행 시각 미상". 값이 있으면 형식이 맞아야 하고 수집 시각보다 하루 넘게 미래일 수 없음 |
| `collected_at` | string | 키·값 필수 | 수집 시각 |

수집원별 필드 매핑(Producer, `producer/rss.py`): RSS `description`/Atom `summary`/`content:encoded` → `content`, `dc:creator`/`author` → `writer`, `pubDate`/`published`/`updated`/`dc:date` → `published_at`, `category`/`dc:subject` → `source_category`, `link`(Atom은 `link@href`) → `url`.

예시:

```json
{"schema_version":1,"message_type":"news_article","article_id":"d8c09b35f6c416d13f2dad4754437dd868a8f8fd9335ec45b004947b9942ca98","url":"https://example.com/news/1?id=1","title":"AI 뉴스 첫 번째","content":"첫 기사 요약입니다.","source":"경향신문","writer":"기자 A","source_category":"기술","published_at":"2026-11-05T23:15:00Z","collected_at":"2026-11-13T02:00:38Z"}
```

## 2. 입력: 토픽 `user-events` (F706)

| 항목 | 값 |
|---|---|
| key | `user_id` (같은 사용자의 이벤트 순서 보장). 없어도 처리됨 |
| value | 아래 JSON |

| 필드 | 자료형 | 필수 | 규칙 |
|---|---|---|---|
| `schema_version` | integer | 필수 | `1` |
| `message_type` | string | 선택 | `"user_event"` |
| `event_id` | string | 필수 | 이벤트 식별값. 영문·숫자·`._:-` 1~64자. 같은 값은 한 번만 저장 |
| `user_id` | string | 필수 | 같은 문자 규칙 1~64자 |
| `event_type` | string | 필수 | `view`, `click`, `like`, `bookmark`, `share`, `search` (`config/domain.json`) |
| `occurred_at` | string | 필수 | 발생 시각 |
| `article_url` | string / null | `search` 외 필수 | 대상 기사 URL. Consumer가 sha256으로 `article_id` 를 계산해 함께 저장 |
| `article_id` | string | 선택 | 보내면 `article_url` 의 sha256과 일치해야 함 |
| `properties` | object | 선택 | 부가 정보(체류 시간, 검색어 등). 직렬화 4096바이트 이하 |

```json
{"schema_version":1,"message_type":"user_event","event_id":"evt-sample-0001","user_id":"user-001","event_type":"view","article_url":"https://example.com/stream/1","occurred_at":"2026-11-13T01:20:00Z","properties":{"dwell_seconds":42,"referrer":"home"}}
```

## 3. 처리 결과와 오류 코드

메시지 한 건은 반드시 다음 중 하나로 끝나며, taskmanager 로그의 `[토픽] 결과 …` 한 줄과 대응합니다.

| 결과 | 의미 | DB |
|---|---|---|
| `inserted` | 새 기사(또는 새 이벤트) | 행 추가 |
| `unchanged` | 같은 내용의 재수집 | `last_seen_at`, `seen_count`, `sources` 만 갱신 |
| `updated` | 내용 변경 | 같은 행을 최신본으로 교체, `updated_at` 갱신 |
| `reenriched` | 내용은 같고 가공 결과만 보강 (기본값 → GMS, 1회차 행의 첫 가공) | 가공 컬럼 교체 |
| `repaired-…` | Flink 상태는 "동일"인데 DB에 같은 내용의 행이 없어 다시 가공해 저장 | 행 추가 또는 교체 |
| `stale` | 이미 처리한 것보다 먼저 수집된 다른 내용 | 변화 없음 |
| `duplicate` | 같은 `event_id` 의 이벤트 | 변화 없음 |
| `error recorded` | 처리하지 못해 분리 | `stream_error` 에 기록 |

| 단계 | 코드 | 발생 조건 |
|---|---|---|
| parse | `EMPTY_MESSAGE` | 빈 메시지 |
| parse | `JSON_PARSE_ERROR` | JSON 문법 오류, `NaN` 등 비표준 값 |
| parse | `NOT_JSON_OBJECT` | 최상위가 객체가 아님(배열, 문자열 등) |
| parse | `MISSING_FIELD` | 필수 키 누락 (누락된 키 이름을 모두 기록) |
| parse | `UNSUPPORTED_SCHEMA_VERSION` | `schema_version` 이 정수 1이 아님 |
| validate | `MISSING_VALUE`, `EMPTY_FIELD`, `INVALID_TYPE`, `FIELD_TOO_LONG` | 필수 값이 null, 정제 후 빈 문자열, 문자열이 아님, 길이 초과 |
| validate | `INVALID_URL` | http(s) 절대 URL이 아님, 공백·제어문자·fragment 포함 |
| validate | `INVALID_ARTICLE_ID`, `ARTICLE_ID_MISMATCH` | 64자 16진수가 아님, URL의 sha256과 다름 |
| validate | `INVALID_PUBLISHED_AT`, `INVALID_COLLECTED_AT`, `INVALID_OCCURRED_AT` | 형식 오류, 시간대 없음, 없는 날짜, (발행 시각) 수집보다 하루 넘게 미래 |
| validate | `INVALID_EVENT_ID`, `INVALID_USER_ID`, `INVALID_EVENT_TYPE`, `MISSING_ARTICLE_URL`, `INVALID_ARTICLE_URL`, `INVALID_PROPERTIES` | 이벤트 필드 오류 |
| process | `UNEXPECTED_ERROR` | 검증·가공 중 예기치 못한 예외 |
| sink | `DB_REJECTED` | DB가 값을 거부(자료형·제약 위반). 연결 장애는 오류로 기록하지 않고 Job 재시작으로 재처리 |

한 메시지에 문제가 여러 개면 `error_message` 에 모두 적고 첫 문제의 코드를 대표 코드로 씁니다.

## 4. 출력: PostgreSQL

DDL 원본은 `postgres/init.sql` 이고 구조·정책 설명은 [`schema.md`](schema.md)에 있습니다.

**`news_article`** — URL 하나에 한 행

| 컬럼 | 자료형 | 출처 | 설명 |
|---|---|---|---|
| `id` | BIGSERIAL PK | DB | 내부 번호 |
| `article_id` | CHAR(64) UNIQUE | 메시지 | sha256(url) |
| `url` | TEXT UNIQUE | 메시지 | 기사 식별 기준 |
| `title`, `content`, `writer` | TEXT, TEXT, VARCHAR(255) | 메시지(정제) | 최신본 |
| `source` / `sources` | TEXT / TEXT[] | 메시지 | 처음 저장한 수집원 / 이 URL을 제공한 모든 수집원 |
| `source_category` | VARCHAR(50) | 메시지 | 수집원이 준 분야 |
| `category` | VARCHAR(50) | 가공 | 서비스 분야 (`config/domain.json`), 기본 `미분류` |
| `keywords` | JSON | 가공 | 문자열 배열 |
| `embedding` | VECTOR(1536) | 가공 | 제목 + 본문 앞부분의 임베딩 |
| `embedding_model` | TEXT | 가공 | 임베딩을 만든 모델 (`text-embedding-3-small`, `local-hash-v1` …) |
| `published_at` | TIMESTAMPTZ NULL | 메시지 | 발행 시각 |
| `collected_at` | TIMESTAMPTZ | 메시지 | 최초 수집 시각 (재수집해도 유지) |
| `last_seen_at` | TIMESTAMPTZ | 메시지 | 가장 최근에 확인된 수집 시각 |
| `updated_at` | TIMESTAMPTZ | 메시지 | 내용이 마지막으로 바뀐 수집 시각 |
| `seen_count` | INTEGER | 누적 | 서로 다른 수집 시각에 확인된 횟수 |
| `content_hash` | CHAR(64) | 가공 | 제목·본문·기자·수집원 분야·발행 시각의 sha256. 변경 감지용 |
| `enrich_status` | TEXT | 가공 | `pending`(Flink 미처리, 1회차 행) / `gms` / `fallback`(기본값) |
| `enrich_attempts`, `enrich_error` | INTEGER, TEXT | 가공 | 같은 내용에 대한 GMS 시도 횟수, 기본값을 쓴 사유 |
| `processed_at` | TIMESTAMPTZ | DB | Flink가 마지막으로 가공 결과를 쓴 시각 |

**`stream_error`** — 처리하지 못한 메시지. `(topic, stage, error_code, payload_hash)` 가 같으면 행을 늘리지 않고 `seen_count`, `last_seen_at` 만 갱신합니다. `raw_payload` 는 원문 앞 8,000자입니다.

**`user_event`** — `event_id`(PK), `user_id`, `event_type`, `article_id`, `article_url`, `occurred_at`, `received_at`, `properties`(JSON). 기사 테이블과 외래 키로 묶지 않으므로 기사보다 이벤트가 먼저 도착해도 저장됩니다. 조회 시 `article_id` 로 조인합니다.

## 5. 전달 보장

- Producer: `acks=all`, 재시도 5회. 전송 후 브로커 응답을 모두 확인해 `sent_count` / `failed_count` 로 기록합니다.
- Flink: 체크포인트(기본 10초)마다 Kafka 오프셋을 커밋합니다. 장애 후에는 마지막 체크포인트부터 다시 읽으므로 같은 메시지가 두 번 처리될 수 있습니다(at-least-once).
- 저장: 다시 처리해도 결과가 같도록 만들었습니다. 기사 행은 `UNIQUE(url)`, 이벤트는 `event_id`, `seen_count` 는 수집 시각이 더 늦을 때만 증가합니다. 따라서 최종 저장 결과는 메시지를 한 번만 처리한 것과 같습니다.
