# 배치 파이프라인 입력·출력 계약 (8회차)

배치 모듈은 이전 회차의 코드(`producer/`, `consumer/`)를 import 하지 않고 **저장된 테이블과 이 계약만** 사용합니다. 계약은 `batch/dags/scripts/batch_common.py`(기간·조회 SQL·결과 구성)에 구현되어 있고, `tests/test_batch_common.py` 와 `tests/test_batch_pipeline.py` 가 확인합니다.

- 버전: 결과 JSON 의 `schema_version` 정수. 현재 `1`. 호환되지 않게 바꾸면 값을 올립니다.
- 인코딩: UTF-8. CSV 는 줄바꿈 LF, 머리글 1행, 값에 쉼표·따옴표가 있으면 큰따옴표로 감싸고 따옴표는 두 번(`""`) 씁니다.
- 시각: 오프셋이 붙은 ISO 8601(`2026-11-26T00:00:00+09:00`). `*_utc` 필드와 실행 기록은 UTC(`Z`).

## 1. 입력: PostgreSQL `news_article`

7회차의 Flink Job이 채우는 테이블입니다(`postgres/init.sql`). 배치는 읽기만 하고 수정하지 않습니다(원본 보존).

| 컬럼 | 자료형 | 배치에서의 쓰임 | 누락·이상값 처리 |
|---|---|---|---|
| `collected_at` | TIMESTAMPTZ NOT NULL | **기간을 자르는 시각** (최초 수집 시각, 재수집해도 바뀌지 않음) | NOT NULL 이라 누락 없음 |
| `url` | TEXT UNIQUE | 기사 식별 기준. 같은 url 은 한 건으로 셈 | 같은 url 이 여러 행이면 `id` 가 가장 큰 행만 집계 |
| `id` | BIGSERIAL | 중복 행 중 하나를 고르는 기준 | - |
| `category` | VARCHAR(50) | 분야별 기사 수 | NULL·공백 → `미분류` |
| `keywords` | JSON (문자열 배열) | 반복 키워드 | NULL, 배열이 아닌 값, 해석 불가 → 빈 배열(건수는 `keywords_unparseable_count` 에 기록) |
| `source` | TEXT | 수집원별 기사 수(대조용) | NULL·공백 → `미상` |
| `enrich_status` | TEXT | 가공 상태별 기사 수(입력 품질) | NULL·공백 → `unknown` |

읽지 않는 컬럼: `title`, `content`, `embedding VECTOR(1536)`(Spark JDBC 가 모르는 자료형) 등. 조회문은 필요한 컬럼만 고릅니다.

```sql
SELECT id, url, source, category, enrich_status,
       CAST(keywords AS TEXT) AS keywords_json, collected_at AS event_time
  FROM news_article
 WHERE collected_at >= TIMESTAMPTZ '2026-11-26T00:00:00+09:00'
   AND collected_at <  TIMESTAMPTZ '2026-11-27T00:00:00+09:00'
```

시간 기준을 `collected_at` 으로 고른 이유: `published_at` 은 NULL 일 수 있고 발행사가 준 값이라 과거·미래 값이 섞입니다. `last_seen_at`·`updated_at` 은 재수집 때마다 바뀌어 같은 기사가 다른 날짜로 옮겨 갑니다. `collected_at` 은 한 번 정해지면 변하지 않으므로 **끝난 날짜를 다시 조회해도 같은 행 집합**이 나옵니다(분야·키워드는 재가공으로 바뀔 수 있음 → 4장 재실행 정책).

## 2. 처리 날짜와 기간

| 용어 | 정의 |
|---|---|
| 실행 기준 시각 | 예약·backfill 실행은 그 회차의 예정 시각(Airflow `data_interval_end`), 수동 실행은 실행을 누른 시각(`logical_date`) |
| 처리 날짜 `target_date` | 실행 기준 시각을 `BATCH_TIMEZONE`(기본 `Asia/Seoul`)으로 바꾼 날짜의 **전날**. `--conf '{"target_date": "YYYY-MM-DD"}'` 로 직접 지정 가능 |
| 처리 기간 | `[target_date 00:00, target_date+1일 00:00)` — **시작 포함, 종료 제외** |

예: 매일 01:00 KST 실행 → `2026-11-27 01:00 KST` 실행분의 처리 날짜는 `2026-11-26`, 처리 기간은 `[2026-11-26T00:00:00+09:00, 2026-11-27T00:00:00+09:00)` = UTC `[2026-11-25T15:00:00Z, 2026-11-26T15:00:00Z)`.

경계가 반열린 구간이므로 `23:59:59.999` 의 행은 그날에, `00:00:00.000` 의 행은 다음 날에 한 번만 들어갑니다. 조회문은 오프셋이 붙은 리터럴을 쓰므로 DB 세션 시간대와 무관합니다.

## 3. 처리 규칙

| 지표 | 계산 |
|---|---|
| 입력 행 수 `input.row_count` | 처리 기간의 행 수 (중복 제거 전) |
| 기사 수 `input.article_count` | url 기준 중복 제거 후 행 수. 이후 모든 지표의 분모 |
| 분야별 기사 수 | `category` 별 기사 수. 도메인 설정(`config/domain.json`)의 분야는 기사가 없어도 0건으로 포함. 비중 = 건수 ÷ 기사 수 (소수 4자리) |
| 반복 키워드 | 키워드를 앞뒤 공백 제거 → 연속 공백 1칸 → 영문 소문자로 맞추고, **기사 안의 중복을 제거**한 뒤 키워드별 기사 수를 셈. `REPORT_KEYWORD_MIN_COUNT`(기본 2)건 이상만 "반복", 리포트에는 상위 `REPORT_KEYWORD_TOP_N`(기본 15)개 |
| 정렬 | 건수 내림차순, 같으면 이름의 문자 코드 오름차순 (재실행해도 순서가 같도록 고정) |
| 검증값 | 분야별 합계 = 수집원별 합계 = 기사 수 (`checks`), Airflow 사전 조회 행 수 = Spark 입력 행 수 (`precheck`) |

빈 입력(0행): 오류가 아니라 **상태**입니다. `status = "EMPTY"` 인 결과와 1쪽짜리 PDF 를 남기고 DAG 는 성공합니다. `REPORT_FAIL_ON_EMPTY=true` 이면 `check_input` 에서 재시도 없이 실패합니다.

## 4. 출력: 파일시스템 `batch/output/` (컨테이너 `/opt/airflow/output`)

```text
batch/output/
├─ daily/
│  ├─ _runs.jsonl                          # 반영 이력 (추가만 함)
│  └─ dt=2026-11-26/                       # 처리 날짜마다 디렉터리 하나
│     ├─ metrics.json                      # 집계 결과 전체 (아래 표)
│     ├─ category_counts.csv               # category, article_count, share
│     ├─ keyword_counts.csv                # keyword, article_count  (1건짜리 포함 전체)
│     ├─ source_counts.csv                 # source, article_count
│     └─ daily_report_20261126.pdf         # 요약·차트·표·대조 결과
├─ comparison/
│  ├─ _runs.jsonl
│  └─ dt=2026-11-26/                       # 기준일마다 디렉터리 하나 (F806)
│     ├─ comparison.json
│     ├─ category_by_date.csv              # date, category, article_count, share
│     ├─ keyword_trend.csv                 # keyword, date, article_count
│     ├─ commentary.json                   # 규칙 기반 해설 + AI 해설(있으면)과 출처
│     └─ period_comparison_20261126.pdf
└─ _staging/                               # 임시 경로. 반영되면 사라짐
```

경로의 `dt=YYYY-MM-DD` 는 Hive 방식 파티션 이름입니다. Spark 로 여러 날짜의 같은 CSV 를 `basePath = .../daily` 옵션과 함께 읽으면 날짜가 `dt` 컬럼으로 붙습니다(기간 비교가 이렇게 읽습니다). 이후 HDFS 로 옮길 때도 같은 구조를 그대로 올리면 됩니다.

### `metrics.json`

| 필드 | 내용 |
|---|---|
| `schema_version`, `report_type` | `1`, `"daily_news_report"` |
| `target_date`, `timezone` | 처리 날짜, 기준 시간대 |
| `window` | `start`, `end`, `start_utc`, `end_utc`, `boundary: "[start, end)"`, `time_column` |
| `status` | `"OK"` 또는 `"EMPTY"` |
| `input` | `table`, `row_count`, `article_count`, `duplicates_dropped`, `uncategorized_count`, `no_keywords_count`, `keywords_unparseable_count`, `first_event_time`, `last_event_time`, `default_category` |
| `metrics.category_counts[]` | `category`, `article_count`, `share` |
| `metrics.keyword_counts[]` | `keyword`, `article_count` (반복 키워드 상위 N) |
| `metrics.keyword_summary` | `distinct_keywords`, `repeated_keywords`, `min_repeat`, `top_n` |
| `metrics.source_counts[]`, `metrics.enrich_status_counts[]` | 이름, `article_count` |
| `checks` | `category_sum`, `category_sum_equals_input`, `source_sum`, `source_sum_equals_input` |
| `precheck` | Airflow 사전 조회 `row_count` 와 `matches` (해시에 넣지 않음) |
| `metrics_hash` | 위 항목 중 `run`·`precheck` 를 뺀 내용의 sha256. **같은 입력이면 같은 값** |
| `run` | `run_id`, `generated_at`, `spark_master`, `spark_app_id`, `spark_version` (해시에 넣지 않음) |

### `comparison.json` (F806)

| 필드 | 내용 |
|---|---|
| `base_date`, `period` | 기준일, `start_date`·`end_date`·`days` |
| `basis` | `previous_day`(전일), `average_over`(평균 기준 설명), `keyword_min_count`, `time_column` |
| `status` | `"OK"`, 또는 기준일보다 앞선 결과가 없으면 `"INSUFFICIENT"` |
| `dates[]` | `date`, `result`(`OK`/`EMPTY`/`MISSING`), `input_count`, `metrics_hash`, `db_count`(지금 DB 에서 다시 센 값), `matches_db` |
| `totals` | `base`, `previous_day`, `delta`, `delta_pct`, `prev_avg`, `prev_days`, `delta_vs_avg` |
| `category_by_date[]`, `category_change[]` | 날짜×분야 건수·비중, 분야별 기준일·전일·차이·직전 평균·비중 변화(%p) |
| `keyword_trend[]`, `rising_keywords[]`, `new_keywords[]` | 기준일 상위 반복 키워드의 날짜별 건수, 직전 평균보다 늘어난 키워드, 이전 날짜에 없던 키워드 |
| `checks` | `all_available_dates_match_db`, `mismatched_dates`, `missing_dates`, `missing_dates_with_data` |

비교 기준: **전일** = 기준일 하루 전 날짜의 일간 결과(없으면 전일 대비를 계산하지 않음, 0으로 간주하지 않음). **직전 평균** = 비교 기간 중 기준일보다 앞선 날짜 가운데 일간 결과가 있는 날짜의 평균(빈 입력은 0건으로 포함, 결과 없음은 제외).

## 5. 저장·재실행 정책

1. Spark 집계와 PDF 는 `_staging/<종류>/dt=<날짜>/<run_id>/` 에 먼저 만듭니다. 같은 실행의 재시도는 이 디렉터리를 비우고 다시 씁니다.
2. `validate_metrics` 가 대조에 실패하면 반영하지 않습니다 → **최종 경로의 이전 결과는 그대로** 남습니다.
3. `publish_result` 가 필요한 파일이 모두 있는지 확인한 뒤 최종 디렉터리를 **통째로 교체**합니다(같은 날짜 재실행 = 덮어쓰기). 날짜마다 디렉터리가 하나뿐이라 결과가 중복되지 않습니다.
4. 교체할 때마다 `_runs.jsonl` 에 한 줄을 추가합니다: `published_at`, `target_date`, `status`, `action`, `metrics_hash`, `previous_metrics_hash`, `run_id`, 파일별 sha256.

| `action` | 의미 |
|---|---|
| `created` | 그 날짜의 첫 결과 |
| `replaced_same` | 재실행했고 지표가 이전과 같음 (`metrics_hash` 동일, PDF 의 sha256 도 동일) |
| `replaced_changed` | 재실행했고 지표가 달라짐 (그 사이 입력이 바뀜: 늦게 도착한 기사, 재가공으로 바뀐 분야·키워드 등) |

PDF 에는 생성 시각을 넣지 않으므로 같은 지표로 다시 만들면 바이트까지 같은 파일이 나옵니다. 실행 시각과 실행 ID 는 `metrics.json` 의 `run` 과 `_runs.jsonl` 에 남습니다.
