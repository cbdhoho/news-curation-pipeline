# 뉴스 데이터 파이프라인 (수집 → Kafka → Flink → PostgreSQL → Airflow·Spark 배치)

뉴스 RSS를 수집해 **공통 JSON으로 Kafka에 전달**하고, **Flink에서 검증·가공**(카테고리·키워드·임베딩)한 뒤 **PostgreSQL에 중복 없이 저장**하는 스트리밍 파이프라인입니다. 1회차(RSS → PostgreSQL 직접 저장, 명세서 F601~F606) 결과물 위에 **7회차 명세서(F701~F706)** 를 이어서 구현했습니다.

여기에 **8회차 명세서(F801~F806)** 의 일간 배치를 더했습니다. 저장된 기사를 매일 Airflow 가 다시 읽어 Spark 로 집계하고 날짜별 리포트를 만듭니다. 배치의 입력 스키마, 처리 날짜, 실행 순서, 결과 검증 방법은 **0장**에 있고, 1장부터는 7회차(스트리밍) 문서입니다.

| 요구사항 | 내용 | 구현 |
|---|---|---|
| F701 필수 | Kafka Producer: 수집 뉴스 → 공통 JSON → 지정 토픽 | `producer/kafka_producer.py`, `producer/messages.py` |
| F702 필수 | Flink 스트리밍: 지속 수신, 파싱 오류 분리 | `consumer/flink_job.py`, `consumer/flink_state.py` |
| F703 필수 | 스키마 검증·정제, 카테고리·키워드·임베딩, 기본값·재시도 | `consumer/flink_state.py`, `consumer/enrich.py`, `consumer/gms.py` |
| F704 필수 | PostgreSQL 저장, 중복 방지, 변경 갱신 | `consumer/db_sink.py`, `postgres/init.sql` |
| F705 필수 | 실행 환경 구성, Kafka→Flink→DB 통합 검증, 문서화 | `docker-compose-*.yml`, `scripts/verify_stream.py`, 이 문서 |
| F706 선택 | 다중 토픽: 사용자 행동 이벤트를 별도 흐름으로 처리 | `producer/event_producer.py`, `consumer/events.py` |

> **회차 표기**: 기존 문서는 수집·저장 단계를 "1회차"로 불렀고, 스트리밍 명세서는 표지 기준 "7회차", 배치 명세서는 "8회차"입니다. 이 문서는 명세서 표기를 따릅니다.

## 0. 8회차: 배치 파이프라인 (PostgreSQL → Airflow → Spark → 날짜별 리포트)

7회차까지 `news_article` 에 쌓은 기사를 **매일 01:00(서울 시간)에 다시 읽어 전날 하루치를 Spark 로 집계**하고, 날짜별 결과(JSON·CSV·PDF)를 파일시스템에 저장하는 독립형 정기 배치 모듈입니다. 입력·출력 계약 전체는 [`docs/batch_contract.md`](docs/batch_contract.md), 요구사항별 현황은 [`docs/batch_requirements_checklist.md`](docs/batch_requirements_checklist.md)에 있습니다.

| 요구사항 | 내용 | 구현 |
|---|---|---|
| F801 필수 | Airflow 워크플로우: 일정·의존성·재시도, 처리 날짜 전달, UI·로그 확인 | `batch/dags/daily_news_report_dag.py` |
| F802 필수 | 배치 입력과 처리 범위: 입력 스키마, 기간 경계, 누락·중복 처리 | `batch/dags/scripts/batch_common.py`, `spark_daily_report.py` |
| F803 필수 | Spark 집계와 결과 생성: 분야별 기사 수, 반복 키워드, 표·차트·설명 | `spark_daily_report.py`, `batch_report.py` |
| F804 필수 | 결과 저장과 재실행 처리: 날짜별 경로, 임시 경로 → 최종 반영, 교체·이력 | `batch_store.py` |
| F805 필수 | 통합 실행과 검증: 정상·빈 입력·오류·재실행을 로그와 결과로 확인 | `docker-compose-airflow-spark.yml`, `scripts/seed_batch_sample.py`, `postgres/verify_batch.sql`, 0.7절 |
| F806 선택 | 기간별 비교와 리포트 보강: 여러 날짜 비교, 시각화, 생성형 AI 해설 | `spark_period_compare.py`, `batch_commentary.py`, `batch_report.py` |

### 0.1 검증 상태 (실행한 것과 실행하지 못한 것)

작성 환경에는 Docker 데몬이 없어 **컨테이너를 띄운 실행은 하지 못했습니다.** 같은 버전의 구성 요소를 직접 설치해 아래 범위를 실제로 실행했고, 출력은 [`docs/verification_batch/authoring/`](docs/verification_batch/authoring/)에 있습니다.

| 구분 | 내용 | 상태 |
|---|---|---|
| 테스트 54개 | 기간·설정·조회 SQL·지표 구성, 저장·재실행 정책, 해설(가짜 GMS 응답), Spark 집계·기간 비교(로컬 Spark), PDF 생성, DAG 정의 | 작성 환경에서 통과 |
| DAG 전체 실행 | **Airflow 2.10.5 + PySpark 3.5.4 + PostgreSQL 16** 에서 `airflow dags test` 로 9개 작업을 끝까지 실행 (7회차 스키마에 예제 기사를 넣은 DB) | 작성 환경에서 실행 |
| Spark standalone | pip 로 설치한 PySpark 의 master·worker(이미지와 같은 실행 방식)에 `spark-submit` — `local[2]` 와 같은 `metrics_hash` | 작성 환경에서 실행 |
| 예약 실행의 처리 날짜 | `airflow dags backfill` 로 예약 회차와 같은 경로 실행 (01:00 회차 → 전날 처리) | 작성 환경에서 실행 |
| 빈 입력·재실행·오류 | 0행 날짜, 같은 입력 재실행, 입력 변경 후 재실행, DB 접속 실패 | 작성 환경에서 실행 |
| compose 파일 | `docker compose config` 로 문법·변수 해석 확인 | 작성 환경에서 실행 |
| 이미지 빌드, 컨테이너 간 통신(Airflow ↔ Spark ↔ postgres), 스케줄러의 예약 실행, Airflow UI | 실제 컨테이너에서의 동작 | **미실행 → 0.5·0.7절 순서로 확인 필요** |
| 실제 GMS 호출(AI 해설), 실제 수집분 처리 | 실제 키·데이터 필요 | **미실행 → 확인 필요** |

### 0.2 흐름과 구조

```text
PostgreSQL news_article ──┐  (7회차 Flink Job 이 저장, 배치는 읽기만 함)
                          │
 Airflow DAG daily_news_report  (매일 01:00 KST, 실패 시 5분 간격 2회 재시도)
   resolve_window ─→ check_input ─→ spark_aggregate ─→ validate_metrics ─→ render_report ─→ publish_result
   처리 날짜·기간    입력 행 수     Spark: 분야별 기사    입력 = 집계      PDF 생성         임시 → 최종 경로
   결정              사전 조회      수·반복 키워드        대조                              (재실행은 교체)
                                                                                              │
                         publish_comparison ←─ spark_period_compare ←─ compare_gate ←────────┘   (F806)
                         해설·비교 PDF 반영      최근 7일 비교 + DB 재조회 대조

 결과: batch/output/daily/dt=YYYY-MM-DD/       metrics.json, *.csv, daily_report_YYYYMMDD.pdf
       batch/output/comparison/dt=YYYY-MM-DD/  comparison.json, *.csv, period_comparison_YYYYMMDD.pdf
```

```text
data-pjt/
├─ docker-compose-airflow-spark.yml   # Airflow(웹서버·스케줄러·메타 DB) + Spark(master·worker), 결과물 공유 경로
├─ batch/
│  ├─ Dockerfile, requirements.txt    # Airflow + Java + PySpark + JDBC 드라이버 + 한글 글꼴 (Airflow·Spark 공용 이미지)
│  ├─ dags/
│  │  ├─ daily_news_report_dag.py     # F801 일정·의존성·재시도, 처리 날짜 전달
│  │  └─ scripts/
│  │     ├─ batch_common.py           # 처리 기간, 설정, 입력 조회 SQL, 결과 구성·해시 (순수 Python)
│  │     ├─ spark_daily_report.py     # F802·F803 Spark 일간 집계
│  │     ├─ batch_report.py           # F803·F806 PDF (표·차트·설명)
│  │     ├─ batch_store.py            # F804 임시 → 최종 반영, 재실행 정책, 이력
│  │     ├─ spark_period_compare.py   # F806 Spark 기간 비교
│  │     └─ batch_commentary.py       # F806 규칙 기반 해설 + 생성형 AI 해설
│  ├─ output/                         # 결과 저장소 (Git 제외)
│  └─ logs/                           # Airflow 작업 로그 (Git 제외)
├─ scripts/seed_batch_sample.py       # 검증용 예제 기사 넣기·지우기
├─ postgres/verify_batch.sql          # 입력 조회값을 DB 에서 직접 세는 점검 SQL
├─ tests/test_batch_*.py              # 배치 테스트 54개
└─ docs/batch_contract.md, batch_requirements_checklist.md, verification_batch/
```

### 0.3 입력 스키마와 처리 범위 (F802)

입력은 7회차가 저장한 `news_article` 입니다. 배치는 읽기만 하며 아래 컬럼만 조회합니다.

| 컬럼 | 쓰임 | 누락·이상값 처리 |
|---|---|---|
| `collected_at` TIMESTAMPTZ | 기간을 자르는 시각 (최초 수집 시각) | NOT NULL |
| `url` TEXT UNIQUE, `id` | 기사 식별. 같은 url 은 한 건 | 중복이면 `id` 가 가장 큰 행만 집계 |
| `category` | 분야별 기사 수 | NULL·공백 → `미분류` |
| `keywords` JSON 배열 | 반복 키워드 | NULL·배열 아님·해석 불가 → 빈 배열 (건수는 결과에 기록) |
| `source`, `enrich_status` | 수집원별·가공 상태별 건수 (대조·품질 확인) | NULL·공백 → `미상` / `unknown` |

- **처리 날짜** = 실행 기준 시각을 서울 시간으로 바꾼 날짜의 **전날**. 예약 실행의 기준 시각은 그 회차의 예정 시각이고, 수동 실행은 실행을 누른 시각입니다. 실행 날짜와 처리 날짜는 `resolve_window` 로그에 함께 남습니다.
- **처리 기간** = `[처리 날짜 00:00, 다음 날 00:00)` 서울 시간. **시작 시각은 포함, 종료 시각은 제외**하므로 자정의 행은 다음 날에 한 번만 들어갑니다.
- 예: `2026-11-27 01:00 KST` 실행 → 처리 날짜 `2026-11-26`, 기간 `[2026-11-26T00:00:00+09:00, 2026-11-27T00:00:00+09:00)`.
- 시간 기준이 `collected_at` 인 이유: 재수집해도 바뀌지 않아 끝난 날짜를 다시 조회해도 같은 행이 나옵니다. `published_at` 은 NULL 이 있고, `last_seen_at`·`updated_at` 은 재수집 때마다 바뀝니다.

### 0.4 지표와 결과물 (F803)

| 지표 | 계산 기준 |
|---|---|
| 분야별 기사 수·비중 | url 기준 중복 제거 후 `category` 별 건수. 기사가 없는 분야도 0건으로 남김 |
| 반복 키워드 | 공백 정리·영문 소문자 통일 후 **기사마다 한 번만** 세어, 2건 이상의 기사에 나온 키워드. 리포트에는 상위 15개 |
| 수집원별·가공 상태별 건수 | 합계가 입력 기사 수와 같은지 대조하는 데도 사용 |
| 대조값 | Airflow 사전 조회 행 수 = Spark 입력 행 수, 분야별 합계 = 수집원별 합계 = 기사 수 |

결과물은 날짜마다 `batch/output/daily/dt=YYYY-MM-DD/` 에 저장됩니다: `metrics.json`(전체 수치와 대조 결과), `category_counts.csv`, `keyword_counts.csv`, `source_counts.csv`, `daily_report_YYYYMMDD.pdf`(요약 수치, 짧은 설명, 분야별 막대 차트, 반복 키워드 차트, 표, 대조 결과).

### 0.5 실행 순서

준비물은 3장과 같습니다(Docker Desktop, Python 3.10 이상). Airflow·Spark 이미지는 첫 빌드에 수 분이 걸리고 2~3GB 의 디스크를 씁니다(추정치). 배치에는 Kafka·Flink 가 필요 없으므로 메모리가 부족하면 그 둘은 내려 두어도 됩니다.

```bash
cd data-pjt
# 1) .env 에 8회차 항목 추가 (.env.example 의 "8회차" 두 블록을 복사). 최소한 다음 한 줄은 필요합니다.
#    AIRFLOW_ADMIN_PASSWORD=<Airflow UI 비밀번호>

docker network create de_net                                             # 이미 있으면 생략
docker compose -f docker-compose-postgres.yml up -d postgres             # 2) 입력 저장소
docker compose -f docker-compose-airflow-spark.yml up -d --build         # 3) Airflow + Spark
docker compose -f docker-compose-airflow-spark.yml ps -a                 #    airflow-init 은 Exited (0) 이 정상

# 4) DAG 켜기 (처음에는 일시정지 상태). 켜면 가장 최근 회차(어제 처리분)가 바로 한 번 실행됩니다.
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags unpause daily_news_report

# 5) 특정 날짜를 직접 처리
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler \
  airflow dags trigger daily_news_report --conf '{"target_date": "2026-11-26"}'
```

- Airflow UI <http://localhost:8080> (`AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`), Spark UI <http://localhost:8082>.
- PowerShell 은 버전에 따라 5)의 JSON 따옴표를 다르게 넘깁니다. `docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler bash` 로 컨테이너 셸에 들어가 `airflow dags trigger …` 를 그대로 실행하거나, UI 의 **Trigger DAG w/ config** 에서 `target_date` 칸에 날짜를 넣으면 따옴표 문제가 없습니다.
- 여러 날짜를 예약 회차처럼 한 번에 처리: `airflow dags backfill daily_news_report -s 2026-11-20 -e 2026-11-27` → 처리 날짜 11-20 ~ 11-26 (`-e` 는 마지막 처리 날짜의 다음 날).
- Spark 클러스터 없이 가볍게: `.env` 에 `SPARK_MASTER_URL=local[2]` 를 넣고 `docker compose -f docker-compose-airflow-spark.yml up -d --build airflow-webserver airflow-scheduler`.
- 결과는 호스트의 `batch/output/` 에서 바로 열 수 있고, 작업 로그는 UI 또는 `batch/logs/` 에 있습니다.

### 0.6 저장과 재실행·빈 입력·실패 정책 (F804)

| 상황 | 동작 |
|---|---|
| 결과 저장 | 임시 경로 `batch/output/_staging/…` 에서 만들고, 대조를 통과하면 `daily/dt=<처리 날짜>/` 로 옮김. 날짜마다 디렉터리 하나 |
| 같은 날짜 재실행 | 최종 디렉터리를 **통째로 교체**(덮어쓰기). 결과가 중복되지 않음. `daily/_runs.jsonl` 에 `created` / `replaced_same` / `replaced_changed` 와 이전·새 `metrics_hash` 를 한 줄씩 기록 |
| 같은 입력으로 재실행 | `metrics_hash` 와 PDF 의 sha256 이 이전과 같음 (PDF 에 생성 시각을 넣지 않음) |
| 빈 입력 (0행) | 실패가 아니라 `status = EMPTY` 결과와 1쪽 PDF 를 남기고 성공. `REPORT_FAIL_ON_EMPTY=true` 면 `check_input` 에서 재시도 없이 실패 |
| 접속 오류·Spark 실패 | 작업 실패 → `BATCH_RETRY_DELAY_MINUTES`(5분) 간격으로 `BATCH_RETRIES`(2)회 재시도. 그동안 최종 경로의 이전 결과는 그대로 |
| 대조 실패 (사전 조회 ≠ Spark 입력, 합계 ≠ 기사 수) | `validate_metrics` 가 재시도 없이 실패하고 **반영하지 않음**. 실행을 Clear 해 처음부터 다시 실행 |
| 저장 도중 실패 | 임시 경로에 필요한 파일이 다 있을 때만 교체하므로 최종 경로에 반쪽 결과가 남지 않음 |
| 원본 | `news_article` 은 읽기만 함. 결과를 지워도 같은 날짜를 다시 실행하면 복구됨 |

끝난 날짜를 다시 실행했는데 `replaced_changed` 가 나오면 그 사이 입력이 바뀐 것입니다(늦게 도착한 기사, 같은 URL 의 재가공으로 바뀐 분야·키워드). 이 경우에도 최신 입력으로 교체합니다.

### 0.7 검증 방법 (F805)

같은 사실을 **Airflow 실행 이력·작업 로그, 입력 조회 SQL, 결과 파일** 세 곳에서 확인합니다. 실제 수집분이 며칠 치 없으면 예제 기사를 먼저 넣습니다(실제 뉴스가 아닌 `source = 'batch-sample'` 행).

```bash
# 0) 예제 기사 (서울 시간 기준 3일치, 날짜마다 40건. 각 날짜의 00:00:00 과 23:59:59 에 한 건씩 포함)
python scripts/seed_batch_sample.py --dates 2026-11-24,2026-11-25,2026-11-26

# 1) 정상: 세 날짜를 차례로 처리 (max_active_runs=1 이라 하나씩 실행됨)
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags trigger daily_news_report --conf '{"target_date": "2026-11-24"}'
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags trigger daily_news_report --conf '{"target_date": "2026-11-25"}'
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags trigger daily_news_report --conf '{"target_date": "2026-11-26"}'
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags list-runs -d daily_news_report

# 2) 입력 조회값과 결과 대조 (행 수, 분야별 건수, 반복 키워드가 리포트와 같아야 함)
docker compose -f docker-compose-postgres.yml exec -T postgres psql -U newsuser -d news -v target_date=2026-11-26 < postgres/verify_batch.sql
cat batch/output/daily/dt=2026-11-26/category_counts.csv

# 3) 빈 입력: 기사가 없는 날짜 → status=EMPTY, 실행은 성공
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags trigger daily_news_report --conf '{"target_date": "2026-11-23"}'

# 4) 재실행: 같은 입력 → replaced_same (해시 동일) / 입력 10건 추가 후 → replaced_changed
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags trigger daily_news_report --conf '{"target_date": "2026-11-26"}'
python scripts/seed_batch_sample.py --dates 2026-11-26 --per-day 50
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags trigger daily_news_report --conf '{"target_date": "2026-11-26"}'
cat batch/output/daily/_runs.jsonl

# 5) 오류: 입력 DB 를 내린 채 실행 → check_input 실패·재시도, 이전 결과는 그대로. 다시 올리면 재시도가 성공
docker compose -f docker-compose-postgres.yml stop postgres
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags trigger daily_news_report --conf '{"target_date": "2026-11-26"}'
docker compose -f docker-compose-postgres.yml start postgres

# 6) 정리: 예제 기사 삭제 (결과 파일은 batch/output/ 에서 직접 지움)
python scripts/seed_batch_sample.py --cleanup
```

각 단계에서 볼 곳:

| 확인할 것 | 위치 |
|---|---|
| 실행 상태, 작업별 성공·실패·재시도 | Airflow UI 의 Grid, 또는 `airflow dags list-runs -d daily_news_report` |
| 실행 날짜와 처리 기간 | `resolve_window` 로그의 `run_basis=… target_date=… window=[…, …)` |
| 입력 조회 건수 | `check_input` 로그의 `row_count=…` = `verify_batch.sql` 1번 |
| Spark 집계 수치 | `spark_aggregate` 로그의 `[daily-report] status=… input_rows=… category …=…` |
| 입력 = 집계 대조 | `validate_metrics` 로그의 `precheck_rows= spark_rows= category_sum=` (셋이 같아야 함) |
| 반영 결과와 재실행 구분 | `publish_result` 로그의 `action=… metrics_hash=… previous_metrics_hash=…`, `batch/output/daily/_runs.jsonl` |
| 결과 파일 | `batch/output/daily/dt=<날짜>/` 의 PDF·CSV·`metrics.json` |

테스트만 실행: 호스트에서는 `python -m unittest discover -s tests -p "test_batch_*.py" -v` (PySpark·Airflow·matplotlib 이 없으면 해당 테스트는 건너뜀. Windows 는 `requirements.txt` 에 추가한 `tzdata` 가 있어야 하므로 `python -m pip install -r requirements.txt` 를 다시 실행), 컨테이너에서는 54개가 모두 실행됩니다.

```bash
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler python -m unittest discover -s /opt/airflow/tests -p "test_batch_*.py" -v
```

### 0.8 기간별 비교와 리포트 보강 (F806, 선택)

일간 결과가 반영된 뒤 같은 DAG 의 뒤쪽 작업이 실행합니다. 일간 결과가 실패하면 실행되지 않고, `REPORT_COMPARE_DAYS` 가 2보다 작으면 건너뜁니다.

- **비교 기간**: 기준일(= 처리 날짜)까지 연속 `REPORT_COMPARE_DAYS`(기본 7)일.
- **계산 기준**: 전일 = 기준일 하루 전의 일간 결과(없으면 전일 대비를 계산하지 않음). 직전 평균 = 기준일보다 앞선 날짜 중 결과가 있는 날짜의 평균(빈 입력은 0건으로 포함, 결과 없음은 제외). 키워드는 기준일에 2건 이상인 것만 대상.
- **입력 대조**: Spark 가 비교 기간의 날짜별 행 수를 DB 에서 다시 세어 각 날짜의 일간 결과와 비교합니다. 다르면(결과를 만든 뒤 입력이 바뀜) 리포트와 로그에 날짜를 표시하므로 그 날짜를 다시 실행합니다.
- **결과물** `batch/output/comparison/dt=<기준일>/`: `comparison.json`, `period_comparison_YYYYMMDD.pdf`(날짜별 대조표, 기사 수 추이, 분야 구성 누적 막대, 전일 대비 분야별 증감, 키워드 추이 표), `commentary.json`.
- **해설**: 수치를 그대로 옮긴 규칙 기반 문장은 항상 들어갑니다. `.env` 에 `GMS_API_KEY` 가 있으면 같은 수치를 GMS 에 보내 받은 **생성형 AI 해설**을 한 단락 더 싣고 출처(모델 이름)를 표시합니다. 키가 없거나 호출이 실패하면 사유만 남기고 리포트는 그대로 만들어집니다. `REPORT_AI_COMMENTARY=off` 로 끌 수 있습니다.

### 0.9 설정 (.env, 8회차 항목)

| 키 | 기본값 | 설명 |
|---|---|---|
| `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | `admin` / (필수) | Airflow UI 계정. 비밀번호가 없으면 compose 가 시작을 거부 |
| `AIRFLOW_UI_PORT`, `SPARK_MASTER_UI_PORT` | `8080`, `8082` | 호스트 포트 (Flink UI 는 8081) |
| `AIRFLOW_DB_PASSWORD`, `AIRFLOW_SECRET_KEY` | `airflow`, 예시값 | Airflow 메타데이터 DB(컨테이너 내부 전용) 비밀번호, 웹서버 세션 키 |
| `AIRFLOW_UID` | `50000` | Linux·WSL 에서 `batch/logs`, `batch/output` 권한 오류가 나면 `id -u` 값 |
| `SPARK_MASTER_URL` | `spark://spark-master:7077` | Spark 접속 대상. `local[2]` 면 Airflow 컨테이너 안에서 실행 |
| `SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`, `SPARK_DRIVER_MEMORY`, `SPARK_EXECUTOR_MEMORY` | `2`, `2g`, `1g`, `1g` | Spark 자원 |
| `BATCH_SCHEDULE`, `BATCH_TIMEZONE` | `0 1 * * *`, `Asia/Seoul` | 실행 일정(cron)과 처리 날짜·기간의 기준 시간대 |
| `BATCH_RETRIES`, `BATCH_RETRY_DELAY_MINUTES` | `2`, `5` | 작업 실패 시 재시도 횟수와 간격 |
| `BATCH_INPUT_TABLE`, `BATCH_TIME_COLUMN` | `news_article`, `collected_at` | 입력 테이블과 기간을 자르는 시각 컬럼 |
| `REPORT_KEYWORD_MIN_COUNT`, `REPORT_KEYWORD_TOP_N` | `2`, `15` | 반복 키워드 기준과 리포트에 싣는 개수 |
| `REPORT_FAIL_ON_EMPTY` | `false` | 빈 입력을 실패로 처리할지 |
| `REPORT_COMPARE_DAYS` | `7` | 기간 비교 일수 (0·1 이면 건너뜀) |
| `REPORT_AI_COMMENTARY` | `auto` | `auto` 는 `GMS_API_KEY` 가 있을 때만 AI 해설, `off` 는 규칙 기반만 |

`POSTGRES_*` 와 `GMS_*` 는 이전 회차의 값을 그대로 씁니다. 컨테이너 안에서는 compose 가 `POSTGRES_HOST` 를 `postgres` 로 바꿉니다.

### 0.10 문제 해결 (8회차)

- `Set AIRFLOW_ADMIN_PASSWORD in .env` → `.env` 에 8회차 항목을 추가하지 않은 것입니다(0.5절 1번).
- DAG 가 UI 에 없음 → 스케줄러가 파일을 읽는 데 30초쯤 걸립니다. 계속 없으면 `docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags list-import-errors`.
- 트리거한 실행이 `queued` 에서 움직이지 않음 → DAG 가 일시정지 상태입니다(`airflow dags unpause daily_news_report`). 앞선 실행이 끝나지 않았을 때도 대기합니다(`max_active_runs=1`).
- `check_input` 이 `could not translate host name "postgres"` 또는 `Connection refused` → 입력 DB 컨테이너가 같은 `de_net` 에 떠 있는지 확인합니다. `password authentication failed` 면 10장의 DB 비밀번호 항목과 같습니다.
- `spark_aggregate` 가 `Initial job has not accepted any resources` 를 반복 → worker 가 등록되지 않았거나 메모리가 부족합니다. Spark UI(8082)에서 worker 를 확인하고 `SPARK_EXECUTOR_MEMORY` 를 `SPARK_WORKER_MEMORY` 이하로 맞춥니다. 급하면 `SPARK_MASTER_URL=local[2]` 로 바꿔 Airflow 서비스를 다시 올립니다.
- `batch/logs` 또는 `batch/output` 에 `Permission denied` (Linux·WSL) → `.env` 에 `AIRFLOW_UID=$(id -u)` 값을 넣고 다시 올립니다.
- PDF 의 한글이 네모로 나옴 → 이미지에 나눔 글꼴이 설치되지 않은 것입니다. `--build` 로 다시 빌드하거나 `REPORT_FONT_PATH` 에 `.ttf` 경로를 지정합니다.
- 포트 충돌(8080, 8082) → `.env` 의 `AIRFLOW_UI_PORT`, `SPARK_MASTER_UI_PORT` 변경.
- 이미지 빌드 실패 → 인터넷(apt, PyPI, GitHub 의 Airflow constraints, Maven Central) 연결을 확인합니다.
- 기간 비교 리포트에 "불일치" 날짜 → 그 날짜의 일간 결과를 만든 뒤 입력이 바뀐 것입니다. 해당 날짜를 `target_date` 로 다시 실행하면 일치합니다.

### 0.11 후속 회차에서 재사용할 때 바꿀 곳

| 바꾸려는 것 | 수정 지점 |
|---|---|
| 입력 테이블, 기간을 자르는 시각 컬럼 | `.env` 의 `BATCH_INPUT_TABLE`, `BATCH_TIME_COLUMN` |
| 읽는 컬럼, 다른 데이터원(예: `user_event`, 파일, HDFS) | `batch_common.build_input_query` 와 `spark_daily_report.read_articles` (JDBC 대신 `spark.read.parquet` 등) |
| 지표(예: 수집원별 추이, 사용자 이벤트 집계) | `spark_daily_report.aggregate` → `batch_common.build_daily_metrics` 의 결과 항목, `batch_report.render_daily_pdf` |
| 처리 주기·기간(예: 주간) | `.env` 의 `BATCH_SCHEDULE`, `batch_common.daily_window` (기간 계산이 이 함수 한 곳에 있음) |
| 결과 형식(PDF 대신 HTML·DB 적재) | `render_report` 작업과 `batch_report.py`. `metrics.json`·CSV 는 그대로 두면 다른 형식을 여기서 만들 수 있음 |
| 결과 저장소(HDFS 등) | `batch_store.publish` 와 `BATCH_OUTPUT_DIR`. `dt=YYYY-MM-DD` 디렉터리 구조는 그대로 옮길 수 있음 |
| 분야 목록·표시 순서 | `config/domain.json` (7회차와 공용) |
| LLM 제공자·프롬프트 | `.env` 의 `GMS_*`, `batch_commentary.py` 의 `SYSTEM_PROMPT`·`USER_TEMPLATE` |

추천(다음 회차)에서는 `keyword_counts.csv` 를 그날의 인기 키워드로, `category_counts.csv` 를 분야별 노출 비중의 기준값으로 쓸 수 있고, 검색 회차에서는 반복 키워드를 추천 검색어 후보로 쓸 수 있습니다.

## 7회차 검증 상태 (실행한 것과 실행하지 못한 것)

작성 환경에서는 Docker 이미지와 Kafka 커넥터를 내려받을 수 없어 **컨테이너를 띄운 통합 실행은 하지 못했습니다.** 그 대신 아래 범위를 실제로 실행해 확인했습니다. 자세한 출력은 [`docs/verification_stream/authoring/`](docs/verification_stream/authoring/)에 있습니다.

| 구분 | 내용 | 상태 |
|---|---|---|
| 단위·통합 테스트 121개 | 검증 규칙, 상태 판단, 가공 기본값, GMS 클라이언트(로컬 가짜 서버), **실제 PostgreSQL 16 + pgvector** 에서의 저장·중복·갱신 | 작성 환경에서 통과 |
| Flink 토폴로지 | **PyFlink 1.20.5 로컬 미니 클러스터**에서 파일 입력으로 뉴스·이벤트 흐름 전체 실행(사이드 출력, keyed state, DB 저장) | 작성 환경에서 실행 |
| 스키마 이전 | 1회차 테이블·데이터에 7회차 DDL 반복 적용, 기존 행의 가공 전환 | 작성 환경에서 실행 |
| compose 파일 | `docker compose config` 로 세 파일 문법·변수 해석 확인 | 작성 환경에서 실행 |
| Kafka 브로커 송수신, Flink Kafka 소스, 이미지 빌드, Job 자동 제출 | 실제 컨테이너에서의 동작 | **미실행 → 아래 스크립트로 확인 필요** |
| 실제 GMS 호출, 실제 RSS 수집분 처리 | 실제 키·네트워크 필요 | **미실행 → 아래 스크립트로 확인 필요** |

```bash
cd data-pjt
python scripts/verify_stream.py
```

위 한 줄이 컨테이너 기동부터 정상·반복·변경·오류 입력, 다중 토픽, 실제 RSS까지 실행하고 `docs/verification_stream/00_report.md`(판정표와 SQL 조회값)를 만듭니다. `00_status.json` 의 `result` 가 `PASS` 가 되기 전에는 통합 검증이 끝난 것이 아닙니다.

## 1. 데이터 흐름

```text
[경향신문 RSS] ─┐                                   ┌────────────── Flink Job: news-article-pipeline ──────────────┐
                ├→ Producer ──→ Kafka               │ 파싱·검증 ─(URL별)→ 상태 판단 + GMS 가공 → PostgreSQL Sink   │→ news_article
[BBC News RSS] ─┘  공통 JSON    news-articles ────→ │     └──── 오류(사이드 출력) ────────────────→ 오류 Sink      │→ stream_error
                                                    └──────────────────────────────────────────────────────────────┘
[이벤트 Producer] ───────────→ Kafka                ┌────────────── Flink Job: user-event-pipeline ────────────────┐
  (선택, F706)                  user-events ──────→ │ 파싱·검증 → PostgreSQL Sink        └→ 오류 Sink              │→ user_event / stream_error
                                                    └──────────────────────────────────────────────────────────────┘
```

역할 분리: **수집·전달**(Producer, DB에 접속하지 않음) → **전달**(Kafka) → **검증·가공**(Flink) → **저장**(PostgreSQL). 뉴스와 이벤트는 토픽·Job·테이블이 달라 한쪽을 멈춰도 다른 쪽은 계속 처리합니다.

## 2. 프로젝트 구조

```text
data-pjt/
├─ .env.example                   # 접속 정보·토픽·GMS·가공 정책 설정 예시
├─ docker-compose-postgres.yml    # PostgreSQL(pgvector)
├─ docker-compose-kafka.yml       # Kafka(KRaft) + 토픽 생성 + (선택) Producer 컨테이너
├─ docker-compose-flink.yml       # JobManager · TaskManager + Consumer Job 제출
├─ docker-compose-airflow-spark.yml  # 8회차: Airflow + Spark 배치 실행 환경 (0장)
├─ batch/                         # 8회차: DAG, Spark 스크립트, 결과 저장소 (구조는 0.2절)
├─ requirements.txt               # 호스트에서 Producer·검증 스크립트를 돌릴 때의 의존성
├─ config/
│  ├─ feeds.json                  # 수집원(RSS) 목록
│  └─ domain.json                 # 도메인 의존 설정: 분야 목록·사전·프롬프트·이벤트 종류
├─ producer/                      # 수집·전달
│  ├─ kafka_producer.py           # F701 RSS → 공통 JSON → Kafka
│  ├─ messages.py                 # 공통 뉴스 JSON 계약
│  ├─ kafka_io.py                 # Kafka 전송 / 전송 없는 출력(dry-run)
│  ├─ event_producer.py           # F706 사용자 이벤트 전송
│  ├─ rss.py, config.py           # RSS 파싱·정제, 설정 (1회차와 공용)
│  └─ collector.py 등             # 1회차: RSS → DB 직접 저장 (legacy)
├─ consumer/                      # 검증·가공·저장
│  ├─ flink_job.py                # Flink Job (연산자·토폴로지·Kafka 소스)
│  ├─ flink_state.py              # 공통 기사 필드 검증과 URL별 상태 처리
│  ├─ enrich.py, gms.py           # GMS 가공, 실패 시 기본값, 재시도·회로 차단
│  ├─ db_sink.py                  # PostgreSQL 저장·중복 방지·갱신·오류 기록
│  ├─ events.py                   # 사용자 이벤트 검증
│  ├─ submit_jobs.py              # 클러스터 준비 후 Job 제출 (실행 중이면 생략)
│  ├─ settings.py                 # 환경변수·도메인 설정 로드
│  └─ Dockerfile                  # Flink + PyFlink + Kafka 커넥터 이미지
├─ postgres/
│  ├─ init.sql, migrate.sql       # 스키마 (기존 볼륨에도 반복 적용 가능)
│  └─ verify_stream.sql           # 7회차 점검 SQL (verify.sql 은 1회차용)
├─ scripts/
│  ├─ verify_stream.py            # 7회차 통합 검증·증빙 생성
│  └─ prepare_submission.py       # 1회차 검증·증빙 생성
├─ tests/                         # 단위·통합 테스트 121개, 검증용 메시지 파일, 가짜 GMS 서버
└─ docs/
   ├─ stream_contract.md          # 입력·출력 계약 (토픽 메시지, 테이블, 오류 코드)
   ├─ stream_requirements_checklist.md
   ├─ schema.md                   # 테이블 구조와 정책
   └─ verification_stream/        # 통합 검증 증빙 (스크립트가 생성)
```

## 3. 설치와 실행

준비물: **Docker Desktop**(실행 중), **Python 3.10 이상**(호스트에서 Producer를 돌릴 때). Docker에 메모리 6GB 정도와 이미지용 디스크 3~4GB(대부분 Flink + PyFlink 이미지, 추정치)가 필요합니다.

```bash
cd data-pjt
cp .env.example .env                 # PowerShell: Copy-Item .env.example .env
#  → POSTGRES_PASSWORD 변경, GMS_API_KEY 입력 (비워 두면 GMS 없이 기본값으로 가공)
python -m pip install -r requirements.txt

docker network create de_net                                    # 최초 1회 (이미 있다는 오류는 무시)
docker compose -f docker-compose-postgres.yml up -d postgres    # 1) DB
docker compose -f docker-compose-kafka.yml up -d                # 2) Kafka + 토픽(news-articles, user-events)
docker compose -f docker-compose-flink.yml up -d --build        # 3) Flink + Job 제출 (첫 빌드는 수 분)
docker compose -f docker-compose-flink.yml logs job-submitter   #    "모든 Job이 RUNNING 상태입니다." 확인

python -m producer.kafka_producer --once                        # 4) RSS → Kafka (한 번)
docker compose -f docker-compose-flink.yml logs --tail 30 taskmanager   # 5) 처리 로그
```

- 1회차에 만든 `.env` 를 계속 써도 됩니다. 7회차 항목은 없으면 기본값이 적용되므로, GMS를 쓰려면 `GMS_API_KEY`(와 필요하면 `GMS_BASE_URL`, `GMS_CHAT_MODEL`)만 추가하면 됩니다.
- 1회차의 PostgreSQL 볼륨도 그대로 씁니다. Flink Job이 시작할 때 7회차 컬럼·테이블을 자동으로 추가하고, 기존 기사 행은 같은 URL이 다시 들어올 때 그 자리에서 가공됩니다.
- Flink UI: <http://localhost:8081> (Job 2개: `news-article-pipeline`, `user-event-pipeline`)
- Producer를 계속 돌리려면 `python -m producer.kafka_producer`(기본 300초 주기) 또는 컨테이너로 `docker compose -f docker-compose-kafka.yml --profile producer up -d --build`.

GMS 주소와 모델 이름은 사용하는 OpenAI 호환 API 값으로 `.env` 에 맞춰 주세요. 기본값은 OpenAI 호환 경로 `https://api.openai.com/v1`, `gpt-5-nano`, `text-embedding-3-small` 이며 작성 환경에서는 실제 호출을 확인하지 못했습니다. 값이 틀리면 기사는 기본값으로 저장되고 사유가 `news_article.enrich_error` 와 taskmanager 로그에 남습니다.

### 자주 쓰는 명령

```bash
# Producer
python -m producer.kafka_producer --once --dry-run                      # 브로커 없이 공통 JSON만 출력
python -m producer.kafka_producer --once --feed-file tests/fixtures/sample_feed.xml          # 예제 RSS 전송
python -m producer.kafka_producer --raw-file tests/fixtures/bad_messages.txt                  # 깨진 메시지 전송(오류 검증)
python -m producer.event_producer --file tests/fixtures/sample_events.jsonl                   # 이벤트 예제 전송
python -m producer.event_producer --simulate 20                                               # 임의 이벤트 20건

# Kafka
docker compose -f docker-compose-kafka.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe
docker compose -f docker-compose-kafka.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic news-articles --from-beginning --max-messages 3 --property print.key=true
docker compose -f docker-compose-kafka.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group flink-news-consumer

# Flink
docker compose -f docker-compose-flink.yml exec jobmanager flink list
docker compose -f docker-compose-flink.yml exec jobmanager flink cancel <JobID>
docker compose -f docker-compose-flink.yml run --rm job-submitter        # 다시 제출 (실행 중인 Job은 건너뜀)
```

`consumer/`, `config/`, `postgres/` 는 Flink 컨테이너에 마운트되므로 코드를 고친 뒤에는 Job만 취소하고 다시 제출하면 됩니다. `consumer/Dockerfile` 을 바꿨을 때만 `up -d --build` 가 필요합니다.

## 4. 입력과 출력

전체 계약은 [`docs/stream_contract.md`](docs/stream_contract.md)에 있습니다. 요약:

**입력 — 토픽 `news-articles`** (key = 정규화 URL, value = UTF-8 JSON)

```json
{"schema_version": 1, "message_type": "news_article",
 "article_id": "d8c09b35…(sha256(url) 64자)", "url": "https://example.com/news/1?id=1",
 "title": "AI 뉴스 첫 번째", "content": "첫 기사 요약입니다.",
 "source": "경향신문", "writer": "기자 A", "source_category": "기술",
 "published_at": "2026-11-05T23:15:00Z", "collected_at": "2026-11-13T02:00:38Z"}
```

필수 키는 `schema_version, article_id, url, title, content, source, published_at, collected_at` 입니다. 시각은 UTC ISO 8601(`Z`)이고 `published_at` 만 `null` 을 허용합니다(발행 시각 미상). RSS가 제공하는 본문은 전문이 아니라 요약일 수 있으며, 원문을 따로 크롤링하지 않습니다.

**출력 — PostgreSQL**

| 테이블 | 한 행의 의미 | 식별 기준 |
|---|---|---|
| `news_article` | 기사 한 건과 가공 결과(`category`, `keywords`, `embedding VECTOR(1536)`, `enrich_status` …) | `url` UNIQUE (`article_id` = sha256(url)) |
| `stream_error` | 처리하지 못한 메시지 한 종류(원문 해시 기준)와 사유 | `(topic, stage, error_code, payload_hash)` |
| `user_event` | 사용자 행동 이벤트 한 건 | `event_id` |

**출력 — 로그** (`docker compose -f docker-compose-flink.yml logs taskmanager`)

```text
[news-articles] inserted action=new category=IT·과학 status=gms keywords=["반도체", "수출"] url=https://…
[news-articles] unchanged action=unchanged url=https://…
[news-articles] updated action=changed category=IT·과학 status=gms keywords=[…] url=https://…
[news-articles] error recorded stage=parse code=JSON_PARSE_ERROR detail=JSON 파싱 실패: …
[user-events] inserted event_id=evt-sample-0001 user=user-001 type=view
```

## 5. 처리 규칙

**파싱·검증 (F702·F703).** 메시지 한 건의 문제는 Job을 멈추지 않고 `stream_error` 와 로그로 분리합니다.

| 단계 | 걸러지는 경우 | 오류 코드 예 |
|---|---|---|
| `parse` | JSON이 아님, 최상위가 객체가 아님, 필수 키 누락, 지원하지 않는 버전 | `JSON_PARSE_ERROR`, `NOT_JSON_OBJECT`, `MISSING_FIELD`, `UNSUPPORTED_SCHEMA_VERSION` |
| `validate` | 값 누락·자료형·형식 오류: URL, 식별값(= sha256(url)), 제목·본문·출처, 발행·수집 시각 | `INVALID_URL`, `ARTICLE_ID_MISMATCH`, `EMPTY_FIELD`, `INVALID_PUBLISHED_AT`, `INVALID_COLLECTED_AT` |
| `process` / `sink` | 가공 중 예외, DB가 거부한 값 | `UNEXPECTED_ERROR`, `DB_REJECTED` |

본문은 HTML 태그·엔티티·제어문자·상용구(저작권 문구, 기자 이메일 등 `config/domain.json` 의 패턴)를 제거해 저장합니다.

**가공과 기본값·재시도 (F703).** GMS에 분류(chat)와 임베딩을 요청하고, 실패하면 기본값으로 저장한 뒤 나중에 다시 시도합니다.

| 항목 | GMS 사용 시 | 실패·키 없음일 때의 기본값 |
|---|---|---|
| 카테고리 | `domain.json` 의 분야 목록 중 하나를 모델이 선택 | 수집원 분야 매핑 → 분야별 단어 사전 점수 → `미분류` |
| 키워드 | 모델이 고른 핵심어 최대 5개 | 제목·본문 단어 빈도(제목 가중) 상위 5개, 없으면 `[]` |
| 임베딩 | `text-embedding-3-small` 1536차원 | 문자 n-gram 해싱 벡터 1536차원 (`embedding_model = local-hash-v1`) |

- 한 번의 호출 안에서: 타임아웃·네트워크 오류·HTTP 408/409/429/5xx 만 `GMS_MAX_RETRIES`(기본 2)회, 1·2초 간격으로 재시도합니다. 잘못된 키·모델 같은 4xx는 재시도하지 않습니다.
- 기본값으로 저장된 기사는 `enrich_status = 'fallback'` 이고, **같은 URL이 다시 들어올 때** `ENRICH_MAX_ATTEMPTS`(기본 3)회까지 GMS 가공을 다시 시도합니다. 성공하면 같은 행이 `gms` 로 바뀝니다.
- GMS가 3회 연속 실패하면 60초 동안 호출을 건너뛰고 기본값으로 처리해 파이프라인이 타임아웃 대기로 밀리지 않게 합니다(이 동안은 재시도 횟수를 쓰지 않음).
- 가공이 끝난 기사는 내용이 바뀌지 않는 한 GMS를 다시 부르지 않습니다. 임베딩은 모델이 다르면 서로 비교할 수 없으므로 유사도 검색 때 `embedding_model` 로 걸러 주세요.

**중복 방지와 갱신 (F704).** 식별 기준은 정규화 URL입니다. Flink가 URL별 상태(내용 해시·가공 상태·최근 수집 시각)를 보관해 먼저 판단하고, DB가 `UNIQUE(url)` 과 같은 규칙으로 한 번 더 보장합니다.

| 들어온 메시지 | 처리 | DB 변화 |
|---|---|---|
| 처음 보는 URL | `inserted` | 행 추가 |
| 내용이 같은 재수집 | `unchanged` | 행 수 그대로, `last_seen_at`·`seen_count`·`sources` 만 갱신 |
| 내용이 바뀜 | `updated` | 같은 행의 제목·본문·가공 결과를 최신본으로 교체, `updated_at` 갱신, `collected_at`(최초 수집)은 유지 |
| 기본값 → GMS 재가공 | `reenriched` | 같은 행의 가공 결과만 교체, `updated_at` 유지 |
| 이미 저장된 것보다 먼저 수집된 다른 내용 | `stale` | 변화 없음 (순서가 뒤바뀐 재처리 보호) |

## 6. 검증 방법

**자동 (권장).** `python scripts/verify_stream.py` — 실행마다 고유한 검증용 URL로 다음을 확인하고 끝나면 지웁니다.

1. 정상 3건 → 3행, 카테고리·키워드·임베딩 저장
2. 같은 3건 반복 → 여전히 3행, `seen_count = 2`, `updated_at` 유지
3. 1건 변경 → 여전히 3행, 제목·`updated_at` 갱신
4. 깨진 JSON·구조 불일치·형식 오류 4건 → `stream_error` 4종, 그 뒤 정상 메시지는 계속 처리
5. 토픽 메시지의 필수 필드와 시각 형식
6. 이벤트 토픽: 3건 저장, 같은 `event_id` 1회만, 오류 분리, 두 Job 모두 RUNNING
7. 실제 RSS 전송분이 수집원별로 DB에 도달

옵션: `--no-docker`(이미 떠 있는 환경 검증), `--skip-live`(실제 RSS 생략), `--keep-data`(검증 행 유지), `--no-install`(pip 설치 생략), `--sync-db-password`(기존 DB 볼륨의 비밀번호를 `.env` 값으로 맞춤), `--timeout 초`(GMS 응답이 느리면 늘림).

**수동.** 토픽 메시지·Flink 로그·SQL 세 곳에서 같은 사실을 확인합니다.

```bash
# 1) 정상 → 반복 → 변경
python -m producer.kafka_producer --once --feed-file tests/fixtures/sample_feed.xml
python -m producer.kafka_producer --once --feed-file tests/fixtures/sample_feed.xml          # unchanged, 행 수 그대로
python -m producer.kafka_producer --once --feed-file tests/fixtures/sample_feed_updated.xml  # updated
# 2) 오류 상황
python -m producer.kafka_producer --raw-file tests/fixtures/bad_messages.txt
# 3) 이벤트 (정상 4 · 중복 1 · 오류 3)
python -m producer.event_producer --file tests/fixtures/sample_events.jsonl
# 4) 로그와 SQL
docker compose -f docker-compose-flink.yml logs --tail 40 taskmanager
docker compose -f docker-compose-postgres.yml exec -T postgres psql -U newsuser -d news < postgres/verify_stream.sql
```

PowerShell에서는 마지막 줄을 `Get-Content postgres/verify_stream.sql | docker compose -f docker-compose-postgres.yml exec -T postgres psql -U newsuser -d news` 로 실행합니다. 예제 URL은 `example.com` 이므로 실제 뉴스가 아닌 테스트 데이터입니다.

**테스트만.**

```bash
python -m unittest discover -s tests -v     # DB가 없으면 DB 통합 테스트는 건너뜀
```

**Kafka 없이 Flink 토폴로지만.** 같은 Job을 파일 입력으로 실행합니다(예제 행이 DB에 저장됨).

```bash
docker compose -f docker-compose-flink.yml run --rm job-submitter python -m consumer.flink_job --pipeline all --input-file /opt/pipeline/tests/fixtures/sample_messages.jsonl --event-input-file /opt/pipeline/tests/fixtures/sample_events.jsonl
```

## 7. 재실행 시 동작

| 상황 | 동작 |
|---|---|
| Producer를 다시 실행 | 같은 기사가 다시 전송되지만 `unchanged` 로 처리되어 행이 늘지 않음 |
| `docker compose … up -d` 를 다시 실행 | 컨테이너는 유지. `job-submitter` 는 실행 중인 Job을 다시 제출하지 않음 |
| Job 취소 후 다시 제출 | Kafka에 커밋된 오프셋(체크포인트 시점) 이후부터 읽음. 마지막 체크포인트 뒤의 몇 건은 다시 읽을 수 있으나 저장이 멱등이라 중복이 생기지 않음. Flink 상태는 비지만 DB에 저장된 가공 상태를 읽어 와 GMS를 다시 호출하지 않음 |
| 처리 중 DB·Kafka 장애 | Job이 지수 백오프(5초~1분)로 재시작하며 마지막 체크포인트부터 다시 처리 |
| Docker·PC 재시작 | PostgreSQL 데이터와 Kafka 토픽은 볼륨에 남음. Flink Job은 사라지므로 `docker compose -f docker-compose-flink.yml up -d` 로 다시 제출 |
| `docker compose … down -v` | 해당 볼륨(DB, 토픽, 체크포인트) 삭제. 데이터를 지우려는 것이 아니면 `-v` 를 쓰지 않음 |
| `verify_stream.py` 재실행 | 매번 새 실행 ID의 URL을 쓰므로 이전 실행과 섞이지 않음 |

## 8. 다중 토픽 (F706, 선택)

| | 뉴스 기사 | 사용자 이벤트 |
|---|---|---|
| 토픽 / key | `news-articles` / URL | `user-events` / user_id |
| 필수 필드 | `article_id, url, title, content, source, published_at, collected_at` | `event_id, user_id, event_type, occurred_at` (+ `search` 외에는 `article_url`) |
| 식별 기준 | 정규화 URL | `event_id` |
| 저장 위치 | `news_article` (갱신 있음) | `user_event` (추가만, 같은 ID는 한 번) |
| 오류 처리 | `stream_error.topic = 'news-articles'` | `stream_error.topic = 'user-events'` |
| Flink Job / 컨슈머 그룹 | `news-article-pipeline` / `flink-news-consumer` | `user-event-pipeline` / `flink-event-consumer` |

두 Job은 따로 제출되므로 Flink UI에서 한쪽만 취소해도 다른 쪽은 계속 처리합니다. 뉴스만 돌리려면 `.env` 에 `SUBMIT_PIPELINES=news`.

## 9. 설정 (.env)

| 키 | 기본값 | 설명 |
|---|---|---|
| `POSTGRES_*` | `localhost:5432/news`, `newsuser` | DB 접속. 컨테이너 안에서는 compose가 `postgres:5432` 로 바꿈 |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | 호스트의 Producer 기준. 컨테이너 안에서는 `kafka:19092` |
| `KAFKA_NEWS_TOPIC` / `KAFKA_EVENT_TOPIC` | `news-articles` / `user-events` | 토픽 이름 (`kafka-init` 이 생성) |
| `KAFKA_TOPIC_PARTITIONS` | `3` | 토픽 파티션 수 |
| `COLLECT_INTERVAL_SECONDS` | `300` | Producer 반복 주기 |
| `GMS_API_KEY` | (빈 값) | 비우면 GMS 없이 기본값으로 가공. `GMS_KEY` 라는 이름도 인식 |
| `GMS_BASE_URL`, `GMS_CHAT_MODEL`, `GMS_EMBEDDING_MODEL` | 본문 참고 | GMS 주소와 모델 |
| `GMS_TIMEOUT_SECONDS`, `GMS_MAX_RETRIES` | `30`, `2` | 호출 제한 시간과 즉시 재시도 횟수 |
| `ENRICH_MODE` | `auto` | `auto` 키가 있으면 GMS / `gms` 키 필수 / `local` 항상 기본값 |
| `ENRICH_MAX_ATTEMPTS` | `3` | 기본값으로 저장된 기사의 GMS 재가공 최대 횟수 |
| `FLINK_PARALLELISM`, `FLINK_CHECKPOINT_INTERVAL_MS` | `1`, `10000` | Job 병렬도와 체크포인트 주기 |
| `KAFKA_STARTING_OFFSETS` | `earliest` | 커밋된 오프셋이 없을 때 읽기 시작 위치 |
| `STATE_TTL_HOURS`, `STATE_HYDRATE_FROM_DB` | `168`, `true` | URL 상태 보관 시간, Job 재시작 후 DB 상태 재사용 |
| `SUBMIT_PIPELINES` | `news,events` | 자동 제출할 Job |
| `DOCKER_NETWORK`, `KAFKA_HOST_PORT`, `FLINK_UI_PORT` | `de_net`, `9092`, `8081` | 네트워크 이름과 호스트 포트 |

## 10. 문제 해결

- `network de_net declared as external, but could not be found` → `docker network create de_net`.
- 다른 실습에서 띄운 `kafka`·`postgres`·`jobmanager` 컨테이너가 같은 `de_net` 에서 실행 중이면 서비스 이름과 포트가 겹칩니다. `docker ps` 로 확인해 먼저 중지합니다.
- `PostgreSQL 접속` 이 `password authentication failed` 로 실패 → 예전에 만든 DB 볼륨은 그때의 비밀번호를 계속 씁니다. `.env` 를 새로 만들었다면 값이 달라진 것이므로 `python scripts/verify_stream.py --sync-db-password` 로 DB 쪽 비밀번호를 `.env` 값에 맞추거나(데이터 유지), `.env` 의 `POSTGRES_PASSWORD` 에 예전 값을 넣습니다.
- 포트 충돌(5432, 9092, 8081) → `.env` 의 `POSTGRES_PORT`, `KAFKA_HOST_PORT`, `FLINK_UI_PORT` 변경. `KAFKA_HOST_PORT` 를 바꾸면 `KAFKA_BOOTSTRAP_SERVERS` 도 같은 포트로 맞춥니다.
- Producer가 `Kafka 전송 불가`(`Unable to bootstrap`, `NoBrokersAvailable`)로 끝남 → Kafka 컨테이너가 `healthy` 인지 `docker compose -f docker-compose-kafka.yml ps` 로 확인. 토픽이 없다는 오류면 `kafka-init` 로그를 확인합니다.
- Job이 `RESTARTING` 을 반복 → `docker compose -f docker-compose-flink.yml logs --tail 100 taskmanager jobmanager`. Kafka·PostgreSQL이 떠 있는지, `.env` 의 DB 비밀번호가 컨테이너를 만들 때와 같은지 확인합니다.
- 전부 `status=fallback` 으로 저장됨 → `SELECT enrich_error, COUNT(*) FROM news_article GROUP BY 1;` 로 사유 확인. `GMS_DISABLED` 는 키가 없다는 뜻이고, `HTTP 401/404` 는 키·주소·모델 이름 문제입니다. 고친 뒤 Job을 다시 제출하면 같은 기사가 재유입될 때 GMS로 다시 가공됩니다.
- 추론형 모델이라 응답이 느림 → `.env` 에 `GMS_CHAT_EXTRA_PARAMS={"reasoning_effort":"minimal"}` 또는 더 빠른 모델을 지정. 처음 수집분(수십 건)은 기사마다 두 번 호출하므로 몇 분 걸릴 수 있습니다.
- Flink 이미지 빌드 실패 → 인터넷(apt, PyPI, Maven Central) 연결 확인. Apple Silicon에서는 PyFlink 의존성 빌드가 실패할 수 있으니 `docker-compose-flink.yml` 의 빌드 대상에 `platform: linux/amd64` 를 지정합니다.
- 1회차 수집기(`collector`)와 7회차 흐름을 **동시에 돌리지 마세요.** 두 경로가 같은 행의 분야를 서로 덮어씁니다. 수집기는 `--profile legacy` 로만 실행됩니다.
- Kafka 메시지의 value가 `null`(tombstone)이면 Flink 문자열 역직렬화가 실패합니다. 이 토픽에는 삭제 표시를 보내지 않습니다.

## 11. 최종 프로젝트 활용 아이디어

- **관련 기사 추천**: `embedding` 의 코사인 거리(`<=>`)로 비슷한 기사를 찾습니다(`postgres/verify_stream.sql` 8번 예시). 기사 수가 늘면 pgvector HNSW 인덱스를 추가합니다.
- **개인화 큐레이션**: `user_event` 의 view·like·bookmark 로 사용자별 관심 분야·키워드 분포를 만들고, 최근 본 기사 임베딩의 평균과 가까운 새 기사를 추천합니다.
- **분야·키워드 탐색과 검색**: `category`, `keywords` 를 Elasticsearch 색인 필드로 넘겨 필터·검색·자동완성에 씁니다.
- **실시간 트렌드**: 이벤트 Job에 시간 윈도우 집계를 더해 "지금 많이 보는 기사"를, 뉴스 Job의 키워드 빈도로 급상승 키워드를 만듭니다.
- **배치 연계**: `news_article` 과 `user_event` 를 Airflow·Spark 일 배치의 입력으로 써서 일간 리포트, 추천 모델 재학습, HDFS 적재로 확장합니다.
- **품질 모니터링**: `stream_error` 와 `enrich_status` 비율로 수집원별 데이터 품질과 GMS 가용성을 대시보드로 봅니다.

## 12. 도메인을 바꿀 때 수정할 곳

| 바꾸려는 것 | 수정 지점 |
|---|---|
| 수집원 | `config/feeds.json` (RSS가 아니면 `producer/rss.py` 의 `normalize_entry` 에 해당하는 변환기를 추가) |
| 분야 목록, 분류 사전, 불용어, 상용구 패턴, LLM 프롬프트 | `config/domain.json` 의 `news` |
| 이벤트 종류, 기사 없이 허용되는 이벤트 | `config/domain.json` 의 `events` |
| 메시지 필드(계약) | `producer/messages.py` ↔ `consumer/flink_state.py` 의 `NEWS_REQUIRED_FIELDS`·`validate_article`, `docs/stream_contract.md`. 호환되지 않게 바꾸면 `schema_version` 을 올림 |
| 식별 기준(URL 외의 키) | `producer/messages.py` 의 `article_id_for`·`encode_key`, `consumer/flink_job.py` 의 `key_by`, `postgres/init.sql` 의 UNIQUE 제약, `consumer/db_sink.py` 의 `ON CONFLICT` |
| 저장 컬럼·자료형 | `postgres/init.sql`(= `migrate.sql`), `consumer/db_sink.py` 의 SQL |
| 임베딩 모델·차원 | `.env` 의 `GMS_EMBEDDING_MODEL`, `EMBEDDING_DIM` 과 `postgres/init.sql` 의 `VECTOR(1536)` |
| LLM 제공자 | `.env` 의 `GMS_BASE_URL`·모델 (OpenAI 호환이면 코드 수정 없음), 아니면 `consumer/gms.py` |
| 토픽 이름·파티션·주기·재시도 정책 | `.env` |
| 새 데이터 종류(세 번째 토픽) | `consumer/events.py` 처럼 검증 모듈을 추가하고 `consumer/flink_job.py` 에 `build_*_pipeline` 을, `consumer/submit_jobs.py` 의 `JOB_NAMES` 에 Job을 추가 |

Flink·Kafka·DB에 의존하지 않는 규칙(`flink_state.py`, `enrich.py`, `events.py`)과 실행 환경에 묶인 부분(`flink_job.py`, `db_sink.py`, compose)을 나눠 두었으므로, 주제가 바뀌어도 앞쪽 규칙과 설정만 바꾸면 됩니다.

## 13. 1회차 기능 (RSS → PostgreSQL 직접 저장)

1회차 수집기와 검증 도구는 그대로 남아 있습니다. 자세한 설명은 [`docs/round1_README.md`](docs/round1_README.md)에 보존했습니다.

```bash
docker compose -f docker-compose-postgres.yml up -d postgres
python -m producer.collector --once
python -m producer.verify --strict --output artifacts/verification.json
python scripts/prepare_submission.py          # 1회차 증빙 자동 생성
```

7회차 흐름을 쓰는 동안에는 `collector` 를 함께 실행하지 않습니다(10번 참고). `python -m producer.verify --strict` 는 1회차의 `collection_run` 이력을 요구하므로, 7회차 결과는 `postgres/verify_stream.sql` 이나 `scripts/verify_stream.py` 로 확인합니다.

## 14. 제출

원격 GitLab 저장소의 `master` 브랜치에 병합되어야 제출로 인정됩니다. `.env` 와 `logs/`, `artifacts/` 는 `.gitignore` 대상이므로 올라가지 않습니다. `python scripts/verify_stream.py` 로 만든 `docs/verification_stream/` 의 보고서는 실제 실행 증빙이므로 함께 커밋합니다.

8회차의 결과물(`batch/output/`)과 Airflow 로그(`batch/logs/`)도 `.gitignore` 대상입니다. 작성 환경의 실행 기록과 예제 결과물은 `docs/verification_batch/authoring/` 에 있으며, Docker 환경에서 0.7절을 실행해 얻은 로그·PDF 를 증빙으로 남기려면 `docs/verification_batch/` 아래에 복사해 커밋합니다.
