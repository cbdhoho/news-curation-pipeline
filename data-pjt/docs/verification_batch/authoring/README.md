# 8회차 작성 환경 실행 기록

배치 코드를 작성한 환경에서 실제로 실행한 기록입니다. **Docker 컨테이너를 띄운 실행이 아닙니다.** 작성 환경에는 Docker 데몬이 없어, 이미지에 들어가는 것과 같은 버전의 구성 요소를 직접 설치해 실행했습니다.

| 구성 요소 | 작성 환경 | Docker 이미지 |
|---|---|---|
| Airflow | 2.10.5 (Python 3.11, constraints 파일로 설치), SQLite 메타 DB, `airflow dags test` / `airflow dags backfill` | 2.10.5, PostgreSQL 메타 DB, 스케줄러(LocalExecutor) |
| Spark | PySpark 3.5.4 (pip), `spark-class` 로 띄운 standalone master 1·worker 1 과 `local[2]`, Java 21 | PySpark 3.5.4 (pip), 같은 방식의 master·worker 컨테이너, Java 17 |
| 입력 DB | PostgreSQL 16, `postgres/init.sql` 에서 pgvector 확장과 `embedding` 컬럼만 뺀 스키마 (배치는 `embedding` 을 읽지 않음) | `pgvector/pgvector:pg16` (7회차 그대로) |
| JDBC | PostgreSQL JDBC 42.7.4 | 42.7.4 |
| PDF 글꼴 | Noto Sans CJK | 나눔고딕 |
| 입력 데이터 | `scripts/seed_batch_sample.py` 의 예제 기사 (실제 뉴스 아님) | 실제 수집분 |

| 파일 | 내용 |
|---|---|
| `01_unit_tests.txt` | `tests/test_batch_*.py` 54개 실행 결과 |
| `02_dag_run_normal.txt` | 예제 3일치를 넣고 DAG 를 날짜별로 실행한 로그: 처리 기간, 입력 조회 건수, Spark 집계, 대조, 반영, 기간 비교 |
| `03_empty_input.txt` | 기사가 없는 날짜 → `status=EMPTY` 결과 |
| `04_rerun.txt` | 같은 입력 재실행(`replaced_same`), 입력 변경 후 재실행(`replaced_changed`), 늦게 들어온 기사로 생긴 불일치 표시와 해소, 반영 이력 |
| `05_failure.txt` | 입력 DB 접속 실패 시 Airflow 작업과 Spark 작업의 동작, 이전 결과 보존 |
| `06_backfill.txt` | 예약 회차와 같은 경로의 실행: 01:00 KST 회차 → 전날 처리 |
| `07_verify_sql.txt` | `postgres/verify_batch.sql` 의 SQL 집계와 결과 CSV 대조 |
| `08_compose_config.txt` | `docker compose config` 로 확인한 compose 해석 결과 (컨테이너는 띄우지 않음) |
| `samples/` | 위 실행의 마지막 상태에서 나온 결과물: 일간 PDF(2026-11-26), 빈 입력 PDF(2026-11-23), 기간 비교 PDF, `metrics.json`, `comparison.json`, `commentary.json`, CSV, 반영 이력 |

로그의 경로는 읽기 쉽게 `batch/output/…` 으로 바꿔 적었습니다(작성 환경의 실제 위치는 임시 디렉터리).

## 이 기록으로 확인되지 않는 것

- 이미지 빌드(`batch/Dockerfile`)와 컨테이너 간 통신: Airflow 컨테이너의 드라이버 ↔ Spark worker 의 실행기 ↔ `postgres`
- 스케줄러가 01:00 에 실제로 회차를 만드는 것, 실패한 작업을 5분 뒤 재시도하는 것, Airflow UI 화면
- 실제 GMS 호출로 만든 AI 해설 (기록의 해설은 모두 규칙 기반이며, AI 경로는 가짜 응답을 쓰는 테스트로만 확인)
- 실제 수집분(경향신문·BBC)의 분야·키워드로 만든 리포트

위 항목은 `README.md` 0.5절(실행 순서)과 0.7절(검증 방법)을 Docker 환경에서 실행해 확인합니다. 그때 얻은 로그와 PDF 를 `docs/verification_batch/` 아래에 두면 실제 실행 증빙이 됩니다.
