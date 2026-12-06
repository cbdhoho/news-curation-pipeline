# 8회차 요구사항 구현 현황 — 명세서 F801~F806

**코드 구현**, **작성 환경에서 실행한 검증**, **사용자 PC(Docker)에서 확인할 것**을 구분했습니다. 작성 환경에는 Docker 데몬이 없어 컨테이너 실행은 하지 못했고, 같은 버전(Airflow 2.10.5, PySpark 3.5.4, PostgreSQL 16)을 직접 설치해 실행했습니다. 실행 기록은 [`verification_batch/authoring/`](verification_batch/authoring/)에 있습니다.

| ID | 구분 | 명세서 요건 | 구현 위치 | 작성 환경에서 실행한 검증 | Docker 환경에서 확인할 것 |
|---|---|---|---|---|---|
| F801 | 필수 | DAG 의 실행 일정, 입력·분석·저장 작업의 의존성, 실패 재시도 기준 정의. 실행 날짜와 처리 대상 기간을 구분해 Spark 에 전달. UI 에서 작업 성공·실패와 로그 확인 | `batch/dags/daily_news_report_dag.py` (`schedule`, `default_args`, `resolve_window`, `SparkSubmitOperator` 의 `application_args`) | `tests/test_batch_pipeline.py::DagDefinitionTest`(일정·재시도·작업 순서·전달 인자), `tests/test_batch_common.py::WindowTest`(실행 시각 → 처리 날짜); `airflow dags test` 로 9개 작업 실행, `airflow dags backfill` 로 예약 회차 경로 실행(`02_dag_run_normal.txt`, `06_backfill.txt`) | 스케줄러가 01:00 에 실제로 실행하는지, Airflow UI 의 Grid·로그 화면, 재시도 간격 → **확인 필요** |
| F802 | 필수 | 이전 회차 DB 를 입력으로, 필요한 컬럼·자료형·시간 기준 정의. 시작 포함·종료 제외 등 기간 경계 명시. 누락값·중복 처리 기준 | `batch_common.py` (`daily_window`, `build_input_query`, `build_count_query`), `spark_daily_report.py` (`read_articles`, `clean_articles`), `docs/batch_contract.md` 1~3장 | `WindowTest`·`QueryTest`·`SettingsTest`; `SparkAggregationTest`(분야 공백·NULL, 키워드 NULL·배열 아님, url 중복); 실제 PostgreSQL 에서 00:00:00·23:59:59·다음 날 00:00:00 행의 포함·제외(`02_dag_run_normal.txt`, `07_verify_sql.txt` 6번) | 실제 수집분(경향신문·BBC)으로 같은 조회 → **확인 필요** |
| F803 | 필수 | Spark 로 지표 집계, 입력 건수와 결과 수치 대조. 해석 가능한 지표, 표·차트·짧은 설명. 빈 입력도 결과 또는 명시적 상태로 | `spark_daily_report.py` (`aggregate`), `batch_common.py` (`build_daily_metrics`, `describe_daily`), `batch_report.py` (`render_daily_pdf`) | `DailyMetricsTest`, `SparkAggregationTest`, `ReportTest`; 리포트 수치와 `verify_batch.sql` 의 SQL 집계가 같음(`07_verify_sql.txt`); 빈 입력 날짜의 `status=EMPTY` 결과(`03_empty_input.txt`); 예제 PDF(`samples/`) | Spark standalone 컨테이너에서의 실행, PDF 의 나눔 글꼴 표시 → **확인 필요** |
| F804 | 필수 | 결과를 정한 경로에 저장, 날짜·처리 범위로 식별. 같은 범위 재실행 시 덮어쓰기·갱신·중복 방지 정책 구현·확인 | `batch_store.py` (`publish`, `_runs.jsonl`), DAG 의 `validate_metrics`·`publish_result` | `tests/test_batch_store.py::PublishTest`(생성 → 같은 입력 재실행 → 변경 후 재실행, 반쪽 결과 거부); 같은 입력 재실행에서 `metrics_hash`·PDF sha256 동일, 10건 추가 후 `replaced_changed`(`04_rerun.txt`) | 호스트 `batch/output/` 마운트에서의 디렉터리 교체 → **확인 필요** |
| F805 | 필수 | 입력 저장소·Airflow·Spark·결과 저장소 연결, 정상 데이터 끝까지 처리. DAG 상태·로그·입력 조회 건수·집계 수치·결과 파일 비교. 빈 입력·접속 오류·저장 실패·재실행 점검, 같은 설정·명령으로 같은 결과 | `docker-compose-airflow-spark.yml`, `batch/Dockerfile`, `scripts/seed_batch_sample.py`, `postgres/verify_batch.sql`, `README.md` 0.5·0.7절 | 정상·빈 입력·재실행·DB 접속 실패(`02`~`05`); Spark standalone(pip PySpark 의 master·worker)과 `local[2]` 에서 같은 `metrics_hash`; `docker compose config` 로 compose 해석 확인(`08_compose_config.txt`) | 이미지 빌드, 컨테이너 간 통신(Airflow → spark-master → worker → postgres), README 0.7절 순서 전체 → **확인 필요** |
| F806 | 선택 | 같은 지표를 여러 처리 날짜에 대해 비교, 변화가 드러나는 해설(생성형 AI)·시각화. 비교 기간·계산 기준 명시. 각 날짜의 입력 조회·집계값과 결과 일치 확인 | `spark_period_compare.py`, `batch_common.py` (`build_comparison`), `batch_commentary.py`, `batch_report.py` (`render_comparison_pdf`), DAG 의 `compare_gate`·`spark_period_compare`·`publish_comparison` | `ComparisonTest`, `SparkAggregationTest.test_period_comparison_reads_published_daily_results`, `CommentaryTest`(가짜 GMS 응답: 성공·재시도·인증 오류·키 없음); 3일치 비교와 날짜별 DB 재조회 대조, 입력이 바뀐 날짜의 불일치 표시(`02`, `04`); 예제 비교 PDF(`samples/`) | 실제 GMS 호출로 만든 AI 해설 → **확인 필요** |

## 명세서 문장별 대응

| 명세서 문장 | 대응 |
|---|---|
| "실행 날짜와 실제 처리 대상 기간을 구분해 Spark 작업에 전달" | `resolve_window` 가 `run_basis`(실행 기준 시각)와 `target_date`·`window`(처리 기간)를 따로 계산해 로그에 남기고, Spark 에는 `--target-date` 로 처리 날짜만 넘김 |
| "예: 매일 01:00 KST 실행 시 전날 데이터를 처리" | `BATCH_SCHEDULE=0 1 * * *`, `BATCH_TIMEZONE=Asia/Seoul`. `2026-11-26 01:00 KST` 회차 → 처리 날짜 `2026-11-25` (`06_backfill.txt`) |
| "시작 시각은 포함하고 종료 시각은 제외하는 등 기간 경계를 명확히" | `collected_at >= 시작 AND collected_at < 종료`, 결과의 `window.boundary = "[start, end)"`. 예제 기사의 00:00:00·23:59:59 행으로 확인 |
| "누락값·중복 등 처리 기준" | `docs/batch_contract.md` 1장 표. 처리한 건수는 `metrics.json` 의 `input` 에 기록 |
| "입력 건수와 결과 수치를 대조할 수 있게" | Airflow 사전 조회 행 수 = Spark 입력 행 수 = 분야별 합계 = 수집원별 합계. `validate_metrics` 로그, PDF 1쪽 "입력과 집계의 대조", `postgres/verify_batch.sql` |
| "표·차트·짧은 설명 등 결과를 읽을 수 있는 산출물" | `daily_report_YYYYMMDD.pdf`: 요약 수치, 설명 문장, 막대 차트 2개, 표 4개 |
| "빈 입력도 정책에 따라 결과 또는 명시적인 상태로" | `status = "EMPTY"` 결과와 1쪽 PDF. `REPORT_FAIL_ON_EMPTY=true` 면 실패 처리 |
| "날짜·처리 범위로 결과를 식별" | `batch/output/daily/dt=YYYY-MM-DD/`, 파일 이름 `daily_report_YYYYMMDD.pdf`, `metrics.json` 의 `window` |
| "덮어쓰기·갱신·중복 방지 중 어떤 정책을 적용하는지 구현하고 확인" | 덮어쓰기(디렉터리 교체). `_runs.jsonl` 의 `action` 과 이전·새 `metrics_hash` 로 확인 |
| "임시 경로에서 생성한 daily_report_YYYYMMDD.pdf 를 최종 경로에 반영" | `_staging/daily/dt=…/<run_id>/` → `daily/dt=…/` (`batch_store.publish`) |
| "같은 설정·명령으로 다시 실행해도 같은 결과가 나오는지" | 같은 입력 재실행 시 `metrics_hash` 와 PDF sha256 이 같음 (`04_rerun.txt`) |
| "Airflow 실행 이력, Spark 로그, 입력 조회값과 결과물을 함께 제시" | README 0.7절의 표(볼 곳), `verification_batch/authoring/` |
| "원본 보존·빈 입력·재실행 정책을 설명" | README 0.6절, `docs/batch_contract.md` 5장 |
| "비교 기간과 계산 기준을 명시" | README 0.8절, `comparison.json` 의 `period`·`basis`, 비교 PDF 머리글 |
| "각 날짜의 입력 조회·집계값과 결과가 일치하는지 확인" | `comparison.json` 의 `dates[].db_count`·`matches_db`, 비교 PDF 1쪽 "날짜별 입력·집계 대조" |
| "후속 서비스 기획에서 데이터원이나 지표를 바꾸더라도 재사용" | README 0.11절(바꿀 곳), 입력·출력 계약 문서 |

## 제출 산출물 (명세서 7쪽)

| 제출 내용 | 파일 |
|---|---|
| Airflow DAG | `batch/dags/daily_news_report_dag.py` |
| Spark 처리·결과 저장 코드 | `batch/dags/scripts/` |
| 실행 설정 예시 | `.env.example`(8회차 블록), `docker-compose-airflow-spark.yml`, `batch/Dockerfile`, `batch/requirements.txt` |
| README: 서비스와 데이터 기획 업데이트 | 저장소 루트 `README.md`, `data-pjt/README.md` 0장, `project_plan.md` 3단계 |
| 작성 환경의 실행 기록·예제 결과물 | `docs/verification_batch/authoring/` |
| Git Repository 제출 | 원격 저장소 `master` 병합 (**직접 수행**) |

## 알려진 한계

- 작성 환경에서는 Docker 이미지 빌드, 컨테이너 간 통신, 스케줄러의 예약 실행, Airflow UI, 실제 GMS 호출을 실행하지 못했습니다. 위 표의 "확인 필요"가 여기에 해당합니다.
- 실행 기록과 예제 PDF 는 실제 뉴스가 아니라 `scripts/seed_batch_sample.py` 의 예제 기사로 만든 것입니다. 작성 환경에는 한글 글꼴로 Noto Sans CJK 를 썼고, 이미지에서는 나눔고딕을 씁니다.
- 7회차의 기본값 경로(GMS 키 없음)로 저장된 기사는 키워드가 단어 빈도 기반이라 반복 키워드의 품질이 낮습니다. 배치는 저장된 값을 그대로 집계합니다.
- 일간 결과를 만든 뒤 같은 날짜의 기사가 재가공되면(분야·키워드 변경) 결과가 DB 와 달라집니다. 행 수가 달라진 경우는 기간 비교가 표시하지만, 행 수는 같고 분야만 바뀐 경우는 그 날짜를 다시 실행해야 반영됩니다.
- 입력은 JDBC 파티션 하나로 읽습니다. 하루 수집량이 수십만 건을 넘으면 `id` 범위로 나누어 읽도록 `read_articles` 에 `partitionColumn` 옵션을 추가합니다.
