# 작성 환경 실행 기록 (2026-11-13)

코드를 작성한 환경에서 실제로 실행한 명령과 출력입니다. 이 환경에서는 Docker 이미지와 Maven 저장소에 접근할 수 없어 **컨테이너 기동, Kafka 브로커 송수신, Flink의 Kafka 소스, 실제 GMS 호출은 실행하지 못했습니다.** 그 부분은 사용자 PC에서 `python scripts/verify_stream.py` 로 확인합니다.

## 환경

- PostgreSQL 16.15 + pgvector 0.6.0 (로컬 설치)
- Python 3.11.18, apache-flink(PyFlink) 1.20.5, OpenJDK 21 — 로컬 미니 클러스터
- 단위 테스트는 Python 3.12.3, 3.13 에서도 실행 (3.13 은 DB 설정 없이 실행해 DB 통합 테스트 16개를 건너뜀)
- Docker CLI 29.9.3 / Compose v5.7.0 — `config` 해석만 (데몬 없음)

## 파일

| 파일 | 실행한 것 | 확인한 것 |
|---|---|---|
| `01_unit_tests.txt` | `python -m unittest discover -s tests -v` | 121개 통과. `test_db_sink.PgWriterTests` 16개는 실제 PostgreSQL의 임시 스키마에서 실행 |
| `02_flink_local_run_default.txt` | `consumer.flink_job` 을 파일 입력으로 실행 (뉴스 + 이벤트), 이어서 같은 입력 재실행 | 1회차 스키마 DB에 7회차 스키마 자동 적용, 신규·동일·변경 처리, 오류 6종 분리, 이벤트 저장·중복·오류, 재처리해도 행 수와 `seen_count` 불변 |
| `03_round1_rows_enriched.txt` | Producer(`--output-file`)로 만든 공통 JSON을 Job에 입력 | 1회차에 저장된 행이 같은 행에서 가공됨(`reenriched`), 내용 변경은 `updated` |
| `04_flink_local_run_fake_gms.txt` | 로컬 가짜 GMS 서버를 붙여 실행 | 기본값으로 저장된 기사의 GMS 재가공(`fallback → gms`), 가공이 끝난 기사는 GMS 재호출 없음 |
| `05_sql_after_runs.txt` | `postgres/verify_stream.sql` | 위 실행 뒤의 DB 상태 (중복 URL 0, 분야·키워드·임베딩, 오류 기록, 이벤트) |
| `06_compose_config.txt` | `docker compose -f … config` | 세 compose 파일의 문법과 변수 해석, 프로필별 서비스 목록 |

## 실제 환경과 다른 점

- 입력이 Kafka 토픽이 아니라 파일입니다 (`--input-file`). 연산자와 토폴로지는 같고 소스만 다릅니다.
- Flink가 세션 클러스터(JobManager·TaskManager 컨테이너)가 아니라 한 프로세스 안의 미니 클러스터입니다.
- `04` 의 GMS는 `tests/fake_gms.py` 입니다. HTTP 요청·응답·재시도 경로는 실제와 같지만 모델이 아니므로 분류 결과(예: 모든 키워드가 "가짜키워드")는 의미가 없습니다.
- 그 밖에 `scripts/verify_stream.py` 의 판정 로직은 Kafka를 파일로 흉내 낸 대체 환경에서 성공·실패 경로를 모두 실행해 보았습니다(기록은 남기지 않음).
