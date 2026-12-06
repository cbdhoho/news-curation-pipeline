# 1회차 요구사항 구현 현황 — 명세서 F601~F606

> 7회차(F701~F706) 현황은 [`stream_requirements_checklist.md`](stream_requirements_checklist.md)에 있습니다. 이 문서는 1회차 제출 당시 기준입니다.

**코드 구현**과 **실제 실행 검증 완료**를 구분했습니다. 오프라인 테스트는 작성 환경에서 통과했으나 PostgreSQL/실RSS 실제 연동은 사용자 환경에서 확인해야 합니다.

| ID | 구분 | 명세서 요건 | 구현 위치 | 재현·검증 방법 | 상태 |
|---|---|---|---|---|---|
| F601 | **필수** | 팀이 정한 수집원에서 뉴스 주기적 수집 + 수집 시각 | `config/feeds.json`, `producer/collector.py`, `producer/rss.py` | `--interval 10 --max-cycles 2`, 기사 `collected_at/last_seen_at`, `collection_run.started_at` 조회 | 구현, DB/네트워크 실검증 필요 |
| F602 | **필수** | 제목·요약·출처·원문 식별·발행/수집 시각·정제/누락값/자료형 | `producer/rss.py`, `postgres/init.sql`, `docs/schema.md` | `python -m unittest`, `verify.py` 필수값 누락, 샘플 제목/URL/시각 조회 | 구현, 단위 테스트 통과 |
| F603 | **필수** | PostgreSQL 테이블/정제 데이터 저장·SQL 주요 값과 행 수 확인 | `postgres/init.sql`, `producer/repository.py`, `producer/verify.py`, `postgres/verify.sql` | `python -m producer.collector --once` → `python -m producer.verify --strict` | 구현, 실제 DB 연결 필요 |
| F604 | **필수** | URL 중복 판별, 동일 반복 입력 시 불필요 행 미증가, 변경 정책 | `repository.save_article`, `rss.canonical_url`, `producer/integration_check.py` | `tests/test_storage.py`; `integration_check.py`와 샘플 RSS 반복 수집 | 구현, 모의 단위 테스트 통과, DB 확인 필요 |
| F605 | **필수** | 수집·저장 건수, 실패 사유, 오류 방침, README 설정·실행·검증 | `collector.py`, `collection_run`, `logs/`, `README.md` | `tests/test_collector.py`; `collection_run` 조회 및 로그 확인 | 구현, 단위 테스트 통과, 실제 운영 로그 필요 |
| F606 | 선택 | 2개 이상 RSS 공통 구조로 통합, 출처 분리 및 중복 처리 | `config/feeds.json`, `rss.normalize_entry`, `news_article.sources` | `tests/test_storage.py`, `producer.verify`의 `source_counts`, `integration_check.py` | 구현, 단위 테스트 통과, 실RSS 검증 필요 |

## 제출 산출물 (명세서 7쪽)

| 제출 내용 | 파일 |
|---|---|
| 뉴스 수집·정제·저장 코드 | `producer/rss.py`, `producer/collector.py`, `producer/repository.py` |
| 설치·설정 예시 | `.env.example`, `requirements.txt`, `docker-compose-postgres.yml`, `producer/Dockerfile`, `config/feeds.json` |
| 활용 목적·수집 범위·실행 방법 | `README.md` |
| DB 테이블 정의 및 구조 | `postgres/init.sql`, `docs/schema.md` |
| SQL 조회, 중복·오류 검증 방법 | `postgres/verify.sql`, `producer/verify.py`, `producer/integration_check.py`, `tests/` |
| 오프라인 테스트 실행 결과 | `docs/unit_test_results.txt` |
| 실제 DB 저장 증거 | `python -m producer.verify --output artifacts/verification.json` 실행 후 생성 (**현재 미생성**) |
| GitLab 제출 | 사용자가 원격 `de-pjt` 저장소의 `master`로 병합해야 함 (**미수행**) |

## 검증 평가 기준

1. `python -m unittest discover -s tests -v` → 모든 단위 테스트 PASS.
2. `.env` 설정 및 PostgreSQL 실행 후 `python -m producer.integration_check` → 모든 `checks`가 `true`인 `PASS`.
3. `python -m producer.collector --once` → 실제 RSS에서 수집, `collection_run`에 수집원별 성공/실패 이력.
4. `python -m producer.verify --strict` → 기사 1건 이상, 수집 이력 1건 이상, 중복 URL 0건, 필수값 누락 0건.
5. 로컬 `sample_feed.xml` 2회 수집 → 같은 URL 행은 1건이며 `unchanged_count` 증가.
6. `sample_feed_updated.xml` 수집 → 기사 행 추가 없이 `updated_count` 증가, 본문 수정.

> 실제 뉴스 피드 접근·DB 실행 상태·일시적 HTTP 오류는 작성 환경에서 확인할 수 없어, 수행하지 않은 실검증은 완료 처리하지 않았습니다.

## 자동 증빙 스크립트 (추가)

- `python scripts/prepare_submission.py` 실행: Docker PostgreSQL 가동 → 실제 RSS 2회 반복 수집 → DB 통합 검증 → SQL 조회 → `docs/verification/`에 보고서 자동 저장.
- `00_status.json`의 `result`가 `PASS`인지 확인해야 합니다. `FAIL`이 출력되면 미통과 항목을 수정하고 재실행합니다.
- 여기 포함된 `01_unit_tests.txt`는 오프라인 자동 테스트 증거일 뿐, 실DB 저장 증빙을 대신하지 못합니다.
