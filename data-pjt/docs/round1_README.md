> 이 문서는 **1회차 제출 당시의 README 원문**입니다. 문서 안의 경로와 명령은 `data-pjt/` 기준입니다.
> 7회차부터 달라진 점: PostgreSQL 컨테이너가 공용 네트워크 `de_net` 을 쓰고(`docker network create de_net`), 수집기 컨테이너(`collector`)는 `--profile legacy` 로 실행합니다. 최신 안내는 [`../README.md`](../README.md)를 보세요.

# 1회차: 실시간 뉴스 데이터 수집 및 DB 연동

본 프로젝트는 **국내·해외 뉴스 RSS를 주기적으로 수집하고, 공통 필드로 정제한 뒤 PostgreSQL에 저장**하는 데이터 파이프라인입니다. **명세서 필수 F601~F605를 모두 구현**했고, 선택사항인 **F606(2개 뉴스 수집원 통합)**도 구현했습니다. Kafka/Flink, 추천, Elasticsearch, Airflow/Spark, HDFS는 **향후 회차의 확장 대상**이며 이번 코드에서는 동작한다고 주장하지 않습니다.

> 검증 상태: 정제·중복·변경·오류 집계 관련 **오프라인 단위 테스트 16개 통과**. 실제 RSS 요청과 PostgreSQL 실접속/저장 테스트는 작성 환경에서 네트워크 및 Docker가 없어 실행하지 못했으므로, 아래 명령으로 사용자 PC에서 확인해야 합니다. 실제 DB 조회 증거를 임의로 작성하지 않았습니다.

## 1. 뉴스 서비스 기획과 데이터 활용

| 결정 항목 | 설계 내용 |
|---|---|
| 활용 목적 | 국내외 주요 이슈를 축적하여 향후 **분야별 뉴스 검색·관련 기사 추천**의 기초 데이터 확보 |
| 기본 수집원 | 경향신문 전체기사 RSS + BBC News 주요 뉴스 RSS (서로 다른 기관, 2개 소스) |
| 수집 방법 | HTTP RSS/Atom XML 수집 → 공통 Article 필드 정규화 → PostgreSQL |
| 수집 주기 | **300초(5분)**, `.env`의 `COLLECT_INTERVAL_SECONDS`로 변경 가능 |
| 저장 내용 | 제목, 요약(`content`), 기자(`writer`), 분야(`category`), 원문 URL, 첫 출처, 관측한 모든 출처(`sources`), 발행/첫 수집/최신 관측/최종 수정 시각 |
| 중복 판별 | URL의 추적 파라미터/fragment 제거 → 정규화 URL UNIQUE. 다른 feed에 같은 원문이 나와도 한 행에 수집원 누적 |
| 변경 처리 | 기존 URL의 핵심 내용이 바뀌면 UPDATE, 동일하면 행 추가/내용 갱신하지 않고 `last_seen_at` 및 `seen_count`만 갱신 |
| 타임존 | `TIMESTAMPTZ`로 UTC 인식 저장. RSS에 날짜 없거나 형식 오류라면 `published_at = NULL` |
| 결측 정책 | 제목·요약·URL 누락 시 기사 저장 건너뜀. 기자 없으면 `미상`, 분야 없으면 `미분류` |
| 오류 정책 | 네트워크 타임아웃/일시적 HTTP 오류 제한 재시도, 잘못된 XML은 해당 소스 실패, 개별 DB 항목 오류는 SAVEPOINT로 격리. 모든 회차 결과 DB + 로그 기록(가능한 경우) |

RSS에서 제공하는 `description`/`summary`가 **기사 전문이 아닐 수 있어** `content`에는 RSS가 제공한 본문 또는 요약만 저장합니다. 원문 전체를 무단 크롤링하지 않습니다.

### 데이터 흐름

```text
[경향신문 RSS] ──┐
                ├─[HTTP 조회/재시도]→[XML 파싱]→[HTML·URL·일시 정제]
[BBC News RSS] ─┘                                          │
                                                           ▼
                                      [PostgreSQL news_article (URL UNIQUE)]
                                      [PostgreSQL collection_run (회차 기록)]
                                                           │
                                               [verify.py/SQL 조회 검증]
```

## 2. 프로젝트 구조

```text
data-pjt/
├─ .env.example                   # DB 비밀번호·수집 주기 등의 설정 예시
├─ .gitignore                     # 비밀값 / 실행 로그 제외
├─ docker-compose-postgres.yml    # PostgreSQL + 수집기 컨테이너
├─ requirements.txt               # 이번 회차에 필요한 최소 Python 패키지
├─ config/feeds.json              # 두 RSS 수집원 설정
├─ postgres/
│  ├─ init.sql                    # 신규 DB 및 기존 예제 테이블 호환 스키마
│  ├─ migrate.sql                 # 기존 볼륨 수동 갱신에도 사용 가능
│  └─ verify.sql                  # SQL 검증 스크립트
├─ producer/
│  ├─ collector.py                # 반복 수집/집계/실패 격리 CLI
│  ├─ rss.py                      # RSS/Atom 파싱/HTML·URL·날짜 정제
│  ├─ repository.py               # PostgreSQL 저장/변경 감지/회차 기록
│  ├─ config.py                   # 환경 설정 로드
│  ├─ verify.py                   # SQL 조회 결과 보고서 생성
│  ├─ integration_check.py        # DB 삽입·중복·수정 롤백 테스트
│  └─ Dockerfile
├─ scripts/                       # 단 한 번 실행으로 실제 DB 검증 자료 자동 작성
│  └─ prepare_submission.py
├─ tests/                         # 16개 오프라인 단위 테스트 및 RSS 샘플
├─ docs/                          # 스키마/체크리스트/검증 참고
├─ logs/                          # 실행 시 로그 자동 생성 (Git 제외)
└─ artifacts/                     # DB 검증 JSON 저장용 (Git 제외)
```

## 제출 증빙 한 번에 생성하기 (실제 DB에서 자동 실행)

이전 버전의 `integration_check.py`/`verify.py`를 각각 직접 실행하는 대신, **실행 환경이 마련된 PC에서는 아래 한 줄로 설치·DB 실행·2회 실RSS 수집·중복/변경 검증·SQL 조회 및 제출 자료 저장을 순서대로 실행**할 수 있습니다.

```bash
cd data-pjt
python scripts/prepare_submission.py
```

- Docker Desktop이 설치되고 **실행 중**이어야 하며, 최초 실행에는 Docker 이미지와 Python 패키지 다운로드를 위한 인터넷이 필요합니다.
- `.env`가 없으면 `.env.example`을 기반으로 **무작위 비밀번호가 포함된 로컬 `.env`를 자동 생성**합니다. 기존 `.env`와 PostgreSQL 볼륨은 수정/삭제하지 않습니다. **`.env`는 Git에서 제외**합니다.
- 성공 후 `docs/verification/00_submission_report.md`(실제 SQL 조회 결과를 포함하는 읽기용 보고서), `00_status.json`, RSS 수집 로그, `06_db_integration.json`, `07_db_query.json`이 생성됩니다. `docs/verification/`은 Git에 포함할 수 있으며, 실행 실패 시 결과에 **FAIL이 명시**됩니다. 파일 생성만으로 성공을 뜻하지 않습니다.
- 두 수집원에 대한 실제 수집 결과를 **각각 2회** 확인하고, SQL 기사 수·중복 URL·필수값 누락과 중복/변경 갱신 통합 테스트를 검증합니다.
- DB 없이 오프라인 단위 테스트만 다시 실행하려면 `python scripts/prepare_submission.py --unit-only`를 사용합니다. 이 경우 **실DB 검증은 완료되지 않습니다.**

```bash
# 성공 여부 확인 후, 생성된 실제 결과를 함께 커밋
cat docs/verification/00_status.json
# "result": "PASS"인지 확인하세요.
```

**실행 로그 전체를 Git에 올릴 의무는 없지만**, 명세서 7쪽은 실제 저장 데이터 조회 및 중복·오류 처리의 **확인 자료**를 산출물로 요구합니다. 자동 보고서/JSON은 이를 간단히 증빙하기 위한 방법 중 하나입니다. 단위 테스트만 통과한 상태를 실제 PostgreSQL 저장 성공으로 적지 마세요.

## 3. 시작하기

준비: **Docker Desktop** (PostgreSQL 실행), Python **3.10 이상** (로컬 Python 수집기를 돌릴 때). `.env` 비밀번호와 `.gitignore` 주의.

**방법 A: PostgreSQL은 Docker, Python 수집기는 로컬 실행 (권장: 디버깅 쉬움)**

```bash
cd data-pjt
cp .env.example .env
# .env 의 POSTGRES_PASSWORD 변경
python -m pip install -r requirements.txt

docker compose -f docker-compose-postgres.yml up -d postgres
# docker compose -f docker-compose-postgres.yml ps 에서 healthy 확인
python -m producer.collector --once
python -m producer.verify --strict --output artifacts/verification.json
```

PowerShell에서는 `cp .env.example .env` 대신 `Copy-Item .env.example .env`를 사용해도 됩니다. `cd data-pjt`는 저장소 루트에서 실행한 경우입니다. 설정 기본값은 `POSTGRES_HOST=localhost`, `POSTGRES_PORT=5432`, `POSTGRES_DB=news`, `POSTGRES_USER=newsuser`입니다.

**방법 B: 수집기까지 Docker로 지속 실행 (로컬 Python 설치 불필요)**

```bash
cd data-pjt
cp .env.example .env
# .env 의 POSTGRES_PASSWORD 변경
docker compose -f docker-compose-postgres.yml up --build -d
# 지속적인 5분 간격 자동 수집
docker compose -f docker-compose-postgres.yml logs -f collector
```

컨테이너 실행 중 원격 RSS 연결 가능 여부는 실행 환경에 따라 달라집니다. 로컬에서 DB 검증을 진행할 때 `python -m pip install -r requirements.txt` 설치가 필요합니다. 컨테이너만 사용하는 경우 다음처럼 실행할 수도 있습니다.

```bash
docker compose -f docker-compose-postgres.yml exec collector python -m producer.verify --strict
```

> `docker compose up -d postgres` 실행 후 **별도로** `python -m producer.collector --once`를 실행해야 데이터가 들어옵니다. PostgreSQL만 실행한다고 기사가 수집되지는 않습니다.

## 4. 반복 수집 / 설정 변경

```bash
# 실시간 300초 주기 수집 (Ctrl+C로 종료)
python -m producer.collector

# 10초 주기로 정확히 두 회차 수집
python -m producer.collector --interval 10 --max-cycles 2

# 인터넷 없이 포함된 RSS 예제로 DB 저장 테스트
python -m producer.collector --once --feed-file tests/fixtures/sample_feed.xml
# 같은 명령을 다시 실행하면 새로운 URL 행은 늘지 않음
python -m producer.collector --once --feed-file tests/fixtures/sample_feed.xml
# 같은 URL 기사 변경 시 내용 UPDATE 확인
python -m producer.collector --once --feed-file tests/fixtures/sample_feed_updated.xml
```

`config/feeds.json`에서 RSS 소스를 변경하거나 추가할 수 있으며, `.env`의 `FEEDS_FILE`로 파일 경로를 바꿀 수 있습니다. HTTP 제한 재시도는 `HTTP_RETRIES`(기본 2회 추가 재시도), 타임아웃은 `REQUEST_TIMEOUT_SECONDS`(기본 15초)로 조정합니다.

## 5. 검증 및 SQL 결과 제출

**오프라인 자동 테스트 (DB/인터넷 불필요)**

```bash
cd data-pjt
python -m unittest discover -s tests -v
```

**실제 PostgreSQL 검증 (실행 후)**

```bash
python -m producer.integration_check --output artifacts/db_integration.json
python -m producer.verify --strict --output artifacts/verification.json
```

`integration_check`는 임의 테스트 URL을 만든 다음 INSERT → 동일 자료 다시 실행 → 내용 변경 → 다른 출처 추가 → SQL 조회 확인을 수행하고 **마지막에 ROLLBACK**합니다. 성공이면 `PASS`, 실패면 `FAIL/ERROR`를 출력합니다. `verify`는 실저장 건수, URL 중복, 필수값 누락, 출처별 기사 수, 최근 수집 성공·오류를 SQL로 조회하고 JSON으로 저장합니다.

수동 SQL도 실행할 수 있습니다 (Git Bash 등 입력 리다이렉션 가능한 셸).

```bash
docker compose -f docker-compose-postgres.yml exec -T postgres \
  psql -U newsuser -d news < postgres/verify.sql
```

**반복 실행 비교:** `--feed-file sample_feed.xml`을 두 번 실행했을 때 `news_article`의 URL당 행 수가 1건인지 확인하고, `collection_run`의 두 번째 회차에 `unchanged_count`가 증가했는지 확인합니다. 이후 `sample_feed_updated.xml`을 실행하면 `updated_count`가 증가하며 기존 URL의 내용만 변경되는지 확인합니다. 예제는 `example.com` URL이므로 실제 뉴스가 아닌 테스트 데이터입니다. 자세한 SQL/검증 항목: [`docs/requirements_checklist.md`](docs/requirements_checklist.md), [`docs/schema.md`](docs/schema.md).

**현재 환경에서 확보된 증거:** `docs/unit_test_results.txt`(자동 단위 테스트 결과). `artifacts/*.json` 파일은 실제 DB 연결 후 생성해야 합니다. **지금 시점에서 실제 PostgreSQL 성공 건수는 확인된 적이 없으므로 기재하지 않았습니다.**

## 6. 주의·오류 해결

- `psycopg2`가 없다면: `python -m pip install -r requirements.txt`
- `POSTGRES_PASSWORD` 오류: `.env`를 먼저 생성하고 DB와 Python에서 같은 비밀번호를 사용하는지 확인
- 접속 거부: `docker compose -f docker-compose-postgres.yml ps`에서 `postgres`가 `healthy`인지 확인, PC의 5432 포트 점유 여부 점검
- 이미 기존 DB 볼륨이 있다면: 새 `init.sql`은 자동 재실행되지 않지만 **수집기가 시작할 때 호환 스키마를 적용**함. 별도 반영이 필요하면 `postgres/migrate.sql` 사용. 실데이터가 있는 볼륨을 무작정 삭제하지 말 것.
- `HTTP 403`/RSS 비정상 응답: 해당 소스의 접근 정책/URL을 확인해 `config/feeds.json` 수정. 실패 원인은 `logs/news_collector.log`와 `collection_run`에 기록(단 DB 접속 자체 실패라면 파일/콘솔 로그만 기록)
- `published_at=NULL`: 발행 시각이 없는 RSS도 제목·요약·URL이 있으면 저장하는 정책. 수집 시각 `collected_at`은 항상 필수.
- RSS 전체 전문 확보가 아닌 **RSS 요약 보관**. 외부 사이트별 RSS 이용 정책과 표기 정책을 준수해야 함.

## 7. 제출 방법

원격 `de-pjt` GitLab 저장소의 `master` 브랜치에 최종 병합되어야 인정됩니다. 이 ZIP은 로컬에 프로젝트 파일을 구성한 것이므로, **GitLab 업로드·멤버 초대·Merge Request·최종 commit은 직접 수행**해야 합니다. `.env` 및 실행 로그는 커밋하지 않습니다. 실제 DB 증거가 필요한 경우 `artifacts`의 JSON 또는 터미널 SQL 화면을 별도 첨부하세요.
