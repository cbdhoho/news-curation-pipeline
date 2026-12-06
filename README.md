# 뉴스 큐레이션 데이터 서비스

본 저장소에는 프로젝트의 기획 문서와 **뉴스 데이터 파이프라인 구현 결과물**이 포함되어 있습니다. 1회차(뉴스 수집·PostgreSQL 저장), 7회차(스트리밍 파이프라인 Kafka → Flink → PostgreSQL), 8회차(Airflow·Spark 일간 배치)에 이어 **9회차 명세서의 추천 시스템(관련 기사 추천·사용자 맞춤 추천)** 을 같은 `data-pjt/` 안에 이어서 구현했습니다.

### 지금 구현한 범위

- **1회차 (명세서 F601~F606)**: 주기적 RSS 수집, 정제, PostgreSQL 저장, URL 중복/변경 처리, 수집 이력·검증. 경향신문 + BBC News 두 수집원 통합.
- **7회차 (명세서 F701~F706)**:
  - F701 수집한 뉴스를 공통 JSON으로 바꿔 Kafka 토픽에 전송하는 Producer
  - F702 Flink Job이 토픽을 지속 수신하고 파싱 오류·구조 불일치 메시지를 따로 기록
  - F703 기사 필드 검증·정제, 카테고리·키워드·임베딩 생성(GMS), 실패 시 기본값과 재시도
  - F704 PostgreSQL 저장, 반복 입력의 중복 방지, 내용 변경 시 갱신
  - F705 Kafka·Flink·PostgreSQL 실행 환경(Docker Compose)과 통합 검증 스크립트·문서
  - F706(선택) 사용자 행동 이벤트를 별도 토픽·Job·테이블로 처리
- **8회차 (명세서 F801~F806)**:
  - F801 Airflow DAG(`daily_news_report`)가 매일 01:00(서울 시간)에 전날 기사를 처리: 일정·의존성·재시도, 처리 날짜 전달
  - F802 배치 입력 스키마와 처리 기간 경계, 누락·중복 처리
  - F803 Spark 집계(분야별 기사 수, 반복 키워드)와 표·차트가 든 PDF 리포트
  - F804 날짜별 결과 경로, 임시 경로 → 최종 경로 반영, 재실행 시 교체와 이력
  - F805 정상·빈 입력·오류·재실행을 로그와 결과로 확인하는 통합 검증
  - F806(선택) 최근 7일 기간 비교와 생성형 AI 해설
- **9회차 (명세서 F901~F905)**:
  - F901 `news_article` 의 기사·임베딩으로 추천 입력 준비: 평가 시각 고정, 후보 범위, 임베딩 결측·모델 불일치 점검
  - F902 의미·키워드·제목·분류·최신성·발행 시점 근접도로 관련 기사 점수를 매기고 중복·낮은 관련도 기사를 뺀 상위 N개 추천
  - F903 입력 오류(없는 기사·임베딩 없음·영벡터·미래 기사), 빈 결과, 갱신 실패를 구분하고 실패 시 기존 결과 유지
  - F904 `related_news` 저장, 명령줄·DB·Airflow DAG(`related_news_refresh`, 매시 정각)로 결과 확인
  - F905(선택) `user_event` 의 조회·좋아요·스크랩 가중치로 사용자 맞춤 추천, 이미 본 기사 제외
- 추후 회차 예정: Elasticsearch 검색, HDFS. **아직 구현하지 않은 항목**입니다.

### 프로젝트 기획

**서비스 이름(가칭):** 국내외 이슈 뉴스 큐레이션 데이터 허브.

**서비스 목표:** 기사 제목·요약·URL·발행/수집 시간·분야·키워드·임베딩을 누적하여, 분야별 탐색과 관련 기사 추천, 개인화 큐레이션을 제공합니다. 9회차까지의 결과물은 수집·전달·가공·저장 파이프라인, 매일의 기사 흐름을 정리한 리포트(8회차), 그리고 기사 상세 화면의 "관련 기사"와 사용자별 "맞춤 추천" 영역이 그대로 조회할 **추천 결과**(9회차)입니다. 조회·추천 화면(프론트엔드·백엔드)은 아직 만들지 않았습니다.

**대상 데이터:** 경향신문(한국어 국내 이슈)과 BBC News(영어 국제 이슈)의 공개 RSS. 서로 다른 발행사라도 공통 JSON으로 통일해 Kafka에 싣고, 같은 URL은 한 기사로 보관합니다. 선택 기능으로 사용자 행동 이벤트(조회·클릭·좋아요·스크랩·공유·검색)를 별도 토픽으로 받으며, 9회차부터 이 이벤트를 개인화 추천의 입력으로 씁니다.

**데이터 흐름:**

```text
RSS → Producer → Kafka(news-articles) → Flink(검증·GMS 가공) → PostgreSQL(news_article)
                 Kafka(user-events)   → Flink(검증)           → PostgreSQL(user_event)
                                         └ 처리하지 못한 메시지 → PostgreSQL(stream_error)

news_article → Airflow(daily_news_report, 매일 01:00) → Spark 집계 → batch/output/ (일간·기간 비교 리포트)
news_article → Airflow(related_news_refresh, 매시)    → 관련 기사 추천 → PostgreSQL(related_news)
user_event + related_news → 사용자 맞춤 추천 (F905)
```

**저장 설계:** `news_article`(중복 없이 누적되는 기사와 가공 결과: 분야, 키워드, 1536차원 임베딩), `stream_error`(분리된 오류 메시지), `user_event`(사용자 이벤트), `collection_run`(1회차 수집 이력). 원문 URL이 기사 식별 기준(`article_id` = URL의 sha256)이며 누락된 발행 시각은 `NULL` 로 보관합니다. 8회차 배치 결과는 파일시스템(`batch/output/daily|comparison/dt=YYYY-MM-DD/`)에 JSON·CSV·PDF로 저장합니다. 9회차 추천 결과는 같은 PostgreSQL에 `related_news`(기사별 관련 기사와 항목별 점수, 평가 시각별 보관), `related_news_runs`(기사·평가 시각별 상태와 오류), `related_news_current`(서비스 조회용 뷰: 기사별 마지막 성공 결과)로 저장하고, 두 기사 ID를 `news_article.article_id` 에 외래 키로 연결합니다.

**9회차 데이터 기획 업데이트 (관련 기사 추천):**

- **입력 특징**: `embedding`(의미 유사도, 가장 큰 비중), `keywords`, `title`, `category`, `published_at`·`collected_at`. 임베딩은 기준 기사와 같은 모델(`embedding_model`)끼리만 비교합니다. GMS 호출이 실패하면 7회차가 대체 임베딩(`local-hash-v1`)을 같은 컬럼에 저장하는데, 차원은 같아도 서로 다른 공간의 벡터라 섞어 비교하면 점수가 의미 없기 때문입니다.
- **평가 시각**: 한 번의 갱신에서 모든 기사가 같은 시각(Airflow `data_interval_end`)을 쓰고, 그 이후에 발행·수집된 기사는 후보에서 뺍니다.
- **후보 범위**: 의미 유사도 상위 50개 + 최근 30일 발행 기사 중 최신 200개의 합집합.
- **점수**: `0.50·의미 + 0.15·키워드 + 0.10·제목 + 0.10·분류 + 0.05·최신성 + 0.10·발행 시점 근접도` (0~1). 분류 `미분류`는 같은 분류로 치지 않습니다.
- **제외**: 기준 기사 자신, 말머리만 다른 같은 제목(`[속보]`·`(종합)` 전재), 사실상 같은 기사(제목 유사도 0.90 이상 또는 의미 유사도 0.98 이상), 낮은 관련도(의미 0.25 미만 또는 종합 0.30 미만).
- **빈 결과·오류·재실행**: 유효 후보가 없으면 빈 결과로 기록하고, 입력 오류는 4가지 코드로 구분합니다. 갱신에 실패한 기사는 이전 결과를 유지하고, 같은 평가 시각으로 다시 실행하면 결과를 교체해 중복이 생기지 않습니다.
- **개인화(F905)**: 조회·클릭 1, 좋아요 2, 스크랩(`bookmark`) 3의 가중치를 본 기사마다 더하고, 본 기사들의 관련 기사 점수에 곱해 합산합니다. 이미 본 기사는 추천하지 않습니다.

세부 기준과 이유, 테이블 설계는 [`data-pjt/recommendation/README.md`](data-pjt/recommendation/README.md) 3장에 있습니다.

**9회차 서비스 기획 업데이트:** 기사 상세 화면의 "관련 기사" 영역은 `related_news_current` 를 기사 ID로 조회해 순위대로 보여 줍니다. 추천 결과가 비어 있을 때 영역을 숨길지, 같은 분야의 최신 기사로 채울지는 화면 구현 단계에서 정합니다. 로그인 사용자의 "맞춤 추천" 영역은 그 사용자의 조회·좋아요·스크랩 이벤트로 계산하며, 화면에서 발생한 이벤트는 7회차 이벤트 토픽(`user-events`)으로 보내면 그대로 반영됩니다.

자세한 요구사항 대응·설계·실행·검증 방법은 **[`data-pjt/README.md`](data-pjt/README.md)**(8회차는 0장), 추천 모듈은 **[`data-pjt/recommendation/README.md`](data-pjt/recommendation/README.md)**, 메시지와 테이블 계약은 [`data-pjt/docs/stream_contract.md`](data-pjt/docs/stream_contract.md), 배치 계약은 [`data-pjt/docs/batch_contract.md`](data-pjt/docs/batch_contract.md), 요구사항별 현황은 [`data-pjt/docs/stream_requirements_checklist.md`](data-pjt/docs/stream_requirements_checklist.md)·[`data-pjt/docs/batch_requirements_checklist.md`](data-pjt/docs/batch_requirements_checklist.md)에 있습니다. 장기 개발 계획은 [`project_plan.md`](project_plan.md)에 보존했습니다.

### 9회차 실행 (저장소 루트 기준)

```bash
cd data-pjt
docker compose -f docker-compose-postgres.yml up -d postgres
cd recommendation
python -m pip install -r requirements.txt

python setup_schema.py                          # 최초 1회: 입력 뷰·추천 테이블 생성 + 입력 데이터 점검
python run_recommendation.py --recent 5         # 기준 기사로 쓸 article_id 확인
python run_recommendation.py --article-id <article_id> --explain
python refresh_related_news.py                  # 최근 7일 발행 기사의 추천 결과 갱신
python verify_related_news.py                   # 저장된 결과 검증 (9개 항목)

python seed_user_actions.py --reset             # (F905, 선택) 가정한 사용자 이벤트 생성
python run_user_recommendation.py --user-id demo-user-1 --compute-missing
```

정기 갱신은 8회차 Airflow 환경에서 실행합니다. 추천 폴더 마운트가 `docker-compose-airflow-spark.yml` 에 들어 있어 이미지를 다시 빌드할 필요는 없습니다.

```bash
cd data-pjt
docker compose -f docker-compose-airflow-spark.yml up -d
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags unpause related_news_refresh
```

### 8회차 실행

Airflow·Spark 컨테이너 기동, DAG 켜기, 특정 날짜 처리, 정상·빈 입력·재실행·오류 검증 순서는 [`data-pjt/README.md`](data-pjt/README.md) 0.5·0.7절에 있습니다.

### 7회차 실행 (저장소 루트 기준)

```bash
cd data-pjt
cp .env.example .env
# .env: POSTGRES_PASSWORD 변경, GMS_API_KEY 입력(비우면 기본값으로 가공)
python -m pip install -r requirements.txt

docker network create de_net
docker compose -f docker-compose-postgres.yml up -d postgres
docker compose -f docker-compose-kafka.yml up -d
docker compose -f docker-compose-flink.yml up -d --build
python -m producer.kafka_producer --once
```

### 검증

```bash
cd data-pjt
python -m unittest discover -s tests -v     # 단위·통합 테스트 (DB가 없으면 DB 테스트는 건너뜀)
python scripts/verify_stream.py             # 컨테이너 기동부터 Kafka→Flink→DB 통합 검증, 증빙 생성
cd recommendation && python -m pytest -q    # 9회차 추천 테스트 (별도 rec_test 스키마에서 실행 후 삭제)
```

**실행 증빙 구분:** 단위·통합 테스트(실제 PostgreSQL 포함)와 PyFlink 로컬 미니 클러스터 실행은 작성 환경에서 통과했고 기록을 `data-pjt/docs/verification_stream/authoring/` 에 남겼습니다. Docker 컨테이너를 띄운 Kafka·Flink 통합 실행과 실제 GMS·RSS 호출은 작성 환경에서 할 수 없었으므로, `python scripts/verify_stream.py` 를 실행해 `data-pjt/docs/verification_stream/00_status.json` 의 `result` 가 `PASS` 인지 확인해 주세요. 그 전에는 통합 검증 성공을 주장하지 않습니다.

8회차 배치의 실행 범위와 미실행 항목은 [`data-pjt/README.md`](data-pjt/README.md) 0.1절에 정리했습니다. 9회차 추천 모듈은 7회차 `postgres/init.sql` 을 그대로 적용한 PostgreSQL 16 + pgvector 에서 테스트 31개, 설정·갱신·검증·사용자 추천 전 과정, Airflow 2.10.5(배치 이미지와 같은 버전)의 `airflow dags test` 를 작성 환경에서 실행했습니다. Docker 로 띄운 Airflow 컨테이너에서의 실행과 실제 수집 기사(GMS 임베딩)로 기준값을 확인하는 일은 하지 못했으므로, `related_news_refresh` 태스크 로그에 `결과: 모두 통과` 가 나오는지 확인해 주세요.

### 1회차 실행

```bash
cd data-pjt
docker compose -f docker-compose-postgres.yml up -d postgres
python -m producer.collector --once
python -m producer.verify --strict --output artifacts/verification.json
python scripts/prepare_submission.py        # 1회차 증빙 자동 생성 (docs/verification/)
```

1회차 수집기(DB 직접 저장)와 7회차 흐름은 같은 테이블을 쓰므로 동시에 실행하지 않습니다.

### GitLab 제출 시 주의

원격 저장소의 `master` 에 최종 병합해야 제출로 인정됩니다. 개인 비밀번호와 GMS 키가 들어 있는 `data-pjt/.env`, 그리고 `logs`, `artifacts` 는 `.gitignore` 대상입니다.
