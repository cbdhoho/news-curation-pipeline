# 7회차 요구사항 구현 현황 — 명세서 F701~F706

**코드 구현**, **작성 환경에서 실행한 검증**, **사용자 PC에서 확인할 통합 검증**을 구분했습니다. 통합 검증은 `python scripts/verify_stream.py` 가 수행하며, 그 결과(`docs/verification_stream/00_status.json`)가 `PASS` 이기 전에는 "확인 필요"로 둡니다.

| ID | 구분 | 명세서 요건 | 구현 위치 | 작성 환경에서 실행한 검증 | 통합 검증 (verify_stream.py) |
|---|---|---|---|---|---|
| F701 | 필수 | 제목·URL·본문/요약·출처·발행·수집 시각 확보, 수집원별 필드명을 공통 JSON으로 통일, 지정 토픽 전송, 토픽에서 필수 필드·시각 형식 확인 | `producer/kafka_producer.py`, `producer/messages.py`, `producer/kafka_io.py`, `producer/rss.py`, `docker-compose-kafka.yml` | `tests/test_kafka_producer.py` (필드·시각 형식·key, 전송 집계, Producer 출력이 Consumer 검증 통과). 브로커 전송은 가짜 객체로 대체 | 토픽에 실제 전송, 토픽 메시지를 다시 읽어 필수 필드·시각 형식·key 확인 → **확인 필요** |
| F702 | 필수 | 토픽의 새 메시지를 지속 수신, JSON 파싱 실패·기본 구조 불일치는 전체 처리를 멈추지 않고 구분 기록, 정상 메시지는 후속 단계로 전달 | `consumer/flink_job.py` (`kafka_stream`, `ParseNewsFunction`, 사이드 출력, `ErrorSinkFunction`), `consumer/flink_state.py` (`parse_message`) | `tests/test_flink_state.py`; PyFlink 로컬 미니 클러스터에서 깨진 메시지 6종이 `stream_error` 로 분리되고 정상 메시지가 저장됨 | 실제 Kafka 소스로 수신, 오류 메시지 뒤의 정상 메시지 처리 계속 → **확인 필요** |
| F703 | 필수 | 식별값·제목·출처·본문·발행·수집 시각의 누락·형식 검증, 본문 정제, 카테고리·키워드 생성, 가공 실패 시 기본값과 재시도 기준, 임베딩 적용 | `consumer/flink_state.py` (`validate_article`, `decide_action`), `consumer/enrich.py`, `consumer/gms.py`, `config/domain.json` | `tests/test_flink_state.py`, `tests/test_enrich.py`, `tests/test_gms.py`(로컬 가짜 GMS 서버로 실제 HTTP 호출·재시도·기본값 전환); 로컬 실행에서 기본값 저장 후 GMS 재가공(`fallback → gms`) | 실제 GMS 호출 결과 저장(키가 있을 때), 임베딩 1536차원 → **확인 필요** |
| F704 | 필수 | 정한 테이블·자료형에 저장, 동일 기사 반복 입력 시 중복 행 없음, 내용 변경 시 갱신 정책, 반복·변경 후 행 수와 저장값을 SQL로 확인 | `consumer/db_sink.py`, `postgres/init.sql`, `postgres/verify_stream.sql` | `tests/test_db_sink.py` (**실제 PostgreSQL 16 + pgvector**: 삽입·반복·재처리·변경·역순 도착·기본값 승격·수집원 병합·오류 격리·재연결); 로컬 실행을 두 번 반복해 행 수·`seen_count` 불변 확인 | 반복 후 3행 유지·`seen_count=2`, 변경 후 제목·`updated_at` 갱신, 전체 중복 URL 0 → **확인 필요** |
| F705 | 필수 | Kafka·Flink·PostgreSQL 통신 구성과 접속 정보, 기동 후 새 메시지가 Flink를 거쳐 DB에 도달, 설정·실행 순서·검증 방법 문서화 | `docker-compose-postgres.yml`, `docker-compose-kafka.yml`, `docker-compose-flink.yml`, `consumer/Dockerfile`, `consumer/submit_jobs.py`, `.env.example`, `scripts/verify_stream.py`, `README.md` | `docker compose config` 로 세 파일 해석 확인; `verify_stream.py` 의 판정 로직을 대체 환경에서 실행(성공·실패 경로) | 컨테이너 기동, Job 2개 RUNNING, 실제 RSS 수집분의 DB 도달 → **확인 필요** |
| F706 | 선택 | 성격이 다른 데이터를 별도 토픽으로 수신, 토픽마다 필수 필드·식별 기준·오류 처리·저장 위치 정의, 병렬 처리와 독립 실행 확인 | `producer/event_producer.py`, `consumer/events.py`, `consumer/flink_job.py` (`build_event_pipeline`), `consumer/submit_jobs.py`(Job 분리 제출), `user_event` 테이블 | `tests/test_events.py`, `tests/test_kafka_producer.py`(생성 이벤트의 계약 준수); 로컬 미니 클러스터에서 뉴스·이벤트 흐름 동시 실행 | 이벤트 저장·중복 무시·오류 분리, 두 Job 모두 RUNNING → **확인 필요** |

## 명세서 문장별 대응

| 명세서 문장 | 대응 |
|---|---|
| "토픽 메시지에서 필수 필드와 시각 형식을 확인할 수 있어야 한다" | 메시지 예시와 필드 표: `docs/stream_contract.md`. 조회: `kafka-console-consumer.sh`(README 3장), `05_topic_messages.txt` |
| "전체 처리를 중단하지 않고 구분해 기록" | 오류는 사이드 출력으로 분리해 `stream_error` 테이블과 `[토픽] error recorded …` 로그에 기록 |
| "정상 메시지가 후속 검증·가공 단계로 전달되는지 로그와 처리 결과로 확인" | taskmanager 로그의 `검증 통과 url=…`, `[news-articles] inserted …` 와 `news_article` 행 |
| "가공 실패 시 적용할 기본값과 재시도 기준" | README 5장 표. `enrich_status`, `enrich_attempts`, `enrich_error` 컬럼으로 확인 |
| "임베딩은 기본 처리를 완료한 뒤 필수적으로 적용" | 검증·정제·상태 판단 뒤 `Enricher.enrich` 가 항상 임베딩을 채움(GMS 실패 시 로컬 해시 임베딩). `embedding`, `embedding_model` 컬럼 |
| "기사 식별 기준을 정해 … 중복 행이 생기지 않게" | 정규화 URL (`UNIQUE(url)`, `article_id = sha256(url)`). Flink URL별 상태 + DB 제약의 이중 보장 |
| "내용이 바뀐 경우의 갱신 정책" | 최신 수집본으로 교체, `updated_at` 갱신, `collected_at` 유지, 더 이전 수집본은 무시(`stale`) |
| "반복·변경 입력 후 행 수와 저장값을 SQL로 확인" | `postgres/verify_stream.sql` 1·3번, `verify_stream.py` 의 F704 판정 |
| "다른 팀원이 같은 흐름을 재현" | README 3장(실행 순서), 6장(검증), 9장(설정), 10장(문제 해결) |
| "토픽마다 필수 필드, 식별 기준, 오류 처리와 저장 위치를 정의" | README 8장 표, `docs/stream_contract.md` 2장 |
| "Compose를 이용한 Job 자동 제출은 … 필수 구현 방식은 아니다" | `job-submitter` 로 자동 제출하되 `flink run` 직접 제출 방법도 문서화 |

## 제출 산출물 (명세서 7쪽)

| 제출 내용 | 파일 |
|---|---|
| 소스 코드 | `producer/`, `consumer/`, `postgres/`, `scripts/verify_stream.py`, `tests/` |
| 설정 예시 | `.env.example`, `config/feeds.json`, `config/domain.json`, `docker-compose-*.yml`, `consumer/Dockerfile` |
| README: 설치, 실행, 입력·출력, 검증 방법, 재실행 시 동작 | `README.md` 3·4·6·7장, `docs/stream_contract.md` |
| 최종 프로젝트 활용 아이디어, 도메인 변경 시 수정 지점 | `README.md` 11·12장 |
| 작성 환경의 실행 기록 | `docs/verification_stream/authoring/` |
| 통합 검증 증빙 | `python scripts/verify_stream.py` 실행 후 `docs/verification_stream/00_report.md` 등 (**사용자 PC에서 생성**) |
| Git Repository 제출 | 원격 저장소 `master` 병합 (**직접 수행**) |

## 알려진 한계

- 작성 환경에서는 실제 Kafka 브로커, Flink의 Kafka 소스, Docker 이미지 빌드, 실제 GMS를 실행하지 못했습니다. 위 표의 "확인 필요" 항목이 여기에 해당합니다.
- 기본값 경로의 키워드는 형태소 분석 없이 단어 빈도로 뽑으므로 품질이 낮습니다. GMS 키를 넣으면 같은 기사가 재유입될 때 자동으로 교체됩니다.
- GMS 호출은 기사마다 순차로 두 번(분류, 임베딩) 일어납니다. 수집량이 많아지면 `FLINK_PARALLELISM` 과 토픽 파티션 수를 함께 늘립니다.
- `local-hash-v1` 임베딩과 GMS 임베딩은 서로 비교할 수 없습니다. 유사도 검색은 `embedding_model` 이 같은 행끼리만 수행합니다.
