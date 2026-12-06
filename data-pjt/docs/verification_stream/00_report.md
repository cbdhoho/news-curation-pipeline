# 7회차 스트리밍 파이프라인 실제 실행 검증 보고서

- 실행 시작(UTC): 2026-11-13T03:10:04.328703+00:00
- 보고서 작성(UTC): 2026-11-13T03:11:09.162885+00:00
- 실행 ID: `202611130310043e2a` (검증용 URL: `https://example.com/verify/202611130310043e2a/N`)
- **종합 판정: PASS**
- 설정: 기존 .env 사용(내용 변경 없음), GMS 미사용(기본값 가공)
- 본 문서는 스크립트가 실제 실행 결과와 SQL 조회값으로 생성했다. 실행하지 못한 단계는 PASS 로 적지 않는다.

## 단계

| 단계 | 결과 |
|---|---|
| compose up (postgres) | PASS |
| compose up (kafka) | PASS |
| compose up (flink) | PASS |

## 판정

| 요구사항 | 확인 항목 | 결과 | 근거 |
|---|---|---|---|
| 공통 | 단위 테스트 | PASS | 01_unit_tests.txt 확인 |
| F705 | Python 의존성 설치 (requirements.txt) | PASS | 02_install.txt 확인 |
| F705 | Kafka·Flink·PostgreSQL 컨테이너 기동 | PASS | 03_docker_up.txt 확인 |
| F705 | DB 비밀번호를 .env 값으로 동기화 | PASS | ALTER ROLE |
| F705 | PostgreSQL 접속 | PASS |  |
| F705 | Kafka 접속 및 토픽 존재 ['news-articles', 'user-events'] | PASS |  |
| F705 | Flink Job 2개 RUNNING (뉴스·이벤트) | PASS | {'news-article-pipeline': 'RUNNING', 'user-event-pipeline': 'RUNNING'} |
| F701 | 공통 JSON 3건을 토픽에 전송 | PASS | [] |
| F702 | Flink가 새 메시지를 수신해 DB까지 전달 (3행) | PASS | rows=3 (제한 240초). Flink Job 상태와 taskmanager 로그 확인 |
| F703 | 카테고리·키워드·임베딩(1536차원)·식별값 저장 | PASS | [{'category': 'IT·과학', 'keywords': '["반도체", "수출", "사상", "최대", "AI"]', 'embedding_dims': 1536, 'enrich_status': 'fallback'}, {'category': '정치', 'keywords': '["el |
| F703 | 본문 정제 (HTML 태그 제거) | PASS |  |
| F704 | 반복 입력 후 행 수 유지 (3행), seen_count=2 | PASS | [('1', 2), ('2', 2), ('3', 2)] |
| F704 | 반복 입력은 내용 갱신으로 치지 않음 (updated_at 유지) | PASS |  |
| F704 | 변경 입력 후 행 수 유지, 제목·updated_at 갱신, 최초 수집 시각 유지 | PASS | {'title': 'AI 반도체 수출 사상 최대 (정정) 202611130310043e2a', 'seen_count': '3', 'collected_at': '2026-11-13 03:10:41+00:00', 'updated_at': '2026-11-13 03:20:41+00:00'} |
| F702 | 파싱 실패·구조 불일치 메시지를 stream_error 에 분리 기록 | PASS | [('parse', 'JSON_PARSE_ERROR'), ('parse', 'MISSING_FIELD'), ('parse', 'NOT_JSON_OBJECT'), ('validate', 'EMPTY_FIELD')] |
| F703 | 필드 누락·시각 형식 오류를 검증 단계에서 분리 기록 | PASS | [('parse', 'JSON_PARSE_ERROR'), ('parse', 'MISSING_FIELD'), ('parse', 'NOT_JSON_OBJECT'), ('validate', 'EMPTY_FIELD')] |
| F702 | 오류 메시지 이후에도 정상 메시지 처리 계속 (4행) | PASS | rows=4 |
| F701 | 토픽 메시지의 필수 필드·시각 형식(UTC ISO 8601)·key=URL | PASS | checked=8 |
| F706 | 이벤트 6건을 별도 토픽에 전송 | PASS | [] |
| F706 | user_event 에 3건 저장 (같은 event_id 는 한 번만) | PASS | [('verify-202611130310043e2a-1', 'view', '2e2176bf515e3eb15b466418d017222c84da5ef967ab0937076d20d54915231f'), ('verify-202611130310043e2a-2', 'like', '2e2176bf5 |
| F706 | 이벤트 오류를 토픽별로 분리 기록 | PASS | [('parse', 'JSON_PARSE_ERROR'), ('validate', 'INVALID_EVENT_TYPE')] |
| F706 | 뉴스 흐름과 섞이지 않고 두 Job 모두 RUNNING | PASS | {'news-article-pipeline': 'RUNNING', 'user-event-pipeline': 'RUNNING'} |
| F701 | 실제 RSS 수집분을 Kafka로 전송 | PASS | sent=84 |
| F705 | 실제 기사가 Flink를 거쳐 DB에 도달 (수집원별 1건 이상) | PASS | [('경향신문', 50), ('BBC News', 33)] |
| F704 | 전체 테이블에 중복 URL 없음 | PASS | 0 |

## SQL 조회 요약

- news_article 전체 행: **170**, 중복 URL 그룹: **0**
- 가공 상태별: [('fallback', 87), ('pending', 83)]
- 임베딩 모델별: [('local-hash-v1', 87), ('(없음)', 83)]
- 분야별: [('미분류', 50), ('사회', 17), ('사회 일반', 16), ('정치', 15), ('국제', 10), ('경제', 9), ('IT·과학', 7), ('경제 일반', 6), ('스포츠', 5), ('연예', 5), ('문화 일반', 4), ('국회·정당', 3), ('국제 일반', 3), ('정치일반', 3), ('법원·검찰', 3), ('젠더', 2), ('문화·생활', 2), ('생활', 2), ('산업·재계', 1), ('북한·한반도', 1), ('부산', 1), ('사건·사고', 1), ('대구', 1), ('경북', 1), ('AI·미래기술', 1), ('생활경제·소비자', 1)]
- 오류 기록(토픽·단계·코드·행 수·누적 횟수): [('news-articles', 'parse', 'JSON_PARSE_ERROR', 1, 1), ('news-articles', 'parse', 'MISSING_FIELD', 1, 1), ('news-articles', 'parse', 'NOT_JSON_OBJECT', 1, 1), ('news-articles', 'validate', 'EMPTY_FIELD', 1, 1), ('user-events', 'parse', 'JSON_PARSE_ERROR', 1, 1), ('user-events', 'validate', 'INVALID_EVENT_TYPE', 1, 1)]
- 사용자 이벤트 종류별: [('like', 1), ('search', 1), ('view', 1)]

### 이번 실행의 검증 기사

| URL | 제목 | 분야 | 키워드 | 상태 | seen | 임베딩 |
|---|---|---|---|---|---:|---|
| https://example.com/verify/202611130310043e2a/1 | AI 반도체 수출 사상 최대 (정정) 202611130310043e2a | IT·과학 | ["반도체", "수출", "사상", "최대", "AI"] | fallback | 3 | local-hash-v1 (1536) |
| https://example.com/verify/202611130310043e2a/2 | Parliament debates new election law 202611130310043e2a | 정치 | ["election", "law", "Parliament", "debates", "202611130310043e2a"] | fallback | 2 | local-hash-v1 (1536) |
| https://example.com/verify/202611130310043e2a/3 | 프로야구 한국시리즈 우승 202611130310043e2a | 스포츠 | ["우승", "프로야구", "한국시리즈", "202611130310043e2a", "감독"] | fallback | 2 | local-hash-v1 (1536) |
| https://example.com/verify/202611130310043e2a/4 | 오류 메시지 뒤에 들어온 정상 기사 202611130310043e2a | 사회 | ["메시지", "오류", "뒤에", "들어온", "정상"] | fallback | 1 | local-hash-v1 (1536) |

## 증빙 파일

- `01_unit_tests.txt` 단위 테스트
- `02_install.txt` Python 의존성 설치
- `03_docker_up.txt` 컨테이너 기동
- `04_flink_jobs.json` Flink Job 상태
- `05_topic_messages.txt` 토픽 메시지 원문
- `06_live_producer.txt` 실제 RSS 전송 로그
- `07_flink_logs.txt` Flink 처리 로그
- `08_db_checks.json` SQL 조회 결과

- 검증용 데이터 삭제: news_article 4행, stream_error 6행, user_event 3행
