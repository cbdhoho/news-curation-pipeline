# 9회차 · 맞춤형 큐레이션을 위한 추천 시스템 구현

7회차가 PostgreSQL `news_article` 에 저장한 기사와 임베딩(GMS)으로 **기사별 관련 기사 상위 N개**를 계산해
`related_news` 에 저장하고, 8회차 Airflow 환경에서 매시 갱신하는 추천 모듈입니다.
심화 기능(F905)으로 7회차 사용자 이벤트(`user_event`의 view·click·like·bookmark) 기반 추천을 포함합니다.

```text
news_article (7회차: article_id = sha256(url), embedding VECTOR(1536), embedding_model)
   └─(뷰 rec_article_input)─▶ recommender.py
        ├ 후보 : 기준 기사와 임베딩 모델이 같은 기사 중 의미 상위 50 + 최근 30일 최신 200 (합집합)
        ├ 점수 : 의미·키워드·제목·분류·최신성·발행 시점 근접도 가중합
        └ 제외·중복 제거·순위 → 상위 N
                  ▼
   related_news (추천 결과) + related_news_runs (실행 이력) ──▶ related_news_current (서비스 조회용 뷰)

user_event (7회차 F706) ─(뷰 rec_user_actions)─▶ user_recommender.py (F905 사용자 맞춤 추천)

Airflow DAG related_news_refresh (매시 정각): refresh_related_news ──▶ verify_related_news
```

---

## 0. 검증 상태 (실행한 것과 실행하지 못한 것)

**작성 환경에서 실행한 것** — 이 저장소의 `postgres/init.sql` 을 그대로 적용한 PostgreSQL 16 + pgvector 0.6.0 (DB `news`, 사용자 `newsuser`)

- 단위·시나리오 테스트 31개 통과. 테스트는 `rec_test` 스키마에 `init.sql` 을 그대로 실행해 같은 구조에서 돈다.
- `public` 에 샘플 기사 44건(GMS·local-hash-v1 임베딩 혼합, 발행 시각 NULL, `미분류` 포함)을 넣고
  `setup_schema.py` → `refresh_related_news.py` → `verify_related_news.py`(9개 항목) → 명령줄 확인 → F905 까지 전 과정 실행
- **Airflow 2.10.5 + Python 3.11** (`batch/Dockerfile` 과 같은 버전)에서 컨테이너와 같은 경로
  (`/opt/airflow/dags` + `/opt/airflow/recommendation`)로 `airflow dags test related_news_refresh` → 두 태스크 성공.
  Airflow 3.1.8 에서도 DAG import 확인
- 1536차원 기사 3,000건 성능 측정 (8장)

**실행하지 못한 것** — 팀 PC의 Docker Compose 로 띄운 Airflow 컨테이너 안에서의 실행, 실제 수집 기사(GMS 임베딩)로 기준값 확인.
6장 순서대로 실행해 태스크 로그의 `[갱신 요약]` 과 `결과: 모두 통과` 를 확인해 주세요.

---

## 1. 폴더 구조

| 파일 | 역할 |
|---|---|
| `recommendation/recommender.py` | 후보 검색, 관련도 점수, 중복 제거와 순위 계산, 결과 저장 |
| `recommendation/schema.sql` | 추천 결과·실행 이력 테이블, 현재 추천 뷰 |
| `recommendation/setup_schema.py` | 최초 설정: 입력 뷰 2개 + `schema.sql` + 원본 기사 외래 키 + 입력 데이터 점검 리포트 |
| `recommendation/refresh_related_news.py` | 정기 갱신 (최초 설정 이후에는 이것만 주기적으로 실행) |
| `recommendation/run_recommendation.py` | 기사 하나의 결과를 명령줄에서 확인·저장·DB와 대조, 최근 기사 ID 확인 |
| `recommendation/verify_related_news.py` | 저장된 결과 검증 (Airflow 두 번째 태스크) |
| `recommendation/user_recommender.py`, `run_user_recommendation.py` | (심화) 사용자 이벤트 기반 추천 |
| `recommendation/seed_user_actions.py` | (심화) 가정한 사용자의 이벤트를 `user_event` 에 생성 |
| `recommendation/rec_config.py`, `rec_db.py` | 설정(`data-pjt/.env`), DB 연결 |
| `recommendation/tests/` | 단위·시나리오 테스트, 연습용 샘플 데이터 생성기 |
| `batch/dags/related_news_dag.py` | 추천 결과 정기 갱신 Airflow DAG |

**기존 파일에서 바꾼 곳** (두 군데)

- `docker-compose-airflow-spark.yml`: Airflow 공통 `volumes` 에 `- ./recommendation:/opt/airflow/recommendation:ro` 한 줄
- `.env.example`: 맨 끝에 "9회차: 추천" 블록. 모두 선택 항목이며 값이 없으면 같은 기본값을 씁니다.

---

## 2. 시작하기

설정 파일은 다른 회차와 같은 `data-pjt/.env` 하나입니다. DB 접속은 이미 있는 `POSTGRES_*` 를 그대로 쓰고,
테이블·컬럼 이름의 기본값이 7회차 스키마와 같아서 **추가로 넣을 값이 없습니다.**

```bash
cd data-pjt
docker compose -f docker-compose-postgres.yml up -d postgres
cd recommendation
python -m pip install -r requirements.txt

python setup_schema.py --print-only      # 만들어질 SQL 먼저 확인
python setup_schema.py                   # 뷰·테이블 생성 + 입력 데이터 점검 리포트
python run_recommendation.py --recent 5  # 기준 기사로 쓸 article_id 확인
python run_recommendation.py --article-id <article_id> --explain
python refresh_related_news.py           # 최근 7일 발행 기사 전체 갱신
python verify_related_news.py            # 결과 검증
```

`setup_schema.py` 는 7회차 테이블(`news_article`, `user_event`)을 바꾸지 않습니다. 읽기용 뷰 2개와 추천 테이블을 만들고,
`related_news` 의 두 기사 ID 에 `news_article.article_id` 외래 키(`ON DELETE CASCADE`)를 겁니다.
여러 번 실행해도 안전합니다. 호스트에 Python 이 없으면 6장처럼 Airflow 컨테이너 안에서 실행해도 됩니다.

`article_id` 는 64자 sha256 값입니다. 표에는 앞 12자만 보이고, 전체 값은 `--recent` 나 `[기준 기사]` 줄에서 복사합니다.

### 샘플 데이터로 먼저 연습하기

실제 데이터와 분리된 `rec_demo` 스키마에 7회차 스키마를 그대로 만들고 샘플 기사 44건(예외 케이스 포함)을 넣습니다.

```bash
python tests/demo_data.py --reset
export REC_SEARCH_PATH=rec_demo,public          # PowerShell: $env:REC_SEARCH_PATH="rec_demo,public"
python setup_schema.py --as-of "2026-12-04 09:00"
python run_recommendation.py --recent 5 --as-of "2026-12-04 09:00"
python run_recommendation.py --article-id <위에서 고른 article_id> --as-of "2026-12-04 09:00" --explain
```

연습이 끝나면 `REC_SEARCH_PATH` 를 지우고(PowerShell: `Remove-Item Env:REC_SEARCH_PATH`) 실제 데이터(`public`)로 돌아옵니다.
`rec_demo` 는 `DROP SCHEMA rec_demo CASCADE;` 로 지웁니다.

---

## 3. 데이터 기획 업데이트 (추천 방식)

> 프로젝트 README 의 "서비스와 데이터 기획"에 이 절을 옮겨 쓰세요. 값은 기본값이며 팀 결정에 맞게 바꾸면 됩니다.

### 3.1 입력 특징과 역할

| `news_article` 컬럼 | 역할 |
|---|---|
| `article_id` CHAR(64) | 기사 ID = sha256(url). `user_event.article_id` 와 같은 값이라 F905 에서 그대로 연결 |
| `embedding` VECTOR(1536) | 의미 후보 검색(pgvector `<=>` 코사인 거리)과 의미 점수. 가장 큰 비중 |
| `embedding_model` | `text-embedding-3-small`(GMS) / `local-hash-v1`(대체). **기준 기사와 같은 모델끼리만 비교** |
| `keywords` JSON | 기준 기사와 키워드 겹침 (Jaccard) |
| `title` | 제목 겹침 (글자 2-gram Jaccard), 동일·중복 제목 판정 |
| `category` | 같은 분류면 1점. 7회차 기본값 `미분류`는 분류 없음으로 봄 (`미분류`끼리 같은 분류로 치지 않음) |
| `published_at` | 최근 후보 범위, 후보 최신성, 기준 기사와 발행 시점 근접도. NULL 이면 `collected_at` 사용 |
| `collected_at` | 평가 시각 이후에 수집된 기사 제외 |
| `source` | 표시용 (점수에는 쓰지 않음) |

**임베딩 모델을 맞추는 이유**: 7회차 가공(`consumer/enrich.py`)은 GMS 호출이 실패하거나 키가 없으면 글자 n-gram 해싱
임베딩(`local-hash-v1`)을 같은 `embedding` 컬럼에 저장합니다. 둘 다 1536차원이라 섞어도 오류는 나지 않지만 서로 다른
공간의 벡터라 코사인 값에 의미가 없습니다. 그래서 기준 기사와 `embedding_model` 이 같은 기사만 후보로 씁니다.
GMS 키 없이 수집한 기사는 `local-hash-v1` 기사끼리(어휘가 겹치는 기사) 추천됩니다.

한국어 제목은 조사가 붙어 띄어쓰기 단위로 비교하면 겹침이 잘 안 잡히므로 글자 2-gram을 씁니다.
제목 비교 전에는 `[속보]`, `【단독】`, `(종합)` 같은 말머리와 공백·문장부호를 지웁니다.

### 3.2 평가 시각

- 한 번의 갱신에서는 모든 기사가 **같은 평가 시각**을 씁니다. Airflow는 `data_interval_end`, 수동 실행은 `--as-of`(없으면 현재 시각을 분 단위로 자른 값).
- 발행 시각이나 수집 시각이 평가 시각보다 늦은 기사는 후보에서 뺍니다. 기준 기사가 그렇다면 입력 오류입니다.
- 시간대 없이 쓴 `--as-of` 는 `BATCH_TIMEZONE`(기본 Asia/Seoul) 기준입니다 (`REC_TIMEZONE` 으로 따로 지정 가능).

### 3.3 후보 범위

- **의미 후보**: 코사인 거리 상위 50개 (`REC_SEMANTIC_K`)
- **최근 후보**: 평가 시각 기준 30일 이내 발행 기사 중 최신 200개 (`REC_RECENT_DAYS`, `REC_RECENT_K`)
- 두 후보군을 합치고 같은 기사는 한 번만 평가합니다. 어느 후보군에서 왔는지는 `candidate_pools` 에 남깁니다.
- 기준 기사와 **차원·모델이 같은** 유효한 임베딩만 후보가 됩니다 (결측·영벡터·차원 불일치·다른 모델 제외).

### 3.4 점수 함수 (두 후보군에 동일하게 적용)

```
종합 = 0.50·의미 + 0.15·키워드 + 0.10·제목 + 0.10·분류 + 0.05·최신성 + 0.10·근접도
```

| 항목 | 계산 | 범위 |
|---|---|---|
| 의미 | 코사인 유사도 (0 미만은 0) | 0~1 |
| 키워드 | \|A∩B\| / \|A∪B\| | 0~1 |
| 제목 | 글자 2-gram Jaccard | 0~1 |
| 분류 | 같으면 1, 다르거나 분류 없음(`미분류`)이면 0 | 0/1 |
| 최신성 | 0.5^(후보 나이 / 72시간) — 72시간마다 절반 | 0~1 |
| 근접도 | 0.5^(\|발행 시각 차이\| / 48시간) | 0~1 |

가중치 합은 항상 1로 맞추므로 종합 점수는 0~1입니다. 바꾸려면 `.env` 에 `REC_WEIGHTS=semantic=0.6,keyword=0.1,...`.

### 3.5 제외 기준

| 사유 | 기준 |
|---|---|
| 기준 기사 자신 | 같은 `article_id` |
| 미래 기사 | 발행·수집 시각 > 평가 시각 |
| 임베딩 문제 | 결측(아직 가공 전 `pending`)·영벡터·차원 불일치 |
| 다른 임베딩 모델 | `embedding_model` 이 기준 기사와 다름 (GMS ↔ local-hash-v1) |
| 동일 제목 | 말머리·문장부호를 지운 제목이 기준 기사와 같음 |
| 기준 기사와 중복 | 제목 유사도 ≥ 0.90 또는 의미 유사도 ≥ 0.98 (같은 기사 전재) |
| 낮은 관련도 | 의미 유사도 < 0.25 또는 종합 점수 < 0.30 |
| 후보끼리 제목 중복 | 이미 뽑힌 기사와 제목 유사도 ≥ 0.90이면 점수 낮은 쪽 제외 |

### 3.6 순위와 동점 처리

종합 점수 → 의미 점수 → 최근 발행 → 기사 ID 순으로 정렬해 상위 N개(기본 10, `REC_TOP_N`)를 고릅니다.
점수는 소수 6자리로 반올림해 저장하므로 같은 평가 시각으로 다시 계산하면 항상 같은 순위가 나옵니다.

### 3.7 빈 결과·입력 오류·실패·재실행 정책

| 상황 | 처리 | 실행 이력 `status` (`error_code`) |
|---|---|---|
| 정상 | 상위 N개 저장. 후보가 N개보다 적으면 있는 만큼만 | `ok` |
| 유효 후보 0건 | 행 없이 빈 결과로 남김 | `empty` |
| 기준 기사 없음·ID 형식 오류 | 계산하지 않음 | `input_error` (`not_found`) |
| 기준 기사 임베딩 없음 | 계산하지 않음 | `input_error` (`no_embedding`) |
| 기준 기사 임베딩이 영벡터 | 계산하지 않음 | `input_error` (`invalid_embedding`) |
| 기준 기사가 평가 시각 이후 발행·수집 | 계산하지 않음 | `input_error` (`future_article`) |
| 계산·저장 중 오류 | 그 기사만 롤백, **기존 결과 유지** | `failed` (`compute_failed`/`save_failed`) |
| 같은 평가 시각 재실행 | 그 시각의 결과를 통째로 교체 → 중복 없이 같은 결과 | 새 실행 행 추가 |
| 다른 평가 시각 | 새 결과 추가, 서비스는 가장 최근 **성공** 결과 | |
| 보관 | 기사별 최근 3개 평가 결과(`REC_KEEP_EVALUATIONS`), 실행 이력 14일. 마지막 성공 결과는 항상 보관 | |

실패 기사 비율이 20%(`REC_MAX_FAILURE_RATIO`)를 넘으면 갱신 스크립트가 종료 코드 1로 끝나 Airflow 태스크가 실패합니다.

### 3.8 테이블 설계

**`related_news`** — 추천 결과
`base_article_id`, `related_article_id` (둘 다 CHAR(64)), `evaluated_at`, `rank`, `total_score`,
항목별 점수 6개, `candidate_pools`, `run_id`
- PK `(base_article_id, evaluated_at, rank)`, UNIQUE `(base_article_id, evaluated_at, related_article_id)`
- CHECK 자기 자신 추천 금지, `rank >= 1`
- 두 기사 ID 모두 `news_article.article_id` 에 외래 키 (`ON DELETE CASCADE`)

**`related_news_runs`** — 실행 이력. 기사·평가 시각별로 상태, 오류 코드, 후보 수, 결과 수, 제외 사유별 개수, 사용한 파라미터를 남깁니다.
`batch_id` 는 Airflow `run_id` 입니다. 빈 결과는 `related_news` 에 행이 없으므로 "계산했는데 0건"과 "아직 계산 안 함"을 이 테이블로 구분합니다.

**`related_news_current`** (뷰) — 기사별로 가장 최근에 성공한 평가 시각의 결과만 보여 줍니다. 갱신이 실패한 시각은 무시되므로 기존 결과가 유지됩니다.

**`rec_article_input`**, **`rec_user_actions`** (뷰) — 7회차 테이블을 추천 모듈이 쓰는 이름으로 읽는 입력 뷰입니다.
사용자 이벤트는 새 테이블을 만들지 않고 `user_event` 를 그대로 읽습니다.

현재 규모에서는 기사별 조회가 목적이므로 별도 저장소 없이 같은 PostgreSQL 에 둡니다.

---

## 4. 서비스 기획 업데이트

- **기사 상세 화면 "관련 기사" 영역**: 현재 추천 뷰를 조회합니다.

  ```sql
  SELECT r.rank, n.article_id, n.title, n.source, n.url, n.published_at, r.total_score
  FROM related_news_current r
  JOIN news_article n ON n.article_id = r.related_article_id
  WHERE r.base_article_id = %(article_id)s
  ORDER BY r.rank;
  ```
- 결과가 비어 있으면(`empty`) 화면에서 영역을 숨길지, 같은 분류 최신 기사로 채울지는 팀이 정합니다.
- **(심화) 사용자 맞춤 추천 영역**: 로그인 사용자의 `user_event`(조회·클릭·좋아요·스크랩)로 `run_user_recommendation.py` 와 같은 계산을 합니다.
  화면의 클릭·좋아요·스크랩은 7회차 이벤트 토픽(`user-events`)으로 보내면 그대로 반영됩니다.

---

## 5. 검증 방법 (F904)

| 확인할 것 | 방법 | 기대 결과 |
|---|---|---|
| 순위·점수·항목별 점수 | `python run_recommendation.py --article-id <id> --explain` | 순위표, 제외 사유별 개수와 제외된 후보 목록 |
| 명령줄 결과와 DB 대조 | `--save` 로 저장(또는 갱신) 후 같은 `--as-of` 로 `--compare-db` | `[DB 대조] 일치` |
| 정상·빈 결과·입력 오류 | 임베딩 없는 기사, 없는 ID, 미래 기사, 비슷한 기사가 없는 기사로 실행 | `[입력 오류: no_embedding]` 등, 종료 코드 2 / `빈 결과` |
| 임베딩 모델 분리 | `local-hash-v1` 기사와 GMS 기사로 각각 실행 | 같은 모델 기사만 추천, `다른 임베딩 모델 N` |
| 같은 평가 시각 재실행 | `refresh_related_news.py --as-of "2026-12-04 09:00"` 두 번 | 저장 행 수 같음, 검증 통과 |
| 갱신 실패 시 기존 결과 유지 | `--as-of "2026-12-04 10:00" --simulate-failure <id>` | 그 기사는 09:00 결과가 계속 `related_news_current` 에 남음 |
| 저장 결과 전체 검사 | `python verify_related_news.py --batch-id <run_id>` | 9개 항목 모두 `통과` |
| Airflow 실행 이력과 DB | DAG 실행 → 태스크 로그의 `[갱신 요약]`·검사 결과, DB `related_news_runs.batch_id` = Airflow `run_id` | 상태별 개수 일치 |

샘플 데이터 실행 예 (평가 시각 2026-12-04 09:00, `--top-n 5 --compare-db`):

```
[기준 기사] 37deb735978811820c6326219c39907df1df9523d2ca9b3826e0d596a518544e  한은, 기준금리 연 2.50% 동결…물가 경계 유지
  분류 경제 | 키워드 금통위, 동결, 한국은행 | 발행 2026-11-18 01:39 | 임베딩 text-embedding-3-small
[후보] 의미 상위 50개 + 최근 30일 최신 200개 → 합집합 37건 → 추천 5건 (상위 5개 기준)

순위  기사ID        종합   의미   키워드  제목   분류   최신성  근접도  후보군           제목
1     cd545bd82de8  0.739  0.925  0.500  0.160  1.000  0.026  0.846  recent,semantic  기준금리 동결 후 대출금리 향방은
2     90a6ab682af8  0.735  0.939  0.600  0.148  1.000  0.033  0.585  recent,semantic  한국은행 금통위, 기준금리 동결 결정
3     74649096adf2  0.700  0.926  0.400  0.121  1.000  0.031  0.638  recent,semantic  기준금리 동결에 시장 '예상대로'…추가 인하 시점 주목
4     de9c8bbbe7f7  0.671  0.854  0.600  0.091  1.000  0.041  0.427  recent,semantic  금리 동결 배경엔 환율 불안…한은 총재 기자간담회
5     815d893c7089  0.576  0.868  0.200  0.115  1.000  0.000  0.000  semantic         작년 이맘때 기준금리 인상 단행

[제외] 낮은 관련도 30, 동일 제목 2                      ← [속보]·(종합) 전재 기사 2건이 동일 제목으로 제외
[후보 조회 전 제외(전체 기사 기준)] 평가 시각 이후 2, 임베딩 없음 1, 영벡터 1, 차원 불일치 0, 다른 임베딩 모델 2
[DB 대조] 일치 (상태 ok, 5건)
```

`local-hash-v1` 기사("기준금리 동결 결정에 시장 안도")로 실행하면 후보가 같은 모델 기사 1건뿐이라
"한은 금리 동결…가계대출 부담 여전" 하나만 추천되고 `다른 임베딩 모델 41` 로 표시됩니다.

DB에서 바로 확인할 때:

```sql
-- 이번 갱신의 상태별 개수
SELECT status, error_code, count(*) FROM related_news_runs
WHERE batch_id = '<Airflow run_id>' GROUP BY 1, 2;

-- 기사 하나의 평가 시각별 결과 비교 (재실행·정기 갱신 비교)
SELECT evaluated_at, rank, left(related_article_id, 12) AS related, total_score
FROM related_news WHERE base_article_id = '<article_id>' ORDER BY evaluated_at DESC, rank;
```

---

## 6. Airflow (8회차 환경에 추가)

`batch/dags/related_news_dag.py` — DAG ID `related_news_refresh`, 매시 정각 (`RELATED_NEWS_SCHEDULE` 로 변경)

| 태스크 | 하는 일 |
|---|---|
| `refresh_related_news` | 평가 시각 = `data_interval_end`, batch_id = `run_id` 로 갱신. 마지막 줄 `SUMMARY_JSON` 이 XCom 에 남음 |
| `verify_related_news` | 같은 batch_id 결과를 9개 항목으로 검사, 하나라도 어긋나면 실패 |

8회차 compose(`docker-compose-airflow-spark.yml`)를 그대로 씁니다. 추천 스크립트 폴더를 Airflow 컨테이너에
`/opt/airflow/recommendation` 으로 마운트하는 한 줄이 추가되어 있고, DAG 가 그 경로를 자동으로 찾습니다.
DB 접속은 compose 가 넣어 주는 `.env` 와 `POSTGRES_HOST=postgres` 를 추천 스크립트가 그대로 읽고,
`psycopg2-binary` 는 배치 이미지에 이미 있어서 **이미지를 다시 빌드할 필요가 없습니다.** Spark 도 쓰지 않습니다.

```bash
cd data-pjt
docker compose -f docker-compose-postgres.yml up -d postgres
docker compose -f docker-compose-airflow-spark.yml up -d          # 마운트가 바뀌어 Airflow 컨테이너가 다시 만들어짐

# 최초 1회: 추천 테이블·뷰 생성 (호스트에서 python setup_schema.py 를 실행해도 같음)
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler \
  bash -c "cd /opt/airflow/recommendation && python setup_schema.py"

# DAG 켜기 (처음에는 일시정지 상태) → 바로 한 번 실행해 보기
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags unpause related_news_refresh
docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler airflow dags trigger related_news_refresh
```

Airflow UI(http://localhost:8080)의 `related_news_refresh` → 태스크 로그에서 `[갱신 요약]` 과 `결과: 모두 통과` 를 확인하고,
DB 의 `related_news_runs.batch_id` 가 Airflow `run_id` 와 같은지 봅니다.

- 재시도해도 같은 평가 시각의 결과를 교체하므로 중복이 생기지 않습니다 (`RELATED_NEWS_RETRIES`, 기본 1).
- `setup_schema.py` 를 아직 실행하지 않았거나 폴더가 마운트되지 않았으면 태스크가 원인을 적고 실패합니다 (11장).
- 7회차 스트리밍이 계속 기사를 넣는 동안에도 실행할 수 있습니다. 평가 시각 이후에 들어온 기사는 다음 실행에서 반영됩니다.

---

## 7. 심화: 사용자 이벤트 기반 추천 (F905)

입력은 7회차 F706 이 Kafka(`user-events`) → Flink 로 저장한 `user_event` 테이블입니다 (뷰 `rec_user_actions`).
명세서의 행동 종류를 7회차 이벤트 종류(`config/domain.json`)에 맞췄습니다.

| 명세서 | `event_type` | 가중치 | 비고 |
|---|---|---|---|
| 조회 | `view` | 1 | |
| 조회 | `click` | 1 | 기사에 들어온 것이므로 조회와 같게 봄 |
| 좋아요 | `like` | 2 | |
| 스크랩 | `bookmark` | 3 | |
| — | `share` | 0 | 점수에는 넣지 않고, 이미 본 기사로만 처리 (추천에서 제외) |
| — | `search` | — | 기사가 없는 이벤트라 쓰지 않음 |

가중치를 바꾸려면 `.env` 에 `REC_ACTION_WEIGHTS=view=1,click=1,like=2,bookmark=3,share=3` 처럼 전체 목록을 씁니다.

- 평가 시각 이전 이벤트만 씁니다. 같은 기사에 같은 이벤트를 여러 번 해도 한 번으로 셉니다.
- 기사별 가중치 = 이벤트 가중치 합 (조회 + 좋아요 + 스크랩 = 6)
- **선호 점수(후보) = Σ 가중치(본 기사) × 관련 점수(본 기사 → 후보)**
  관련 점수는 평가 시각 이전에 마지막으로 성공한 기사별 추천 결과(`related_news`)의 종합 점수입니다.
- 이벤트가 하나라도 있는 기사(이미 본 기사)는 제외하고 상위 N개를 돌려줍니다. 후보마다 어떤 기사에서 점수가 왔는지(근거)를 함께 출력합니다.

```bash
python seed_user_actions.py --as-of "2026-12-04 09:00" --reset   # 가정한 사용자 demo-user-1~3 의 이벤트를 user_event 에 생성
python run_user_recommendation.py --list-users                    # 7회차 이벤트 Producer 로 만든 user-001 등도 함께 보임
python run_user_recommendation.py --user-id demo-user-1 --as-of "2026-12-04 09:00" --top-n 5
```

`--reset` 은 `demo-user-*` 사용자의 이벤트만 지웁니다. 실행 예:

```
[행동 이력] 기사 8건 (가중치: 조회(view) 1, 클릭(click) 1, 좋아요(like) 2, 스크랩(bookmark) 3)
  74649096adf2  조회+좋아요+스크랩     가중치 6  기준금리 동결에 시장 '예상대로'…추가 인하 시점 주목
  815d893c7089  조회+클릭+공유         가중치 2  작년 이맘때 기준금리 인상 단행
  ...
[추천] 상위 5건 (선호 점수 = Σ 가중치 × 관련 점수)
   1. 90a6ab682af8  점수 7.285  (2026-11-19 14:50)  한국은행 금통위, 기준금리 동결 결정
        ← 74649096adf2 [조회+좋아요+스크랩 6] × 관련 0.779 = 4.674
        ← 815d893c7089 [조회+클릭+공유 2] × 관련 0.571 = 1.142
        ← 37deb7359788 [조회 1] × 관련 0.735 = 0.735
[제외] 이미 본 기사 5건은 후보에서 뺐습니다.
```

본 기사에 기사별 추천 결과가 아직 없으면 `--compute-missing` 으로 즉석 계산합니다 (저장하지 않음).
7회차 이벤트 Producer 의 기사 URL 이 실제 수집 기사와 다르면 `--list-users` 의 사용자는 보여도 추천 근거가 없을 수 있습니다.
`setup_schema.py` 리포트의 "기사 테이블에 없는 기사의 이벤트" 수로 확인합니다.

---

## 8. 기준값 조정과 성능

- 코사인 유사도 분포는 임베딩 모델마다 다릅니다. 실제 데이터로 `--explain` 을 몇 개 돌려 보고,
  관련 있는 기사와 없는 기사의 의미 점수가 어디서 갈리는지 보고 `REC_MIN_SEMANTIC`, `REC_MIN_TOTAL` 을 정하세요.
  `local-hash-v1`(글자 n-gram) 과 GMS 임베딩은 분포가 크게 다르므로 따로 확인합니다.

  ```sql
  SELECT a.embedding_model,
         percentile_cont(ARRAY[0.1, 0.5, 0.9]) WITHIN GROUP (ORDER BY r.semantic_score) AS p10_p50_p90
  FROM related_news_current r JOIN rec_article_input a ON a.article_id = r.base_article_id
  GROUP BY 1;
  ```
- 빈 결과가 너무 많으면 기준을 낮추고, 엉뚱한 기사가 섞이면 높입니다.
- 성능 (작성 환경, 2코어): 1536차원 기사 3,000건이 있을 때 기사당 약 43ms, 기본 갱신(최근 7일 발행 1,008건) 46초.
  매 갱신은 기준 기사마다 전체 기사와 거리를 계산하므로 누적 기사가 수만 건이 되면
  `REC_REFRESH_WINDOW_DAYS`·`REC_RECENT_DAYS` 를 줄이거나 임베딩 컬럼에 pgvector HNSW 인덱스를 검토하세요.

---

## 9. 요구사항 매핑

| 번호 | 요구사항 | 구현 |
|---|---|---|
| F901 | 입력과 특징 준비 | `setup_schema.py` 입력 뷰·입력 점검 리포트(임베딩 모델·차원 분포 포함), `recommender.load_base` 임베딩 확인·평가 시각 고정, `CANDIDATE_SQL` 후보 범위 |
| F902 | 관련 콘텐츠 추천 | `recommender.score_candidate`(6개 항목 가중합), `rank_candidates`(제외·중복 제거·동점 처리·상위 N) |
| F903 | 입력 오류와 빈 결과 | `RecommendationInputError` 4종, 빈 결과 `empty` 기록, 기사별 트랜잭션으로 실패 시 기존 결과 유지 |
| F904 | 결과 저장과 동작 확인 | `save_result`, `run_recommendation.py`(--explain/--save/--compare-db), `verify_related_news.py`, Airflow DAG |
| F905 | (심화) 사용자 행동 기반 추천 | `user_event` → 뷰 `rec_user_actions`, `user_recommender.py`, `run_user_recommendation.py`, `seed_user_actions.py` |

---

## 10. 테스트

```bash
cd data-pjt/recommendation
python -m pytest -q
```

- `tests/test_scoring.py`: 제목 정규화, 키워드 형식, 점수 범위, 제외·중복 제거·상위 N, 동점 처리, `미분류`, 이벤트 가중치 (DB 불필요)
- `tests/test_scenarios.py`: 7회차 스키마 입력 뷰, 정상, 임베딩 모델 분리, 입력 오류 4종, 없는 ID, 빈 결과,
  발행 시각 NULL·`미분류`, 같은 시각 재실행, 갱신 실패 시 기존 결과 유지, 검증 스크립트, 사용자 추천(가중치·공유·검색·평가 시각 이후 이벤트)

시나리오 테스트는 `.env` 의 DB 에 `rec_test` 스키마를 따로 만들어 `postgres/init.sql` 을 그대로 실행한 뒤 돌리고, 끝나면 지웁니다.
`public` 의 실제 데이터와 추천 결과는 건드리지 않습니다. DB 에 연결할 수 없으면 DB 테스트는 건너뜁니다.

---

## 11. 문제 해결

| 증상 | 확인할 것 |
|---|---|
| `테이블 'news_article'을 찾을 수 없습니다` | PostgreSQL 컨테이너 기동 여부, `.env` 의 `POSTGRES_DB`, 7회차 `init.sql` 적용 여부 |
| `추천 테이블·뷰가 없습니다` (갱신 태스크) | `setup_schema.py` 를 한 번 실행 (6장) |
| `추천 폴더가 없습니다` (Airflow 태스크) | compose 의 `./recommendation` 마운트 줄, `docker compose ... up -d` 로 컨테이너 재생성 |
| 입력 오류가 절반 이상 | 임베딩이 아직 없는 기사(`enrich_status = 'pending'`)가 많은지. 7회차 Flink 가공이 돌고 있는지 |
| 추천이 대부분 빈 결과 | 8장 기준값 확인. GMS 키 없이 수집한 기사는 `local-hash-v1` 끼리만 비교됨 |
| Windows 에서 `ZoneInfoNotFoundError` | `python -m pip install -r requirements.txt` (`tzdata` 포함) |
| 접속 오류 (`connection refused`) | 호스트에서는 `POSTGRES_HOST=localhost`, 포트 `POSTGRES_PORT`. 컨테이너 안에서는 compose 가 `postgres` 로 바꿔 줌 |
