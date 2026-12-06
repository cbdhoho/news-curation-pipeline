# 1회차 환경 구성 가이드 (완성판)

기존 실습 자료는 `docs/reference/rss_db_test_original.py`(기초 예제) 및 `setting_original.md`에 보존했습니다. 실제 수집·정제·PostgreSQL 저장은 **`python -m producer.collector`**로 실행하세요. 예제 `rss_db_test_original.py`는 변경 기사 갱신·정제·오류 기록이 빠져 있으므로 최종 실행 코드는 아닙니다.

## 최소 실행 절차

```bash
cd data-pjt
cp .env.example .env
# .env의 POSTGRES_PASSWORD 변경
python -m pip install -r requirements.txt
docker compose -f docker-compose-postgres.yml up -d postgres
python -m producer.collector --once
python -m producer.integration_check
python -m producer.verify --strict --output artifacts/verification.json
```

Docker만으로 수집기까지 실행하려면 `docker compose -f docker-compose-postgres.yml up --build -d`.

설정 내용, 수집 주기·출처, 자료형·누락값 기준, 중복 정책과 오류 처리, SQL 검증 명령은 `README.md`, `docs/schema.md`, `docs/requirements_checklist.md`에 수록했습니다.

`postgres/init.sql`은 **DB 볼륨을 처음 만드는 경우에만** 컨테이너 시작 시 실행됩니다. 기존 볼륨이면 Python 수집기 시작 시 호환 DDL을 적용하거나, `postgres/migrate.sql`을 명시적으로 실행할 수 있습니다.

## 7회차 (Kafka → Flink → PostgreSQL)

7회차 환경 구성과 실행 순서는 `README.md` 3장에 있습니다. 요약:

```bash
docker network create de_net
docker compose -f docker-compose-postgres.yml up -d postgres
docker compose -f docker-compose-kafka.yml up -d
docker compose -f docker-compose-flink.yml up -d --build
python -m producer.kafka_producer --once
python scripts/verify_stream.py
```

PostgreSQL 컨테이너는 7회차부터 공용 네트워크 `de_net` 을 사용하고, 1회차 수집기 컨테이너는 `--profile legacy` 로만 실행됩니다.
