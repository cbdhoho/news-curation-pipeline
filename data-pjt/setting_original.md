# 1회차 환경 구성 가이드

이번 회차에는 뉴스 수집 코드를 PostgreSQL과 연결합니다. 제공 예시는 **RSS에서 기사를 가져와 Python으로 필요한 값을 추출하고 DB에 저장한 뒤 SQL로 확인하는 흐름**을 보여줍니다. RSS 주소, 수집 주기, 테이블 구조는 팀이 설계한 뉴스 데이터에 맞게 조정할 수 있습니다.

```text
뉴스 RSS → Python 수집·정제 → PostgreSQL 저장 → SQL 조회
```

## 제공된 파일의 역할

| 파일 | 의미 |
| --- | --- |
| `.env.example` | DB 이름·계정·접속 주소·포트의 설정 예시입니다. `.env`로 복사한 값은 Docker와 Python 코드가 DB에 연결할 때 사용합니다. |
| `docker-compose-postgres.yml` | PostgreSQL 컨테이너의 실행 조건을 정합니다. DB 데이터는 Docker 볼륨에 보관하므로 컨테이너를 다시 실행해도 유지됩니다. |
| `postgres/init.sql` | 새 DB 볼륨을 처음 만들 때 예시 테이블을 생성합니다. 팀이 설계한 저장 구조에 맞게 수정할 수 있습니다. |
| `producer/rss_db_test.py` | RSS를 주기적으로 읽고 기사 정보를 `news_article` 테이블에 저장하는 간단한 예시입니다. |

`news_article`에는 제목, 내용 또는 요약, 출처, URL, 발행 시각, 수집 시각 등이 들어갑니다. URL은 동일 기사를 구분하는 예시 기준입니다. `keywords`와 `embedding`은 이후 기능을 고려한 예시 컬럼이며 이번 회차의 필수 구현 항목은 아닙니다. 실제 RSS의 `description`은 기사 원문이 아니라 요약일 수 있으므로, 저장할 값의 의미를 확인하세요.

## PostgreSQL 연결 환경

`.env`의 DB 이름·사용자·비밀번호는 PostgreSQL을 만들 때 사용하고, 호스트·포트는 Python 코드가 DB에 접속할 때 사용합니다. 제공된 값은 로컬 실습용 예시입니다. 실제 비밀번호나 API 키는 저장소에 올리지 마세요.

```bash
docker network create de_net
docker compose -f docker-compose-postgres.yml up -d
```

`de_net`은 이번 DB 컨테이너와 이후 다른 컨테이너가 같은 네트워크에서 통신할 수 있도록 준비하는 이름입니다. 이미 만들어져 있다면 첫 명령은 생략합니다. Compose는 `.env`의 값으로 PostgreSQL 컨테이너를 시작하고, DB 파일을 `postgres_data` 볼륨에 저장합니다.

```bash
docker compose -f docker-compose-postgres.yml ps
```

이 명령으로 DB 컨테이너가 실행 중인지 확인합니다. 컨테이너를 처음 시작할 때 `postgres/init.sql`이 적용됩니다. **기존 볼륨이 있는 상태에서 이 파일만 수정해도 테이블은 자동으로 바뀌지 않습니다.** 기존 DB의 구조를 변경하려면 변경 SQL을 직접 실행하거나 팀의 초기화 절차를 정해야 합니다.

## 저장 흐름 확인

```bash
python producer/rss_db_test.py
```

예시 코드는 RSS를 60초마다 확인하고, 같은 URL이 이미 있으면 중복 삽입을 건너뜁니다. 이 코드로 수집부터 DB 저장까지 연결되는 기본 흐름을 확인한 뒤, 팀이 정한 데이터 항목과 수집 주기에 맞게 수정하세요. HTML 정제, 누락 값·오류 처리, 변경 기사 갱신, 실행 결과 집계는 요구사항에 맞게 구현해야 합니다.
