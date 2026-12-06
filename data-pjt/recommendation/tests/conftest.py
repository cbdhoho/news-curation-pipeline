"""테스트 설정.

DB 시나리오 테스트는 data-pjt/.env 의 POSTGRES_* (또는 DATABASE_URL)가 가리키는 PostgreSQL(pgvector)에
**rec_test 스키마**를 따로 만들어 진행하고 끝나면 지운다. rec_test 안에는 7회차 스키마
(postgres/init.sql)를 그대로 만들고 샘플 기사를 넣는다. public 스키마의 실제 데이터는 건드리지 않는다.
DB에 연결할 수 없으면 DB 테스트는 건너뛴다.

    cd data-pjt/recommendation && python -m pytest -q
"""
import os
import sys
from pathlib import Path

TEST_SCHEMA = "rec_test"
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))

# 모듈들이 import 시점에 설정을 읽으므로 import 전에 환경 변수를 맞춘다.
# .env 의 추천 설정(REC_* 등)은 테스트 기대값을 바꾸므로 읽지 않고, DB 접속 정보만 가져온다.
os.environ["REC_LOAD_ENV_FILE"] = "0"
for key in list(os.environ):
    if key.startswith(("REC_", "NEWS_", "USER_EVENT_", "EMBEDDING_")) and key != "REC_LOAD_ENV_FILE":
        os.environ.pop(key)
os.environ["REC_SEARCH_PATH"] = f"{TEST_SCHEMA},public"
os.environ["NEWS_TABLE"] = f"{TEST_SCHEMA}.news_article"
os.environ["USER_EVENT_TABLE"] = f"{TEST_SCHEMA}.user_event"

import rec_config  # noqa: E402

for key, value in rec_config.read_env_file(rec_config.ROOT / ".env").items():
    if key == "DATABASE_URL" or key.startswith("POSTGRES_"):
        os.environ.setdefault(key, value)

import pytest  # noqa: E402

AS_OF_TEXT = "2026-12-04 09:00"


@pytest.fixture(scope="session")
def db():
    import demo_data
    import rec_db
    import setup_schema

    try:
        conn = rec_db.connect()
    except Exception as exc:  # DB가 없으면 DB 테스트만 건너뛴다
        pytest.skip(f"PostgreSQL에 연결할 수 없습니다: {exc}")
    try:
        demo_data.create_demo(conn, TEST_SCHEMA, reset=True)
    except (Exception, SystemExit) as exc:
        conn.close()
        pytest.skip(f"테스트 스키마를 만들 수 없습니다 (pgvector·postgres/init.sql 확인): {exc}")
    setup_schema.main(["--as-of", AS_OF_TEXT])
    yield conn
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {TEST_SCHEMA} CASCADE")
    conn.commit()
    conn.close()


@pytest.fixture(scope="session")
def as_of():
    import rec_db

    return rec_db.parse_as_of(AS_OF_TEXT)


@pytest.fixture(scope="session")
def ids(db):
    """제목으로 샘플 기사 ID(article_id = sha256(url))를 찾는다."""
    with db.cursor() as cur:
        cur.execute(f"SELECT title, article_id FROM {TEST_SCHEMA}.news_article")
        by_title = dict(cur.fetchall())
    db.rollback()
    return {
        "base": by_title["한은, 기준금리 연 2.50% 동결…물가 경계 유지"],
        "breaking_dup": by_title["[속보] 한은, 기준금리 연 2.50% 동결…물가 경계 유지"],
        "no_embedding": by_title["임베딩 생성에 실패한 경제 기사"],
        "zero_vector": by_title["영벡터 임베딩 기사"],
        "future": by_title["한은 총재 '내년 상반기 추가 인하 검토'"],
        "collected_late": by_title["금통위 의사록 공개…위원 2명 인하 의견"],
        "lonely": by_title["누리호 5차 발사 성공…궤도 안착"],
        "ai_chip": by_title["AI 반도체 수요 급증…HBM 공급 부족 심화"],
        "local_a": by_title["기준금리 동결 결정에 시장 안도"],
        "local_b": by_title["한은 금리 동결…가계대출 부담 여전"],
        "null_published": by_title["환율 상승에 해외직구 부담 커져"],
        "unclassified": by_title["지하철 파업 첫날 배차 간격 늘어"],
    }
