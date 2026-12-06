"""연습·테스트용 샘플 뉴스 데이터 생성기.

7회차 스키마(data-pjt/postgres/init.sql)를 **별도 스키마(기본 rec_demo)** 에 그대로 만들고
주제별 기사와 임베딩, 예외 케이스를 넣는다. 실제 데이터가 있는 public 스키마는 건드리지 않는다.

    python tests/demo_data.py --schema rec_demo --reset

예외 케이스
  - [속보]·(종합) 말머리만 다른 같은 기사 / 임베딩 결측(pending) / 영벡터
  - 평가 시각 이후 발행 / 발행은 과거지만 평가 시각 이후 수집 / 60일 전 기사 / 비슷한 기사가 없는 기사
  - 대체 임베딩(local-hash-v1) 기사: 기준 기사와 벡터가 가까워도 GMS 임베딩 기사와는 비교하지 않아야 함
  - 발행 시각 NULL (수집 시각으로 대신) / 분류 '미분류'
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import random
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from psycopg2 import sql  # noqa: E402
from psycopg2.extras import execute_values  # noqa: E402

import rec_db  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]          # data-pjt
INIT_SQL = ROOT / "postgres" / "init.sql"           # 7회차 스키마 (뉴스·이벤트 테이블)
KST = timezone(timedelta(hours=9), "KST")
AS_OF = datetime(2026, 12, 4, 9, 0, tzinfo=KST)
ACTIVE_DIM = 32                                     # 주제 구조를 담는 앞쪽 차원 (나머지는 0)
MARKER = "rec_demo sample data"
GMS_MODEL = "text-embedding-3-small"
LOCAL_MODEL = "local-hash-v1"

# 주제(분류) → 블록 위치, 사건별 제목·키워드. 분류 이름은 config/domain.json 과 같다.
TOPICS = {
    "경제": {
        "block": 0,
        "events": {
            "금리": (
                ["한은, 기준금리 연 2.50% 동결…물가 경계 유지",
                 "기준금리 동결에 시장 '예상대로'…추가 인하 시점 주목",
                 "한국은행 금통위, 기준금리 동결 결정",
                 "기준금리 동결 후 대출금리 향방은",
                 "금리 동결 배경엔 환율 불안…한은 총재 기자간담회"],
                ["기준금리", "한국은행", "금통위", "동결", "물가"]),
            "환율": (
                ["원·달러 환율 1,450원 돌파…외환당국 경계",
                 "환율 급등에 수입물가 비상",
                 "달러 강세 지속…원화 약세 언제까지",
                 "환율 상승에 해외직구 부담 커져"],
                ["환율", "원달러", "달러", "외환", "수입물가"]),
            "증시": (
                ["코스피 2,700선 회복…외국인 순매수",
                 "반도체 강세에 코스피 상승 마감",
                 "코스피, 금리 동결 소식에 혼조세",
                 "개인 투자자 코스피 순매도 지속"],
                ["코스피", "증시", "외국인", "순매수", "주가"]),
        },
    },
    "IT·과학": {
        "block": 6,
        "events": {
            "AI반도체": (
                ["AI 반도체 수요 급증…HBM 공급 부족 심화",
                 "국내 팹리스, AI 추론칩 양산 돌입",
                 "AI 데이터센터 투자 확대에 반도체 장비 수주 늘어",
                 "차세대 HBM 경쟁 본격화"],
                ["AI", "반도체", "HBM", "데이터센터", "추론칩"]),
            "보안": (
                ["국내 쇼핑몰 개인정보 유출…과징금 검토",
                 "개인정보 유출 사고 잇따라…보안 투자 시급",
                 "랜섬웨어 공격 증가에 중소기업 비상"],
                ["개인정보", "유출", "보안", "랜섬웨어", "해킹"]),
        },
    },
    "스포츠": {
        "block": 12,
        "events": {
            "프로야구": (
                ["프로야구 FA 시장 개막…대어급 선수 행선지 관심",
                 "대전 연고 구단, 외국인 투수 영입 발표",
                 "프로야구 스토브리그 첫 계약 성사",
                 "FA 계약 총액 역대 최고 경신"],
                ["프로야구", "FA", "스토브리그", "계약", "투수"]),
            "축구": (
                ["축구대표팀, 평가전 명단 발표",
                 "대표팀 새 감독 첫 소집 훈련",
                 "월드컵 예선 앞둔 대표팀 전술 점검"],
                ["축구", "대표팀", "평가전", "월드컵", "감독"]),
        },
    },
    "사회": {
        "block": 18,
        "events": {
            "폭설": (
                ["대전·충남 대설특보…출근길 교통 혼잡",
                 "폭설에 대전 도심 곳곳 정체…시내버스 지연",
                 "밤사이 눈 10cm 쌓여…빙판길 낙상 주의",
                 "대설특보 해제됐지만 도로 결빙 우려"],
                ["폭설", "대설특보", "대전", "교통", "결빙"]),
            "지하철": (
                ["도시철도 노조 파업 예고…출퇴근 대란 우려",
                 "지하철 파업 첫날 배차 간격 늘어",
                 "노사 막판 협상 타결…지하철 정상 운행"],
                ["지하철", "파업", "노조", "출퇴근", "운행"]),
        },
    },
}
NULL_PUBLISHED_TITLE = "환율 상승에 해외직구 부담 커져"           # 발행 시각 없이 저장된 기사
UNCLASSIFIED_TITLES = {"지하철 파업 첫날 배차 간격 늘어",          # 분류 '미분류' (7회차 기본값)
                       "노사 막판 협상 타결…지하철 정상 운행"}


def _unit(vec):
    norm = math.sqrt(sum(v * v for v in vec))
    return [v / norm for v in vec] if norm else vec


def _block_vector(rng, block, scale=1.0, width=6):
    vec = [0.0] * ACTIVE_DIM
    for i in range(block, block + width):
        vec[i] = rng.gauss(0, 1) * scale
    return vec


def _add(*vecs):
    return [sum(vals) for vals in zip(*vecs)]


def _noise(rng, sigma):
    return [rng.gauss(0, sigma) for _ in range(ACTIVE_DIM)]


def build_rows(seed: int = 7) -> list:
    """(title, category, keywords, url, published_at, collected_at, embedding, model, status) 목록."""
    rng = random.Random(seed)
    rows, originals = [], {}

    def add(title, category, keywords, url, published, collected, emb, model=GMS_MODEL):
        status = "pending" if emb is None else ("fallback" if model == LOCAL_MODEL else "gms")
        rows.append([title, category, keywords, url, published, collected, emb,
                     model if emb is not None else None, status])

    for category, topic in TOPICS.items():
        centroid = _unit(_block_vector(rng, topic["block"]))
        for event, (titles, keywords) in topic["events"].items():
            offset = _block_vector(rng, topic["block"], scale=0.45)
            center = AS_OF - timedelta(days=rng.uniform(2, 33))
            for i, title in enumerate(titles):
                emb = _unit(_add(centroid, offset, _block_vector(rng, topic["block"], scale=0.12), _noise(rng, 0.03)))
                published = center + timedelta(hours=rng.uniform(-36, 36))
                collected = published + timedelta(minutes=rng.randint(5, 60))
                kw = rng.sample(keywords, k=min(len(keywords), rng.randint(3, 5)))
                add(title, "미분류" if title in UNCLASSIFIED_TITLES else category, kw,
                    f"https://example.com/{event}/{i}",
                    None if title == NULL_PUBLISHED_TITLE else published, collected, emb)
                originals[title] = (rows[-1], emb)

    base_title = "한은, 기준금리 연 2.50% 동결…물가 경계 유지"
    base_row, base_emb = originals[base_title]
    near_same = _unit(_add(base_emb, _noise(rng, 0.002)))
    # 1) 같은 기사를 다른 매체가 [속보]로 전재 → 동일 제목 + 의미 중복
    add(f"[속보] {base_title}", "경제", base_row[2], "https://example.com/dup/1",
        base_row[4] + timedelta(minutes=3), base_row[5] + timedelta(minutes=3), near_same)
    # 2) (종합) 버전 → 정규화하면 같은 제목
    add(f"{base_title}(종합)", "경제", base_row[2], "https://example.com/dup/2",
        base_row[4] + timedelta(hours=2), base_row[5] + timedelta(hours=2), near_same)
    # 3) 임베딩 결측 (7회차에서 아직 가공되지 않은 pending 기사)
    add("임베딩 생성에 실패한 경제 기사", "경제", ["물가"], "https://example.com/null",
        AS_OF - timedelta(days=1), AS_OF - timedelta(days=1), None)
    # 4) 영벡터 (코사인 계산 불가)
    add("영벡터 임베딩 기사", "경제", ["환율"], "https://example.com/zero",
        AS_OF - timedelta(days=2), AS_OF - timedelta(days=2), [0.0] * ACTIVE_DIM)
    # 5) 미래 발행 기사 (평가 시각 이후)
    add("한은 총재 '내년 상반기 추가 인하 검토'", "경제", ["기준금리", "한국은행"], "https://example.com/future",
        AS_OF + timedelta(hours=3), AS_OF + timedelta(hours=3, minutes=5), _unit(_add(base_emb, _noise(rng, 0.05))))
    # 6) 발행은 과거지만 수집은 평가 시각 이후
    add("금통위 의사록 공개…위원 2명 인하 의견", "경제", ["금통위", "기준금리"], "https://example.com/late",
        AS_OF - timedelta(hours=1), AS_OF + timedelta(minutes=30), _unit(_add(base_emb, _noise(rng, 0.05))))
    # 7) 오래된 기사 (최근 30일 밖) — 의미 후보로만 들어올 수 있음
    add("작년 이맘때 기준금리 인상 단행", "경제", ["기준금리", "한국은행", "인상"], "https://example.com/old",
        AS_OF - timedelta(days=60), AS_OF - timedelta(days=60), _unit(_add(base_emb, _noise(rng, 0.08))))
    # 8) 고립된 기사 — 비슷한 기사가 없어 빈 결과가 나와야 함
    lonely = [0.0] * ACTIVE_DIM
    for i in range(24, 32):
        lonely[i] = rng.gauss(0, 1)
    add("누리호 5차 발사 성공…궤도 안착", "IT·과학", ["누리호", "우주", "발사"], "https://example.com/lonely",
        AS_OF - timedelta(days=5), AS_OF - timedelta(days=5), _unit(lonely))
    # 9) 대체 임베딩(local-hash-v1) 기사 2건: 기준 기사와 벡터가 가깝지만 모델이 달라 서로만 비교된다
    local_center = _unit(_add(base_emb, _noise(rng, 0.06)))
    for i, title in enumerate(["기준금리 동결 결정에 시장 안도", "한은 금리 동결…가계대출 부담 여전"]):
        published = base_row[4] + timedelta(hours=3 + i)
        add(title, "경제", ["기준금리", "동결"], f"https://example.com/local/{i}",
            published, published + timedelta(minutes=10), _unit(_add(local_center, _noise(rng, 0.03))),
            model=LOCAL_MODEL)
    return rows


def _embedding_dims(cur, schema: str) -> int:
    cur.execute(
        "SELECT format_type(atttypid, atttypmod) FROM pg_attribute "
        "WHERE attrelid = to_regclass(%s) AND attname = 'embedding'",
        (f"{schema}.news_article",),
    )
    match = re.search(r"\((\d+)\)", cur.fetchone()[0] or "")
    return int(match.group(1)) if match else ACTIVE_DIM


def _to_pgvector(vec, dims: int):
    if vec is None:
        return None
    padded = list(vec) + [0.0] * (dims - len(vec))
    return "[" + ",".join(f"{v:.6f}" for v in padded) + "]"


def create_demo(conn, schema: str, reset: bool, seed: int = 7) -> int:
    if schema == "public":
        raise SystemExit("public 스키마에는 샘플 데이터를 만들지 않습니다. 다른 스키마 이름을 쓰세요.")
    if not INIT_SQL.is_file():
        raise SystemExit(f"7회차 스키마 파일이 없습니다: {INIT_SQL}")
    ident = sql.Identifier(schema)
    with conn.cursor() as cur:
        cur.execute("CREATE EXTENSION IF NOT EXISTS vector SCHEMA public")
        if reset:
            cur.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(ident))
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(ident))
        cur.execute("SELECT obj_description(to_regclass(%s), 'pg_class')", (f"{schema}.news_article",))
        existing = cur.fetchone()[0]
        if existing is not None and existing != MARKER:
            raise SystemExit(f"{schema}.news_article은 샘플 데이터 테이블이 아닙니다. 중단합니다.")

        # 7회차 DDL 을 이 스키마 안에 그대로 실행한다 (news_article, user_event 등).
        cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(ident))
        cur.execute(INIT_SQL.read_text(encoding="utf-8-sig"))
        cur.execute(sql.SQL("COMMENT ON TABLE {}.news_article IS %s").format(ident), (MARKER,))

        cur.execute(sql.SQL("SELECT count(*) FROM {}.news_article").format(ident))
        if cur.fetchone()[0] == 0:
            dims = _embedding_dims(cur, schema)
            values = []
            for title, category, keywords, url, published, collected, emb, model, status in build_rows(seed):
                values.append((hashlib.sha256(url.encode("utf-8")).hexdigest(), url, title,
                               f"{title} 관련 기사 본문 요약입니다.", "경향신문", category,
                               json.dumps(keywords, ensure_ascii=False), published, collected,
                               _to_pgvector(emb, dims), model, status))
            execute_values(
                cur,
                sql.SQL("INSERT INTO {}.news_article (article_id, url, title, content, source, category, "
                        "keywords, published_at, collected_at, embedding, embedding_model, enrich_status) "
                        "VALUES %s").format(ident).as_string(cur),
                values,
                template="(%s, %s, %s, %s, %s, %s, %s::json, %s, %s, %s::vector, %s, %s)",
            )
        cur.execute(sql.SQL("SELECT count(*) FROM {}.news_article").format(ident))
        count = cur.fetchone()[0]
    conn.commit()
    return count


def main():
    parser = argparse.ArgumentParser(description="샘플 뉴스 데이터 생성 (7회차 스키마 복제)")
    parser.add_argument("--schema", default="rec_demo")
    parser.add_argument("--reset", action="store_true", help="스키마를 지우고 다시 만든다")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    conn = rec_db.connect()
    try:
        count = create_demo(conn, args.schema, args.reset, args.seed)
    finally:
        conn.close()
    print(f"{args.schema}.news_article: {count}건 (평가 시각 예시: {AS_OF:%Y-%m-%d %H:%M} KST)")
    print(f"연습할 때는 REC_SEARCH_PATH={args.schema},public 를 환경 변수나 .env 에 넣고 setup_schema.py 부터 실행하세요.")


if __name__ == "__main__":
    main()
