"""8회차 배치 검증용 예제 기사 넣기·지우기.

실제 수집분이 며칠 치 쌓이지 않았어도 정상·재실행·기간 비교를 확인할 수 있도록,
지정한 날짜(서울 시간)에 수집된 것처럼 보이는 예제 기사를 news_article 에 넣는다.
예제 행은 source = 'batch-sample', url = https://example.com/batch-sample/... 로 구분되며
실제 뉴스가 아니다.

    python scripts/seed_batch_sample.py --dates 2026-11-24,2026-11-25,2026-11-26
    python scripts/seed_batch_sample.py --dates 2026-11-26 --per-day 50     # 같은 날짜에 10건 추가 (재실행 변경 확인)
    python scripts/seed_batch_sample.py --show --dates 2026-11-26           # 넣지 않고 DB 의 날짜별 건수만 조회
    python scripts/seed_batch_sample.py --cleanup                           # 예제 행 삭제

날짜는 서울 시간(+09:00) 기준이다. 같은 명령을 다시 실행해도 같은 URL 은 다시 넣지 않는다(ON CONFLICT DO NOTHING).
각 날짜의 첫 행은 00:00:00, 마지막 행은 23:59:59(서울 시간)에 두어 기간 경계
[00:00, 다음 날 00:00) 를 함께 확인한다.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import random
import sys
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from producer.config import load_env_file  # noqa: E402
from producer.repository import get_connection  # noqa: E402

SAMPLE_SOURCE = "batch-sample"
URL_PREFIX = "https://example.com/batch-sample/"
# 서울 시간은 일광 절약 시간이 없어 고정 오프셋으로 충분하다 (Windows 호스트에 시간대 DB 가 없어도 동작).
KST = timezone(timedelta(hours=9), "KST")

# 분야별 키워드 후보. 같은 분야의 기사끼리 키워드가 겹치도록 해 "반복 키워드"가 생기게 한다.
KEYWORD_POOL = {
    "정치": ["국회", "예산안", "선거", "대통령", "여야 협상", "개헌"],
    "경제": ["금리", "환율", "수출", "반도체", "코스피", "물가"],
    "사회": ["교육", "의료", "교통", "법원", "노동", "복지"],
    "국제": ["미국", "유럽", "중동", "무역 협상", "정상회담", "유엔"],
    "IT·과학": ["인공지능", "반도체", "클라우드", "로봇", "우주", "데이터"],
    "문화·생활": ["전시", "여행", "건강", "도서", "축제", "날씨"],
    "스포츠": ["축구", "야구", "올림픽", "리그", "감독", "우승"],
    "연예": ["드라마", "영화", "앨범", "콘서트", "예능", "배우"],
}
CATEGORIES = list(KEYWORD_POOL)


def parse_dates(text: str) -> list[date]:
    dates = [date.fromisoformat(item.strip()) for item in text.split(",") if item.strip()]
    if not dates:
        raise ValueError("--dates 에 YYYY-MM-DD 를 하나 이상 지정하세요")
    return sorted(set(dates))


def build_rows(target: date, per_day: int, seed: int) -> list[dict]:
    """날짜마다 분야 분포가 조금씩 달라지도록 만든다. 같은 인자에는 항상 같은 행이 나온다."""
    rng = random.Random(f"{seed}:{target.isoformat()}")
    weights = [rng.randint(1, 6) for _ in CATEGORIES]
    day_start = datetime.combine(target, time.min, tzinfo=KST)
    rows = []
    for index in range(per_day):
        # 행마다 독립된 난수를 써서 --per-day 를 늘려도 앞쪽 행의 내용이 바뀌지 않게 한다.
        row_rng = random.Random(f"{seed}:{target.isoformat()}:{index}")
        category = row_rng.choices(CATEGORIES, weights=weights, k=1)[0]
        keywords = row_rng.sample(KEYWORD_POOL[category], k=row_rng.randint(2, 4))
        if index == 0:
            collected = day_start                                   # 경계: 시작 시각 포함
        elif index == 1:
            collected = day_start + timedelta(hours=23, minutes=59, seconds=59)  # 경계: 종료 직전
        else:
            collected = day_start + timedelta(seconds=row_rng.randint(60, 86_000))
        if index % 17 == 5:
            category, keywords = "미분류", []                        # 누락값 처리 확인용
        elif index % 13 == 7:
            keywords = None                                         # keywords 가 NULL 인 행
        elif index % 11 == 3:
            keywords = [f"  {keywords[0]}  ", keywords[0], ""]      # 공백·중복·빈 값 정규화 확인용
        url = f"{URL_PREFIX}{target.isoformat()}/{index:04d}"
        rows.append({
            "title": f"[배치 검증] {target.isoformat()} {category} 예제 기사 {index:04d}",
            "writer": "배치 검증",
            "collected_at": collected,
            "published_at": collected - timedelta(minutes=30),
            "source": SAMPLE_SOURCE,
            "category": category,
            "content": f"8회차 배치 검증용 예제 본문입니다. 분야 {category}, 번호 {index:04d}.",
            "url": url,
            "keywords": None if keywords is None else json.dumps(keywords, ensure_ascii=False),
            "article_id": hashlib.sha256(url.encode("utf-8")).hexdigest(),
        })
    return rows


INSERT_SQL = """
INSERT INTO news_article
    (title, writer, published_at, collected_at, source, category, content, url, keywords,
     sources, last_seen_at, updated_at, seen_count, article_id, source_category,
     enrich_status, enrich_error, processed_at)
VALUES
    (%(title)s, %(writer)s, %(published_at)s, %(collected_at)s, %(source)s, %(category)s,
     %(content)s, %(url)s, %(keywords)s::json,
     ARRAY[%(source)s]::TEXT[], %(collected_at)s, %(collected_at)s, 1, %(article_id)s, %(category)s,
     'fallback', 'BATCH_SAMPLE', %(collected_at)s)
ON CONFLICT (url) DO NOTHING
"""

COUNT_SQL = """
SELECT category, COUNT(*) FROM news_article
 WHERE collected_at >= %s AND collected_at < %s
 GROUP BY category ORDER BY COUNT(*) DESC, category
"""


def show_counts(cursor, target: date) -> None:
    start = datetime.combine(target, time.min, tzinfo=KST)
    end = start + timedelta(days=1)
    cursor.execute(COUNT_SQL, (start, end))
    rows = cursor.fetchall()
    total = sum(count for _, count in rows)
    detail = ", ".join(f"{category} {count}" for category, count in rows) or "없음"
    print(f"  {target} [{start.isoformat()}, {end.isoformat()}) 입력 {total}건: {detail}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="8회차 배치 검증용 예제 기사")
    parser.add_argument("--dates", help="쉼표로 구분한 날짜 (서울 시간, YYYY-MM-DD)")
    parser.add_argument("--per-day", type=int, default=40, help="날짜별 예제 기사 수 (기본 40)")
    parser.add_argument("--seed", type=int, default=8, help="난수 시드 (기본 8)")
    parser.add_argument("--show", action="store_true", help="넣지 않고 날짜별 건수만 조회")
    parser.add_argument("--cleanup", action="store_true", help="예제 행을 모두 삭제")
    args = parser.parse_args(argv)
    if not args.cleanup and not args.dates:
        parser.error("--dates 또는 --cleanup 이 필요합니다")
    if args.per_day < 2:
        parser.error("--per-day 는 2 이상이어야 합니다 (경계 확인용 행 2건 포함)")

    load_env_file()
    conn = get_connection()
    try:
        with conn, conn.cursor() as cursor:
            if args.cleanup:
                cursor.execute("DELETE FROM news_article WHERE source = %s AND url LIKE %s",
                               (SAMPLE_SOURCE, URL_PREFIX + "%"))
                print(f"예제 행 {cursor.rowcount}건 삭제")
                return 0
            dates = parse_dates(args.dates)
            if not args.show:
                for target in dates:
                    inserted = 0
                    for row in build_rows(target, args.per_day, args.seed):
                        cursor.execute(INSERT_SQL, row)
                        inserted += cursor.rowcount
                    print(f"{target}: 예제 {args.per_day}건 중 새로 넣은 행 {inserted}건")
            print("날짜별 입력 조회값 (예제 + 실제 수집분, 수집 시각 기준):")
            for target in dates:
                show_counts(cursor, target)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
