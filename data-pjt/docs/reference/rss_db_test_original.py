"""RSS 기사를 PostgreSQL에 저장하는 기초 예시입니다.

정제, 중복 기사 갱신, 오류 기록 등은 팀의 설계에 맞게 보완하세요.
"""

import os
import time
from datetime import datetime, timezone
from pathlib import Path

import feedparser
import psycopg2
from dotenv import load_dotenv


load_dotenv(Path(__file__).resolve().parents[1] / ".env")

RSS_FEED_URL = "https://www.khan.co.kr/rss/rssdata/total_news.xml"
RSS_SOURCE = "경향신문"


def get_connection():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def main():
    while True:
        feed = feedparser.parse(RSS_FEED_URL)
        collected_at = datetime.now(timezone.utc)
        print(f"[RSS 확인] {len(feed.entries)}건 / 수집 시각: {collected_at}")

        conn = get_connection()
        try:
            with conn:
                with conn.cursor() as cur:
                    for entry in feed.entries:
                        date_info = entry.get("published_parsed") or entry.get("updated_parsed")
                        if not date_info:
                            print(f"[날짜 없음] {entry.get('link', 'URL 없음')}")
                            continue

                        # 기본 저장 예시: HTML 정제와 누락 값 검증은 직접 보완하세요.
                        article = {
                            "title": entry.get("title", ""),
                            "writer": entry.get("author", "Unknown"),
                            "published_at": datetime(*date_info[:6], tzinfo=timezone.utc),
                            "collected_at": collected_at,
                            "source": RSS_SOURCE,
                            "category": entry.get("category", "Unknown"),
                            "content": entry.get("description", ""),
                            "url": entry.get("link", ""),
                        }
                        cur.execute(
                            """
                            INSERT INTO news_article
                                (title, writer, published_at, collected_at,
                                 source, category, content, url)
                            VALUES
                                (%(title)s, %(writer)s, %(published_at)s, %(collected_at)s,
                                 %(source)s, %(category)s, %(content)s, %(url)s)
                            ON CONFLICT (url) DO NOTHING
                            """,
                            article,
                        )
                        print(f"[DB 저장 시도] {article['title']}")
        finally:
            conn.close()

        print("[60초 대기 후 재확인]")
        time.sleep(60)


if __name__ == "__main__":
    main()
