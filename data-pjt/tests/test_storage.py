"""DB가 없는 환경에서도 URL 중복/UPSERT 정책을 모의 검증."""
import unittest
from datetime import datetime, timezone
from dataclasses import replace

from producer.repository import save_article
from producer.rss import Article

NOW = datetime(2026, 11, 6, tzinfo=timezone.utc)


class FakeCursor:
    def __init__(self):
        self.articles = {}
        self.next_id = 1
        self.result = None

    def execute(self, sql, args=None):
        query = " ".join(sql.split()).upper()
        if query.startswith("INSERT INTO NEWS_ARTICLE"):
            url = args["url"]
            if url not in self.articles:
                self.articles[url] = {
                    "id": self.next_id, **args, "sources": [args["source"]],
                    "seen_count": 1,
                }
                self.next_id += 1
                self.result = (self.articles[url]["id"],)
            else:
                self.result = None
        elif query.startswith("SELECT ID, TITLE"):
            row = self.articles[args[0]]
            self.result = (row["id"], row["title"], row["writer"],
                           row["published_at"], row["category"], row["content"],
                           row["sources"])
        elif query.startswith("UPDATE NEWS_ARTICLE"):
            if isinstance(args, dict):
                row = next(row for row in self.articles.values() if row["id"] == args["id"])
                row.update({key: args[key] for key in ("title", "writer", "published_at", "category", "content", "sources")})
                row["seen_count"] += 1
            else:
                row = next(row for row in self.articles.values() if row["id"] == args[1])
                row["seen_count"] += 1
            self.result = None
        else:
            raise AssertionError(f"테스트가 처리하지 않는 SQL: {sql}")

    def fetchone(self):
        return self.result


class StorageTests(unittest.TestCase):
    def article(self, content="요약", source="경향신문"):
        return Article("뉴스", content, "기자", NOW, source, "사회",
                       "https://example.com/news/1", NOW)

    def test_same_input_does_not_create_rows(self):
        cursor = FakeCursor()
        self.assertEqual(save_article(cursor, self.article()), "inserted")
        self.assertEqual(save_article(cursor, self.article()), "unchanged")
        self.assertEqual(len(cursor.articles), 1)
        self.assertEqual(next(iter(cursor.articles.values()))["seen_count"], 2)

    def test_modified_input_updates_existing_row(self):
        cursor = FakeCursor()
        self.assertEqual(save_article(cursor, self.article()), "inserted")
        self.assertEqual(save_article(cursor, self.article(content="수정된 기사")), "updated")
        self.assertEqual(len(cursor.articles), 1)
        self.assertEqual(next(iter(cursor.articles.values()))["content"], "수정된 기사")

    def test_another_source_keeps_single_article_both_sources(self):
        cursor = FakeCursor()
        self.assertEqual(save_article(cursor, self.article()), "inserted")
        self.assertEqual(save_article(cursor, self.article(source="BBC News")), "updated")
        record = next(iter(cursor.articles.values()))
        self.assertEqual(len(cursor.articles), 1)
        self.assertEqual(record["sources"], ["경향신문", "BBC News"])
        self.assertEqual(record["source"], "경향신문")


if __name__ == "__main__":
    unittest.main()
