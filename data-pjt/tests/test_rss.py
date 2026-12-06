"""외부 DB/인터넷 없이 실행하는 정제·요구사항 단위 테스트."""
import unittest
from datetime import datetime, timezone
from pathlib import Path

from producer.config import ROOT, FeedSource, load_feeds
from producer.rss import (ArticleError, canonical_url, clean_text, normalize_entry,
                          parse_date, parse_feed)

FIXTURE = ROOT / "tests" / "fixtures" / "sample_feed.xml"
NOW = datetime(2026, 11, 6, tzinfo=timezone.utc)


class RSSNormalizationTests(unittest.TestCase):
    def test_feed_has_items(self):
        self.assertEqual(len(parse_feed(FIXTURE.read_bytes())), 4)

    def test_html_removed_and_entities(self):
        self.assertEqual(clean_text("<p>A &amp; B</p><script>DROP</script><br>C"), "A & B C")

    def test_doubly_escaped_html_removed(self):
        self.assertEqual(clean_text("&amp;lt;p&amp;gt;본문&amp;lt;/p&amp;gt;"), "본문")

    def test_tracking_params_removed_and_query_kept(self):
        self.assertEqual(canonical_url("https://EXAMPLE.com/p?utm_source=x&id=3#part"),
                         "https://example.com/p?id=3")

    def test_missing_url_rejected(self):
        with self.assertRaises(ArticleError):
            canonical_url("")

    def test_datetime_converted_to_utc(self):
        self.assertEqual(parse_date("Fri, 06 Nov 2026 08:15:00 +0900"),
                         datetime(2026, 11, 5, 23, 15, tzinfo=timezone.utc))
        self.assertIsNone(parse_date(""))
        self.assertIsNone(parse_date("not a date"))

    def test_missing_date_author_category_policy(self):
        article = normalize_entry(parse_feed(FIXTURE.read_bytes())[2], "검증", NOW)
        self.assertIsNone(article.published_at)
        self.assertEqual(article.writer, "미상")
        self.assertEqual(article.category, "미분류")
        self.assertEqual(article.collected_at, NOW)

    def test_invalid_item_skipped(self):
        with self.assertRaises(ArticleError):
            normalize_entry(parse_feed(FIXTURE.read_bytes())[-1], "검증", NOW)

    def test_source_count_at_least_two(self):
        sources = load_feeds()
        self.assertGreaterEqual(len(sources), 2)
        self.assertEqual(len(set(source.name for source in sources)), len(sources))

    def test_malformed_xml_rejected(self):
        with self.assertRaises(ValueError):
            parse_feed(b"<rss><invalid>")

    def test_atom_supported(self):
        data = b'''<feed xmlns="http://www.w3.org/2005/Atom"><entry>
            <title>Atom test</title><link href="https://example.com/atom" />
            <summary>News item</summary><published>2026-11-06T10:00:00+09:00</published>
            </entry></feed>'''
        article = normalize_entry(parse_feed(data)[0], "Atom", NOW)
        self.assertEqual(article.url, "https://example.com/atom")
        self.assertEqual(article.published_at.hour, 1)


if __name__ == "__main__":
    unittest.main()
