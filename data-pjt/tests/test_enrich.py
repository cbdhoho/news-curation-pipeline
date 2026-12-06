"""F703: 카테고리·키워드·임베딩 생성, 실패 시 기본값, 재시도 횟수, 회로 차단."""
import math
import unittest

from consumer.enrich import (LOCAL_EMBEDDING_MODEL, Enricher, hash_embedding, local_category,
                             local_keywords, normalize_category, normalize_keywords)
from consumer.gms import GmsError
from consumer.settings import Settings, load_domain

DOMAIN = load_domain()
NEWS = DOMAIN["news"]
ARTICLE = {"url": "https://example.com/a", "title": "AI 반도체 수출 사상 최대",
           "content": "인공지능 반도체 수출이 사상 최대를 기록했다. 정부는 투자를 확대한다.",
           "source_category": None}


def settings(**over):
    base = dict(domain=DOMAIN, gms_api_key="test-key", embedding_dim=8,
                gms_circuit_threshold=2, gms_circuit_cooldown_seconds=60.0)
    base.update(over)
    return Settings(**base)


class FakeClient:
    def __init__(self, chat=None, embedding=None):
        self.chat = chat if chat is not None else {"category": "IT·과학", "keywords": ["AI", "반도체"]}
        self.embedding = embedding if embedding is not None else [0.5] * 8
        self.calls = []

    def chat_json(self, system, user):
        self.calls.append("chat")
        if isinstance(self.chat, Exception):
            raise self.chat
        return self.chat

    def embed(self, text):
        self.calls.append("embed")
        if isinstance(self.embedding, Exception):
            raise self.embedding
        return self.embedding


class LocalFallbackTests(unittest.TestCase):
    def test_source_category_is_mapped_first(self):
        self.assertEqual(local_category("제목", "본문", "Technology", NEWS), "IT·과학")
        self.assertEqual(local_category("제목", "본문", "정치", NEWS), "정치")

    def test_keyword_dictionary_scores_title_and_body(self):
        self.assertEqual(local_category("국회 본회의 통과", "여당과 야당이 합의했다", None, NEWS), "정치")
        self.assertEqual(local_category("Stocks fall as inflation rises", "Markets slipped.", None, NEWS),
                         "경제")

    def test_english_words_match_on_word_boundary(self):
        # 'war' 가 'software' 안에서 세어지면 안 된다
        self.assertEqual(local_category("New software platform released", "A cloud software update.",
                                        None, NEWS), "IT·과학")

    def test_default_category_when_nothing_matches(self):
        self.assertEqual(local_category("가나다", "라마바", None, NEWS), "미분류")

    def test_keywords_prefer_title_words_and_skip_stopwords(self):
        keywords = local_keywords(ARTICLE["title"], ARTICLE["content"], NEWS)
        self.assertLessEqual(len(keywords), 5)
        self.assertIn("반도체", keywords[:2])
        self.assertIn("AI", keywords)          # 원래 표기 유지
        self.assertNotIn("기자", local_keywords("기자 뉴스 오늘", "기자 기자", NEWS))

    def test_keywords_empty_for_empty_text(self):
        self.assertEqual(local_keywords("", "", NEWS), [])

    def test_hash_embedding_is_normalized_and_deterministic(self):
        first = hash_embedding("AI 반도체 수출", 64)
        self.assertEqual(first, hash_embedding("AI 반도체 수출", 64))
        self.assertEqual(len(first), 64)
        self.assertAlmostEqual(math.sqrt(sum(v * v for v in first)), 1.0, places=3)

    def test_hash_embedding_reflects_lexical_overlap(self):
        def cosine(a, b):
            return sum(x * y for x, y in zip(a, b))
        base = hash_embedding("인공지능 반도체 수출이 사상 최대를 기록했다", 1536)
        near = hash_embedding("반도체 수출이 두 달 연속 사상 최대를 기록했다", 1536)
        far = hash_embedding("Parliament debates a new election law", 1536)
        self.assertGreater(cosine(base, near), cosine(base, far) + 0.2)

    def test_hash_embedding_of_empty_text_is_valid(self):
        self.assertEqual(sum(abs(v) for v in hash_embedding("", 8)), 1.0)


class ResponseNormalizationTests(unittest.TestCase):
    def test_category_must_be_in_service_list(self):
        self.assertEqual(normalize_category("it·과학", NEWS), "IT·과학")
        self.assertEqual(normalize_category(" 문화 · 생활 ", NEWS), "문화·생활")
        self.assertIsNone(normalize_category("날씨", NEWS))
        self.assertIsNone(normalize_category(None, NEWS))

    def test_keywords_are_cleaned_deduplicated_and_limited(self):
        self.assertEqual(normalize_keywords([" #AI ", "ai", "반도체", 3, "", "x" * 40, "수출"], 3),
                         ["AI", "반도체", "수출"])
        self.assertEqual(normalize_keywords("AI, 반도체", 5), [])


class EnricherTests(unittest.TestCase):
    def test_gms_success(self):
        client = FakeClient()
        result = Enricher(settings(), client=client).enrich(ARTICLE)
        self.assertEqual(result["enrich_status"], "gms")
        self.assertEqual(result["category"], "IT·과학")
        self.assertEqual(result["keywords"], ["AI", "반도체"])
        self.assertEqual(result["embedding_model"], "text-embedding-3-small")
        self.assertEqual(result["enrich_attempts"], 1)
        self.assertIsNone(result["enrich_error"])
        self.assertEqual(client.calls, ["chat", "embed"])

    def test_disabled_gms_uses_defaults_without_counting_attempts(self):
        result = Enricher(settings(gms_api_key="")).enrich(ARTICLE)
        self.assertEqual(result["enrich_status"], "fallback")
        self.assertEqual(result["enrich_error"], "GMS_DISABLED")
        self.assertEqual(result["enrich_attempts"], 0)
        self.assertEqual(result["embedding_model"], LOCAL_EMBEDDING_MODEL)
        self.assertEqual(len(result["embedding"]), 8)
        self.assertEqual(result["category"], "IT·과학")

    def test_local_mode_ignores_key(self):
        self.assertFalse(settings(enrich_mode="local").gms_enabled)

    def test_outage_falls_back_and_skips_second_call(self):
        client = FakeClient(chat=GmsError("HTTP 503", status=503, retryable=True))
        result = Enricher(settings(), client=client).enrich(ARTICLE, previous_attempts=1)
        self.assertEqual(result["enrich_status"], "fallback")
        self.assertEqual(result["enrich_attempts"], 2)
        self.assertEqual(client.calls, ["chat"])          # 장애 중에는 임베딩을 더 부르지 않는다
        self.assertIn("chat: HTTP 503", result["enrich_error"])
        self.assertEqual(result["embedding_model"], LOCAL_EMBEDDING_MODEL)

    def test_invalid_category_keeps_gms_embedding_but_marks_fallback(self):
        client = FakeClient(chat={"category": "날씨", "keywords": ["비"]})
        result = Enricher(settings(), client=client).enrich(ARTICLE)
        self.assertEqual(result["enrich_status"], "fallback")
        self.assertEqual(result["category"], "IT·과학")            # 기본값 경로의 분류
        self.assertEqual(result["embedding_model"], "text-embedding-3-small")
        self.assertEqual(client.calls, ["chat", "embed"])

    def test_embedding_dimension_mismatch_falls_back(self):
        client = FakeClient(embedding=[0.1] * 3)
        result = Enricher(settings(), client=client).enrich(ARTICLE)
        self.assertEqual(result["enrich_status"], "fallback")
        self.assertEqual(result["keywords"], ["AI", "반도체"])      # chat 결과는 유지
        self.assertEqual(len(result["embedding"]), 8)
        self.assertIn("차원 불일치", result["enrich_error"])

    def test_circuit_opens_after_consecutive_failures_then_recovers(self):
        now = [0.0]
        client = FakeClient(chat=GmsError("timeout", retryable=True))
        enricher = Enricher(settings(), client=client, clock=lambda: now[0])
        enricher.enrich(ARTICLE)
        enricher.enrich(ARTICLE)                       # 2회 연속 실패 → 차단
        blocked = enricher.enrich(ARTICLE, previous_attempts=1)
        self.assertEqual(blocked["enrich_error"], "GMS_CIRCUIT_OPEN")
        self.assertEqual(blocked["enrich_attempts"], 1)  # 차단 중에는 시도 횟수를 쓰지 않는다
        self.assertEqual(client.calls, ["chat", "chat"])
        now[0] = 61.0                                  # 대기 시간 경과 후 정상화
        client.chat = {"category": "경제", "keywords": ["수출"]}
        self.assertEqual(enricher.enrich(ARTICLE)["enrich_status"], "gms")


if __name__ == "__main__":
    unittest.main()
