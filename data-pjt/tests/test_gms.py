"""F703: GMS 클라이언트의 HTTP 요청·재시도·응답 해석 (로컬 가짜 서버로 실제 HTTP 경로 검증)."""
import unittest

from consumer.gms import GmsClient, GmsError, extract_json_object
from tests.fake_gms import FakeGms


class GmsClientTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.gms = FakeGms(embedding_dim=4).start()

    @classmethod
    def tearDownClass(cls):
        cls.gms.stop()

    def setUp(self):
        self.gms.requests.clear()
        self.gms.chat_content = None
        self.gms.reject_response_format = False
        self.sleeps = []
        self.client = GmsClient(self.gms.base_url, "test-key", "chat-model", "embed-model",
                                timeout=5, max_retries=2, sleep=self.sleeps.append)

    def test_chat_returns_json_object_and_sends_expected_request(self):
        answer = self.client.chat_json("system", "AI 반도체 기사")
        self.assertEqual(answer["category"], "IT·과학")
        path, payload = self.gms.requests[-1]
        self.assertTrue(path.endswith("/v1/chat/completions"))
        self.assertEqual(payload["model"], "chat-model")
        self.assertEqual(payload["response_format"], {"type": "json_object"})
        self.assertEqual([m["role"] for m in payload["messages"]], ["system", "user"])

    def test_embedding(self):
        self.assertEqual(len(self.client.embed("text")), 4)
        self.assertEqual(self.gms.requests[-1][1], {"model": "embed-model", "input": "text"})

    def test_retries_temporary_failure_with_backoff(self):
        self.gms.fail_next(2, 503)
        self.assertEqual(len(self.client.embed("text")), 4)
        self.assertEqual(len(self.gms.requests), 3)
        self.assertEqual(self.sleeps, [1, 2])

    def test_gives_up_after_max_retries(self):
        self.gms.fail_next(3, 429)
        with self.assertRaises(GmsError) as caught:
            self.client.embed("text")
        self.assertTrue(caught.exception.retryable)
        self.assertEqual(caught.exception.status, 429)
        self.assertEqual(len(self.gms.requests), 3)

    def test_client_errors_are_not_retried(self):
        self.gms.fail_next(1, 401)
        with self.assertRaises(GmsError) as caught:
            self.client.chat_json("s", "u")
        self.assertTrue(caught.exception.is_auth_error)
        self.assertFalse(caught.exception.retryable)
        self.assertEqual(len(self.gms.requests), 1)
        self.assertEqual(self.sleeps, [])

    def test_unreachable_server_is_retryable(self):
        client = GmsClient("http://127.0.0.1:9/v1", "k", "c", "e", timeout=1, max_retries=1,
                           sleep=self.sleeps.append)
        with self.assertRaises(GmsError) as caught:
            client.embed("text")
        self.assertTrue(caught.exception.retryable)
        self.assertEqual(self.sleeps, [1])

    def test_falls_back_when_model_rejects_response_format(self):
        self.gms.reject_response_format = True
        self.assertIn("category", self.client.chat_json("s", "u"))
        self.assertNotIn("response_format", self.gms.requests[-1][1])
        self.client.chat_json("s", "u")           # 이후 호출은 처음부터 일반 모드
        self.assertEqual(len(self.gms.requests), 3)

    def test_non_json_model_answer_is_an_error(self):
        self.gms.chat_content = "분류할 수 없습니다"
        with self.assertRaises(GmsError):
            self.client.chat_json("s", "u")

    def test_extra_chat_parameters_are_sent(self):
        client = GmsClient(self.gms.base_url, "k", "c", "e", chat_extra={"reasoning_effort": "minimal"})
        client.chat_json("s", "u")
        self.assertEqual(self.gms.requests[-1][1]["reasoning_effort"], "minimal")


class ExtractJsonTests(unittest.TestCase):
    def test_plain_fenced_and_wrapped_answers(self):
        self.assertEqual(extract_json_object('{"a": 1}'), {"a": 1})
        self.assertEqual(extract_json_object('```json\n{"a": 1}\n```'), {"a": 1})
        self.assertEqual(extract_json_object('결과입니다: {"a": 1} 끝'), {"a": 1})

    def test_invalid_answers(self):
        for text in ("no json", "[1, 2]", "{broken"):
            with self.assertRaises(GmsError):
                extract_json_object(text)


if __name__ == "__main__":
    unittest.main()
