"""테스트·로컬 검증용 가짜 GMS 서버 (OpenAI 호환 chat/completions, embeddings).

실제 HTTP 요청·응답 경로를 그대로 타므로 GMS 키 없이도 클라이언트의 재시도·오류 처리를
확인할 수 있다. 실제 모델이 아니므로 분류 품질 검증에는 쓰지 않는다.

    python -m tests.fake_gms --port 18080            # 별도 프로세스로 실행
    GMS_API_KEY=test GMS_BASE_URL=http://127.0.0.1:18080/v1 ...
"""
from __future__ import annotations

import argparse
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class FakeGms:
    """behavior 를 바꿔 가며 응답을 조작한다: fail_next(n, status), chat_content, embedding_dim."""

    def __init__(self, port: int = 0, embedding_dim: int = 1536):
        self.embedding_dim = embedding_dim
        self.chat_content: str | None = None      # None 이면 제목 기반 기본 응답
        self.reject_response_format = False
        self._fail: list[int] = []
        self.requests: list[tuple[str, dict]] = []
        self._lock = threading.Lock()
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):  # 테스트 출력에 접근 로그를 남기지 않는다
                pass

            def _send(self, status: int, payload: dict) -> None:
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):  # /stats: 지금까지 받은 요청 수 (GMS 재호출 여부 확인용)
                with fake._lock:
                    paths = [path for path, _ in fake.requests]
                self._send(200, {"total": len(paths),
                                 "chat": sum(p.endswith("/chat/completions") for p in paths),
                                 "embeddings": sum(p.endswith("/embeddings") for p in paths)})

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                try:
                    payload = json.loads(self.rfile.read(length).decode("utf-8"))
                except ValueError:
                    payload = {}
                with fake._lock:
                    fake.requests.append((self.path, payload))
                    status = fake._fail.pop(0) if fake._fail else None
                if status is not None:
                    self._send(status, {"error": {"message": f"injected failure {status}"}})
                    return
                if not self.headers.get("Authorization", "").startswith("Bearer "):
                    self._send(401, {"error": {"message": "missing bearer token"}})
                    return
                if self.path.endswith("/chat/completions"):
                    if fake.reject_response_format and "response_format" in payload:
                        self._send(400, {"error": {"message": "Unsupported parameter: response_format",
                                                   "param": "response_format"}})
                        return
                    content = fake.chat_content
                    if content is None:
                        user = payload.get("messages", [{}])[-1].get("content", "")
                        category = "IT·과학" if ("AI" in user or "반도체" in user) else "정치"
                        content = json.dumps({"category": category,
                                              "keywords": ["가짜키워드", "fake-keyword"]},
                                             ensure_ascii=False)
                    self._send(200, {"choices": [{"message": {"role": "assistant",
                                                              "content": content}}]})
                elif self.path.endswith("/embeddings"):
                    vector = [0.0] * fake.embedding_dim
                    vector[len(str(payload.get("input", ""))) % fake.embedding_dim] = 1.0
                    self._send(200, {"data": [{"index": 0, "embedding": vector}],
                                     "model": payload.get("model")})
                else:
                    self._send(404, {"error": {"message": "not found"}})

        self.server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        self.base_url = f"http://127.0.0.1:{self.server.server_address[1]}/v1"
        self._thread: threading.Thread | None = None

    def fail_next(self, count: int, status: int = 503) -> None:
        with self._lock:
            self._fail.extend([status] * count)

    def paths(self) -> list[str]:
        return [path for path, _ in self.requests]

    def start(self) -> "FakeGms":
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="가짜 GMS 서버")
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--fail-first", type=int, default=0, help="처음 N개 요청을 503으로 실패시킴")
    options = parser.parse_args()
    gms = FakeGms(options.port)
    gms.fail_next(options.fail_first)
    print(f"fake GMS listening on {gms.base_url}", flush=True)
    try:
        gms.server.serve_forever()
    except KeyboardInterrupt:
        pass
