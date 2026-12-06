"""GMS(OpenAI 호환 게이트웨이) 클라이언트: 분류용 chat 호출과 임베딩 호출.

표준 라이브러리(urllib)만 사용한다. 재시도 기준:
- 재시도함  : 타임아웃·네트워크 오류, HTTP 408/409/429/5xx → 1초, 2초, 4초 … 간격(최대 8초)
- 재시도 안 함: 그 밖의 4xx(잘못된 키·모델·요청), 응답 형식 오류
"""
from __future__ import annotations

import json
import logging
import re
import socket
import time
import urllib.error
import urllib.request
from typing import Any, Callable

LOG = logging.getLogger("consumer.gms")
RETRYABLE_STATUS = {408, 409, 429, 500, 502, 503, 504}
USER_AGENT = "news-pipeline/1.0"


class GmsError(Exception):
    def __init__(self, message: str, *, status: int | None = None, retryable: bool = False):
        super().__init__(message)
        self.status = status
        self.retryable = retryable

    @property
    def is_auth_error(self) -> bool:
        return self.status in (401, 403)


def extract_json_object(text: str) -> dict:
    """모델 응답에서 JSON 객체를 꺼낸다. 코드펜스나 앞뒤 설명이 붙어도 허용한다."""
    candidate = text.strip()
    fenced = re.search(r"```(?:json)?\s*(\{.*\})\s*```", candidate, re.DOTALL)
    if fenced:
        candidate = fenced.group(1)
    try:
        value = json.loads(candidate)
    except ValueError:
        start, end = candidate.find("{"), candidate.rfind("}")
        if start < 0 or end <= start:
            raise GmsError("응답에 JSON 객체가 없음") from None
        try:
            value = json.loads(candidate[start:end + 1])
        except ValueError as exc:
            raise GmsError(f"응답 JSON 파싱 실패: {exc}") from None
    if not isinstance(value, dict):
        raise GmsError("응답 JSON이 객체가 아님")
    return value


class GmsClient:
    def __init__(self, base_url: str, api_key: str, chat_model: str, embedding_model: str, *,
                 timeout: float = 30.0, max_retries: int = 2, chat_extra: dict | None = None,
                 opener: Callable[..., Any] | None = None,
                 sleep: Callable[[float], None] = time.sleep):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.chat_model = chat_model
        self.embedding_model = embedding_model
        self.timeout = timeout
        self.max_retries = max_retries
        self.chat_extra = dict(chat_extra or {})
        self._open = opener or urllib.request.urlopen
        self._sleep = sleep
        self._json_mode = True  # response_format 미지원 모델이면 한 번 실패 후 끈다

    # ------------------------------------------------------------------ HTTP
    def _post_once(self, path: str, payload: dict) -> dict:
        request = urllib.request.Request(
            f"{self.base_url}/{path.lstrip('/')}",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json; charset=utf-8",
                     "Accept": "application/json",
                     "Authorization": f"Bearer {self.api_key}",
                     "User-Agent": USER_AGENT})
        try:
            with self._open(request, timeout=self.timeout) as response:
                body = response.read()
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", errors="replace")[:300]
            except Exception:  # 본문을 못 읽어도 상태 코드만으로 판단한다
                pass
            raise GmsError(f"HTTP {exc.code} {detail}".strip(), status=exc.code,
                           retryable=exc.code in RETRYABLE_STATUS) from None
        except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError, OSError) as exc:
            raise GmsError(f"네트워크 오류: {type(exc).__name__}: {exc}", retryable=True) from None
        try:
            parsed = json.loads(body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise GmsError(f"응답이 JSON이 아님: {exc}") from None
        if not isinstance(parsed, dict):
            raise GmsError("응답 최상위가 객체가 아님")
        return parsed

    def _post(self, path: str, payload: dict) -> dict:
        attempt = 0
        while True:
            try:
                return self._post_once(path, payload)
            except GmsError as exc:
                if not exc.retryable or attempt >= self.max_retries:
                    raise
                delay = min(2 ** attempt, 8)
                attempt += 1
                LOG.warning("GMS 재시도 %d/%d (%s초 후) path=%s reason=%s",
                            attempt, self.max_retries, delay, path, exc)
                self._sleep(delay)

    # ------------------------------------------------------------------ API
    def chat_json(self, system: str, user: str) -> dict:
        """chat/completions를 호출해 JSON 객체 응답을 돌려준다."""
        payload: dict[str, Any] = {
            "model": self.chat_model,
            "messages": [{"role": "system", "content": system},
                         {"role": "user", "content": user}],
        }
        payload.update(self.chat_extra)
        if self._json_mode:
            payload["response_format"] = {"type": "json_object"}
        try:
            response = self._post("chat/completions", payload)
        except GmsError as exc:
            if exc.status == 400 and self._json_mode and "response_format" in str(exc):
                LOG.warning("모델이 response_format을 지원하지 않아 일반 모드로 다시 호출합니다")
                self._json_mode = False
                payload.pop("response_format", None)
                response = self._post("chat/completions", payload)
            else:
                raise
        try:
            content = response["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError):
            raise GmsError("chat 응답에 choices[0].message.content 가 없음") from None
        if not isinstance(content, str) or not content.strip():
            raise GmsError("chat 응답 본문이 비어 있음")
        return extract_json_object(content)

    def embed(self, text: str) -> list[float]:
        """embeddings를 호출해 벡터 하나를 돌려준다."""
        response = self._post("embeddings", {"model": self.embedding_model, "input": text})
        try:
            vector = response["data"][0]["embedding"]
        except (KeyError, IndexError, TypeError):
            raise GmsError("embedding 응답에 data[0].embedding 이 없음") from None
        if not isinstance(vector, list) or not vector:
            raise GmsError("embedding 응답이 숫자 배열이 아님")
        try:
            return [float(x) for x in vector]
        except (TypeError, ValueError):
            raise GmsError("embedding 응답에 숫자가 아닌 값이 있음") from None
