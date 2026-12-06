"""본문 가공(F703): 카테고리·키워드 생성과 임베딩.

기본 경로는 GMS(LLM·임베딩 모델) 호출이고, 실패하거나 키가 없으면 아래 기본값을 쓴다.

가공 실패 시 기본값
- 카테고리 : 수집원 분야를 서비스 분야로 매핑 → 분야별 단어 사전 점수 → '미분류'
- 키워드   : 제목·본문의 단어 빈도(제목 가중) 상위 N개, 없으면 빈 배열
- 임베딩   : 문자 n-gram 해싱 벡터(local-hash-v1). embedding_model 컬럼으로 구분한다.
기본값으로 저장된 기사는 enrich_status='fallback' 으로 표시되고, 같은 URL이 다시
들어올 때 ENRICH_MAX_ATTEMPTS 회까지 GMS 가공을 재시도한다(flink_state.decide_action).

GMS가 연속으로 실패하면 일정 시간 호출을 건너뛰어(회로 차단) 파이프라인이 타임아웃
대기로 밀리지 않게 한다.
"""
from __future__ import annotations

import hashlib
import logging
import math
import re
import time
from collections import Counter
from typing import Callable

from .flink_state import STATUS_FALLBACK, STATUS_GMS
from .gms import GmsClient, GmsError
from .settings import Settings

LOG = logging.getLogger("consumer.enrich")
LOCAL_EMBEDDING_MODEL = "local-hash-v1"
MAX_KEYWORD_CHARS = 30

_TOKEN_RE = re.compile(r"[가-힣A-Za-z0-9][가-힣A-Za-z0-9+#]*")
# 조사·어미를 대략 떼어 내기 위한 접미사(긴 것부터). 형태소 분석기가 없는 기본값 경로 전용.
_KO_SUFFIXES = ("했습니다", "으로부터", "입니다", "습니다", "합니다", "됩니다", "에서는", "에게서",
                "이라고", "으로는", "에서", "에게", "으로", "까지", "부터", "이라", "라고", "하는",
                "했다", "한다", "하고", "하며", "되는", "됐다", "된다",
                "은", "는", "이", "가", "을", "를", "의", "에", "와", "과", "도", "만", "로")


# --------------------------------------------------------------------------- 기본값 경로

def tokenize(text: str, stopwords: frozenset[str]) -> list[str]:
    """단어 후보를 뽑는다. 한국어는 흔한 조사·어미를 떼고, 불용어·숫자·한 글자는 버린다."""
    tokens = []
    for token in _TOKEN_RE.findall(text):
        if not token.isascii():
            for suffix in _KO_SUFFIXES:
                if token.endswith(suffix) and len(token) - len(suffix) >= 2:
                    token = token[:-len(suffix)]
                    break
        if len(token) < 2 or token.isdigit() or token.lower() in stopwords:
            continue
        tokens.append(token)
    return tokens


def local_keywords(title: str, content: str, domain: dict, limit: int | None = None) -> list[str]:
    """단어 빈도 기반 키워드. 제목에 나온 단어에 가중치를 주고, 처음 나온 표기를 그대로 쓴다."""
    limit = limit or int(domain.get("keyword_count", 5))
    stopwords = frozenset(str(word).lower() for word in domain.get("stopwords", []))
    scores: Counter[str] = Counter()
    first_form: dict[str, str] = {}
    for weight, text in ((3, title), (1, content)):
        for token in tokenize(text, stopwords):
            key = token.lower()
            scores[key] += weight
            first_form.setdefault(key, token)
    order = {key: index for index, key in enumerate(first_form)}
    ranked = sorted(scores, key=lambda key: (-scores[key], order[key]))
    return [first_form[key] for key in ranked[:limit]]


def local_category(title: str, content: str, source_category: str | None, domain: dict) -> str:
    """수집원 분야 매핑 → 단어 사전 점수 → 기본 분야 순으로 정한다."""
    default = str(domain.get("default_category", "미분류"))
    categories = list(domain.get("categories", []))
    raw = (source_category or "").strip().lower()
    if raw:
        for category in categories:
            aliases = [category.lower()] + [str(a).lower() for a in
                                           domain.get("category_aliases", {}).get(category, [])]
            if raw in aliases:
                return category
    title_l, content_l = title.lower(), content.lower()
    best, best_score = default, 0
    for category in categories:
        score = 0
        for word in domain.get("category_keywords", {}).get(category, []):
            word = str(word).lower()
            if word.isascii():  # 영어는 단어 경계로, 한국어는 부분 문자열로 센다
                pattern = re.compile(rf"(?<![a-z0-9]){re.escape(word)}(?![a-z0-9])")
                score += 3 * len(pattern.findall(title_l)) + len(pattern.findall(content_l))
            else:
                score += 3 * title_l.count(word) + content_l.count(word)
        if score > best_score:
            best, best_score = category, score
    return best


def hash_embedding(text: str, dim: int) -> list[float]:
    """문자 2·3-gram 해싱 임베딩(L2 정규화). 어휘가 겹치는 문서끼리 코사인 유사도가 높다."""
    normalized = " ".join(text.lower().split())
    vector = [0.0] * dim
    for size in (2, 3):
        for index in range(len(normalized) - size + 1):
            gram = normalized[index:index + size]
            digest = hashlib.blake2b(gram.encode("utf-8"), digest_size=8).digest()
            bucket = int.from_bytes(digest[:4], "big") % dim
            vector[bucket] += 1.0 if digest[4] & 1 else -1.0
    norm = math.sqrt(sum(value * value for value in vector))
    if norm == 0.0:
        vector[0] = 1.0
        return vector
    return [round(value / norm, 6) for value in vector]


# --------------------------------------------------------------------------- GMS 응답 검증

def normalize_category(value, domain: dict) -> str | None:
    """모델이 준 분야가 서비스 분야 목록에 있으면 그 표기를 돌려준다."""
    if not isinstance(value, str):
        return None
    wanted = "".join(value.split()).lower()
    for category in domain.get("categories", []):
        if "".join(category.split()).lower() == wanted:
            return category
    return None


def normalize_keywords(value, limit: int) -> list[str]:
    if not isinstance(value, list):
        return []
    result: list[str] = []
    for item in value:
        if not isinstance(item, str):
            continue
        keyword = " ".join(item.split()).strip("#\"' ")
        if keyword and len(keyword) <= MAX_KEYWORD_CHARS and keyword.lower() not in (
                existing.lower() for existing in result):
            result.append(keyword)
        if len(result) >= limit:
            break
    return result


# --------------------------------------------------------------------------- Enricher

class Enricher:
    """기사 한 건을 받아 카테고리·키워드·임베딩과 가공 상태를 돌려준다."""

    def __init__(self, settings: Settings, client: GmsClient | None = None,
                 clock: Callable[[], float] = time.monotonic):
        self.settings = settings
        self.domain = settings.news_domain
        self.clock = clock
        self.client = client
        if self.client is None and settings.gms_enabled:
            self.client = GmsClient(
                settings.gms_base_url, settings.gms_api_key, settings.gms_chat_model,
                settings.gms_embedding_model, timeout=settings.gms_timeout_seconds,
                max_retries=settings.gms_max_retries, chat_extra=settings.gms_chat_extra)
        self._failures = 0
        self._open_until = 0.0

    # ---- 회로 차단
    def _circuit_open(self) -> bool:
        return self.clock() < self._open_until

    def _record(self, ok: bool) -> None:
        if ok:
            self._failures = 0
            return
        self._failures += 1
        if self._failures >= self.settings.gms_circuit_threshold:
            self._open_until = self.clock() + self.settings.gms_circuit_cooldown_seconds
            self._failures = 0
            LOG.error("GMS 연속 실패로 %.0f초 동안 호출을 건너뛰고 기본값으로 가공합니다",
                      self.settings.gms_circuit_cooldown_seconds)

    # ---- GMS 호출
    def _classify(self, article: dict, limit: int) -> tuple[str, list[str]]:
        prompt = self.domain.get("prompt", {})
        user = str(prompt.get("user_template", "")).format(
            categories=", ".join(self.domain.get("categories", [])),
            keyword_count=limit,
            title=article["title"],
            source_category=article.get("source_category") or "없음",
            content=article["content"][:int(self.domain.get("prompt_content_chars", 1200))])
        answer = self.client.chat_json(str(prompt.get("system", "")), user)
        category = normalize_category(answer.get("category"), self.domain)
        keywords = normalize_keywords(answer.get("keywords"), limit)
        if category is None:
            raise GmsError(f"분야 목록에 없는 category: {answer.get('category')!r}")
        if not keywords:
            raise GmsError("keywords 가 비어 있거나 문자열 배열이 아님")
        return category, keywords

    def _embed(self, text: str) -> list[float]:
        vector = self.client.embed(text)
        if len(vector) != self.settings.embedding_dim:
            raise GmsError(f"임베딩 차원 불일치: {len(vector)} != {self.settings.embedding_dim}")
        if not all(math.isfinite(value) for value in vector):
            raise GmsError("임베딩에 NaN 또는 무한대가 있음")
        return vector

    # ---- 진입점
    def enrich(self, article: dict, previous_attempts: int = 0) -> dict:
        limit = int(self.domain.get("keyword_count", 5))
        title, content = article["title"], article["content"]
        embedding_text = f"{title}\n{content[:int(self.domain.get('embedding_content_chars', 2000))]}"
        category = keywords = embedding = None
        errors: list[str] = []
        attempts = previous_attempts

        if not self.settings.gms_enabled or self.client is None:
            errors.append("GMS_DISABLED")
        elif self._circuit_open():
            errors.append("GMS_CIRCUIT_OPEN")
        else:
            attempts += 1
            skip_embedding = False
            try:
                category, keywords = self._classify(article, limit)
            except GmsError as exc:
                errors.append(f"chat: {exc}")
                skip_embedding = exc.retryable or exc.is_auth_error  # 장애·인증 문제면 더 부르지 않는다
            except Exception as exc:  # 프롬프트 설정 오류 등
                errors.append(f"chat: {type(exc).__name__}: {exc}")
            if skip_embedding:
                errors.append("embedding: chat 실패로 건너뜀")
            else:
                try:
                    embedding = self._embed(embedding_text)
                except GmsError as exc:
                    errors.append(f"embedding: {exc}")
            self._record(ok=not errors)

        embedding_model = self.settings.gms_embedding_model
        if category is None:
            category = local_category(title, content, article.get("source_category"), self.domain)
        if keywords is None:
            keywords = local_keywords(title, content, self.domain, limit)
        if embedding is None:
            embedding = hash_embedding(embedding_text, self.settings.embedding_dim)
            embedding_model = LOCAL_EMBEDDING_MODEL

        status = STATUS_FALLBACK if errors else STATUS_GMS
        if errors and errors != ["GMS_DISABLED"]:
            LOG.warning("기본값으로 가공 url=%s reason=%s", article.get("url"), " | ".join(errors))
        return {
            "category": category,
            "keywords": keywords,
            "embedding": embedding,
            "embedding_model": embedding_model,
            "enrich_status": status,
            "enrich_attempts": attempts,
            "enrich_error": " | ".join(errors)[:1000] if errors else None,
        }
