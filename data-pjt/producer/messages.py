"""공통 뉴스 JSON 계약 (F701): 수집 결과(Article)를 Kafka 메시지로 바꾼다.

수집원마다 다른 필드명(RSS의 description/summary, Atom의 published/updated 등)은
rss.normalize_entry 에서 Article 로 통일되고, 여기서 토픽에 실을 공통 JSON이 된다.

메시지 (schema_version 1)
    key   : 정규화 URL (같은 기사는 항상 같은 파티션 → 기사 단위 순서 보장)
    value : {
      "schema_version": 1, "message_type": "news_article",
      "article_id": sha256(url) 16진수 64자,     # 기사 식별값
      "url": 정규화 URL, "title": 제목, "content": 본문 또는 요약,
      "source": 수집원 이름, "writer": 기자(없으면 "미상"),
      "source_category": 수집원이 준 분야 또는 null,
      "published_at": "YYYY-MM-DDTHH:MM:SSZ" 또는 null,   # UTC
      "collected_at": "YYYY-MM-DDTHH:MM:SSZ"              # UTC, 필수
    }
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone

from .rss import Article

SCHEMA_VERSION = 1
MESSAGE_TYPE = "news_article"
UNCLASSIFIED = "미분류"
_ISO_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$")


def iso_utc(value: datetime | None) -> str | None:
    """UTC ISO 8601 문자열(끝에 Z). 시간대 없는 값은 UTC로 본다(1회차 정책과 동일)."""
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    value = value.astimezone(timezone.utc)
    spec = "microseconds" if value.microsecond else "seconds"
    return value.isoformat(timespec=spec).replace("+00:00", "Z")


def article_id_for(url: str) -> str:
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def article_to_message(article: Article) -> dict:
    category = (article.category or "").strip()
    return {
        "schema_version": SCHEMA_VERSION,
        "message_type": MESSAGE_TYPE,
        "article_id": article_id_for(article.url),
        "url": article.url,
        "title": article.title,
        "content": article.content,
        "source": article.source,
        "writer": article.writer,
        "source_category": category if category and category != UNCLASSIFIED else None,
        "published_at": iso_utc(article.published_at),
        "collected_at": iso_utc(article.collected_at),
    }


def check_message(message: dict) -> None:
    """전송 전 자체 점검: 계약을 어긴 메시지를 토픽에 올리지 않는다."""
    for name in ("article_id", "url", "title", "content", "source", "collected_at"):
        value = message.get(name)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"필수 필드 누락: {name}")
    if message.get("schema_version") != SCHEMA_VERSION:
        raise ValueError("schema_version 불일치")
    if message["article_id"] != article_id_for(message["url"]):
        raise ValueError("article_id 가 url 과 일치하지 않음")
    for name in ("published_at", "collected_at"):
        value = message.get(name)
        if value is not None and not _ISO_UTC_RE.match(value):
            raise ValueError(f"시각 형식 오류: {name}={value!r}")


def encode_key(message: dict) -> bytes:
    return message["url"].encode("utf-8")


def encode_value(message: dict) -> bytes:
    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
