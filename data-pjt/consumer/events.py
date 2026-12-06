"""사용자 행동 이벤트 검증 (F706, 선택).

뉴스 기사와 성격이 다른 데이터이므로 토픽(user-events)·필수 필드·식별 기준(event_id)·
저장 위치(user_event 테이블)를 따로 둔다. 오류는 같은 stream_error 테이블에 topic 으로 구분해 남긴다.
"""
from __future__ import annotations

import json
import re

from .flink_state import (SCHEMA_VERSION, StreamError, article_id_for, check_url,
                          parse_iso8601, to_iso_utc)

EVENT_REQUIRED_FIELDS = ("schema_version", "event_id", "user_id", "event_type", "occurred_at")
MAX_PROPERTIES_BYTES = 4096
_ID_RE = re.compile(r"[A-Za-z0-9._:\-]{1,64}")

__all__ = ["EVENT_REQUIRED_FIELDS", "SCHEMA_VERSION", "validate_event"]


def validate_event(obj: dict, domain: dict) -> dict:
    """공통 이벤트 JSON의 값을 검증해 저장용 표준 형태로 돌려준다."""
    problems: list[tuple[str, str]] = []

    def identifier(name: str, code: str) -> str | None:
        value = obj.get(name)
        if not isinstance(value, str) or not _ID_RE.fullmatch(value):
            problems.append((code, f"{name}: 영문·숫자·._:- 로 된 1~64자 문자열이 아님"))
            return None
        return value

    event_id = identifier("event_id", "INVALID_EVENT_ID")
    user_id = identifier("user_id", "INVALID_USER_ID")

    event_type = obj.get("event_type")
    allowed = list(domain.get("event_types", []))
    if not isinstance(event_type, str) or event_type not in allowed:
        problems.append(("INVALID_EVENT_TYPE",
                         f"event_type: {event_type!r} (허용: {', '.join(allowed)})"))
        event_type = None

    occurred_at = None
    try:
        occurred_at = parse_iso8601(obj.get("occurred_at"))
    except ValueError as exc:
        problems.append(("INVALID_OCCURRED_AT", f"occurred_at: {exc}"))

    article_url = article_id = None
    raw_url = obj.get("article_url")
    if raw_url is None:
        if event_type is not None and event_type not in domain.get("article_optional_types", []):
            problems.append(("MISSING_ARTICLE_URL", f"article_url: {event_type} 이벤트에 필요함"))
    else:
        try:
            article_url = check_url(raw_url)
            article_id = article_id_for(article_url)
        except ValueError as exc:
            problems.append(("INVALID_ARTICLE_URL", f"article_url: {exc}"))
    given_id = obj.get("article_id")
    if given_id is not None and article_id is not None and given_id != article_id:
        problems.append(("ARTICLE_ID_MISMATCH", "article_id: article_url의 sha256과 일치하지 않음"))

    properties = obj.get("properties")
    if properties is None:
        properties = {}
    if not isinstance(properties, dict):
        problems.append(("INVALID_PROPERTIES", "properties: JSON 객체가 아님"))
        properties = {}
    elif len(json.dumps(properties, ensure_ascii=False).encode("utf-8")) > MAX_PROPERTIES_BYTES:
        problems.append(("INVALID_PROPERTIES", f"properties: {MAX_PROPERTIES_BYTES}바이트 초과"))

    if problems:
        raise StreamError("validate", problems[0][0], "; ".join(msg for _, msg in problems))
    return {
        "event_id": event_id,
        "user_id": user_id,
        "event_type": event_type,
        "article_id": article_id,
        "article_url": article_url,
        "occurred_at": to_iso_utc(occurred_at),
        "properties": properties,
    }
