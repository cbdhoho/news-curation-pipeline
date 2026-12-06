"""공통 기사 필드 검증과 URL별 상태 처리 (F702·F703).

이 모듈은 PyFlink에 의존하지 않는 순수 로직이다. Flink 연산자(flink_job.py)는
여기의 함수를 호출만 하므로, Flink·Kafka 없이도 단위 테스트로 규칙을 검증할 수 있다.

처리 단계와 오류 구분
- parse    : JSON 파싱 실패, 최상위가 객체가 아님, 필수 키 누락, 지원하지 않는 schema_version
- validate : 값의 누락·자료형·형식 오류 (URL, 식별값, 제목, 본문, 출처, 발행·수집 시각)
- process  : 가공 중 예기치 못한 오류
- sink     : DB가 받아들이지 못한 메시지
"""
from __future__ import annotations

import hashlib
import html
import json
import re
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Sequence
from urllib.parse import urlsplit

SCHEMA_VERSION = 1
NEWS_REQUIRED_FIELDS = ("schema_version", "article_id", "url", "title", "content",
                        "source", "published_at", "collected_at")
DEFAULT_WRITER = "미상"
MAX_TITLE_CHARS = 500
MAX_CONTENT_CHARS = 100_000
MAX_SOURCE_CHARS = 100
MAX_URL_CHARS = 2048
MAX_RAW_PAYLOAD_CHARS = 8000
MAX_ERROR_MESSAGE_CHARS = 1000
FUTURE_TOLERANCE = timedelta(days=1)

# 상태 처리 결과
ACTION_NEW = "new"                # 처음 보는 URL → 가공 후 INSERT
ACTION_CHANGED = "changed"        # 같은 URL의 내용이 바뀜 → 다시 가공 후 UPDATE
ACTION_RETRY = "retry"            # 내용은 같지만 이전 가공이 기본값(fallback) → 재가공
ACTION_UNCHANGED = "unchanged"    # 내용 동일·가공 완료 → 확인 시각만 갱신
ACTION_STALE = "stale"            # 이미 처리한 것보다 먼저 수집된 다른 내용 → 가공·저장하지 않음

STATUS_GMS = "gms"
STATUS_FALLBACK = "fallback"


class StreamError(Exception):
    """메시지 한 건을 처리하지 못한 이유. 전체 처리를 멈추지 않고 따로 기록한다."""

    def __init__(self, stage: str, code: str, message: str):
        super().__init__(f"[{stage}:{code}] {message}")
        self.stage = stage
        self.code = code
        self.message = message


# --------------------------------------------------------------------------- 정제

_SCRIPT_RE = re.compile(r"<(script|style)\b[^>]*>.*?</\1\s*>", re.IGNORECASE | re.DOTALL)
_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
_TAG_RE = re.compile(r"</?[A-Za-z][^<>]*>")
_CONTROL_RE = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\x7f​-‏  ﻿]")


def compile_patterns(patterns: Iterable[str] | None) -> tuple[re.Pattern, ...]:
    """도메인 설정의 상용구(저작권 문구·기자 이메일 등) 정규식을 컴파일한다."""
    return tuple(re.compile(pattern, re.IGNORECASE) for pattern in (patterns or ()))


def clean_text(value: str, boilerplate: Sequence[re.Pattern] = ()) -> str:
    """HTML 엔티티·태그·제어문자·상용구를 제거하고 공백을 하나로 줄인다."""
    text = value
    for _ in range(2):  # 이중으로 엔티티 인코딩된 본문까지 푼다
        decoded = html.unescape(text)
        if decoded == text:
            break
        text = decoded
    text = _SCRIPT_RE.sub(" ", text)
    text = _COMMENT_RE.sub(" ", text)
    text = _TAG_RE.sub(" ", text)
    for pattern in boilerplate:
        text = pattern.sub(" ", text)
    text = unicodedata.normalize("NFC", text)
    text = _CONTROL_RE.sub("", text)
    return " ".join(text.split())


# --------------------------------------------------------------------------- 시각

_ISO_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:[.,](\d{1,9}))?"
    r"(Z|z|[+-]\d{2}:?\d{2})$")


def parse_iso8601(value: Any) -> datetime:
    """시간대가 명시된 ISO 8601 문자열만 허용하고 UTC datetime으로 돌려준다."""
    if not isinstance(value, str):
        raise ValueError("문자열이 아님")
    match = _ISO_RE.match(value.strip())
    if not match:
        raise ValueError("ISO 8601(예: 2026-11-13T01:25:48Z) 형식이 아니거나 시간대가 없음")
    year, month, day, hour, minute, second, fraction, zone = match.groups()
    micro = int((fraction or "0")[:6].ljust(6, "0"))
    if zone in ("Z", "z"):
        tz = timezone.utc
    else:
        digits = zone[1:].replace(":", "")
        offset = timedelta(hours=int(digits[:2]), minutes=int(digits[2:]))
        tz = timezone(-offset if zone[0] == "-" else offset)
    try:
        parsed = datetime(int(year), int(month), int(day), int(hour), int(minute),
                          int(second), micro, tzinfo=tz)
    except ValueError as exc:
        raise ValueError(f"존재하지 않는 날짜·시각 ({exc})") from exc
    return parsed.astimezone(timezone.utc)


def to_iso_utc(value: datetime) -> str:
    """UTC 기준 ISO 8601 문자열 (끝에 Z). Kafka 메시지와 연산자 사이 전달 형식."""
    value = value.astimezone(timezone.utc)
    spec = "microseconds" if value.microsecond else "seconds"
    return value.isoformat(timespec=spec).replace("+00:00", "Z")


# --------------------------------------------------------------------------- 오류 기록

def error_record(topic: str, stage: str, code: str, message: str, raw: Any) -> dict:
    """stream_error 테이블에 저장할 한 건. 원문은 해시와 앞부분만 보관한다."""
    raw_text = raw if isinstance(raw, str) else json.dumps(raw, ensure_ascii=False, default=str)
    digest = hashlib.sha256(raw_text.encode("utf-8", errors="replace")).hexdigest()
    return {
        "topic": topic,
        "stage": stage,
        "error_code": code,
        "error_message": message[:MAX_ERROR_MESSAGE_CHARS],
        "payload_hash": digest,
        "raw_payload": raw_text[:MAX_RAW_PAYLOAD_CHARS].replace("\x00", ""),
    }


# --------------------------------------------------------------------------- 1단계: 파싱·기본 구조

def _reject_constant(name: str):
    raise ValueError(f"JSON 표준이 아닌 값: {name}")


def parse_message(raw: Any, required: Sequence[str] = NEWS_REQUIRED_FIELDS) -> dict:
    """Kafka 메시지 원문을 JSON 객체로 바꾸고 기본 구조(필수 키·버전)를 확인한다."""
    text = raw if isinstance(raw, str) else str(raw)
    text = text.lstrip("﻿").strip()
    if not text:
        raise StreamError("parse", "EMPTY_MESSAGE", "빈 메시지")
    try:
        obj = json.loads(text, parse_constant=_reject_constant)
    except (ValueError, RecursionError) as exc:
        raise StreamError("parse", "JSON_PARSE_ERROR", f"JSON 파싱 실패: {exc}") from exc
    if not isinstance(obj, dict):
        raise StreamError("parse", "NOT_JSON_OBJECT",
                          f"최상위가 JSON 객체가 아님: {type(obj).__name__}")
    missing = [name for name in required if name not in obj]
    if missing:
        raise StreamError("parse", "MISSING_FIELD", "필수 키 누락: " + ", ".join(missing))
    version = obj.get("schema_version")
    if type(version) is not int or version != SCHEMA_VERSION:
        raise StreamError("parse", "UNSUPPORTED_SCHEMA_VERSION",
                          f"지원하지 않는 schema_version: {version!r} (지원: {SCHEMA_VERSION})")
    return obj


# --------------------------------------------------------------------------- 2단계: 필드 검증·정제

def article_id_for(url: str) -> str:
    """기사 식별값: 정규화된 URL의 sha256 (Producer와 같은 규칙)."""
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def check_url(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("문자열이 아님")
    url = value.strip()
    if (not url or len(url) > MAX_URL_CHARS
            or any(ch.isspace() or not ch.isprintable() for ch in url)):
        raise ValueError("비어 있거나 공백·제어문자가 포함됐거나 너무 김")
    try:
        parts = urlsplit(url)
        host = parts.hostname
    except ValueError as exc:
        raise ValueError(f"URL 해석 실패 ({exc})") from exc
    if parts.scheme not in ("http", "https") or not host:
        raise ValueError("http(s) 절대 URL이 아님")
    if parts.fragment:
        raise ValueError("fragment(#...)가 제거되지 않음")
    return url


def compute_content_hash(title: str, content: str, writer: str,
                         source_category: str | None, published_at: str | None) -> str:
    """변경 감지용 해시. 수집 시각·수집원은 넣지 않아 재수집만으로는 값이 바뀌지 않는다."""
    payload = json.dumps([title, content, writer, source_category or "", published_at or ""],
                         ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def validate_article(obj: dict, boilerplate: Sequence[re.Pattern] = ()) -> dict:
    """공통 뉴스 JSON의 값을 검증·정제해 저장용 표준 형태로 돌려준다.

    한 메시지에서 발견한 문제를 모두 모아 한 번에 보고한다(첫 문제의 코드가 대표 코드).
    """
    problems: list[tuple[str, str]] = []

    def text(name: str, *, required: bool, max_chars: int | None = None,
             patterns: Sequence[re.Pattern] = ()) -> str | None:
        value = obj.get(name)
        if value is None:
            if required:
                problems.append(("MISSING_VALUE", f"{name}: 값이 null"))
            return None
        if not isinstance(value, str):
            problems.append(("INVALID_TYPE", f"{name}: 문자열이 아님 ({type(value).__name__})"))
            return None
        cleaned = clean_text(value, patterns)
        if not cleaned:
            if required:
                problems.append(("EMPTY_FIELD", f"{name}: 정제 후 내용이 비어 있음"))
            return None
        if max_chars is not None and len(cleaned) > max_chars:
            problems.append(("FIELD_TOO_LONG", f"{name}: {len(cleaned)}자 > 최대 {max_chars}자"))
            return None
        return cleaned

    url = None
    try:
        url = check_url(obj.get("url"))
    except ValueError as exc:
        problems.append(("INVALID_URL", f"url: {exc}"))

    article_id = obj.get("article_id")
    if not isinstance(article_id, str) or not re.fullmatch(r"[0-9a-f]{64}", article_id):
        problems.append(("INVALID_ARTICLE_ID", "article_id: sha256 16진수 64자가 아님"))
    elif url is not None and article_id != article_id_for(url):
        problems.append(("ARTICLE_ID_MISMATCH", "article_id: url의 sha256과 일치하지 않음"))

    title = text("title", required=True, max_chars=MAX_TITLE_CHARS)
    content = text("content", required=True, max_chars=MAX_CONTENT_CHARS, patterns=boilerplate)
    source = text("source", required=True, max_chars=MAX_SOURCE_CHARS)
    writer = (text("writer", required=False) or DEFAULT_WRITER)[:255]
    source_category = text("source_category", required=False)
    if source_category:
        source_category = source_category[:50]

    collected_at = None
    try:
        collected_at = parse_iso8601(obj.get("collected_at"))
    except ValueError as exc:
        problems.append(("INVALID_COLLECTED_AT", f"collected_at: {exc}"))

    published_at = None
    if obj.get("published_at") is not None:  # null은 '발행 시각 미상'으로 허용
        try:
            published_at = parse_iso8601(obj.get("published_at"))
        except ValueError as exc:
            problems.append(("INVALID_PUBLISHED_AT", f"published_at: {exc}"))
        else:
            if collected_at is not None and published_at > collected_at + FUTURE_TOLERANCE:
                problems.append(("INVALID_PUBLISHED_AT",
                                 "published_at: 수집 시각보다 하루 넘게 미래"))

    if problems:
        raise StreamError("validate", problems[0][0], "; ".join(msg for _, msg in problems))

    published_iso = to_iso_utc(published_at) if published_at else None
    return {
        "article_id": article_id,
        "url": url,
        "title": title,
        "content": content,
        "source": source,
        "writer": writer,
        "source_category": source_category,
        "published_at": published_iso,
        "collected_at": to_iso_utc(collected_at),
        "content_hash": compute_content_hash(title, content, writer, source_category, published_iso),
    }


# --------------------------------------------------------------------------- URL별 상태

@dataclass(frozen=True)
class UrlState:
    """URL 하나에 대해 Flink keyed state에 보관하는 값 (DB의 같은 컬럼과 대응)."""
    content_hash: str
    enrich_status: str
    enrich_attempts: int
    last_seen_at: str | None = None   # 지금까지 처리한 메시지 중 가장 늦은 수집 시각 (UTC ISO)

    def dumps(self) -> str:
        return json.dumps({"h": self.content_hash, "s": self.enrich_status,
                           "a": self.enrich_attempts, "t": self.last_seen_at},
                          separators=(",", ":"))

    @classmethod
    def loads(cls, value: str | None) -> "UrlState | None":
        if not value:
            return None
        try:
            data = json.loads(value)
            return cls(str(data["h"]), str(data["s"]), int(data["a"]), data.get("t"))
        except (ValueError, KeyError, TypeError, AttributeError):
            return None  # 읽을 수 없는 상태는 없는 것으로 보고 다시 가공한다


def later(previous: str | None, current: str) -> str:
    """두 수집 시각(UTC ISO) 중 늦은 쪽."""
    if not previous:
        return current
    try:
        return previous if parse_iso8601(previous) >= parse_iso8601(current) else current
    except ValueError:
        return current


def decide_action(state: UrlState | None, content_hash: str, collected_at: str | None = None, *,
                  gms_enabled: bool, max_attempts: int) -> str:
    """같은 URL이 다시 들어왔을 때 무엇을 할지 정한다 (중복 방지·갱신·재시도 기준).

    - 상태 없음            → new
    - 내용 해시가 다름     → changed (가공 시도 횟수는 0부터 다시 센다)
                             단, 이미 처리한 것보다 먼저 수집된 메시지면 stale (순서 역전·재처리)
    - 내용 동일, 이전 가공이 기본값이고 GMS 사용 가능, 시도 횟수 여유 있음 → retry
    - 그 외                → unchanged (GMS를 다시 부르지 않는다)
    """
    if state is None:
        return ACTION_NEW
    if state.content_hash != content_hash:
        if collected_at and state.last_seen_at:
            try:
                if parse_iso8601(collected_at) < parse_iso8601(state.last_seen_at):
                    return ACTION_STALE
            except ValueError:
                pass
        return ACTION_CHANGED
    if (state.enrich_status != STATUS_GMS and gms_enabled
            and state.enrich_attempts < max_attempts):
        return ACTION_RETRY
    return ACTION_UNCHANGED


def previous_attempts(state: UrlState | None, action: str) -> int:
    """이번 가공 전까지 같은 내용에 대해 GMS를 시도한 횟수."""
    return state.enrich_attempts if (state is not None and action == ACTION_RETRY) else 0
