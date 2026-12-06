"""RSS 2.0 / Atom XML 읽기. 기사 원문이 아닌 피드가 제공하는 요약을 저장한다."""
from __future__ import annotations

import logging
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html import unescape
from html.parser import HTMLParser
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
import xml.etree.ElementTree as ET

LOGGER = logging.getLogger(__name__)
# 기사 식별에 영향 없는 흔한 추적용 파라미터는 제거한다.
TRACKING_PARAMS = {"fbclid", "gclid", "mc_cid", "mc_eid", "igshid", "ref_src"}


@dataclass(frozen=True)
class Article:
    title: str
    content: str
    writer: str
    published_at: datetime | None
    source: str
    category: str
    url: str
    collected_at: datetime


class ArticleError(ValueError):
    """수집 항목의 필수 필드가 없거나 형식이 올바르지 않음."""


class _StripHTML(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.blocked = 0

    def handle_starttag(self, tag, attrs):
        if tag in {"script", "style"}:
            self.blocked += 1
        elif tag in {"p", "div", "br", "li", "h1", "h2", "h3"} and not self.blocked:
            self.parts.append(" ")

    def handle_endtag(self, tag):
        if tag in {"script", "style"}:
            self.blocked = max(0, self.blocked - 1)
        elif tag in {"p", "div", "li"} and not self.blocked:
            self.parts.append(" ")

    def handle_data(self, data):
        if not self.blocked:
            self.parts.append(data)


def clean_text(value: str | None) -> str:
    # RSS가 HTML을 한 번 더 엔티티 인코딩해 전달하는 경우에도 태그 제거.
    value = value or ""
    for _ in range(2):
        decoded = unescape(value)
        if decoded == value:
            break
        value = decoded
    parser = _StripHTML()
    parser.feed(value)
    parser.close()
    return " ".join("".join(parser.parts).split())


def canonical_url(value: str | None) -> str:
    value = (value or "").strip()
    parsed = urlsplit(value)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        raise ArticleError("원문 URL 누락 또는 http(s) 형식 오류")
    params = parse_qsl(parsed.query, keep_blank_values=True)
    params = [(key, val) for key, val in params
              if not key.lower().startswith("utm_") and key.lower() not in TRACKING_PARAMS]
    port = f":{parsed.port}" if parsed.port else ""
    host = (parsed.hostname or "").lower()
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    if (parsed.scheme.lower(), port) in {("https", ":443"), ("http", ":80")}:
        port = ""
    netloc = f"{parsed.username}@{host}{port}" if parsed.username else f"{host}{port}"
    return urlunsplit((parsed.scheme.lower(), netloc, parsed.path or "/",
                       urlencode(params, doseq=True), ""))


def parse_date(value: str | None) -> datetime | None:
    if not value or not value.strip():
        return None
    raw = value.strip()
    try:
        dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError):
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            LOGGER.warning("날짜 해석 불가 (NULL 저장): %r", raw[:100])
            return None
    if dt.tzinfo is None:
        # 시간대 표시가 없는 소스의 날짜는 UTC로 취급하는 팀 정책.
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1].lower()


def _child_text(node: ET.Element, *tags: str) -> str:
    for name in tags:
        for element in node:
            if _local(element.tag) == name:
                text = "".join(element.itertext()).strip()
                if text:
                    return text
    return ""


def _atom_link(node: ET.Element) -> str:
    for element in node:
        if _local(element.tag) == "link":
            href = (element.get("href") or "").strip()
            if href and element.get("rel", "alternate") == "alternate":
                return href
    return _child_text(node, "link")


def parse_feed(data: bytes) -> list[ET.Element]:
    try:
        root = ET.fromstring(data)
    except ET.ParseError as exc:
        raise ValueError(f"RSS/Atom XML 파싱 실패: {exc}") from exc
    root_name = _local(root.tag)
    if root_name not in {"rss", "rdf", "rdf:rdf", "feed"}:
        raise ValueError(f"RSS/Atom 문서가 아님: root={root.tag}")
    # RSS는 channel/item, Atom은 feed/entry; RDF는 최상위 item.
    return [node for node in root.iter() if _local(node.tag) in {"item", "entry"}]


def normalize_entry(node: ET.Element, source: str, collected_at: datetime) -> Article:
    title = clean_text(_child_text(node, "title"))
    content = clean_text(_child_text(node, "description", "summary", "encoded", "content"))
    url = canonical_url(_atom_link(node))
    if not title:
        raise ArticleError(f"제목 누락: {url}")
    if not content:
        raise ArticleError(f"요약/내용 누락: {url}")
    author = clean_text(_child_text(node, "creator", "author")) or "미상"
    category = clean_text(_child_text(node, "category", "subject")) or "미분류"
    if len(author) > 255:
        author = author[:255]
    if len(category) > 50:
        category = category[:50]
    published_at = parse_date(_child_text(node, "pubdate", "published", "updated", "date"))
    return Article(title=title, content=content, writer=author,
                   published_at=published_at, source=source, category=category,
                   url=url, collected_at=collected_at)


def fetch_rss(url: str, timeout: int = 15, retries: int = 2) -> bytes:
    """HTTP 429/5xx 및 일시적 네트워크 오류만 제한 횟수 재시도."""
    request = urllib.request.Request(
        url, headers={"User-Agent": "NewsCollector/1.0 (educational RSS client)",
                      "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9"})
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                data = response.read(10 * 1024 * 1024 + 1)
                if len(data) > 10 * 1024 * 1024:
                    raise ValueError("RSS 응답이 10MB 제한을 초과했습니다")
                return data
        except urllib.error.HTTPError as exc:
            if exc.code not in {429, 500, 502, 503, 504} or attempt == retries:
                raise
            LOGGER.warning("RSS HTTP %s, %s/%s차 재시도: %s", exc.code,
                           attempt + 1, retries, url)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            if attempt == retries:
                raise
            LOGGER.warning("RSS 네트워크 오류, %s/%s차 재시도: %s", attempt + 1, retries, exc)
        time.sleep(min(2 ** attempt, 4))
    raise RuntimeError("예상치 못한 RSS 수집 종료")
