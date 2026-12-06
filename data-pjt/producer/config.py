"""공통 설정: .env 및 수집원 목록을 검증해 로드한다 (외부 라이브러리 불필요)."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]


def load_env_file(path: Path | None = None) -> None:
    """환경변수가 이미 있으면 우선 사용. KEY=VALUE 형식의 로컬 설정만 지원."""
    path = path or ROOT / ".env"
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
            value = value[1:-1]
        if key:
            os.environ.setdefault(key, value)


@dataclass(frozen=True)
class FeedSource:
    name: str
    url: str


def load_feeds(path: str | Path | None = None) -> list[FeedSource]:
    raw_path = Path(path or os.getenv("FEEDS_FILE", "config/feeds.json"))
    config_path = raw_path if raw_path.is_absolute() else ROOT / raw_path
    payload = json.loads(config_path.read_text(encoding="utf-8-sig"))
    if not isinstance(payload, list) or not payload:
        raise ValueError(f"수집원 설정은 비어 있지 않은 JSON 배열이어야 합니다: {config_path}")
    sources, seen_names, seen_urls = [], set(), set()
    for item in payload:
        if not isinstance(item, dict):
            raise ValueError("각 수집원은 name/url 을 가진 JSON 객체여야 합니다")
        name, url = str(item.get("name", "")).strip(), str(item.get("url", "")).strip()
        parsed = urlsplit(url)
        if not name or parsed.scheme not in {"https", "http"} or not parsed.netloc:
            raise ValueError(f"잘못된 뉴스 수집원: {item!r}")
        if name in seen_names or url in seen_urls:
            raise ValueError(f"뉴스 수집원 이름 또는 URL 중복: {name} / {url}")
        seen_names.add(name)
        seen_urls.add(url)
        sources.append(FeedSource(name=name, url=url))
    return sources


def positive_int(name: str, default: int, minimum: int = 1) -> int:
    value = int(os.getenv(name, str(default)))
    if value < minimum:
        raise ValueError(f"{name} 은(는) {minimum} 이상의 정수여야 합니다")
    return value
