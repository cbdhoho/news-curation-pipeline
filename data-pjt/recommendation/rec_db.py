"""PostgreSQL 연결과 공통 유틸."""
from __future__ import annotations

from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
from psycopg2 import sql

import rec_config as cfg


def connect():
    """설정(rec_config)대로 연결하고 세션 시간대·search_path를 맞춘다."""
    conn = psycopg2.connect(**cfg.db_connect_kwargs())
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE %s", (cfg.DB_TIMEZONE,))
        if cfg.DB_SEARCH_PATH:
            schemas = [s.strip() for s in cfg.DB_SEARCH_PATH.split(",") if s.strip()]
            cur.execute(
                sql.SQL("SET search_path TO {}").format(
                    sql.SQL(", ").join(sql.Identifier(s) for s in schemas)
                )
            )
    conn.commit()
    return conn


def dict_cursor(conn):
    return conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)


def parse_as_of(value: str | None) -> datetime:
    """평가 시각 문자열을 시간대가 있는 datetime으로 바꾼다.

    - 비어 있으면 현재 시각을 분 단위로 자른 값 (같은 분 안에 재실행하면 같은 평가 시각)
    - 시간대가 없으면 REC_TIMEZONE(없으면 BATCH_TIMEZONE, 기본 Asia/Seoul)으로 해석
    - Airflow가 넘기는 "2026-12-04T00:00:00+00:00" 형식도 처리
    """
    from zoneinfo import ZoneInfo

    tz = ZoneInfo(cfg.DB_TIMEZONE)
    if not value or value.strip() in ("", "None"):
        return datetime.now(tz).replace(second=0, microsecond=0)
    text = value.strip().replace("Z", "+00:00")
    if " " in text and "T" not in text:
        text = text.replace(" ", "T", 1)
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=tz)
    return parsed.replace(microsecond=0)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def display_width(text: str) -> int:
    """터미널 표시 폭 (한글 등 전각 문자는 2칸)."""
    import unicodedata

    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in str(text))


def short_id(article_id, length: int = 12) -> str:
    """화면 표시용 짧은 기사 ID (sha256 64자 → 앞 12자, git 짧은 해시처럼). 숫자 ID는 그대로."""
    text = str(article_id)
    return text if len(text) <= length + 4 else text[:length]


def pad(text, width: int, right: bool = False) -> str:
    text = str(text)
    space = " " * max(0, width - display_width(text))
    return space + text if right else text + space
