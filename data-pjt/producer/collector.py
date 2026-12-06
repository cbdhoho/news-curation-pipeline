"""뉴스 수집 엔트리포인트: python -m producer.collector [--once]."""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Callable

from .config import ROOT, FeedSource, load_env_file, load_feeds, positive_int
from .repository import ensure_schema, get_connection, save_article, save_run
from .rss import ArticleError, fetch_rss, normalize_entry, parse_feed

LOG = logging.getLogger("news_collector")


def setup_logging() -> None:
    log_dir = ROOT / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    level = getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout),
                  RotatingFileHandler(log_dir / "news_collector.log", maxBytes=5_000_000,
                                      backupCount=3, encoding="utf-8")],
    )


def _empty_result(source: FeedSource) -> dict:
    return {
        "source": source.name, "feed_url": source.url,
        "started_at": datetime.now(timezone.utc),
        "finished_at": datetime.now(timezone.utc),
        "fetched_count": 0, "inserted_count": 0, "updated_count": 0,
        "unchanged_count": 0, "skipped_count": 0, "failed_count": 0,
        "status": "success", "error_message": None,
    }


def collect_source(conn, source: FeedSource, fetch: Callable[[FeedSource], bytes]) -> dict:
    """한 수집원의 기사 저장 + 오류를 개별 savepoint로 격리해 정상 기사는 계속 저장."""
    result = _empty_result(source)
    try:
        payload = fetch(source)
        entries = parse_feed(payload)
        result["fetched_count"] = len(entries)
        collected_at = datetime.now(timezone.utc)
        with conn.cursor() as cursor:
            for idx, entry in enumerate(entries, start=1):
                try:
                    article = normalize_entry(entry, source.name, collected_at)
                except ArticleError as exc:
                    result["skipped_count"] += 1
                    LOG.warning("항목 건너뜀 source=%s item=%d reason=%s", source.name, idx, exc)
                    continue
                except Exception as exc:
                    result["skipped_count"] += 1
                    LOG.warning("항목 정제 실패 source=%s item=%d reason=%s", source.name, idx, exc)
                    continue
                try:
                    cursor.execute("SAVEPOINT article_sp")
                    state = save_article(cursor, article)
                    cursor.execute("RELEASE SAVEPOINT article_sp")
                    result[f"{state}_count"] += 1
                except Exception as exc:
                    try:
                        cursor.execute("ROLLBACK TO SAVEPOINT article_sp")
                        cursor.execute("RELEASE SAVEPOINT article_sp")
                    except Exception:
                        raise  # DB 연결 자체가 끊긴 경우 기록 후 상위로 전달.
                    result["failed_count"] += 1
                    LOG.exception("DB 저장 실패 source=%s item=%d url=%s: %s",
                                  source.name, idx, article.url, exc)
    except Exception as exc:
        result["status"] = "failed"
        result["error_message"] = f"{type(exc).__name__}: {exc}"[:2000]
        LOG.exception("수집원 처리 실패 source=%s url=%s", source.name, source.url)
    else:
        if result["failed_count"] or result["skipped_count"]:
            result["status"] = "partial"
    result["finished_at"] = datetime.now(timezone.utc)
    # 동일 소스 한 회차의 article 트랜잭션과 실행 로그를 한 번에 커밋.
    with conn:
        with conn.cursor() as cursor:
            save_run(cursor, result)
    LOG.info("수집 결과 %s", json.dumps({key: val for key, val in result.items()
                                         if key not in {"started_at", "finished_at"}},
                                        ensure_ascii=False))
    return result


def run_cycle(sources: list[FeedSource], timeout: int, retries: int,
              fixture_file: Path | None = None) -> bool:
    try:
        conn = get_connection()
    except Exception:
        LOG.exception("PostgreSQL 연결 실패: 설정/DB 실행 상태를 확인하세요")
        return False
    try:
        ensure_schema(conn)
        LOG.debug("PostgreSQL 스키마 확인 완료")
        good = True
        for source in sources:
            try:
                if fixture_file is not None:
                    fetch = lambda _source: fixture_file.read_bytes()
                else:
                    fetch = lambda s: fetch_rss(s.url, timeout=timeout, retries=retries)
                result = collect_source(conn, source, fetch)
                if result["status"] == "failed" or result["failed_count"]:
                    good = False
            except Exception:
                LOG.exception("DB 수집 이력 저장/트랜잭션 실패 source=%s", source.name)
                try:
                    conn.rollback()
                except Exception:
                    pass
                good = False
        return good
    except Exception:
        LOG.exception("스키마 초기화 또는 전체 수집 실패")
        return False
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="RSS 수집·정제·PostgreSQL 저장 (F601~F606)")
    parser.add_argument("--once", action="store_true", help="한 번만 수집하고 종료")
    parser.add_argument("--max-cycles", type=int, default=0,
                        help="지정된 회차만 수집 후 종료 (0이면 지속 반복)")
    parser.add_argument("--interval", type=int, default=None, help="반복 주기(초), 기본 .env")
    parser.add_argument("--feed-file", type=Path, help="네트워크 대신 로컬 RSS XML로 검증")
    parser.add_argument("--source", default="오프라인 검증", help="--feed-file 검증용 수집원 이름")
    args = parser.parse_args(argv)
    load_env_file()
    setup_logging()
    try:
        interval = args.interval or positive_int("COLLECT_INTERVAL_SECONDS", 300)
        timeout = positive_int("REQUEST_TIMEOUT_SECONDS", 15)
        retries = positive_int("HTTP_RETRIES", 2, minimum=0)
        if args.max_cycles < 0 or interval < 1:
            raise ValueError("max-cycles 은 0 이상, interval 은 1 이상이어야 합니다")
        if args.feed_file is not None:
            if not args.feed_file.is_file():
                raise FileNotFoundError(args.feed_file)
            sources = [FeedSource(args.source, f"file://{args.feed_file.resolve()}")]
        else:
            sources = load_feeds()
    except (ValueError, OSError, KeyError, json.JSONDecodeError) as exc:
        LOG.error("설정 오류: %s", exc)
        return 2
    LOG.info("뉴스 수집 시작 sources=%s interval=%ss once=%s",
             [s.name for s in sources], interval, args.once)
    cycles = 0
    all_success = True
    try:
        while True:
            started = time.monotonic()
            success = run_cycle(sources, timeout=timeout, retries=retries,
                                fixture_file=args.feed_file)
            all_success = all_success and success
            cycles += 1
            if args.once or (args.max_cycles and cycles >= args.max_cycles):
                break
            delay = max(0, interval - (time.monotonic() - started))
            LOG.info("다음 수집까지 %.1f초 대기 (회차=%d)", delay, cycles)
            time.sleep(delay)
    except KeyboardInterrupt:
        LOG.info("사용자 요청으로 반복 수집 종료")
        return 0
    return 0 if all_success else 1


if __name__ == "__main__":
    raise SystemExit(main())
