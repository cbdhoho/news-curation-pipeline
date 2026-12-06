"""Kafka Producer 진입점 (F701): RSS 수집 → 공통 JSON → Kafka 토픽.

    python -m producer.kafka_producer --once                 # 설정된 수집원을 한 번 전송
    python -m producer.kafka_producer                        # COLLECT_INTERVAL_SECONDS 주기로 반복
    python -m producer.kafka_producer --once --dry-run       # 브로커 없이 메시지만 출력
    python -m producer.kafka_producer --once --feed-file tests/fixtures/sample_feed.xml
    python -m producer.kafka_producer --raw-file tests/fixtures/bad_messages.txt   # 오류 상황 검증용

수집·전달만 담당한다. 검증·가공·저장은 Flink Consumer(consumer/)의 역할이므로 DB에 접속하지 않는다.
"""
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
from .kafka_io import JsonLinesSink, KafkaSink, news_topic
from .messages import article_to_message, check_message, encode_key, encode_value
from .rss import ArticleError, fetch_rss, normalize_entry, parse_feed

LOG = logging.getLogger("news_producer")


def setup_logging(to_stderr: bool = False) -> None:
    log_dir = ROOT / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    level = getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)s %(message)s",
        handlers=[logging.StreamHandler(sys.stderr if to_stderr else sys.stdout),
                  RotatingFileHandler(log_dir / "news_producer.log", maxBytes=5_000_000,
                                      backupCount=3, encoding="utf-8")],
    )
    logging.getLogger("kafka").setLevel(logging.WARNING)  # 클라이언트 내부 로그는 경고 이상만


def publish_source(sink, topic: str, source: FeedSource,
                   fetch: Callable[[FeedSource], bytes]) -> dict:
    """수집원 하나를 읽어 공통 JSON으로 전송한다. 항목 단위 오류는 건너뛰고 계속한다."""
    result = {"source": source.name, "feed_url": source.url, "topic": topic,
              "fetched_count": 0, "sent_count": 0, "skipped_count": 0, "failed_count": 0,
              "status": "success", "error_message": None}
    try:
        entries = parse_feed(fetch(source))
        result["fetched_count"] = len(entries)
        collected_at = datetime.now(timezone.utc).replace(microsecond=0)
        handles = []
        for index, entry in enumerate(entries, start=1):
            try:
                message = article_to_message(normalize_entry(entry, source.name, collected_at))
                check_message(message)
            except (ArticleError, ValueError) as exc:
                result["skipped_count"] += 1
                LOG.warning("항목 건너뜀 source=%s item=%d reason=%s", source.name, index, exc)
                continue
            try:
                handles.append(sink.send(topic, encode_key(message), encode_value(message)))
            except Exception as exc:
                result["failed_count"] += 1
                LOG.error("전송 요청 실패 source=%s url=%s: %s", source.name, message["url"], exc)
        delivered, errors = sink.finish(handles)
        result["sent_count"] = delivered
        result["failed_count"] += len(errors)
        for error in errors[:5]:
            LOG.error("브로커 기록 실패 source=%s: %s", source.name, error)
    except Exception as exc:
        result["status"] = "failed"
        result["error_message"] = f"{type(exc).__name__}: {exc}"[:2000]
        LOG.exception("수집원 처리 실패 source=%s url=%s", source.name, source.url)
    else:
        if result["failed_count"]:
            result["status"] = "failed" if result["sent_count"] == 0 else "partial"
        elif result["skipped_count"]:
            result["status"] = "partial"
    LOG.info("전송 결과 %s", json.dumps(result, ensure_ascii=False))
    return result


def publish_raw(sink, topic: str, path: Path) -> dict:
    """검증용: 파일의 각 줄을 가공 없이 그대로 전송한다 (깨진 JSON 등 오류 상황 재현)."""
    lines = [line for line in path.read_text(encoding="utf-8-sig").splitlines() if line.strip()]
    handles = [sink.send(topic, None, line.encode("utf-8")) for line in lines]
    delivered, errors = sink.finish(handles)
    result = {"raw_file": str(path), "topic": topic, "sent_count": delivered,
              "failed_count": len(errors), "status": "success" if not errors else "failed"}
    LOG.info("원문 전송 결과 %s", json.dumps(result, ensure_ascii=False))
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="RSS 수집 → 공통 JSON → Kafka 전송 (F701)")
    parser.add_argument("--once", action="store_true", help="한 번만 전송하고 종료")
    parser.add_argument("--max-cycles", type=int, default=0, help="지정한 회차만 전송 후 종료 (0=계속)")
    parser.add_argument("--interval", type=int, default=None, help="반복 주기(초), 기본 .env")
    parser.add_argument("--topic", default=None, help="대상 토픽 (기본 KAFKA_NEWS_TOPIC)")
    parser.add_argument("--feed-file", type=Path, help="네트워크 대신 로컬 RSS XML을 전송")
    parser.add_argument("--source", default="오프라인 검증", help="--feed-file 의 수집원 이름")
    parser.add_argument("--raw-file", type=Path, help="파일의 각 줄을 그대로 전송 (오류 상황 검증용)")
    parser.add_argument("--dry-run", action="store_true", help="브로커에 보내지 않고 메시지를 출력")
    parser.add_argument("--output-file", type=Path, help="브로커 대신 JSON Lines 파일에 추가 저장")
    args = parser.parse_args(argv)
    load_env_file()
    setup_logging(to_stderr=args.dry_run)  # dry-run 의 표준 출력에는 메시지만 남긴다
    topic = args.topic or news_topic()
    try:
        interval = args.interval or positive_int("COLLECT_INTERVAL_SECONDS", 300)
        timeout = positive_int("REQUEST_TIMEOUT_SECONDS", 15)
        retries = positive_int("HTTP_RETRIES", 2, minimum=0)
        if args.max_cycles < 0 or interval < 1:
            raise ValueError("max-cycles 은 0 이상, interval 은 1 이상이어야 합니다")
        for path in (args.feed_file, args.raw_file):
            if path is not None and not path.is_file():
                raise FileNotFoundError(path)
        if args.feed_file is not None:
            sources = [FeedSource(args.source, f"file://{args.feed_file.resolve()}")]
        elif args.raw_file is None:
            sources = load_feeds()
        else:
            sources = []
    except (ValueError, OSError, KeyError, json.JSONDecodeError) as exc:
        LOG.error("설정 오류: %s", exc)
        return 2

    def open_sink():
        if args.output_file is not None:
            return JsonLinesSink(args.output_file)
        if args.dry_run:
            return JsonLinesSink()
        return KafkaSink(client_id="news-producer")

    if args.raw_file is not None:
        try:
            sink = open_sink()
        except Exception as exc:
            LOG.error("Kafka 연결 실패: %s", exc)
            return 1
        try:
            return 0 if publish_raw(sink, topic, args.raw_file)["status"] == "success" else 1
        finally:
            sink.close()

    LOG.info("뉴스 전송 시작 sources=%s topic=%s interval=%ss once=%s",
             [source.name for source in sources], topic, interval, args.once)
    cycles, all_success, sink = 0, True, None
    try:
        while True:
            started = time.monotonic()
            try:
                if sink is None:
                    sink = open_sink()
                    LOG.info("전송 대상 %s", sink.target)
                for source in sources:
                    if args.feed_file is not None:
                        fetch = lambda _source: args.feed_file.read_bytes()
                    else:
                        fetch = lambda s: fetch_rss(s.url, timeout=timeout, retries=retries)
                    result = publish_source(sink, topic, source, fetch)
                    if result["status"] == "failed" or result["failed_count"]:
                        all_success = False
            except Exception as exc:  # 브로커 미기동 등: 다음 주기에 다시 연결한다
                LOG.error("Kafka 전송 불가: %s: %s", type(exc).__name__, exc)
                all_success = False
                if sink is not None:
                    sink.close()
                    sink = None
            cycles += 1
            if args.once or (args.max_cycles and cycles >= args.max_cycles):
                break
            delay = max(0, interval - (time.monotonic() - started))
            LOG.info("다음 전송까지 %.1f초 대기 (회차=%d)", delay, cycles)
            time.sleep(delay)
    except KeyboardInterrupt:
        LOG.info("사용자 요청으로 반복 전송 종료")
        return 0
    finally:
        if sink is not None:
            sink.close()
    return 0 if all_success else 1


if __name__ == "__main__":
    raise SystemExit(main())
