"""사용자 행동 이벤트 Producer (F706, 선택): 뉴스와 다른 토픽(user-events)으로 전송한다.

아직 웹 서비스가 없으므로 (1) 준비된 파일을 재전송하거나 (2) 임의 이벤트를 만들어 보낸다.

    python -m producer.event_producer --file tests/fixtures/sample_events.jsonl
    python -m producer.event_producer --simulate 20 --feed-file tests/fixtures/sample_feed.xml
    python -m producer.event_producer --simulate 50            # 설정된 RSS의 기사 URL을 대상으로 생성
    python -m producer.event_producer --simulate 5 --dry-run   # 브로커 없이 출력만

메시지 (schema_version 1)
    key   : user_id (같은 사용자의 이벤트는 같은 파티션 → 사용자 단위 순서 보장)
    value : {"schema_version": 1, "message_type": "user_event", "event_id": 고유 ID,
             "user_id": ..., "event_type": view|click|like|bookmark|share|search,
             "article_url": 기사 URL(search 는 null 가능), "occurred_at": UTC ISO 8601,
             "properties": {...}}
"""
from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .config import load_env_file, load_feeds, positive_int
from .kafka_io import JsonLinesSink, KafkaSink, event_topic
from .messages import iso_utc
from .rss import ArticleError, canonical_url, fetch_rss, parse_feed, _atom_link

LOG = logging.getLogger("event_producer")
SCHEMA_VERSION = 1
EVENT_WEIGHTS = {"view": 50, "click": 25, "like": 10, "bookmark": 6, "share": 4, "search": 5}
SEARCH_WORDS = ["AI", "금리", "반도체", "선거", "날씨", "축구", "election", "climate"]


def feed_urls(payload: bytes) -> list[str]:
    urls = []
    for entry in parse_feed(payload):
        try:
            urls.append(canonical_url(_atom_link(entry)))
        except ArticleError:
            continue
    return urls


def make_event(rng: random.Random, urls: list[str], users: int, now: datetime) -> dict:
    kinds, weights = zip(*EVENT_WEIGHTS.items())
    event_type = rng.choices(kinds, weights=weights, k=1)[0]
    event = {
        "schema_version": SCHEMA_VERSION,
        "message_type": "user_event",
        "event_id": uuid.UUID(int=rng.getrandbits(128), version=4).hex,
        "user_id": f"user-{rng.randint(1, users):03d}",
        "event_type": event_type,
        "article_url": None if event_type == "search" else rng.choice(urls),
        "occurred_at": iso_utc(now),
        "properties": {},
    }
    if event_type == "search":
        event["properties"] = {"query": rng.choice(SEARCH_WORDS)}
    elif event_type == "view":
        event["properties"] = {"dwell_seconds": rng.randint(3, 240),
                               "referrer": rng.choice(["home", "search", "recommend"])}
    return event


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="사용자 행동 이벤트 → Kafka 전송 (F706)")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--file", type=Path, help="JSON Lines 파일의 각 줄을 그대로 전송")
    mode.add_argument("--simulate", type=int, metavar="N", help="임의 이벤트 N건 생성")
    parser.add_argument("--feed-file", type=Path, help="이벤트 대상 기사 URL을 읽을 로컬 RSS XML")
    parser.add_argument("--url", action="append", default=[], help="이벤트 대상 기사 URL (반복 지정)")
    parser.add_argument("--users", type=int, default=5, help="가상 사용자 수")
    parser.add_argument("--seed", type=int, default=None, help="난수 시드 (재현용)")
    parser.add_argument("--topic", default=None, help="대상 토픽 (기본 KAFKA_EVENT_TOPIC)")
    parser.add_argument("--dry-run", action="store_true", help="브로커에 보내지 않고 메시지를 출력")
    args = parser.parse_args(argv)
    load_env_file()
    logging.basicConfig(level=logging.INFO, stream=sys.stderr if args.dry_run else sys.stdout,
                        format="%(asctime)s %(levelname)-7s %(name)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    topic = args.topic or event_topic()

    try:
        if args.file is not None:
            lines = [line for line in args.file.read_text(encoding="utf-8-sig").splitlines()
                     if line.strip()]
            records = [(None, line.encode("utf-8")) for line in lines]
        else:
            if args.simulate < 1 or args.users < 1:
                raise ValueError("--simulate 와 --users 는 1 이상이어야 합니다")
            urls = [canonical_url(url) for url in args.url]
            if args.feed_file is not None:
                urls += feed_urls(args.feed_file.read_bytes())
            if not urls:
                timeout = positive_int("REQUEST_TIMEOUT_SECONDS", 15)
                for source in load_feeds():
                    try:
                        urls += feed_urls(fetch_rss(source.url, timeout=timeout, retries=1))
                    except Exception as exc:
                        LOG.warning("기사 URL 수집 실패 source=%s: %s", source.name, exc)
            if not urls:
                raise ValueError("이벤트 대상 기사 URL이 없습니다 (--url 또는 --feed-file 지정)")
            rng = random.Random(args.seed)
            now = datetime.now(timezone.utc).replace(microsecond=0)
            events = [make_event(rng, urls, args.users, now) for _ in range(args.simulate)]
            records = [(event["user_id"].encode("utf-8"),
                        json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
                       for event in events]
    except (ValueError, OSError, ArticleError, json.JSONDecodeError) as exc:
        LOG.error("설정 오류: %s", exc)
        return 2

    try:
        sink = JsonLinesSink() if args.dry_run else KafkaSink(client_id="event-producer")
    except Exception as exc:
        LOG.error("Kafka 연결 실패: %s: %s", type(exc).__name__, exc)
        return 1
    try:
        handles = [sink.send(topic, key, value) for key, value in records]
        delivered, errors = sink.finish(handles)
    except Exception as exc:
        LOG.error("Kafka 전송 불가: %s: %s", type(exc).__name__, exc)
        return 1
    finally:
        sink.close()
    for error in errors[:5]:
        LOG.error("브로커 기록 실패: %s", error)
    LOG.info("이벤트 전송 결과 %s", json.dumps(
        {"topic": topic, "target": sink.target, "requested_count": len(records),
         "sent_count": delivered, "failed_count": len(errors)}, ensure_ascii=False))
    return 0 if not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
