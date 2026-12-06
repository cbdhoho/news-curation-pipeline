"""Kafka 전송 공통부: 브로커 전송(KafkaSink)과 전송 없는 점검(JsonLinesSink).

두 Sink는 같은 인터페이스(send → finish)를 가지므로 Producer 로직은 전송 대상과 무관하다.
"""
from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from typing import Any, TextIO

LOG = logging.getLogger("kafka_io")


def bootstrap_servers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").strip()


def news_topic() -> str:
    return os.getenv("KAFKA_NEWS_TOPIC", "news-articles").strip()


def event_topic() -> str:
    return os.getenv("KAFKA_EVENT_TOPIC", "user-events").strip()


class KafkaSink:
    """kafka-python 으로 브로커에 전송한다. acks=all 로 브로커 기록을 확인한다."""

    def __init__(self, servers: str | None = None, client_id: str = "news-producer",
                 producer: Any | None = None):
        self.servers = servers or bootstrap_servers()
        if producer is None:
            try:
                from kafka import KafkaProducer
            except ImportError as exc:
                raise RuntimeError(
                    "Kafka 클라이언트가 없습니다: python -m pip install -r requirements.txt") from exc
            producer = KafkaProducer(
                bootstrap_servers=[server.strip() for server in self.servers.split(",") if server.strip()],
                client_id=client_id, acks="all", retries=5, linger_ms=20,
                max_block_ms=30_000, request_timeout_ms=30_000)
        self._producer = producer
        self.target = f"kafka://{self.servers}"

    def send(self, topic: str, key: bytes | None, value: bytes):
        return self._producer.send(topic, key=key, value=value)

    def finish(self, handles: list, timeout: float = 30.0) -> tuple[int, list[str]]:
        """보낸 메시지의 브로커 응답을 모두 확인하고 (성공 수, 오류 목록)을 돌려준다."""
        self._producer.flush(timeout=timeout)
        delivered, errors = 0, []
        for handle in handles:
            try:
                handle.get(timeout=timeout)
                delivered += 1
            except Exception as exc:
                errors.append(f"{type(exc).__name__}: {exc}")
        return delivered, errors

    def close(self) -> None:
        try:
            self._producer.close(timeout=10)
        except Exception:
            LOG.debug("producer close 실패", exc_info=True)


class JsonLinesSink:
    """브로커 없이 메시지를 한 줄씩 출력·저장한다 (--dry-run, --output-file)."""

    def __init__(self, path: Path | None = None, stream: TextIO | None = None):
        self._path = path
        self._file = None
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
            self._file = path.open("a", encoding="utf-8", newline="\n")
        self._stream = self._file or stream or sys.stdout
        if self._stream is sys.stdout and hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(errors="backslashreplace")  # 콘솔 인코딩에 없는 문자 대비
        self.target = f"file://{path}" if path else "stdout"

    def send(self, topic: str, key: bytes | None, value: bytes):
        self._stream.write(value.decode("utf-8") + "\n")
        return None

    def finish(self, handles: list, timeout: float = 30.0) -> tuple[int, list[str]]:
        self._stream.flush()
        return len(handles), []

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
