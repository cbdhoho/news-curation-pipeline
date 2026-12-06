"""Consumer 설정: 환경변수(.env)와 도메인 설정 파일을 읽어 직렬화 가능한 객체로 만든다.

Flink Job을 제출하는 쪽(클라이언트)에서 한 번 읽어 연산자에 실어 보내므로,
TaskManager 컨테이너의 환경변수와 달라도 제출 시점의 값이 그대로 쓰인다.
producer 패키지에 의존하지 않도록 .env 로더를 따로 둔다.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Mapping

ROOT = Path(__file__).resolve().parents[1]

DEFAULT_GMS_BASE_URL = "https://api.openai.com/v1"


def load_env_file(path: Path | None = None) -> None:
    """KEY=VALUE 형식의 .env를 읽는다. 이미 설정된 환경변수가 우선한다."""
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


def _int(env: Mapping[str, str], name: str, default: int, minimum: int = 0) -> int:
    raw = str(env.get(name, "")).strip()
    value = int(raw) if raw else default
    if value < minimum:
        raise ValueError(f"{name} 은(는) {minimum} 이상의 정수여야 합니다")
    return value


def _float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = str(env.get(name, "")).strip()
    value = float(raw) if raw else default
    if value <= 0:
        raise ValueError(f"{name} 은(는) 0보다 커야 합니다")
    return value


def _bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = str(env.get(name, "")).strip().lower()
    if not raw:
        return default
    if raw in {"1", "true", "yes", "on", "y"}:
        return True
    if raw in {"0", "false", "no", "off", "n"}:
        return False
    raise ValueError(f"{name} 은(는) true/false 여야 합니다")


def load_domain(path: str | Path | None = None) -> dict:
    """분야 목록·사전·프롬프트·이벤트 종류 등 도메인 의존 설정을 읽는다."""
    raw_path = Path(path or os.getenv("DOMAIN_CONFIG_FILE", "config/domain.json"))
    config_path = raw_path if raw_path.is_absolute() else ROOT / raw_path
    domain = json.loads(config_path.read_text(encoding="utf-8-sig"))
    news = domain.get("news") or {}
    if not isinstance(news.get("categories"), list) or not news["categories"]:
        raise ValueError(f"news.categories 가 비어 있습니다: {config_path}")
    if not (domain.get("events") or {}).get("event_types"):
        raise ValueError(f"events.event_types 가 비어 있습니다: {config_path}")
    return domain


@dataclass(frozen=True)
class Settings:
    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    news_topic: str = "news-articles"
    event_topic: str = "user-events"
    news_group_id: str = "flink-news-consumer"
    event_group_id: str = "flink-event-consumer"
    starting_offsets: str = "earliest"
    # PostgreSQL
    pg_host: str = "localhost"
    pg_port: int = 5432
    pg_db: str = "news"
    pg_user: str = "newsuser"
    pg_password: str = ""
    # GMS (OpenAI 호환 게이트웨이)
    gms_api_key: str = ""
    gms_base_url: str = DEFAULT_GMS_BASE_URL
    gms_chat_model: str = "gpt-5-nano"
    gms_embedding_model: str = "text-embedding-3-small"
    gms_timeout_seconds: float = 30.0
    gms_max_retries: int = 2
    gms_chat_extra: dict = field(default_factory=dict)
    gms_circuit_threshold: int = 3
    gms_circuit_cooldown_seconds: float = 60.0
    # 가공 정책
    enrich_mode: str = "auto"          # auto | gms | local
    enrich_max_attempts: int = 3
    embedding_dim: int = 1536
    # Flink
    parallelism: int = 1
    checkpoint_interval_ms: int = 10_000
    state_ttl_hours: int = 168
    state_hydrate_from_db: bool = True
    # 파일에서 읽어 함께 싣는 값
    domain: dict = field(default_factory=dict)
    schema_sql: str = ""

    @property
    def gms_enabled(self) -> bool:
        """GMS 호출 여부: local이면 끔, 그 외에는 키가 있을 때만 켠다."""
        return self.enrich_mode != "local" and bool(self.gms_api_key)

    @property
    def news_domain(self) -> dict:
        return self.domain.get("news", {})

    @property
    def event_domain(self) -> dict:
        return self.domain.get("events", {})

    def masked(self) -> dict:
        """로그 출력용: 비밀값과 큰 값을 가린 요약."""
        return {
            "kafka": self.kafka_bootstrap_servers,
            "topics": [self.news_topic, self.event_topic],
            "postgres": f"{self.pg_user}@{self.pg_host}:{self.pg_port}/{self.pg_db}",
            "enrich_mode": self.enrich_mode,
            "gms_enabled": self.gms_enabled,
            "gms_base_url": self.gms_base_url if self.gms_enabled else None,
            "gms_models": [self.gms_chat_model, self.gms_embedding_model] if self.gms_enabled else None,
            "parallelism": self.parallelism,
            "checkpoint_interval_ms": self.checkpoint_interval_ms,
            "state_ttl_hours": self.state_ttl_hours,
        }

    def with_overrides(self, **changes: Any) -> "Settings":
        return replace(self, **changes)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None, *, load_files: bool = True) -> "Settings":
        if env is None:
            load_env_file()
            env = os.environ
        mode = str(env.get("ENRICH_MODE", "auto")).strip().lower() or "auto"
        if mode not in {"auto", "gms", "local"}:
            raise ValueError("ENRICH_MODE 는 auto, gms, local 중 하나여야 합니다")
        offsets = str(env.get("KAFKA_STARTING_OFFSETS", "earliest")).strip().lower() or "earliest"
        if offsets not in {"earliest", "latest"}:
            raise ValueError("KAFKA_STARTING_OFFSETS 는 earliest 또는 latest 여야 합니다")
        extra_raw = str(env.get("GMS_CHAT_EXTRA_PARAMS", "")).strip()
        extra = json.loads(extra_raw) if extra_raw else {}
        if not isinstance(extra, dict):
            raise ValueError("GMS_CHAT_EXTRA_PARAMS 는 JSON 객체여야 합니다")
        api_key = str(env.get("GMS_API_KEY", "") or env.get("GMS_KEY", "")).strip()
        if mode == "gms" and not api_key:
            raise ValueError("ENRICH_MODE=gms 인데 GMS_API_KEY 가 비어 있습니다")
        domain, schema_sql = {}, ""
        if load_files:
            domain = load_domain(env.get("DOMAIN_CONFIG_FILE"))
            schema_sql = (ROOT / "postgres" / "init.sql").read_text(encoding="utf-8-sig")
        return cls(
            kafka_bootstrap_servers=str(env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")).strip(),
            news_topic=str(env.get("KAFKA_NEWS_TOPIC", "news-articles")).strip(),
            event_topic=str(env.get("KAFKA_EVENT_TOPIC", "user-events")).strip(),
            news_group_id=str(env.get("KAFKA_NEWS_GROUP_ID", "flink-news-consumer")).strip(),
            event_group_id=str(env.get("KAFKA_EVENT_GROUP_ID", "flink-event-consumer")).strip(),
            starting_offsets=offsets,
            pg_host=str(env.get("POSTGRES_HOST", "localhost")).strip(),
            pg_port=_int(env, "POSTGRES_PORT", 5432, 1),
            pg_db=str(env.get("POSTGRES_DB", "news")).strip(),
            pg_user=str(env.get("POSTGRES_USER", "newsuser")).strip(),
            pg_password=str(env.get("POSTGRES_PASSWORD", "")),
            gms_api_key=api_key,
            gms_base_url=(str(env.get("GMS_BASE_URL", "")).strip() or DEFAULT_GMS_BASE_URL).rstrip("/"),
            gms_chat_model=str(env.get("GMS_CHAT_MODEL", "")).strip() or "gpt-5-nano",
            gms_embedding_model=str(env.get("GMS_EMBEDDING_MODEL", "")).strip() or "text-embedding-3-small",
            gms_timeout_seconds=_float(env, "GMS_TIMEOUT_SECONDS", 30.0),
            gms_max_retries=_int(env, "GMS_MAX_RETRIES", 2, 0),
            gms_chat_extra=extra,
            gms_circuit_threshold=_int(env, "GMS_CIRCUIT_THRESHOLD", 3, 1),
            gms_circuit_cooldown_seconds=_float(env, "GMS_CIRCUIT_COOLDOWN_SECONDS", 60.0),
            enrich_mode=mode,
            enrich_max_attempts=_int(env, "ENRICH_MAX_ATTEMPTS", 3, 1),
            embedding_dim=_int(env, "EMBEDDING_DIM", 1536, 1),
            parallelism=_int(env, "FLINK_PARALLELISM", 1, 1),
            checkpoint_interval_ms=_int(env, "FLINK_CHECKPOINT_INTERVAL_MS", 10_000, 0),
            state_ttl_hours=_int(env, "STATE_TTL_HOURS", 168, 0),
            state_hydrate_from_db=_bool(env, "STATE_HYDRATE_FROM_DB", True),
            domain=domain,
            schema_sql=schema_sql,
        )
