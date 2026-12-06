"""배치 공통 규칙 (8회차): 처리 기간, 설정, 결과 경로, 지표 구성과 해시.

Spark·Airflow·DB 드라이버에 의존하지 않는 순수 Python 모듈이다. DAG, Spark 스크립트,
리포트 생성, 결과 저장이 모두 여기의 같은 규칙을 쓰므로 "처리 날짜"와 "기간 경계"의
정의가 한 곳에만 있다.

기간 규칙
    처리 날짜(target_date) 하루 = [target_date 00:00, 다음 날 00:00)  (기준 시간대, 시작 포함·종료 제외)
    처리 날짜 = 실행 기준 시각을 기준 시간대로 바꾼 날짜의 "전날"
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

SCHEMA_VERSION = 1
REPORT_TYPE_DAILY = "daily_news_report"
REPORT_TYPE_COMPARISON = "news_period_comparison"
DEFAULT_TIMEZONE = "Asia/Seoul"
DEFAULT_CATEGORY = "미분류"
STATUS_OK = "OK"
STATUS_EMPTY = "EMPTY"
STATUS_MISSING = "MISSING"
STATUS_INSUFFICIENT = "INSUFFICIENT"

DAILY_METRICS_FILE = "metrics.json"
CATEGORY_CSV = "category_counts.csv"
KEYWORD_CSV = "keyword_counts.csv"
SOURCE_CSV = "source_counts.csv"
COMPARISON_FILE = "comparison.json"
RUN_LOG_FILE = "_runs.jsonl"

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")
_TZ_NAME = re.compile(r"^[A-Za-z0-9_+\-/]+$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# 지표 해시에 넣는 키. 실행 시각·실행 ID 같은 값(run)은 넣지 않으므로,
# 같은 입력을 다시 처리하면 같은 해시가 나온다.
DAILY_HASH_KEYS = ("schema_version", "report_type", "target_date", "timezone",
                   "window", "status", "input", "metrics", "checks")
COMPARISON_HASH_KEYS = ("schema_version", "report_type", "base_date", "timezone", "period",
                        "basis", "status", "dates", "totals", "category_by_date",
                        "category_change", "keyword_trend", "rising_keywords",
                        "new_keywords", "checks")


# --------------------------------------------------------------------------- 날짜·기간
def parse_date(text: str) -> date:
    """YYYY-MM-DD 만 받는다. 다른 형식은 조용히 해석하지 않고 오류로 돌려준다."""
    value = str(text).strip()
    if not _DATE.match(value):
        raise ValueError(f"날짜는 YYYY-MM-DD 형식이어야 합니다: {text!r}")
    return date.fromisoformat(value)


def to_utc_z(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def validate_timezone(name: str) -> str:
    if not _TZ_NAME.match(name or ""):
        raise ValueError(f"시간대 이름이 올바르지 않습니다: {name!r}")
    ZoneInfo(name)  # 없는 이름이면 ZoneInfoNotFoundError
    return name


@dataclass(frozen=True)
class Window:
    """처리 기간 [start, end). start·end 는 시간대 정보가 있는 datetime."""
    target_date: date
    timezone: str
    start: datetime
    end: datetime

    @property
    def start_iso(self) -> str:
        return self.start.isoformat()

    @property
    def end_iso(self) -> str:
        return self.end.isoformat()

    def is_closed(self, now: datetime) -> bool:
        """기간이 이미 끝났는지. 끝난 기간은 다시 조회해도 건수가 같아야 한다."""
        return now >= self.end

    def to_dict(self) -> dict:
        return {
            "target_date": self.target_date.isoformat(),
            "timezone": self.timezone,
            "start": self.start_iso,
            "end": self.end_iso,
            "start_utc": to_utc_z(self.start),
            "end_utc": to_utc_z(self.end),
            "boundary": "[start, end)",
        }


def daily_window(target: date, tz_name: str = DEFAULT_TIMEZONE) -> Window:
    tz = ZoneInfo(validate_timezone(tz_name))
    start = datetime.combine(target, time.min, tzinfo=tz)
    end = datetime.combine(target + timedelta(days=1), time.min, tzinfo=tz)
    return Window(target_date=target, timezone=tz_name, start=start, end=end)


def resolve_target_date(run_instant: datetime, tz_name: str = DEFAULT_TIMEZONE,
                        override: str | None = None) -> date:
    """실행 기준 시각에서 처리 날짜를 정한다. override(YYYY-MM-DD)가 있으면 그 날짜를 쓴다."""
    if override:
        return parse_date(override)
    if run_instant.tzinfo is None:
        raise ValueError("실행 기준 시각에는 시간대 정보가 있어야 합니다")
    local = run_instant.astimezone(ZoneInfo(validate_timezone(tz_name)))
    return local.date() - timedelta(days=1)


def date_range(end: date, days: int) -> list[date]:
    """end 를 마지막 날로 하는 연속 days 일 (오름차순)."""
    if days < 1:
        raise ValueError("days 는 1 이상이어야 합니다")
    return [end - timedelta(days=offset) for offset in range(days - 1, -1, -1)]


# --------------------------------------------------------------------------- 설정
def _env_int(env: Mapping[str, str], name: str, default: int, minimum: int = 0) -> int:
    raw = str(env.get(name, "") or "").strip()
    value = int(raw) if raw else default
    if value < minimum:
        raise ValueError(f"{name} 은(는) {minimum} 이상의 정수여야 합니다")
    return value


def _env_bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = str(env.get(name, "") or "").strip().lower()
    if not raw:
        return default
    if raw in {"1", "true", "yes", "on", "y"}:
        return True
    if raw in {"0", "false", "no", "off", "n"}:
        return False
    raise ValueError(f"{name} 은(는) true/false 여야 합니다")


def _identifier(value: str, name: str) -> str:
    if not _IDENTIFIER.match(value or ""):
        raise ValueError(f"{name} 은(는) 테이블·컬럼 이름 형식이어야 합니다: {value!r}")
    return value


@dataclass(frozen=True)
class BatchSettings:
    # 입력 저장소 (이전 회차의 PostgreSQL)
    pg_host: str = "localhost"
    pg_port: int = 5432
    pg_db: str = "news"
    pg_user: str = "newsuser"
    pg_password: str = ""
    input_table: str = "news_article"
    time_column: str = "collected_at"
    # 처리 기준
    timezone: str = DEFAULT_TIMEZONE
    default_category: str = DEFAULT_CATEGORY
    keyword_top_n: int = 15
    keyword_min_count: int = 2
    fail_on_empty: bool = False
    compare_days: int = 7
    # 결과 저장소 (파일시스템)
    output_root: str = "/opt/airflow/output"
    domain_config: str = ""

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "BatchSettings":
        env = os.environ if env is None else env
        return cls(
            pg_host=str(env.get("POSTGRES_HOST", "localhost")).strip() or "localhost",
            pg_port=_env_int(env, "POSTGRES_PORT", 5432, 1),
            pg_db=str(env.get("POSTGRES_DB", "news")).strip() or "news",
            pg_user=str(env.get("POSTGRES_USER", "newsuser")).strip() or "newsuser",
            pg_password=str(env.get("POSTGRES_PASSWORD", "")),
            input_table=_identifier(str(env.get("BATCH_INPUT_TABLE", "") or "news_article").strip(),
                                    "BATCH_INPUT_TABLE"),
            time_column=_identifier(str(env.get("BATCH_TIME_COLUMN", "") or "collected_at").strip(),
                                    "BATCH_TIME_COLUMN"),
            timezone=validate_timezone(str(env.get("BATCH_TIMEZONE", "") or DEFAULT_TIMEZONE).strip()),
            default_category=str(env.get("BATCH_DEFAULT_CATEGORY", "") or DEFAULT_CATEGORY).strip(),
            keyword_top_n=_env_int(env, "REPORT_KEYWORD_TOP_N", 15, 1),
            keyword_min_count=_env_int(env, "REPORT_KEYWORD_MIN_COUNT", 2, 1),
            fail_on_empty=_env_bool(env, "REPORT_FAIL_ON_EMPTY", False),
            compare_days=_env_int(env, "REPORT_COMPARE_DAYS", 7, 0),
            output_root=str(env.get("BATCH_OUTPUT_DIR", "") or "/opt/airflow/output").strip(),
            domain_config=str(env.get("BATCH_DOMAIN_CONFIG", "") or "").strip(),
        )

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.pg_host}:{self.pg_port}/{self.pg_db}"


def load_categories(path: str | os.PathLike | None, default_category: str = DEFAULT_CATEGORY) -> list[str]:
    """도메인 설정의 분야 목록(+기본 분야). 파일이 없으면 빈 목록 → 데이터에 있는 분야만 쓴다."""
    if not path:
        return []
    config_path = Path(path)
    if not config_path.is_file():
        return []
    try:
        domain = json.loads(config_path.read_text(encoding="utf-8-sig"))
        news = domain.get("news") or {}
        categories = [str(item).strip() for item in news.get("categories") or [] if str(item).strip()]
        fallback = str(news.get("default_category") or default_category).strip()
    except (ValueError, AttributeError):
        return []
    if fallback and fallback not in categories:
        categories.append(fallback)
    return categories


# --------------------------------------------------------------------------- 입력 조회 SQL
def window_predicate(settings: BatchSettings, window: Window) -> str:
    """기간 조건. 오프셋이 붙은 시각 리터럴을 쓰므로 DB 세션 시간대와 무관하다."""
    column = _identifier(settings.time_column, "time_column")
    return (f"{column} >= TIMESTAMPTZ '{window.start_iso}' "
            f"AND {column} < TIMESTAMPTZ '{window.end_iso}'")


def build_input_query(settings: BatchSettings, window: Window) -> str:
    """Spark JDBC 가 읽는 입력 조회. 분석에 필요한 컬럼만 고른다.

    keywords(JSON)는 문자열로 바꿔 읽고, embedding(VECTOR)처럼 JDBC 가 모르는 자료형은 읽지 않는다.
    """
    table = _identifier(settings.input_table, "input_table")
    column = _identifier(settings.time_column, "time_column")
    return (
        "SELECT id, url, source, category, enrich_status, "
        f"CAST(keywords AS TEXT) AS keywords_json, {column} AS event_time "
        f"FROM {table} WHERE {window_predicate(settings, window)}"
    )


def build_count_query(settings: BatchSettings) -> str:
    """Airflow 의 입력 사전 조회 (psycopg2, 값은 %s 바인딩). Spark 조회와 같은 경계를 쓴다."""
    table = _identifier(settings.input_table, "input_table")
    column = _identifier(settings.time_column, "time_column")
    return (f"SELECT COUNT(*), COUNT(DISTINCT url), MIN({column}), MAX({column}) "
            f"FROM {table} WHERE {column} >= %s AND {column} < %s")


def build_period_count_query(settings: BatchSettings, start: datetime, end: datetime) -> str:
    """기간 비교의 대조용: 날짜(기준 시간대)별 입력 건수."""
    table = _identifier(settings.input_table, "input_table")
    column = _identifier(settings.time_column, "time_column")
    tz_name = validate_timezone(settings.timezone)
    return (
        f"SELECT CAST(CAST(({column} AT TIME ZONE '{tz_name}') AS DATE) AS TEXT) AS dt, "
        "COUNT(*) AS row_count "
        f"FROM {table} WHERE {column} >= TIMESTAMPTZ '{start.isoformat()}' "
        f"AND {column} < TIMESTAMPTZ '{end.isoformat()}' "
        f"GROUP BY CAST(({column} AT TIME ZONE '{tz_name}') AS DATE)"
    )


# --------------------------------------------------------------------------- 결과 경로
def safe_token(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", str(text)).strip("_")[:80] or "run"


def daily_dir(root: str | os.PathLike, target: date) -> Path:
    return Path(root) / "daily" / f"dt={target.isoformat()}"


def comparison_dir(root: str | os.PathLike, base: date) -> Path:
    return Path(root) / "comparison" / f"dt={base.isoformat()}"


def staging_dir(root: str | os.PathLike, kind: str, target: date, token: str) -> Path:
    return Path(root) / "_staging" / kind / f"dt={target.isoformat()}" / safe_token(token)


def daily_pdf_name(target: date) -> str:
    return f"daily_report_{target:%Y%m%d}.pdf"


def comparison_pdf_name(base: date) -> str:
    return f"period_comparison_{base:%Y%m%d}.pdf"


# --------------------------------------------------------------------------- 해시
def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def compute_hash(payload: Mapping[str, Any], keys: Sequence[str]) -> str:
    subset = {key: payload[key] for key in keys if key in payload}
    return hashlib.sha256(canonical_json(subset).encode("utf-8")).hexdigest()


def file_sha256(path: str | os.PathLike) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


# --------------------------------------------------------------------------- 일간 지표 구성
def _sorted_counts(rows: Iterable[tuple[str, int]], key_name: str) -> list[dict]:
    """건수 내림차순, 같으면 이름 오름차순 (재실행해도 순서가 같도록 고정)."""
    ordered = sorted(((str(name), int(count)) for name, count in rows), key=lambda item: (-item[1], item[0]))
    return [{key_name: name, "article_count": count} for name, count in ordered]


def build_daily_metrics(*, window: Window, settings: BatchSettings, raw_rows: int, rows: int,
                        category_rows: Iterable[tuple[str, int]],
                        source_rows: Iterable[tuple[str, int]],
                        status_rows: Iterable[tuple[str, int]],
                        keyword_rows: Iterable[tuple[str, int]],
                        quality: Mapping[str, int] | None = None,
                        known_categories: Sequence[str] = (),
                        expected_count: int | None = None,
                        event_time_range: tuple[str | None, str | None] = (None, None)) -> tuple[dict, list[dict]]:
    """Spark 가 집계한 행들을 결과 계약(metrics.json) 형태로 만든다.

    반환: (metrics, 전체 키워드 목록). 전체 키워드 목록은 keyword_counts.csv 로 따로 저장한다.
    """
    counts = {str(name): int(count) for name, count in category_rows}
    for name in known_categories:  # 기사 없는 분야도 0건으로 남겨 날짜 간 비교의 행을 맞춘다
        counts.setdefault(name, 0)
    category_counts = _sorted_counts(counts.items(), "category")
    for item in category_counts:
        item["share"] = round(item["article_count"] / rows, 4) if rows else 0.0

    all_keywords = _sorted_counts(keyword_rows, "keyword")
    repeated = [item for item in all_keywords if item["article_count"] >= settings.keyword_min_count]
    source_counts = _sorted_counts(source_rows, "source")
    status_counts = _sorted_counts(status_rows, "enrich_status")
    quality = dict(quality or {})

    category_sum = sum(item["article_count"] for item in category_counts)
    source_sum = sum(item["article_count"] for item in source_counts)
    checks: dict[str, Any] = {
        "category_sum": category_sum,
        "category_sum_equals_input": category_sum == rows,
        "source_sum": source_sum,
        "source_sum_equals_input": source_sum == rows,
    }

    metrics: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "report_type": REPORT_TYPE_DAILY,
        "target_date": window.target_date.isoformat(),
        "timezone": window.timezone,
        "window": {**window.to_dict(), "time_column": settings.time_column},
        "status": STATUS_OK if rows else STATUS_EMPTY,
        "input": {
            "table": settings.input_table,
            "default_category": settings.default_category,
            "row_count": int(raw_rows),
            "article_count": int(rows),
            "duplicates_dropped": int(raw_rows) - int(rows),
            "uncategorized_count": int(quality.get("uncategorized", 0)),
            "no_keywords_count": int(quality.get("no_keywords", 0)),
            "keywords_unparseable_count": int(quality.get("keywords_unparseable", 0)),
            "first_event_time": event_time_range[0],
            "last_event_time": event_time_range[1],
        },
        "metrics": {
            "category_counts": category_counts,
            "source_counts": source_counts,
            "enrich_status_counts": status_counts,
            "keyword_counts": repeated[:settings.keyword_top_n],
            "keyword_summary": {
                "distinct_keywords": len(all_keywords),
                "repeated_keywords": len(repeated),
                "min_repeat": settings.keyword_min_count,
                "top_n": settings.keyword_top_n,
            },
        },
        "checks": checks,
    }
    if expected_count is not None:
        # Airflow 가 Spark 실행 전에 같은 기간을 조회한 행 수와의 대조. 실행 정보이므로 해시에는 넣지 않는다.
        metrics["precheck"] = {"row_count": int(expected_count),
                               "matches": int(expected_count) == int(raw_rows)}
    metrics["metrics_hash"] = compute_hash(metrics, DAILY_HASH_KEYS)
    return metrics, all_keywords


def describe_daily(metrics: Mapping[str, Any]) -> list[str]:
    """리포트에 싣는 짧은 설명. 문장의 수치는 모두 metrics 에서 그대로 가져온다."""
    target = metrics["target_date"]
    total = metrics["input"]["article_count"]
    if metrics["status"] == STATUS_EMPTY:
        return [f"{target} 처리 기간에 수집된 기사가 없습니다 (입력 0건).",
                "빈 입력은 오류가 아니라 상태(EMPTY)로 기록하며, 수집 파이프라인이 그날 실행됐는지 확인이 필요합니다."]
    lines = [f"{target} 하루 동안 수집된 기사는 {total:,}건입니다."]
    active = [item for item in metrics["metrics"]["category_counts"] if item["article_count"] > 0]
    if active:
        top = active[0]
        lines.append(f"기사가 가장 많은 분야는 {top['category']} {top['article_count']:,}건"
                     f"({top['share'] * 100:.1f}%)이고, 기사가 있는 분야는 {len(active)}개입니다.")
    keywords = metrics["metrics"]["keyword_counts"]
    summary = metrics["metrics"]["keyword_summary"]
    if keywords:
        head = ", ".join(f"{item['keyword']}({item['article_count']})" for item in keywords[:5])
        lines.append(f"{summary['min_repeat']}건 이상의 기사에 반복된 키워드는 {summary['repeated_keywords']:,}개이며 "
                     f"상위는 {head} 입니다.")
    else:
        lines.append(f"{summary['min_repeat']}건 이상의 기사에 반복된 키워드는 없습니다.")
    uncategorized = metrics["input"]["uncategorized_count"]
    no_keywords = metrics["input"]["no_keywords_count"]
    if uncategorized or no_keywords:
        fallback = metrics["input"].get("default_category", DEFAULT_CATEGORY)
        lines.append(f"분야가 '{fallback}'인 기사 {uncategorized:,}건, 키워드가 없는 기사 {no_keywords:,}건이 포함되어 있습니다.")
    return lines


# --------------------------------------------------------------------------- 기간 비교 구성
def category_order(names: Iterable[str], known_categories: Sequence[str] = (),
                   default_category: str = DEFAULT_CATEGORY) -> list[str]:
    """분야 표시 순서: 도메인 설정 순서 → 그 밖의 분야(이름순) → 기본 분야. 날짜가 달라도 순서가 같다."""
    present = {str(name) for name in names} | set(known_categories)
    ordered = [name for name in known_categories if name != default_category]
    ordered += sorted(name for name in present if name not in known_categories and name != default_category)
    if default_category in present:
        ordered.append(default_category)
    return ordered


def _round(value: Any, digits: int) -> float | None:
    return None if value is None else round(float(value), digits)


def build_comparison(*, base: date, days: int, settings: BatchSettings,
                     date_rows: Sequence[Mapping[str, Any]],
                     grid_rows: Iterable[Mapping[str, Any]],
                     change_rows: Iterable[Mapping[str, Any]],
                     trend_keywords: Sequence[str],
                     trend_rows: Iterable[Mapping[str, Any]],
                     rising_rows: Iterable[Mapping[str, Any]],
                     new_rows: Iterable[Mapping[str, Any]],
                     known_categories: Sequence[str] = ()) -> dict:
    """Spark 가 계산한 행들을 기간 비교 결과 계약(comparison.json) 형태로 만든다.

    date_rows 의 각 항목: date, result(OK/EMPTY/MISSING), input_count, metrics_hash, db_count
    비교 기준
        전일      = 기준일 하루 전 날짜. 그 날짜의 일간 결과가 없으면 전일 대비는 계산하지 않는다.
        직전 평균 = 비교 기간 중 기준일보다 앞선 날짜 가운데 일간 결과가 있는 날짜의 평균.
                    빈 입력(EMPTY)은 0건으로 넣고, 결과가 없는 날짜(MISSING)는 뺀다.
    """
    period = date_range(base, days)
    base_key, prev_key = base.isoformat(), (base - timedelta(days=1)).isoformat()
    by_date = {row["date"]: dict(row) for row in date_rows}

    dates: list[dict] = []
    for day in period:
        row = by_date.get(day.isoformat(), {"date": day.isoformat(), "result": STATUS_MISSING})
        missing = row.get("result") == STATUS_MISSING
        db_count = row.get("db_count")
        dates.append({
            "date": day.isoformat(),
            "result": row.get("result", STATUS_MISSING),
            "input_count": None if missing else int(row.get("input_count") or 0),
            "metrics_hash": None if missing else row.get("metrics_hash"),
            "db_count": None if db_count is None else int(db_count),
            "matches_db": None if (missing or db_count is None)
            else int(row.get("input_count") or 0) == int(db_count),
        })
    available = [item for item in dates if item["result"] != STATUS_MISSING]
    earlier = [item for item in available if item["date"] < base_key]
    base_item = next((item for item in available if item["date"] == base_key), None)
    prev_item = next((item for item in available if item["date"] == prev_key), None)

    totals: dict[str, Any] = {"base": None, "previous_day": None, "delta": None, "delta_pct": None,
                              "prev_avg": None, "prev_days": len(earlier), "delta_vs_avg": None}
    if base_item is not None:
        totals["base"] = base_item["input_count"]
        if prev_item is not None:
            totals["previous_day"] = prev_item["input_count"]
            totals["delta"] = base_item["input_count"] - prev_item["input_count"]
            if prev_item["input_count"] > 0:
                totals["delta_pct"] = round(totals["delta"] / prev_item["input_count"] * 100, 1)
        if earlier:
            average = sum(item["input_count"] for item in earlier) / len(earlier)
            totals["prev_avg"] = round(average, 2)
            totals["delta_vs_avg"] = round(base_item["input_count"] - average, 2)

    grid = sorted(({"date": row["dt"], "category": row["category"],
                    "article_count": int(row["article_count"]), "share": _round(row.get("share") or 0, 4)}
                   for row in grid_rows), key=lambda item: (item["date"], item["category"]))
    order = category_order((item["category"] for item in grid), known_categories, settings.default_category)

    changes = [{
        "category": row["category"],
        "base_count": int(row["base_count"]),
        "base_share": _round(row.get("base_share") or 0, 4),
        "prev_count": None if row.get("prev_count") is None else int(row["prev_count"]),
        "delta": None if row.get("delta") is None else int(row["delta"]),
        "prev_avg": _round(row.get("prev_avg"), 2),
        "delta_vs_avg": _round(row.get("delta_vs_avg"), 2),
        "share_delta_pp": _round(row.get("share_delta_pp"), 2),
    } for row in change_rows]
    # 차이가 큰 순서(증가 → 감소), 전일이 없으면 기준일 건수 순서. 이름으로 순서를 고정한다.
    changes.sort(key=lambda item: (-(item["delta"] if item["delta"] is not None else item["base_count"]),
                                   item["category"]))

    counts: dict[str, dict[str, int]] = {keyword: {} for keyword in trend_keywords}
    for row in trend_rows:
        if row["keyword"] in counts:
            counts[row["keyword"]][row["dt"]] = int(row["article_count"])
    day_keys = [item["date"] for item in available]
    keyword_trend = [{"keyword": keyword, "counts": {day: counts[keyword].get(day, 0) for day in day_keys}}
                     for keyword in trend_keywords]

    def keyword_item(row: Mapping[str, Any]) -> dict:
        return {"keyword": row["keyword"], "base_count": int(row["base_count"]),
                "prev_avg": _round(row.get("prev_avg") or 0, 2), "delta": _round(row.get("delta") or 0, 2)}

    mismatched = [item["date"] for item in dates if item["matches_db"] is False]
    missing_dates = [item["date"] for item in dates if item["result"] == STATUS_MISSING]
    missing_with_data = [item["date"] for item in dates
                         if item["result"] == STATUS_MISSING and (item["db_count"] or 0) > 0]
    comparison: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "report_type": REPORT_TYPE_COMPARISON,
        "base_date": base_key,
        "timezone": settings.timezone,
        "default_category": settings.default_category,
        "period": {"start_date": period[0].isoformat(), "end_date": base_key, "days": days},
        "basis": {
            "previous_day": prev_key,
            "average_over": "기준일보다 앞선 날짜 중 일간 결과가 있는 날짜의 평균 (빈 입력은 0건, 결과 없음은 제외)",
            "keyword_min_count": settings.keyword_min_count,
            "time_column": settings.time_column,
        },
        "status": STATUS_OK if (base_item is not None and earlier) else STATUS_INSUFFICIENT,
        "dates": dates,
        "totals": totals,
        "category_order": order,
        "category_by_date": grid,
        "category_change": changes,
        "keyword_trend": keyword_trend,
        "rising_keywords": [keyword_item(row) for row in rising_rows],
        "new_keywords": [keyword_item(row) for row in new_rows],
        "checks": {
            "all_available_dates_match_db": not mismatched,
            "mismatched_dates": mismatched,
            "missing_dates": missing_dates,
            "missing_dates_with_data": missing_with_data,
        },
    }
    comparison["metrics_hash"] = compute_hash(comparison, COMPARISON_HASH_KEYS)
    return comparison
