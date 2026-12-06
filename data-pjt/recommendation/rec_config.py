"""추천 모듈 설정.

다른 회차 모듈과 같은 data-pjt/.env 를 읽는다 (이미 설정된 환경 변수가 우선).
값이 없으면 이 저장소의 7회차 스키마(postgres/init.sql)에 맞춘 기본값을 쓴다.

- DB 연결   : POSTGRES_HOST/PORT/DB/USER/PASSWORD (다른 회차와 공용). DATABASE_URL 이 있으면 그것을 쓴다.
- 기사 입력 : news_article. 기사 ID = article_id (url 의 sha256 64자, user_event.article_id 와 같은 값)
              embedding VECTOR(1536) + embedding_model (GMS 모델 또는 대체 임베딩 local-hash-v1)
- 사용자 이벤트(F905): user_event 의 view·click·like·bookmark (명세서의 스크랩 = bookmark)
- 추천 파라미터: REC_* (후보 범위, 점수 가중치, 제외 기준)
"""
from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]  # data-pjt


def read_env_file(path: Path) -> dict:
    """KEY=VALUE 형식의 .env 를 읽는다 (producer/config.py 의 로더와 같은 규칙, 외부 라이브러리 불필요)."""
    values = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
            value = value[1:-1]
        if key:
            values[key] = value
    return values


# data-pjt/.env 를 읽는다. Airflow 컨테이너에서는 compose 의 env_file 로 이미 들어와 있다.
# 테스트는 REC_LOAD_ENV_FILE=0 으로 끄고 DB 접속 정보만 따로 읽는다 (tests/conftest.py).
if os.getenv("REC_LOAD_ENV_FILE", "1") != "0":
    for _key, _value in read_env_file(ROOT / ".env").items():
        os.environ.setdefault(_key, _value)


# ── DB 연결 ────────────────────────────────────────────────────────────────
def db_connect_kwargs() -> dict:
    """연결할 때마다 환경 변수를 읽는다. 컨테이너 안에서는 compose 가 POSTGRES_HOST=postgres 로 덮어쓴다."""
    timeout = int(os.getenv("POSTGRES_CONNECT_TIMEOUT") or 10)
    url = os.getenv("DATABASE_URL", "").strip()
    if url:
        return {"dsn": url, "connect_timeout": timeout}
    kwargs = {
        "host": os.getenv("POSTGRES_HOST") or "localhost",
        "port": os.getenv("POSTGRES_PORT") or "5432",
        "dbname": os.getenv("POSTGRES_DB") or "news",
        "user": os.getenv("POSTGRES_USER") or "newsuser",
        "connect_timeout": timeout,
    }
    if os.getenv("POSTGRES_PASSWORD"):
        kwargs["password"] = os.environ["POSTGRES_PASSWORD"]
    return kwargs


# 평가 시각에 시간대가 없을 때의 기준 (8회차 배치와 같은 BATCH_TIMEZONE 을 따른다)
DB_TIMEZONE = os.getenv("REC_TIMEZONE") or os.getenv("BATCH_TIMEZONE") or "Asia/Seoul"
# 추천 테이블을 다른 스키마에 만들 때 (연습용 예: "rec_demo,public"). 비우면 DB 기본값(public).
DB_SEARCH_PATH = os.getenv("REC_SEARCH_PATH", "")

# ── 입력: 이전 회차 뉴스 테이블 ─────────────────────────────────────────────
NEWS_TABLE = os.getenv("NEWS_TABLE") or "news_article"

# 왼쪽: 추천 모듈이 쓰는 이름 / 오른쪽: 뉴스 테이블의 실제 컬럼 이름 (기본값 = postgres/init.sql).
# 없는 컬럼은 환경 변수를 빈 값으로 둔다 (예: NEWS_COL_SOURCE=).
NEWS_COLUMNS = {
    "article_id": os.getenv("NEWS_COL_ID", "article_id"),          # CHAR(64) = sha256(url)
    "title": os.getenv("NEWS_COL_TITLE", "title"),
    "source": os.getenv("NEWS_COL_SOURCE", "source"),
    "category": os.getenv("NEWS_COL_CATEGORY", "category"),        # GMS 또는 규칙 기반 분류
    "keywords": os.getenv("NEWS_COL_KEYWORDS", "keywords"),        # JSON 배열
    "published_at": os.getenv("NEWS_COL_PUBLISHED_AT", "published_at"),  # NULL 이면 collected_at
    "collected_at": os.getenv("NEWS_COL_COLLECTED_AT", "collected_at"),
    "embedding": os.getenv("NEWS_COL_EMBEDDING", "embedding"),     # VECTOR(1536)
    "embedding_model": os.getenv("NEWS_COL_EMBEDDING_MODEL", "embedding_model"),
}

# 임베딩을 기사 테이블이 아니라 별도 테이블에 저장했다면 지정한다 (이 저장소는 해당 없음).
EMBEDDING_TABLE = os.getenv("EMBEDDING_TABLE", "")
EMBEDDING_ARTICLE_ID_COLUMN = os.getenv("EMBEDDING_ARTICLE_ID_COLUMN", "article_id")

# 분류 점수에서 "분류 없음"으로 볼 값 (7회차 기본 분류값)
UNKNOWN_CATEGORIES = tuple(
    s.strip() for s in os.getenv("REC_UNKNOWN_CATEGORIES", "미분류").split(",") if s.strip()
)

# ── 입력: 사용자 행동 이벤트 (F905) ─────────────────────────────────────────
USER_EVENT_TABLE = os.getenv("USER_EVENT_TABLE") or "user_event"
USER_EVENT_COLUMNS = {
    "user_id": os.getenv("USER_EVENT_COL_USER_ID", "user_id"),
    "article_ref": os.getenv("USER_EVENT_COL_ARTICLE", "article_id"),
    "event_type": os.getenv("USER_EVENT_COL_TYPE", "event_type"),
    "occurred_at": os.getenv("USER_EVENT_COL_TIME", "occurred_at"),
}
# 이벤트의 기사 값이 뉴스 테이블의 어느 컬럼 값인지 (기본: 둘 다 sha256(url) 인 article_id)
USER_EVENT_NEWS_COLUMN = os.getenv("USER_EVENT_NEWS_COLUMN", "article_id")

# ── 추천 파라미터 ──────────────────────────────────────────────────────────
DEFAULT_WEIGHTS = {
    "semantic": 0.50,   # 임베딩 코사인 유사도
    "keyword": 0.15,    # 키워드 겹침 (Jaccard)
    "title": 0.10,      # 제목 겹침 (글자 2-gram Jaccard)
    "category": 0.10,   # 같은 분류 여부
    "freshness": 0.05,  # 후보의 최신성 (평가 시각 기준)
    "proximity": 0.10,  # 기준 기사와 발행 시점이 가까운 정도
}
SCORE_KEYS = tuple(DEFAULT_WEIGHTS.keys())


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    return int(value) if value not in (None, "") else default


def _env_float(name: str, default: float) -> float:
    value = os.getenv(name)
    return float(value) if value not in (None, "") else default


def _parse_pairs(raw: str | None) -> dict:
    """"a=0.5,b=0.2" 형태의 문자열을 dict 로 바꾼다."""
    pairs = {}
    for part in (raw or "").split(","):
        if not part.strip():
            continue
        key, sep, value = part.partition("=")
        if not sep:
            raise ValueError(f"'이름=값' 형식이 아닙니다: {part.strip()}")
        pairs[key.strip()] = float(value)
    return pairs


def _parse_weights(raw: str | None) -> dict:
    weights = dict(DEFAULT_WEIGHTS)
    for key, value in _parse_pairs(raw).items():
        if key not in weights:
            raise ValueError(f"알 수 없는 가중치 항목: {key} (가능: {', '.join(SCORE_KEYS)})")
        weights[key] = value
    return weights


@dataclass(frozen=True)
class RecParams:
    top_n: int = 10                    # 기사별로 저장할 추천 수
    semantic_k: int = 50               # 의미 유사도 상위 후보 수
    recent_days: int = 30              # 최근 후보 기간 (평가 시각 기준 n일 이내 발행)
    recent_k: int = 200                # 최근 후보 최대 수 (발행 시각 최신순)
    weights: dict = field(default_factory=lambda: dict(DEFAULT_WEIGHTS))
    freshness_half_life_h: float = 72.0  # 후보가 이 시간만큼 오래되면 최신성 점수가 절반
    proximity_half_life_h: float = 48.0  # 기준 기사와 발행 시각이 이만큼 벌어지면 근접도 점수가 절반
    min_semantic: float = 0.25         # 의미 유사도가 이보다 낮으면 "낮은 관련도"로 제외
    min_total: float = 0.30            # 종합 점수가 이보다 낮으면 "낮은 관련도"로 제외
    dup_semantic: float = 0.98         # 기준 기사와 의미 유사도가 이 이상이면 사실상 같은 기사로 보고 제외
    dup_title: float = 0.90            # 제목 유사도가 이 이상이면 중복으로 보고 제외

    def __post_init__(self):
        if self.top_n < 1:
            raise ValueError("top_n은 1 이상이어야 합니다.")
        total = sum(self.weights.values())
        if total <= 0:
            raise ValueError("가중치 합이 0보다 커야 합니다.")
        # 가중치 합을 1로 맞춰 종합 점수가 항상 0~1 사이가 되게 한다.
        normalized = {k: round(self.weights.get(k, 0.0) / total, 6) for k in SCORE_KEYS}
        object.__setattr__(self, "weights", normalized)

    @classmethod
    def from_env(cls, **overrides) -> "RecParams":
        values = dict(
            top_n=_env_int("REC_TOP_N", cls.top_n),
            semantic_k=_env_int("REC_SEMANTIC_K", cls.semantic_k),
            recent_days=_env_int("REC_RECENT_DAYS", cls.recent_days),
            recent_k=_env_int("REC_RECENT_K", cls.recent_k),
            weights=_parse_weights(os.getenv("REC_WEIGHTS")),
            freshness_half_life_h=_env_float("REC_FRESHNESS_HALF_LIFE_H", cls.freshness_half_life_h),
            proximity_half_life_h=_env_float("REC_PROXIMITY_HALF_LIFE_H", cls.proximity_half_life_h),
            min_semantic=_env_float("REC_MIN_SEMANTIC", cls.min_semantic),
            min_total=_env_float("REC_MIN_TOTAL", cls.min_total),
            dup_semantic=_env_float("REC_DUP_SEMANTIC", cls.dup_semantic),
            dup_title=_env_float("REC_DUP_TITLE", cls.dup_title),
        )
        values.update({k: v for k, v in overrides.items() if v is not None})
        return cls(**values)

    def to_json(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False, sort_keys=True)


# ── 갱신 작업 설정 ─────────────────────────────────────────────────────────
# 정기 갱신 대상: 평가 시각 기준 최근 n일 안에 발행된 기사 (0이면 전체)
REFRESH_WINDOW_DAYS = _env_int("REC_REFRESH_WINDOW_DAYS", 7)
# 기사별로 보관할 평가 시각 개수 (최신 결과 + 비교용 이전 결과)
KEEP_EVALUATIONS = _env_int("REC_KEEP_EVALUATIONS", 3)
# 실행 이력(related_news_runs) 보관 일수
RUNS_RETENTION_DAYS = _env_int("REC_RUNS_RETENTION_DAYS", 14)
# 갱신 실패 기사 비율이 이 값을 넘으면 작업을 실패로 처리 (Airflow 태스크 실패)
MAX_FAILURE_RATIO = _env_float("REC_MAX_FAILURE_RATIO", 0.2)

# ── 심화(F905): 사용자 이벤트 가중치 ────────────────────────────────────────
# 명세서의 조회 1 · 좋아요 2 · 스크랩 3 을 7회차 이벤트 종류에 맞춘 값.
#   click 은 기사에 들어온 것이므로 조회와 같은 1, 스크랩은 bookmark.
#   share·search 는 명세서에 없어 점수에 넣지 않는다 (share 한 기사는 이미 본 기사로 보고 추천에서만 뺀다).
# REC_ACTION_WEIGHTS 를 주면 그 목록이 전체를 대신한다 (예: view=1,click=1,like=2,bookmark=3,share=3).
DEFAULT_ACTION_WEIGHTS = {"view": 1.0, "click": 1.0, "like": 2.0, "bookmark": 3.0}
ACTION_WEIGHTS = _parse_pairs(os.getenv("REC_ACTION_WEIGHTS")) or dict(DEFAULT_ACTION_WEIGHTS)
ACTION_LABELS = {"view": "조회", "click": "클릭", "like": "좋아요", "bookmark": "스크랩",
                 "scrap": "스크랩", "share": "공유", "search": "검색"}
