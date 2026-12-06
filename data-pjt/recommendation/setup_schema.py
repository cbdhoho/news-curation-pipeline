"""최초 설정: 입력 뷰, 추천 결과 테이블, 실행 이력 테이블을 만든다.

    python setup_schema.py                     # 생성 + 입력 데이터 점검 리포트
    python setup_schema.py --print-only        # 실행하지 않고 만들 SQL만 출력
    python setup_schema.py --report-only       # 입력 데이터 점검만
    python setup_schema.py --input-view-file my_view.sql   # 기사 입력 뷰를 직접 작성한 SQL로

만드는 것 (여러 번 실행해도 안전)
  - rec_article_input (뷰) : news_article 을 추천 모듈이 쓰는 이름으로 읽는다
  - rec_user_actions  (뷰) : user_event 를 사용자 행동으로 읽는다 (F905, 테이블이 없으면 건너뜀)
  - related_news, related_news_runs (테이블), related_news_current (뷰) : schema.sql

테이블·컬럼 이름은 rec_config.py(또는 .env)에서 맞춘다. 기본값은 이 저장소의 postgres/init.sql 이다.
직접 작성한 기사 입력 뷰는 article_id, title, source, category, keywords, published_at, collected_at,
embedding, embedding_model 아홉 개 컬럼을 이 이름으로 내보내야 한다 (없는 값은 NULL).
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import rec_config as cfg
import rec_db

HERE = Path(__file__).resolve().parent
INPUT_VIEW = "rec_article_input"
USER_ACTIONS_VIEW = "rec_user_actions"

TIMESTAMP_TZ_TYPES = {"timestamptz"}
TIMESTAMP_NAIVE_TYPES = {"timestamp", "date"}
EMBEDDING_CASTABLE = {"halfvec", "_float4", "_float8", "_numeric", "_int4", "text", "varchar"}


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _table_info(cur, table_name: str):
    """테이블의 정규화된 이름과 컬럼 타입을 돌려준다."""
    cur.execute("SELECT to_regclass(%s)::text, to_regclass(%s)::oid", (table_name, table_name))
    qualified, oid = cur.fetchone()
    if qualified is None:
        raise SystemExit(
            f"테이블 '{table_name}'을 찾을 수 없습니다. .env 의 NEWS_TABLE·USER_EVENT_TABLE 과 "
            f"REC_SEARCH_PATH 설정, 7회차 스키마(postgres/init.sql) 적용 여부를 확인하세요."
        )
    cur.execute(
        """
        SELECT a.attname, t.typname, format_type(a.atttypid, a.atttypmod)
        FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
        WHERE a.attrelid = %s AND a.attnum > 0 AND NOT a.attisdropped
        """,
        (oid,),
    )
    columns = {name: (typname, fmt) for name, typname, fmt in cur.fetchall()}
    return qualified, oid, columns


def _column_expr(alias, column, columns, kind, table_label, env_hint="NEWS_COL_*"):
    """원본 컬럼을 추천 모듈이 쓰는 형태로 바꾸는 SQL 식."""
    if not column:
        return None
    if column not in columns:
        raise SystemExit(
            f"{table_label}에 '{column}' 컬럼이 없습니다. .env 의 {env_hint} 설정을 확인하세요. "
            f"있는 컬럼: {', '.join(sorted(columns))}"
        )
    typname = columns[column][0]
    ref = f"{alias}.{_quote_ident(column)}"
    if kind == "timestamp":
        if typname in TIMESTAMP_TZ_TYPES:
            return ref
        if typname in TIMESTAMP_NAIVE_TYPES:
            # 시간대 없는 값은 REC_TIMEZONE 기준 시각으로 해석한다 (세션 설정과 무관하게 고정)
            return f"({ref}::timestamp AT TIME ZONE '{cfg.DB_TIMEZONE}')"
        return f"{ref}::timestamptz"
    if kind == "embedding":
        if typname == "vector":
            return ref
        if typname in ("json", "jsonb"):
            return f"({ref}::text)::vector"
        if typname in EMBEDDING_CASTABLE:
            return f"{ref}::vector"
        raise SystemExit(
            f"임베딩 컬럼 타입({typname})을 vector로 바꿀 수 없습니다. "
            f"--input-view-file로 입력 뷰를 직접 작성하세요."
        )
    if kind == "text":
        return f"{ref}::text"
    return ref  # keywords, category, article_id: 원래 타입 그대로 (파이썬에서 정규화)


def build_input_view_sql(cur, schema: str) -> tuple[str, str, list]:
    """뉴스 테이블을 읽는 기사 입력 뷰 SQL, 기사 ID 타입, 참고 사항을 만든다."""
    news_qualified, _, news_cols = _table_info(cur, cfg.NEWS_TABLE)
    col = cfg.NEWS_COLUMNS
    if not col["article_id"] or not col["title"] or not col["embedding"]:
        raise SystemExit("article_id, title, embedding 컬럼 매핑은 비울 수 없습니다.")
    if not col["published_at"] and not col["collected_at"]:
        raise SystemExit("published_at, collected_at 중 하나는 있어야 합니다.")
    notes = []

    id_expr = _column_expr("n", col["article_id"], news_cols, "raw", news_qualified)
    id_type = news_cols[col["article_id"]][1]

    joins, emb_cols = "", None
    if cfg.EMBEDDING_TABLE:
        emb_qualified, _, emb_cols = _table_info(cur, cfg.EMBEDDING_TABLE)
        fk = cfg.EMBEDDING_ARTICLE_ID_COLUMN
        if fk not in emb_cols:
            raise SystemExit(f"{emb_qualified}에 '{fk}' 컬럼이 없습니다 (EMBEDDING_ARTICLE_ID_COLUMN).")
        joins = f"\nLEFT JOIN {emb_qualified} e ON e.{_quote_ident(fk)} = {id_expr}"
        emb_expr = _column_expr("e", col["embedding"], emb_cols, "embedding", emb_qualified)
    else:
        emb_expr = _column_expr("n", col["embedding"], news_cols, "embedding", news_qualified)

    # 임베딩 모델: GMS 임베딩과 대체 임베딩(local-hash-v1)은 같은 1536차원이어도 서로 비교할 수 없다.
    model_col = col["embedding_model"]
    if model_col and emb_cols is not None and model_col in emb_cols:
        model_expr = f"e.{_quote_ident(model_col)}::text"
    elif model_col and model_col in news_cols:
        model_expr = f"n.{_quote_ident(model_col)}::text"
    else:
        model_expr = "NULL::text"
        if model_col:
            notes.append(f"참고: 임베딩 모델 컬럼 '{model_col}'이 없어 모델 구분 없이 비교합니다 "
                         f"(NEWS_COL_EMBEDDING_MODEL).")

    published = _column_expr("n", col["published_at"], news_cols, "timestamp", news_qualified)
    collected = _column_expr("n", col["collected_at"], news_cols, "timestamp", news_qualified)
    # 발행 시각이 없는 기사(7회차에서 NULL 로 보관)는 수집 시각을 발행 시각으로 쓴다.
    published_expr = f"COALESCE({published}, {collected})" if published and collected else (published or collected)
    collected_expr = f"COALESCE({collected}, {published})" if published and collected else (collected or published)

    def opt(name, kind):
        expr = _column_expr("n", col[name], news_cols, kind, news_qualified)
        return expr if expr else "NULL::text"

    view = f"{_quote_ident(schema)}.{INPUT_VIEW}"
    view_sql = f"""DROP VIEW IF EXISTS {view};
CREATE VIEW {view} AS
SELECT
    {id_expr} AS article_id,
    {opt('title', 'text')} AS title,
    {opt('source', 'text')} AS source,
    {opt('category', 'raw')} AS category,
    {opt('keywords', 'raw')} AS keywords,
    {published_expr} AS published_at,
    {collected_expr} AS collected_at,
    {emb_expr} AS embedding,
    {model_expr} AS embedding_model
FROM {news_qualified} n{joins}
WHERE {id_expr} IS NOT NULL;
COMMENT ON VIEW {view} IS '추천 모듈 입력: {news_qualified} (setup_schema.py가 생성)';
"""
    return view_sql, id_type, notes


def build_user_actions_view_sql(cur, schema: str, id_type: str) -> tuple[str | None, list]:
    """(F905) 사용자 이벤트 테이블을 사용자 행동 뷰로 읽는 SQL. 테이블이 없으면 None."""
    cur.execute("SELECT to_regclass(%s)::text", (cfg.USER_EVENT_TABLE,))
    if cur.fetchone()[0] is None:
        return None, [f"참고: 사용자 이벤트 테이블 '{cfg.USER_EVENT_TABLE}'이 없어 {USER_ACTIONS_VIEW} 뷰를 "
                      f"만들지 않았습니다 (F905 선택 기능에만 필요)."]
    ev_qualified, _, ev_cols = _table_info(cur, cfg.USER_EVENT_TABLE)
    c = cfg.USER_EVENT_COLUMNS
    for name in c.values():
        if not name or name not in ev_cols:
            raise SystemExit(f"{ev_qualified}에 '{name}' 컬럼이 없습니다. .env 의 USER_EVENT_COL_* 설정을 "
                             f"확인하세요. 있는 컬럼: {', '.join(sorted(ev_cols))}")

    ref = f"e.{_quote_ident(c['article_ref'])}"
    news_key = cfg.NEWS_COLUMNS["article_id"]
    if cfg.USER_EVENT_NEWS_COLUMN == news_key:
        # 이벤트가 기사 ID 를 그대로 들고 있다 (7회차: user_event.article_id = sha256(url))
        join = ""
        same_type = ev_cols[c["article_ref"]][1] == id_type
        article = ref if same_type else f"CAST({ref} AS {id_type})"
    else:
        news_qualified, _, news_cols = _table_info(cur, cfg.NEWS_TABLE)
        if cfg.USER_EVENT_NEWS_COLUMN not in news_cols:
            raise SystemExit(f"{news_qualified}에 '{cfg.USER_EVENT_NEWS_COLUMN}' 컬럼이 없습니다 "
                             f"(USER_EVENT_NEWS_COLUMN).")
        join = f"\nJOIN {news_qualified} n ON n.{_quote_ident(cfg.USER_EVENT_NEWS_COLUMN)} = {ref}"
        article = f"n.{_quote_ident(news_key)}"
    acted = _column_expr("e", c["occurred_at"], ev_cols, "timestamp", ev_qualified, "USER_EVENT_COL_TIME")

    view = f"{_quote_ident(schema)}.{USER_ACTIONS_VIEW}"
    view_sql = f"""DROP VIEW IF EXISTS {view};
CREATE VIEW {view} AS
SELECT
    e.{_quote_ident(c['user_id'])}::text AS user_id,
    {article} AS article_id,
    e.{_quote_ident(c['event_type'])}::text AS action_type,
    {acted} AS acted_at
FROM {ev_qualified} e{join}
WHERE {ref} IS NOT NULL;
COMMENT ON VIEW {view} IS '추천 모듈 입력(F905): {ev_qualified} (setup_schema.py가 생성)';
"""
    return view_sql, []


def render_schema_sql(id_type: str) -> str:
    template = (HERE / "schema.sql").read_text(encoding="utf-8")
    return template.replace("{{ARTICLE_ID_TYPE}}", id_type)


def _has_unique_index(cur, table: str, column: str) -> bool:
    cur.execute(
        """
        SELECT EXISTS (
            SELECT 1 FROM pg_index i
            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
            WHERE i.indrelid = to_regclass(%s) AND i.indisunique AND i.indnkeyatts = 1
              AND a.attname = %s
        )
        """,
        (table, column),
    )
    return cur.fetchone()[0]


def add_foreign_keys(cur) -> list[str]:
    """원본 기사 테이블과의 관계(외래 키)를 추가한다. 이미 있으면 건너뛴다."""
    notes = []
    news_qualified, _, _ = _table_info(cur, cfg.NEWS_TABLE)
    id_col = cfg.NEWS_COLUMNS["article_id"]
    if not _has_unique_index(cur, news_qualified, id_col):
        notes.append(
            f"주의: {news_qualified}.{id_col}에 PRIMARY KEY/UNIQUE가 없어 외래 키를 만들지 못했습니다. "
            f"원본 기사와의 관계는 검증 스크립트(verify_related_news.py)로 확인하세요."
        )
        return notes
    fks = [
        ("related_news", "related_news_base_fk", "base_article_id"),
        ("related_news", "related_news_related_fk", "related_article_id"),
    ]
    for table, name, column in fks:
        cur.execute(
            "SELECT 1 FROM pg_constraint WHERE conname = %s AND conrelid = to_regclass(%s)",
            (name, table),
        )
        if cur.fetchone():
            continue
        cur.execute(
            f"ALTER TABLE {table} ADD CONSTRAINT {name} FOREIGN KEY ({column}) "
            f"REFERENCES {news_qualified} ({_quote_ident(id_col)}) ON DELETE CASCADE"
        )
        notes.append(f"외래 키 추가: {table}.{column} → {news_qualified}.{id_col}")
    return notes


def input_report(conn, as_of=None) -> dict:
    """F901: 입력 필드·임베딩 구조와 평가 시각 기준을 점검한다."""
    as_of = as_of or rec_db.parse_as_of(None)
    params = {"as_of": as_of, "unknown": list(cfg.UNKNOWN_CATEGORIES)}
    with rec_db.dict_cursor(conn) as cur:
        cur.execute(
            f"""
            SELECT count(*)                                                         AS total,
                   count(*) - count(DISTINCT article_id)                            AS duplicate_ids,
                   count(*) FILTER (WHERE embedding IS NULL)                        AS no_embedding,
                   count(*) FILTER (WHERE embedding IS NOT NULL
                                      AND vector_norm(embedding) = 0)                AS zero_embedding,
                   count(*) FILTER (WHERE keywords IS NULL
                                       OR keywords::text IN ('[]', '{{}}', ''))     AS no_keywords,
                   count(*) FILTER (WHERE category IS NULL
                                       OR category::text = ANY(%(unknown)s))         AS no_category,
                   count(*) FILTER (WHERE published_at IS NULL)                     AS no_time,
                   count(*) FILTER (WHERE published_at > %(as_of)s
                                       OR collected_at > %(as_of)s)                  AS after_as_of,
                   min(published_at)                                                AS first_published,
                   max(published_at)                                                AS last_published
            FROM {INPUT_VIEW}
            """,
            params,
        )
        report = dict(cur.fetchone())
        cur.execute(
            f"""
            SELECT coalesce(embedding_model, '(모델 정보 없음)') AS model,
                   vector_dims(embedding) AS dims, count(*) AS n
            FROM {INPUT_VIEW} WHERE embedding IS NOT NULL
            GROUP BY 1, 2 ORDER BY 3 DESC, 1
            """
        )
        report["embeddings"] = [(r["model"], r["dims"], r["n"]) for r in cur.fetchall()]

        report["events"] = None
        cur.execute("SELECT to_regclass(%s) IS NOT NULL AS ok", (USER_ACTIONS_VIEW,))
        if cur.fetchone()["ok"]:
            cur.execute(
                f"""
                SELECT action_type, count(*) AS n, count(DISTINCT user_id) AS users
                FROM {USER_ACTIONS_VIEW} WHERE acted_at <= %(as_of)s
                GROUP BY 1 ORDER BY 2 DESC, 1
                """,
                params,
            )
            by_type = cur.fetchall()
            cur.execute(
                f"""
                SELECT count(DISTINCT u.user_id) AS users,
                       count(*) FILTER (WHERE NOT EXISTS (
                           SELECT 1 FROM {INPUT_VIEW} a WHERE a.article_id = u.article_id)) AS unknown_article
                FROM {USER_ACTIONS_VIEW} u WHERE u.acted_at <= %(as_of)s
                """,
                params,
            )
            report["events"] = {"by_type": by_type, **dict(cur.fetchone())}
    report["as_of"] = as_of
    return report


def print_report(report: dict) -> None:
    print("\n[입력 데이터 점검] (평가 시각:", report["as_of"].isoformat(), ")")
    print(f"  기사 수                 : {report['total']}")
    print(f"  임베딩 없음             : {report['no_embedding']}  (기준 기사면 입력 오류, 후보에서는 제외)")
    print(f"  영벡터 임베딩           : {report['zero_embedding']}")
    embeddings = ", ".join(f"{m} {d}차원 {n}건" for m, d, n in report["embeddings"]) or "-"
    print(f"  임베딩 모델·차원 분포   : {embeddings}")
    unknown = "·".join(cfg.UNKNOWN_CATEGORIES) or "없음"
    print(f"  키워드 없음 / 분류 없음 : {report['no_keywords']} / {report['no_category']}  "
          f"(분류 없음에 '{unknown}' 포함)")
    print(f"  발행·수집 시각 없음     : {report['no_time']}")
    print(f"  평가 시각 이후 기사     : {report['after_as_of']}  (후보에서 제외됨)")
    print(f"  발행 시각 범위          : {report['first_published']} ~ {report['last_published']}")
    if report["duplicate_ids"]:
        print(f"  경고: 입력 뷰에 같은 기사 ID가 {report['duplicate_ids']}건 중복됩니다 (임베딩 테이블 조인 확인).")
    if len(report["embeddings"]) > 1:
        print("  참고: 모델이나 차원이 다른 임베딩끼리는 비교하지 않습니다 (기준 기사와 같은 모델·차원의 후보만).")

    events = report.get("events")
    if events is None:
        return
    weights = ", ".join(f"{cfg.ACTION_LABELS.get(k, k)}({k}) {v:g}" for k, v in cfg.ACTION_WEIGHTS.items())
    print(f"\n[사용자 이벤트 점검] {cfg.USER_EVENT_TABLE} → {USER_ACTIONS_VIEW}  (가중치: {weights})")
    if not events["by_type"]:
        print("  평가 시각 이전 이벤트가 없습니다. seed_user_actions.py 로 가정한 사용자 기록을 만들 수 있습니다.")
        return
    for row in events["by_type"]:
        weight = cfg.ACTION_WEIGHTS.get(row["action_type"])
        use = f"가중치 {weight:g}" if weight else "점수 미반영 (이미 본 기사로만 처리)"
        print(f"  {cfg.ACTION_LABELS.get(row['action_type'], row['action_type'])}({row['action_type']}): "
              f"{row['n']}건, 사용자 {row['users']}명 → {use}")
    print(f"  사용자 수: {events['users']}명 / 기사 테이블에 없는 기사의 이벤트: {events['unknown_article']}건")


def main(argv=None):
    parser = argparse.ArgumentParser(description="추천 모듈 최초 설정")
    parser.add_argument("--print-only", action="store_true", help="실행하지 않고 SQL만 출력")
    parser.add_argument("--report-only", action="store_true", help="입력 데이터 점검만")
    parser.add_argument("--input-view-file", help="기사 입력 뷰를 직접 작성한 SQL 파일")
    parser.add_argument("--as-of", help="점검 기준 평가 시각 (기본: 현재)")
    args = parser.parse_args(argv)

    conn = rec_db.connect()
    try:
        if args.report_only:
            print_report(input_report(conn, rec_db.parse_as_of(args.as_of)))
            return 0

        with conn.cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS vector SCHEMA public")
            # 만드는 위치를 고정한다. 이름만 쓰면 search_path 의 다른 스키마(public)에 있는 뷰를 지울 수 있다.
            cur.execute("SELECT current_schema()")
            schema = cur.fetchone()[0]
            if schema is None:
                raise SystemExit("search_path 에 있는 스키마가 없습니다. REC_SEARCH_PATH 를 확인하세요.")

            if args.input_view_file:
                view_sql = Path(args.input_view_file).read_text(encoding="utf-8")
                _, _, news_cols = _table_info(cur, cfg.NEWS_TABLE)
                id_type = news_cols[cfg.NEWS_COLUMNS["article_id"]][1]
                notes = []
            else:
                view_sql, id_type, notes = build_input_view_sql(cur, schema)
            actions_sql, action_notes = build_user_actions_view_sql(cur, schema, id_type)
            schema_sql = render_schema_sql(id_type)

            if args.print_only:
                print("-- 기사 입력 뷰\n" + view_sql)
                if actions_sql:
                    print("-- 사용자 행동 뷰 (F905)\n" + actions_sql)
                print("-- 추천 스키마\n" + schema_sql)
                conn.rollback()
                return 0

            cur.execute(view_sql)
            if actions_sql:
                cur.execute(actions_sql)
            cur.execute(schema_sql)
            notes += action_notes + add_foreign_keys(cur)
        conn.commit()

        print(f"[{schema}] 기사 입력 뷰 {INPUT_VIEW} 생성 ({cfg.NEWS_TABLE}, 기사 ID 타입: {id_type})")
        if actions_sql:
            print(f"[{schema}] 사용자 행동 뷰 {USER_ACTIONS_VIEW} 생성 ({cfg.USER_EVENT_TABLE})")
        print(f"[{schema}] 테이블 준비 완료: related_news, related_news_runs, 뷰 related_news_current")
        for note in notes:
            print(" -", note)
        print_report(input_report(conn, rec_db.parse_as_of(args.as_of)))
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
