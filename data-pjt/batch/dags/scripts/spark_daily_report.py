"""Spark 일간 집계 (F802·F803): 처리 기간의 기사를 읽어 분야별 기사 수와 반복 키워드를 집계한다.

Airflow 의 SparkSubmitOperator 가 실행한다. 직접 실행할 때:
    spark-submit spark_daily_report.py --target-date 2026-11-26 \
        --staging-dir /opt/airflow/output/_staging/daily/dt=2026-11-26/manual

입력  PostgreSQL news_article (JDBC). 기간 [처리 날짜 00:00, 다음 날 00:00) (BATCH_TIMEZONE),
      시간 기준 컬럼은 BATCH_TIME_COLUMN(기본 collected_at = 최초 수집 시각)
출력  임시 디렉터리의 metrics.json, category_counts.csv, keyword_counts.csv, source_counts.csv
      (최종 경로 반영은 DAG 의 publish_result 작업이 한다)

정제 기준
    - 같은 url 이 여러 행이면 id 가 가장 큰 행 하나만 센다 (DB 의 UNIQUE(url) 을 한 번 더 보장).
    - category 가 비어 있으면 기본 분야('미분류')로 센다.
    - keywords 는 JSON 문자열 배열. NULL·배열이 아닌 값·해석 불가 값은 빈 배열로 본다.
    - 키워드는 앞뒤 공백 제거, 연속 공백 1칸, 영문 소문자로 맞춘 뒤 기사 안의 중복을 없앤다.
      따라서 키워드 건수 = 그 키워드가 붙은 기사 수.
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import batch_common as bc  # noqa: E402
import batch_store as store  # noqa: E402

LOG_PREFIX = "[daily-report]"

# 키워드 정규화: Python UDF 없이 Spark SQL 고차 함수만 쓴다 (실행기에서 Python 을 띄우지 않음).
KEYWORD_EXPR = r"""
array_distinct(
  filter(
    transform(coalesce(kw_raw, cast(array() as array<string>)),
              x -> lower(trim(regexp_replace(x, '\\s+', ' ')))),
    x -> x is not null and x <> ''))
"""


def log(message: str) -> None:
    print(f"{LOG_PREFIX} {message}", flush=True)


def read_articles(spark, settings: bc.BatchSettings, window: bc.Window):
    """이전 회차 DB 에서 처리 기간의 행만 읽는다 (기간 조건은 DB 에서 걸러진다)."""
    return (spark.read.format("jdbc")
            .option("url", settings.jdbc_url)
            .option("driver", "org.postgresql.Driver")
            .option("query", bc.build_input_query(settings, window))
            .option("user", settings.pg_user)
            .option("password", settings.pg_password)
            .option("fetchsize", "1000")
            .load())


def clean_articles(df, default_category: str):
    """누락값·중복 처리 기준을 적용한다. 반환 DataFrame 의 is_first 가 참인 행이 집계 대상이다."""
    from pyspark.sql import Window as W
    from pyspark.sql import functions as F

    def filled(column: str, fallback: str):
        value = F.trim(F.coalesce(F.col(column), F.lit("")))
        return F.when(value == "", F.lit(fallback)).otherwise(value)

    order = W.partitionBy("url").orderBy(F.col("id").desc())
    return (df
            .withColumn("category", filled("category", default_category))
            .withColumn("source", filled("source", "미상"))
            .withColumn("enrich_status", filled("enrich_status", "unknown"))
            .withColumn("kw_raw", F.from_json(F.col("keywords_json"), "array<string>"))
            .withColumn("keywords_unparseable",
                        F.col("keywords_json").isNotNull() & F.col("kw_raw").isNull())
            .withColumn("keywords", F.expr(KEYWORD_EXPR))
            .withColumn("is_first", F.row_number().over(order) == 1)
            .drop("kw_raw"))


def aggregate(cleaned, settings: bc.BatchSettings, window: bc.Window,
              known_categories=(), expected_count: int | None = None) -> tuple[dict, list[dict]]:
    """집계 결과를 드라이버로 모아 결과 계약 형태로 만든다. 집계 결과는 분야·키워드 수만큼만 크다."""
    from pyspark.sql import functions as F

    cleaned = cleaned.cache()
    try:
        raw_rows = cleaned.count()
        articles = cleaned.filter(F.col("is_first"))
        stats = articles.agg(
            F.count(F.lit(1)).alias("row_count"),
            F.sum(F.when(F.col("category") == settings.default_category, 1).otherwise(0)).alias("uncategorized"),
            F.sum(F.when(F.size("keywords") == 0, 1).otherwise(0)).alias("no_keywords"),
            F.sum(F.col("keywords_unparseable").cast("int")).alias("keywords_unparseable"),
            F.date_format(F.min("event_time"), "yyyy-MM-dd'T'HH:mm:ssXXX").alias("first_event_time"),
            F.date_format(F.max("event_time"), "yyyy-MM-dd'T'HH:mm:ssXXX").alias("last_event_time"),
        ).first()
        rows = int(stats["row_count"] or 0)

        def counts(column: str) -> list[tuple[str, int]]:
            return [(row[column], int(row["n"]))
                    for row in articles.groupBy(column).agg(F.count(F.lit(1)).alias("n")).collect()]

        keyword_rows = [(row["keyword"], int(row["n"])) for row in (
            articles.select("url", F.explode("keywords").alias("keyword"))
            .groupBy("keyword").agg(F.count(F.lit(1)).alias("n")).collect())]

        return bc.build_daily_metrics(
            window=window, settings=settings, raw_rows=raw_rows, rows=rows,
            category_rows=counts("category"), source_rows=counts("source"),
            status_rows=counts("enrich_status"), keyword_rows=keyword_rows,
            quality={"uncategorized": int(stats["uncategorized"] or 0),
                     "no_keywords": int(stats["no_keywords"] or 0),
                     "keywords_unparseable": int(stats["keywords_unparseable"] or 0)},
            known_categories=known_categories, expected_count=expected_count,
            event_time_range=(stats["first_event_time"], stats["last_event_time"]))
    finally:
        cleaned.unpersist()


def write_staging(staging: Path, metrics: dict, all_keywords: list[dict]) -> None:
    store.write_json(staging / bc.DAILY_METRICS_FILE, metrics)
    store.write_csv(staging / bc.CATEGORY_CSV, ["category", "article_count", "share"],
                    [(item["category"], item["article_count"], f"{item['share']:.4f}")
                     for item in metrics["metrics"]["category_counts"]])
    store.write_csv(staging / bc.KEYWORD_CSV, ["keyword", "article_count"],
                    [(item["keyword"], item["article_count"]) for item in all_keywords])
    store.write_csv(staging / bc.SOURCE_CSV, ["source", "article_count"],
                    [(item["source"], item["article_count"])
                     for item in metrics["metrics"]["source_counts"]])


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="일간 뉴스 집계 (Spark)")
    parser.add_argument("--target-date", required=True, help="처리 날짜 YYYY-MM-DD (기준 시간대)")
    parser.add_argument("--staging-dir", required=True, help="결과를 쓸 임시 디렉터리")
    parser.add_argument("--run-id", default="manual", help="Airflow run_id (기록용)")
    parser.add_argument("--expected-count", type=int, default=None,
                        help="Airflow 가 사전 조회한 입력 행 수 (대조용)")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    settings = bc.BatchSettings.from_env()
    window = bc.daily_window(bc.parse_date(args.target_date), settings.timezone)
    known_categories = bc.load_categories(settings.domain_config, settings.default_category)

    log(f"target_date={window.target_date} timezone={window.timezone} "
        f"window=[{window.start_iso}, {window.end_iso}) time_column={settings.time_column}")
    log(f"input={settings.jdbc_url} table={settings.input_table} staging={args.staging_dir}")

    spark = (SparkSession.builder
             .appName(f"daily_news_report_{window.target_date:%Y%m%d}")
             .config("spark.sql.session.timeZone", settings.timezone)
             .getOrCreate())
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    try:
        cleaned = clean_articles(read_articles(spark, settings, window), settings.default_category)
        metrics, all_keywords = aggregate(cleaned, settings, window, known_categories, args.expected_count)
        metrics["run"] = {
            "run_id": args.run_id,
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "spark_master": spark.sparkContext.master,
            "spark_app_id": spark.sparkContext.applicationId,
            "spark_version": spark.version,
        }
    finally:
        spark.stop()

    staging = store.prepare_staging(args.staging_dir)
    write_staging(staging, metrics, all_keywords)

    checks, info = metrics["checks"], metrics["input"]
    log(f"status={metrics['status']} input_rows={info['row_count']} articles={info['article_count']} "
        f"duplicates_dropped={info['duplicates_dropped']} category_sum={checks['category_sum']} "
        f"source_sum={checks['source_sum']}")
    for item in metrics["metrics"]["category_counts"]:
        log(f"category {item['category']}={item['article_count']} share={item['share']:.4f}")
    for item in metrics["metrics"]["keyword_counts"]:
        log(f"keyword {item['keyword']}={item['article_count']}")
    if "precheck" in metrics:
        log(f"precheck_row_count={metrics['precheck']['row_count']} matches_precheck={metrics['precheck']['matches']}")
    log(f"metrics_hash={metrics['metrics_hash']} files={sorted(p.name for p in staging.iterdir())}")

    if not (checks["category_sum_equals_input"] and checks["source_sum_equals_input"]):
        log("ERROR 집계 합계가 입력 기사 수와 다릅니다")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
