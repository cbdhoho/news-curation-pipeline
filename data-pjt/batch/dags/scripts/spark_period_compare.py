"""Spark 기간 비교 (F806, 선택): 반영된 일간 결과를 여러 날짜에 걸쳐 비교한다.

Airflow 의 SparkSubmitOperator 가 일간 결과 반영 뒤에 실행한다. 직접 실행할 때:
    spark-submit spark_period_compare.py --base-date 2026-11-26 --days 7 \
        --staging-dir /opt/airflow/output/_staging/comparison/dt=2026-11-26/manual

입력  <root>/daily/dt=*/category_counts.csv, keyword_counts.csv, metrics.json  (기준일까지 연속 days 일)
      + PostgreSQL 에서 날짜별 입력 건수를 다시 세어 각 날짜의 일간 결과와 대조
출력  임시 디렉터리의 comparison.json, category_by_date.csv, keyword_trend.csv

비교 기준 (batch_common.build_comparison 과 같다)
    전일      = 기준일 하루 전. 그 날짜의 일간 결과가 없으면 전일 대비를 계산하지 않는다.
    직전 평균 = 기준일보다 앞선 날짜 중 일간 결과가 있는 날짜의 평균 (빈 입력 0건 포함, 결과 없음 제외).
    키워드    = 기준일에 keyword_min_count 건 이상인 키워드만 대상. 이전 날짜에 없으면 0건으로 본다.
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import batch_common as bc  # noqa: E402
import batch_store as store  # noqa: E402

LOG_PREFIX = "[period-compare]"
RISING_LIMIT = 10


def log(message: str) -> None:
    print(f"{LOG_PREFIX} {message}", flush=True)


def load_date_rows(root: str, period) -> list[dict]:
    """날짜별 일간 결과의 상태. 결과 디렉터리가 없으면 MISSING (0건과 구분한다)."""
    rows = []
    for day in period:
        metrics = store.load_daily_metrics(root, day)
        if metrics is None:
            rows.append({"date": day.isoformat(), "result": bc.STATUS_MISSING})
        else:
            rows.append({"date": day.isoformat(), "result": metrics["status"],
                         "input_count": metrics["input"]["row_count"],
                         "metrics_hash": metrics.get("metrics_hash")})
    return rows


def read_counts(spark, root: str, days, filename: str, key: str, schema: str):
    """여러 날짜의 일간 CSV 를 한 번에 읽는다. 경로의 dt=YYYY-MM-DD 가 dt 컬럼이 된다."""
    from pyspark.sql import functions as F

    paths = [str(bc.daily_dir(root, day) / filename) for day in days]
    frame = (spark.read.option("header", True).option("escape", '"')
             .option("basePath", str(Path(root) / "daily"))
             .schema(schema).csv(paths))
    return frame.select(F.col("dt").cast("string").alias("dt"), F.col(key),
                        F.col("article_count").cast("long").alias("article_count"))


def read_db_counts(spark, settings: bc.BatchSettings, period) -> dict[str, int]:
    """비교 기간의 날짜별 입력 건수를 DB 에서 다시 센다 (일간 결과와의 대조용)."""
    start = bc.daily_window(period[0], settings.timezone).start
    end = bc.daily_window(period[-1], settings.timezone).end
    rows = (spark.read.format("jdbc")
            .option("url", settings.jdbc_url)
            .option("driver", "org.postgresql.Driver")
            .option("query", bc.build_period_count_query(settings, start, end))
            .option("user", settings.pg_user)
            .option("password", settings.pg_password)
            .load().collect())
    return {row["dt"]: int(row["row_count"]) for row in rows}


def compare(spark, settings: bc.BatchSettings, base, days: int, date_rows: list[dict],
            known_categories=()) -> dict:
    from pyspark.sql import functions as F

    available = [bc.parse_date(row["date"]) for row in date_rows if row["result"] != bc.STATUS_MISSING]
    base_key = base.isoformat()
    prev_key = (base - timedelta(days=1)).isoformat()
    empty = dict(grid_rows=[], change_rows=[], trend_keywords=[], trend_rows=[], rising_rows=[], new_rows=[])
    if base not in available:
        return bc.build_comparison(base=base, days=days, settings=settings, date_rows=date_rows,
                                   known_categories=known_categories, **empty)

    dates_df = spark.createDataFrame([(day.isoformat(),) for day in available], "dt string")
    earlier_days = sum(1 for day in available if day < base)

    # 분야: (날짜 × 분야) 격자를 만들어 그날 없던 분야를 0건으로 채운다.
    category = read_counts(spark, settings.output_root, available, bc.CATEGORY_CSV, "category",
                           "category string, article_count long, share double")
    grid = (dates_df.crossJoin(category.select("category").distinct())
            .join(category, ["dt", "category"], "left").fillna(0, ["article_count"]))
    totals = grid.groupBy("dt").agg(F.sum("article_count").alias("total"))
    grid = (grid.join(totals, "dt")
            .withColumn("share", F.when(F.col("total") > 0, F.col("article_count") / F.col("total"))
                        .otherwise(F.lit(0.0)))
            .cache())
    base_rows = grid.filter(F.col("dt") == base_key).select(
        "category", F.col("article_count").alias("base_count"), F.col("share").alias("base_share"))
    prev_rows = grid.filter(F.col("dt") == prev_key).select(
        "category", F.col("article_count").alias("prev_count"), F.col("share").alias("prev_share"))
    history = grid.filter(F.col("dt") < base_key).groupBy("category").agg(
        F.avg("article_count").alias("prev_avg"))
    change = (base_rows.join(prev_rows, "category", "left").join(history, "category", "left")
              .withColumn("delta", F.col("base_count") - F.col("prev_count"))
              .withColumn("delta_vs_avg", F.col("base_count") - F.col("prev_avg"))
              .withColumn("share_delta_pp", (F.col("base_share") - F.col("prev_share")) * 100))

    # 키워드: 기준일에 반복된 키워드의 날짜별 건수와, 직전 평균 대비 증가.
    keyword = read_counts(spark, settings.output_root, available, bc.KEYWORD_CSV, "keyword",
                          "keyword string, article_count long").cache()
    base_keywords = (keyword.filter((F.col("dt") == base_key)
                                    & (F.col("article_count") >= settings.keyword_min_count))
                     .select("keyword", F.col("article_count").alias("base_count")))
    top_keywords = [row["keyword"] for row in
                    base_keywords.orderBy(F.col("base_count").desc(), F.col("keyword"))
                    .limit(settings.keyword_top_n).collect()]
    trend_rows = []
    if top_keywords:
        trend_rows = [row.asDict() for row in
                      keyword.filter(F.col("keyword").isin(top_keywords)).collect()]
    rising_rows, new_rows = [], []
    if earlier_days:
        earlier = (keyword.filter(F.col("dt") < base_key).groupBy("keyword")
                   .agg(F.sum("article_count").alias("prev_sum")))
        joined = (base_keywords.join(earlier, "keyword", "left").fillna(0, ["prev_sum"])
                  .withColumn("prev_avg", F.col("prev_sum") / F.lit(earlier_days))
                  .withColumn("delta", F.col("base_count") - F.col("prev_avg"))
                  .cache())
        rising_rows = [row.asDict() for row in
                       joined.filter(F.col("delta") > 0)
                       .orderBy(F.col("delta").desc(), F.col("base_count").desc(), F.col("keyword"))
                       .limit(RISING_LIMIT).collect()]
        new_rows = [row.asDict() for row in
                    joined.filter(F.col("prev_sum") == 0)
                    .orderBy(F.col("base_count").desc(), F.col("keyword"))
                    .limit(RISING_LIMIT).collect()]
        joined.unpersist()

    comparison = bc.build_comparison(
        base=base, days=days, settings=settings, date_rows=date_rows,
        grid_rows=[row.asDict() for row in grid.collect()],
        change_rows=[row.asDict() for row in change.collect()],
        trend_keywords=top_keywords, trend_rows=trend_rows,
        rising_rows=rising_rows, new_rows=new_rows, known_categories=known_categories)
    grid.unpersist()
    keyword.unpersist()
    return comparison


def write_staging(staging: Path, comparison: dict) -> None:
    store.write_json(staging / bc.COMPARISON_FILE, comparison)
    store.write_csv(staging / "category_by_date.csv", ["date", "category", "article_count", "share"],
                    [(row["date"], row["category"], row["article_count"], f"{row['share']:.4f}")
                     for row in comparison["category_by_date"]])
    store.write_csv(staging / "keyword_trend.csv", ["keyword", "date", "article_count"],
                    [(item["keyword"], day, count)
                     for item in comparison["keyword_trend"] for day, count in item["counts"].items()])


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="기간별 지표 비교 (Spark)")
    parser.add_argument("--base-date", required=True, help="기준일 YYYY-MM-DD (비교 기간의 마지막 날)")
    parser.add_argument("--days", type=int, default=None, help="비교 기간 일수 (기본 REPORT_COMPARE_DAYS)")
    parser.add_argument("--staging-dir", required=True, help="결과를 쓸 임시 디렉터리")
    parser.add_argument("--run-id", default="manual", help="Airflow run_id (기록용)")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    settings = bc.BatchSettings.from_env()
    base = bc.parse_date(args.base_date)
    days = args.days if args.days is not None else settings.compare_days
    if days < 2:
        log(f"ERROR 비교 기간은 2일 이상이어야 합니다: days={days}")
        return 2
    period = bc.date_range(base, days)
    known_categories = bc.load_categories(settings.domain_config, settings.default_category)
    log(f"base_date={base} period={period[0]}~{period[-1]} days={days} root={settings.output_root}")

    spark = (SparkSession.builder
             .appName(f"news_period_comparison_{base:%Y%m%d}")
             .config("spark.sql.session.timeZone", settings.timezone)
             .getOrCreate())
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    try:
        date_rows = load_date_rows(settings.output_root, period)
        db_counts = read_db_counts(spark, settings, period)
        for row in date_rows:
            row["db_count"] = db_counts.get(row["date"], 0)
        comparison = compare(spark, settings, base, days, date_rows, known_categories)
        comparison["run"] = {
            "run_id": args.run_id,
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "spark_master": spark.sparkContext.master,
            "spark_app_id": spark.sparkContext.applicationId,
        }
    finally:
        spark.stop()

    staging = store.prepare_staging(args.staging_dir)
    write_staging(staging, comparison)

    for item in comparison["dates"]:
        log(f"date={item['date']} result={item['result']} report_count={item['input_count']} "
            f"db_count={item['db_count']} matches_db={item['matches_db']}")
    totals = comparison["totals"]
    log(f"status={comparison['status']} base={totals['base']} previous_day={totals['previous_day']} "
        f"delta={totals['delta']} prev_avg={totals['prev_avg']} delta_vs_avg={totals['delta_vs_avg']}")
    log(f"mismatched_dates={comparison['checks']['mismatched_dates']} "
        f"missing_dates={comparison['checks']['missing_dates']}")
    log(f"metrics_hash={comparison['metrics_hash']} files={sorted(p.name for p in staging.iterdir())}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
