"""일간 뉴스 리포트 DAG (8회차 F801~F806).

이전 회차가 PostgreSQL(news_article)에 저장한 기사를 매일 다시 읽어 Spark 로 집계하고,
날짜별 결과(JSON·CSV·PDF)를 파일시스템에 저장한다.

작업 흐름
    resolve_window      실행 시각과 처리 대상 기간을 구분해 정한다 (처리 날짜 = 실행 기준 시각의 전날)
    check_input         입력 저장소에 접속해 처리 기간의 행 수를 먼저 센다 (접속 오류는 여기서 재시도)
    spark_aggregate     Spark: 기간의 기사를 읽어 분야별 기사 수·반복 키워드 집계 → 임시 경로
    validate_metrics    사전 조회 건수 = Spark 입력 건수 = 분야별 합계인지 대조 (다르면 반영하지 않음)
    render_report       집계 결과로 PDF 리포트 생성 → 임시 경로
    publish_result      임시 경로 → 최종 경로 반영, 같은 날짜 재실행은 교체, 이력 기록
    compare_gate        기간 비교(심화)를 할지 결정 (REPORT_COMPARE_DAYS < 2 이면 건너뜀)
    spark_period_compare  Spark: 최근 N일의 일간 결과를 비교하고 DB 재조회 건수와 대조
    publish_comparison  해설(규칙 기반 + 생성형 AI)과 비교 PDF 생성, 최종 경로 반영

일정  매일 01:00 (BATCH_SCHEDULE, BATCH_TIMEZONE 기준). 01:00 실행분은 전날 00:00~24:00 을 처리한다.
수동  특정 날짜를 처리하려면 Trigger DAG w/ config 에서 target_date 를 YYYY-MM-DD 로 준다.
        airflow dags trigger daily_news_report --conf '{"target_date": "2026-11-26"}'
"""
from __future__ import annotations

import os
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.models.param import Param
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

SCRIPTS_DIR = Path(__file__).resolve().parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import batch_common as bc  # noqa: E402  (순수 Python 모듈이라 DAG 파싱이 느려지지 않는다)

DAG_ID = "daily_news_report"
TIMEZONE = bc.validate_timezone(os.environ.get("BATCH_TIMEZONE", "") or bc.DEFAULT_TIMEZONE)
SCHEDULE = os.environ.get("BATCH_SCHEDULE", "").strip() or "0 1 * * *"
RETRIES = int(os.environ.get("BATCH_RETRIES", "") or 2)
RETRY_DELAY_MINUTES = int(os.environ.get("BATCH_RETRY_DELAY_MINUTES", "") or 5)

# Spark 실행 설정. 접속 대상(spark://… 또는 local[N])은 Airflow 연결 spark_default 에 있다.
SPARK_CONF = {
    "spark.sql.session.timeZone": TIMEZONE,
    "spark.ui.showConsoleProgress": "false",
    "spark.sql.shuffle.partitions": os.environ.get("SPARK_SHUFFLE_PARTITIONS", "") or "4",
}
if os.environ.get("SPARK_DRIVER_HOST", "").strip():
    # 드라이버는 Airflow 컨테이너에서 실행된다(client 모드). 실행기가 되돌아올 주소를 알려준다.
    SPARK_CONF["spark.driver.host"] = os.environ["SPARK_DRIVER_HOST"].strip()
    SPARK_CONF["spark.driver.bindAddress"] = "0.0.0.0"
SPARK_OPTIONS = dict(
    conn_id="spark_default",
    conf=SPARK_CONF,
    driver_memory=os.environ.get("SPARK_DRIVER_MEMORY", "") or "1g",
    executor_memory=os.environ.get("SPARK_EXECUTOR_MEMORY", "") or "1g",
    verbose=False,
)

WINDOW = "ti.xcom_pull(task_ids='resolve_window')"


def _log(message: str) -> None:
    print(f"[{DAG_ID}] {message}", flush=True)


def _staging(path: str) -> Path:
    """임시 결과 디렉터리. 반영이 끝나면 사라지므로, 없으면 어디서부터 다시 실행할지 알려 주고 실패한다."""
    staging = Path(path)
    if not staging.is_dir():
        raise AirflowFailException(
            f"임시 결과가 없습니다: {staging}. 이미 최종 경로에 반영됐거나 Spark 작업이 결과를 쓰지 못했습니다. "
            "이 작업만 다시 실행하지 말고 spark_aggregate(기간 비교는 spark_period_compare)부터 Clear 하세요.")
    return staging


with DAG(
    dag_id=DAG_ID,
    description="전날 수집한 뉴스를 Spark 로 집계해 날짜별 리포트를 만든다",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 11, 1, tz=TIMEZONE),
    catchup=False,                      # 밀린 날짜는 자동으로 돌리지 않는다. 필요한 날짜는 target_date 나 backfill 로 처리
    max_active_runs=1,                  # 같은 결과 경로를 두 실행이 동시에 바꾸지 않도록 한다
    default_args={
        "owner": "data-pjt",
        "retries": RETRIES,
        "retry_delay": timedelta(minutes=RETRY_DELAY_MINUTES),
        "depends_on_past": False,
    },
    params={
        "target_date": Param(None, type=["null", "string"], pattern=r"^\d{4}-\d{2}-\d{2}$",
                             description="처리 날짜(YYYY-MM-DD, 기준 시간대). 비우면 실행 기준 시각의 전날"),
    },
    tags=["data-pjt", "batch", "spark"],
    doc_md=__doc__,
) as dag:

    @task
    def resolve_window(**context) -> dict:
        """실행 시각과 처리 대상 기간을 구분한다."""
        dag_run = context["dag_run"]
        override = (dag_run.conf or {}).get("target_date") or context["params"].get("target_date")
        # 예약·backfill 실행: 그 회차의 예정 시각(data_interval_end). 수동 실행: 실행을 누른 시각.
        manual = str(getattr(dag_run.run_type, "value", dag_run.run_type)) == "manual"
        basis = context["logical_date"] if manual else context["data_interval_end"]
        target = bc.resolve_target_date(basis, TIMEZONE, override)
        window = bc.daily_window(target, TIMEZONE)
        settings = bc.BatchSettings.from_env()
        token = bc.safe_token(dag_run.run_id)
        info = {
            **window.to_dict(),
            "run_id": dag_run.run_id,
            "run_type": "manual" if manual else str(getattr(dag_run.run_type, "value", dag_run.run_type)),
            "run_basis": basis.isoformat(),
            "target_date_source": "conf.target_date" if override else "run_basis - 1 day",
            "output_root": settings.output_root,
            "daily_staging": str(bc.staging_dir(settings.output_root, "daily", target, token)),
            "comparison_staging": str(bc.staging_dir(settings.output_root, "comparison", target, token)),
            "compare_days": settings.compare_days,
        }
        _log(f"run_id={dag_run.run_id} run_type={info['run_type']} run_basis={info['run_basis']}")
        _log(f"target_date={info['target_date']} ({info['target_date_source']}) "
             f"window=[{info['start']}, {info['end']}) utc=[{info['start_utc']}, {info['end_utc']})")
        return info

    @task
    def check_input(window: dict) -> dict:
        """입력 조회값: Spark 를 띄우기 전에 처리 기간의 행 수를 DB 에서 직접 센다."""
        import psycopg2

        settings = bc.BatchSettings.from_env()
        period = bc.daily_window(bc.parse_date(window["target_date"]), TIMEZONE)
        conn = psycopg2.connect(host=settings.pg_host, port=settings.pg_port, dbname=settings.pg_db,
                                user=settings.pg_user, password=settings.pg_password, connect_timeout=10)
        try:
            with conn.cursor() as cursor:
                cursor.execute(bc.build_count_query(settings), (period.start, period.end))
                row_count, distinct_urls, first_seen, last_seen = cursor.fetchone()
        finally:
            conn.close()
        result = {
            "row_count": int(row_count),
            "distinct_urls": int(distinct_urls),
            "first_event_time": first_seen.isoformat() if first_seen else None,
            "last_event_time": last_seen.isoformat() if last_seen else None,
            "window_closed": period.is_closed(pendulum.now("UTC")),
        }
        _log(f"input table={settings.input_table} time_column={settings.time_column} "
             f"window=[{window['start']}, {window['end']}) row_count={result['row_count']} "
             f"distinct_urls={result['distinct_urls']} first={result['first_event_time']} "
             f"last={result['last_event_time']} window_closed={result['window_closed']}")
        if result["row_count"] == 0:
            if settings.fail_on_empty:
                raise AirflowFailException(
                    f"빈 입력: {window['target_date']} 처리 기간에 행이 없습니다 (REPORT_FAIL_ON_EMPTY=true)")
            _log("빈 입력입니다. 정책에 따라 실패로 처리하지 않고 status=EMPTY 결과를 만듭니다.")
        return result

    spark_aggregate = SparkSubmitOperator(
        task_id="spark_aggregate",
        application=str(SCRIPTS_DIR / "spark_daily_report.py"),
        name="daily_news_report_{{ " + WINDOW + "['target_date'] }}",
        application_args=[
            "--target-date", "{{ " + WINDOW + "['target_date'] }}",
            "--staging-dir", "{{ " + WINDOW + "['daily_staging'] }}",
            "--run-id", "{{ run_id }}",
            "--expected-count", "{{ ti.xcom_pull(task_ids='check_input')['row_count'] }}",
        ],
        **SPARK_OPTIONS,
    )

    @task
    def validate_metrics(window: dict, precheck: dict) -> dict:
        """입력 조회 건수와 집계 수치를 대조한다. 어긋나면 최종 경로를 바꾸지 않고 실패한다."""
        import batch_store as store

        staging = _staging(window["daily_staging"])
        metrics = store.read_json(staging / bc.DAILY_METRICS_FILE)
        info, checks = metrics["input"], metrics["checks"]
        _log(f"target_date={metrics['target_date']} status={metrics['status']} "
             f"precheck_rows={precheck['row_count']} spark_rows={info['row_count']} "
             f"articles={info['article_count']} category_sum={checks['category_sum']} "
             f"source_sum={checks['source_sum']} metrics_hash={metrics['metrics_hash']}")
        if metrics["target_date"] != window["target_date"]:
            raise AirflowFailException(
                f"처리 날짜 불일치: 요청 {window['target_date']} / 결과 {metrics['target_date']}")
        if not (checks["category_sum_equals_input"] and checks["source_sum_equals_input"]):
            raise AirflowFailException("집계 합계가 입력 기사 수와 다릅니다 (집계 로직 오류)")
        if info["row_count"] != precheck["row_count"]:
            message = (f"사전 조회 {precheck['row_count']}행과 Spark 조회 {info['row_count']}행이 다릅니다. "
                       "두 조회 사이에 입력이 바뀌었습니다.")
            if precheck["window_closed"]:
                raise AirflowFailException(message + " 이 실행을 Clear 해 처음부터 다시 실행하세요.")
            _log("WARN " + message + " 처리 기간이 아직 끝나지 않아 경고만 남깁니다.")
        return {"status": metrics["status"], "row_count": info["row_count"],
                "article_count": info["article_count"], "metrics_hash": metrics["metrics_hash"]}

    @task
    def render_report(window: dict) -> str:
        """집계 결과를 PDF 로 만든다 (임시 경로)."""
        import batch_report as report
        import batch_store as store

        staging = _staging(window["daily_staging"])
        metrics = store.read_json(staging / bc.DAILY_METRICS_FILE)
        pdf_path = staging / bc.daily_pdf_name(bc.parse_date(window["target_date"]))
        report.render_daily_pdf(metrics, pdf_path)
        _log(f"pdf={pdf_path} bytes={pdf_path.stat().st_size} sha256={bc.file_sha256(pdf_path)}")
        return str(pdf_path)

    @task
    def publish_result(window: dict) -> dict:
        """임시 결과를 최종 경로에 반영한다. 같은 날짜가 이미 있으면 교체한다."""
        import batch_store as store

        target = bc.parse_date(window["target_date"])
        pdf_name = bc.daily_pdf_name(target)
        record = store.publish(
            window["daily_staging"], bc.daily_dir(window["output_root"], target),
            payload_file=bc.DAILY_METRICS_FILE,
            required_files=[bc.DAILY_METRICS_FILE, bc.CATEGORY_CSV, bc.KEYWORD_CSV, bc.SOURCE_CSV, pdf_name],
            run_id=window["run_id"])
        _log(f"action={record['action']} final_dir={record['final_dir']} status={record['status']} "
             f"metrics_hash={record['metrics_hash']} previous_metrics_hash={record['previous_metrics_hash']}")
        for name, digest in record["files"].items():
            _log(f"file {name} sha256={digest}")
        return {key: record[key] for key in ("action", "final_dir", "status", "metrics_hash",
                                             "previous_metrics_hash")}

    @task
    def compare_gate(window: dict) -> int:
        """기간 비교(심화)는 일간 결과가 반영된 뒤에만, 그리고 2일 이상 비교할 때만 실행한다."""
        days = int(window["compare_days"])
        if days < 2:
            raise AirflowSkipException(f"REPORT_COMPARE_DAYS={days}: 기간 비교를 건너뜁니다")
        _log(f"compare base_date={window['target_date']} days={days}")
        return days

    spark_period_compare = SparkSubmitOperator(
        task_id="spark_period_compare",
        application=str(SCRIPTS_DIR / "spark_period_compare.py"),
        name="news_period_comparison_{{ " + WINDOW + "['target_date'] }}",
        application_args=[
            "--base-date", "{{ " + WINDOW + "['target_date'] }}",
            "--days", "{{ " + WINDOW + "['compare_days'] }}",
            "--staging-dir", "{{ " + WINDOW + "['comparison_staging'] }}",
            "--run-id", "{{ run_id }}",
        ],
        **SPARK_OPTIONS,
    )

    @task
    def publish_comparison(window: dict) -> dict:
        """해설과 비교 PDF 를 만들고 최종 경로에 반영한다."""
        import batch_commentary as commentary
        import batch_report as report
        import batch_store as store

        base = bc.parse_date(window["target_date"])
        staging = _staging(window["comparison_staging"])
        comparison = store.read_json(staging / bc.COMPARISON_FILE)
        notes = commentary.generate(comparison)
        store.write_json(staging / "commentary.json", notes)
        pdf_name = bc.comparison_pdf_name(base)
        report.render_comparison_pdf(comparison, notes, staging / pdf_name)
        record = store.publish(
            staging, bc.comparison_dir(window["output_root"], base),
            payload_file=bc.COMPARISON_FILE, required_files=[bc.COMPARISON_FILE, pdf_name],
            run_id=window["run_id"], extra={"commentary_source": notes["source"]})
        for item in comparison["dates"]:
            _log(f"date={item['date']} result={item['result']} report_count={item['input_count']} "
                 f"db_count={item['db_count']} matches_db={item['matches_db']}")
        _log(f"action={record['action']} final_dir={record['final_dir']} status={record['status']} "
             f"commentary={notes['source']} {notes['note']}".rstrip())
        if comparison["checks"]["mismatched_dates"]:
            _log("WARN 일간 결과와 DB 재조회 건수가 다른 날짜가 있습니다: "
                 + ", ".join(comparison["checks"]["mismatched_dates"]) + " → 해당 날짜를 다시 실행하세요")
        return {key: record[key] for key in ("action", "final_dir", "status", "metrics_hash")}

    window = resolve_window()
    precheck = check_input(window)
    validated = validate_metrics(window, precheck)
    rendered = render_report(window)
    published = publish_result(window)
    gate = compare_gate(window)
    compared = publish_comparison(window)

    precheck >> spark_aggregate >> validated >> rendered >> published >> gate >> spark_period_compare >> compared
