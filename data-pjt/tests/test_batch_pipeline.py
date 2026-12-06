"""8회차 Spark 집계·기간 비교·PDF·DAG 정의 검증.

PySpark(+Java), matplotlib, Airflow 가 있는 환경에서만 실행되고 없으면 건너뛴다.
배치 컨테이너 안에서는 모두 실행된다:
    docker compose -f docker-compose-airflow-spark.yml exec airflow-scheduler \
        python -m unittest discover -s /opt/airflow/tests -p "test_batch_*.py" -v
"""
import importlib.util
import os
import shutil
import sys
import tempfile
import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

_SCRIPTS = Path(os.environ.get("BATCH_SCRIPTS_DIR") or Path(__file__).resolve().parents[1] / "batch" / "dags" / "scripts")
if not _SCRIPTS.is_dir():
    _SCRIPTS = Path("/opt/airflow/dags/scripts")
sys.path.insert(0, str(_SCRIPTS))

import batch_common as bc  # noqa: E402

try:
    bc.validate_timezone(bc.DEFAULT_TIMEZONE)
except Exception as exc:  # Windows 호스트에는 시간대 DB 가 없을 수 있다
    raise unittest.SkipTest(f"시간대 DB 가 없어 건너뜀 (python -m pip install tzdata): {exc}")
import batch_store as store  # noqa: E402

HAS_SPARK = importlib.util.find_spec("pyspark") is not None and shutil.which("java") is not None
HAS_MATPLOTLIB = importlib.util.find_spec("matplotlib") is not None
HAS_AIRFLOW = (importlib.util.find_spec("airflow") is not None
               and importlib.util.find_spec("airflow.providers.apache.spark") is not None)
KST = ZoneInfo("Asia/Seoul")
KNOWN = ["정치", "경제", "스포츠", "미분류"]
INPUT_SCHEMA = ("id long, url string, source string, category string, enrich_status string, "
                "keywords_json string, event_time timestamp")


def article(index, day, category, keywords, url=None, source="경향신문", status="gms"):
    moment = datetime.combine(day, datetime.min.time(), tzinfo=KST) + timedelta(hours=9, minutes=index)
    return (index, url or f"https://example.com/{day}/{index}", source, category, status, keywords, moment)


@unittest.skipUnless(HAS_SPARK, "PySpark 또는 Java 가 없어 건너뜀")
class SparkAggregationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import warnings

        from pyspark.sql import SparkSession

        warnings.filterwarnings("ignore", category=ResourceWarning)   # py4j 소켓 경고는 검증과 무관
        cls.spark = (SparkSession.builder.master("local[1]").appName("test_batch")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "1")
                     .config("spark.sql.session.timeZone", "Asia/Seoul")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        import spark_daily_report
        import spark_period_compare
        cls.daily, cls.compare = spark_daily_report, spark_period_compare

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def aggregate(self, rows, day=date(2026, 11, 26), settings=None):
        settings = settings or bc.BatchSettings()
        frame = self.spark.createDataFrame(rows, INPUT_SCHEMA)
        cleaned = self.daily.clean_articles(frame, settings.default_category)
        return self.daily.aggregate(cleaned, settings, bc.daily_window(day), KNOWN, expected_count=len(rows))

    def test_category_counts_and_missing_values(self):
        day = date(2026, 11, 26)
        metrics, _ = self.aggregate([
            article(1, day, "정치", '["국회", "예산안"]'),
            article(2, day, "정치", '["국회"]'),
            article(3, day, "경제", '["금리"]'),
            article(4, day, "   ", None),                       # 분야 공백, 키워드 NULL
            article(5, day, None, '{"not": "an array"}'),       # 분야 NULL, 키워드가 배열이 아님
        ])
        counts = {item["category"]: item["article_count"] for item in metrics["metrics"]["category_counts"]}
        self.assertEqual(counts, {"정치": 2, "미분류": 2, "경제": 1, "스포츠": 0})
        self.assertEqual(metrics["input"]["article_count"], 5)
        self.assertEqual(metrics["input"]["uncategorized_count"], 2)
        self.assertEqual(metrics["input"]["no_keywords_count"], 2)
        self.assertEqual(metrics["input"]["keywords_unparseable_count"], 1)
        self.assertTrue(metrics["checks"]["category_sum_equals_input"])
        self.assertTrue(metrics["checks"]["source_sum_equals_input"])
        self.assertTrue(metrics["precheck"]["matches"])
        self.assertEqual(metrics["input"]["first_event_time"], "2026-11-26T09:01:00+09:00")

    def test_keywords_are_normalised_and_counted_once_per_article(self):
        day = date(2026, 11, 26)
        metrics, all_keywords = self.aggregate([
            article(1, day, "경제", '["Ukraine", " ukraine ", "무역  협상", ""]'),   # 대소문자·공백·중복·빈 값
            article(2, day, "경제", '["UKRAINE", "무역 협상", "금리"]'),
            article(3, day, "경제", '["금리"]'),
        ])
        counts = {item["keyword"]: item["article_count"] for item in all_keywords}
        self.assertEqual(counts, {"ukraine": 2, "무역 협상": 2, "금리": 2})
        self.assertEqual([item["keyword"] for item in metrics["metrics"]["keyword_counts"]],
                         ["ukraine", "금리", "무역 협상"])       # 건수가 같으면 이름순으로 고정

    def test_duplicate_url_is_counted_once(self):
        day = date(2026, 11, 26)
        metrics, _ = self.aggregate([
            article(1, day, "정치", '["국회"]', url="https://example.com/same"),
            article(2, day, "경제", '["금리"]', url="https://example.com/same"),   # id 가 큰 행을 남긴다
            article(3, day, "경제", '["금리"]'),
        ])
        self.assertEqual((metrics["input"]["row_count"], metrics["input"]["article_count"],
                          metrics["input"]["duplicates_dropped"]), (3, 2, 1))
        counts = {item["category"]: item["article_count"] for item in metrics["metrics"]["category_counts"]}
        self.assertEqual((counts["경제"], counts["정치"]), (2, 0))

    def test_empty_input(self):
        metrics, all_keywords = self.aggregate([])
        self.assertEqual(metrics["status"], bc.STATUS_EMPTY)
        self.assertEqual(metrics["input"]["article_count"], 0)
        self.assertEqual(all_keywords, [])
        self.assertTrue(all(item["article_count"] == 0 for item in metrics["metrics"]["category_counts"]))

    def test_same_input_gives_same_hash(self):
        day = date(2026, 11, 26)
        rows = [article(1, day, "정치", '["국회"]'), article(2, day, "경제", '["금리", "국회"]')]
        first, _ = self.aggregate(rows)
        second, _ = self.aggregate(list(reversed(rows)))
        self.assertEqual(first["metrics_hash"], second["metrics_hash"])

    def test_period_comparison_reads_published_daily_results(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = replace(bc.BatchSettings(), output_root=tmp)
            days = {
                date(2026, 11, 24): [article(1, date(2026, 11, 24), "정치", '["국회", "예산안"]'),
                                     article(2, date(2026, 11, 24), "정치", '["국회"]')],
                date(2026, 11, 25): [],                                               # 빈 입력 날짜
                date(2026, 11, 26): [article(1, date(2026, 11, 26), "스포츠", '["리그", "국회"]'),
                                     article(2, date(2026, 11, 26), "스포츠", '["리그", "국회"]'),
                                     article(3, date(2026, 11, 26), "정치", '["국회"]')],
            }
            for day, rows in days.items():
                metrics, all_keywords = self.aggregate(rows, day, settings)
                staging = store.prepare_staging(bc.staging_dir(tmp, "daily", day, "test"))
                self.daily.write_staging(staging, metrics, all_keywords)
                store.publish(staging, bc.daily_dir(tmp, day), payload_file=bc.DAILY_METRICS_FILE,
                              required_files=[bc.DAILY_METRICS_FILE, bc.CATEGORY_CSV, bc.KEYWORD_CSV])
            base = date(2026, 11, 26)
            period = bc.date_range(base, 4)                                           # 11-23 은 결과 없음
            date_rows = self.compare.load_date_rows(tmp, period)
            for row, db_count in zip(date_rows, [0, 2, 0, 4]):                        # 11-26 은 DB 에 1건 더 있음
                row["db_count"] = db_count
            comparison = self.compare.compare(self.spark, settings, base, 4, date_rows, KNOWN)

        self.assertEqual([item["result"] for item in comparison["dates"]], ["MISSING", "OK", "EMPTY", "OK"])
        totals = comparison["totals"]
        self.assertEqual((totals["base"], totals["previous_day"], totals["delta"]), (3, 0, 3))
        self.assertIsNone(totals["delta_pct"])                                        # 전일 0건이면 증감률 없음
        self.assertEqual((totals["prev_days"], totals["prev_avg"]), (2, 1.0))
        change = {item["category"]: item for item in comparison["category_change"]}
        self.assertEqual((change["스포츠"]["base_count"], change["스포츠"]["prev_count"], change["스포츠"]["delta"]),
                         (2, 0, 2))
        self.assertEqual(change["정치"]["prev_avg"], 1.0)                             # (2 + 0) / 2일
        trend = {item["keyword"]: item["counts"] for item in comparison["keyword_trend"]}
        self.assertEqual(trend["국회"], {"2026-11-24": 2, "2026-11-25": 0, "2026-11-26": 3})
        self.assertEqual(trend["리그"], {"2026-11-24": 0, "2026-11-25": 0, "2026-11-26": 2})
        self.assertEqual([item["keyword"] for item in comparison["new_keywords"]], ["리그"])
        self.assertEqual(comparison["checks"]["mismatched_dates"], ["2026-11-26"])
        self.assertEqual(comparison["checks"]["missing_dates"], ["2026-11-23"])
        self.assertEqual(comparison["status"], bc.STATUS_OK)


@unittest.skipUnless(HAS_MATPLOTLIB, "matplotlib 이 없어 건너뜀")
class ReportTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def metrics(self, rows=42):
        metrics, _ = bc.build_daily_metrics(
            window=bc.daily_window(date(2026, 11, 26)), settings=bc.BatchSettings(), raw_rows=rows, rows=rows,
            category_rows=[("정치", 30), ("경제", 12)] if rows else [],
            source_rows=[("경향신문", rows)] if rows else [], status_rows=[("gms", rows)] if rows else [],
            keyword_rows=[("금리", 3), ("환율", 2)] if rows else [], known_categories=KNOWN, expected_count=rows)
        return metrics

    def test_daily_pdf_is_reproducible(self):
        import batch_report as report

        first, second = self.dir / "a.pdf", self.dir / "b.pdf"
        report.render_daily_pdf(self.metrics(), first)
        report.render_daily_pdf(self.metrics(), second)
        self.assertTrue(first.read_bytes().startswith(b"%PDF"))
        self.assertEqual(bc.file_sha256(first), bc.file_sha256(second))   # 같은 지표 → 같은 파일
        self.assertNotIn(b"/CreationDate", first.read_bytes())

    def test_empty_input_still_produces_a_report(self):
        import batch_report as report

        path = self.dir / "empty.pdf"
        report.render_daily_pdf(self.metrics(rows=0), path)
        self.assertGreater(path.stat().st_size, 1000)

    def test_comparison_pdf_with_and_without_previous_results(self):
        import batch_commentary as commentary
        import batch_report as report

        rows = [{"date": "2026-11-25", "result": "OK", "input_count": 40, "metrics_hash": "b" * 64, "db_count": 40},
                {"date": "2026-11-26", "result": "OK", "input_count": 42, "metrics_hash": "c" * 64, "db_count": 42}]
        full = bc.build_comparison(
            base=date(2026, 11, 26), days=3, settings=bc.BatchSettings(), date_rows=rows,
            grid_rows=[{"dt": "2026-11-25", "category": "정치", "article_count": 40, "share": 1.0},
                       {"dt": "2026-11-26", "category": "정치", "article_count": 30, "share": 0.7143},
                       {"dt": "2026-11-26", "category": "기타분야", "article_count": 12, "share": 0.2857}],
            change_rows=[{"category": "정치", "base_count": 30, "base_share": 0.7143, "prev_count": 40,
                          "delta": -10, "prev_avg": 40.0, "delta_vs_avg": -10.0, "share_delta_pp": -28.57}],
            trend_keywords=["금리"], trend_rows=[{"dt": "2026-11-26", "keyword": "금리", "article_count": 3}],
            rising_rows=[{"keyword": "금리", "base_count": 3, "prev_avg": 0.0, "delta": 3.0}],
            new_rows=[{"keyword": "금리", "base_count": 3, "prev_avg": 0.0, "delta": 3.0}], known_categories=KNOWN)
        alone = bc.build_comparison(
            base=date(2026, 11, 26), days=3, settings=bc.BatchSettings(), date_rows=rows[1:],
            grid_rows=[], change_rows=[], trend_keywords=[], trend_rows=[], rising_rows=[], new_rows=[])
        for name, comparison in (("full.pdf", full), ("alone.pdf", alone)):
            path = self.dir / name
            report.render_comparison_pdf(comparison, commentary.generate(comparison, {}), path)
            self.assertTrue(path.read_bytes().startswith(b"%PDF"), name)

    def test_wrap_text_measures_rendered_width(self):
        import batch_report as report

        text = "기준일 2026-11-26 기사 수는 42건으로 전일(2026-11-25, 40건)보다 +2건, +5.0% 늘었습니다. " * 3
        lines = report.wrap_text(text.strip(), 300, 9.5)
        self.assertGreater(len(lines), 2)
        self.assertTrue(all(report.text_width(line, 9.5) <= 300 for line in lines))
        self.assertEqual(" ".join(lines), text.strip())                      # 글자를 잃지 않는다
        long_word = "가" * 80                                                # 공백 없는 긴 토막도 나뉜다
        parts = report.wrap_text(long_word, 300, 9.5)
        self.assertEqual("".join(parts), long_word)
        self.assertTrue(all(report.text_width(part, 9.5) <= 300 for part in parts))

    def test_more_than_eight_categories_fold_into_one_neutral_group(self):
        import batch_report as report

        order = [f"분야{i}" for i in range(10)] + ["미분류"]
        named, colors = report.category_colors(order, "미분류")
        self.assertEqual(len(named), 8)
        self.assertEqual(len(set(colors.values())), 8)
        self.assertNotIn("미분류", colors)


@unittest.skipUnless(HAS_AIRFLOW, "Airflow 또는 Spark provider 가 없어 건너뜀")
class DagDefinitionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.home = tempfile.TemporaryDirectory()
        os.environ.setdefault("AIRFLOW_HOME", cls.home.name)
        os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "false")
        dag_file = _SCRIPTS.parent / "daily_news_report_dag.py"
        spec = importlib.util.spec_from_file_location("daily_news_report_dag", dag_file)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        cls.module, cls.dag = module, module.dag

    @classmethod
    def tearDownClass(cls):
        cls.home.cleanup()

    def test_schedule_and_retry_policy(self):
        self.assertEqual(self.dag.dag_id, "daily_news_report")
        self.assertEqual(self.dag.timetable.summary, self.module.SCHEDULE)
        self.assertEqual(self.dag.timezone.name, self.module.TIMEZONE)
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)
        for task in self.dag.tasks:
            self.assertEqual(task.retries, self.module.RETRIES, task.task_id)

    def test_task_dependencies_follow_input_analysis_store(self):
        order = [task.task_id for task in self.dag.topological_sort()]
        self.assertEqual(order, ["resolve_window", "check_input", "spark_aggregate", "validate_metrics",
                                 "render_report", "publish_result", "compare_gate", "spark_period_compare",
                                 "publish_comparison"])
        self.assertEqual(self.dag.get_task("publish_result").upstream_task_ids, {"resolve_window", "render_report"})
        self.assertIn("publish_result", self.dag.get_task("compare_gate").upstream_task_ids)

    def test_spark_tasks_receive_processing_date_not_run_date(self):
        task = self.dag.get_task("spark_aggregate")
        args = list(task.application_args)
        self.assertEqual(args[0], "--target-date")
        self.assertIn("resolve_window", args[1])
        self.assertIn("check_input", args[args.index("--expected-count") + 1])
        self.assertTrue(Path(task.application).is_file())
        self.assertTrue(Path(self.dag.get_task("spark_period_compare").application).is_file())
        self.assertNotIn("PASSWORD", " ".join(args).upper())   # 비밀번호는 명령줄 인자로 넘기지 않는다


if __name__ == "__main__":
    unittest.main()
