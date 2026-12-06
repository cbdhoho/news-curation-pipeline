"""8회차 배치 공통 규칙: 처리 기간, 설정 검증, 입력 조회 SQL, 지표 구성과 해시 (Spark·DB 불필요)."""
import os
import sys
import unittest
from datetime import date, datetime, timezone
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

KST = ZoneInfo("Asia/Seoul")
SETTINGS = bc.BatchSettings()


def daily(rows=42, raw_rows=None, expected=None, categories=None, keywords=None, known=()):
    window = bc.daily_window(date(2026, 11, 26))
    return bc.build_daily_metrics(
        window=window, settings=SETTINGS, raw_rows=rows if raw_rows is None else raw_rows, rows=rows,
        category_rows=categories if categories is not None else [("정치", 30), ("경제", 12)],
        source_rows=[("경향신문", rows)] if rows else [],
        status_rows=[("gms", rows)] if rows else [],
        keyword_rows=keywords if keywords is not None else [("금리", 3), ("환율", 3), ("수출", 1)],
        quality={"uncategorized": 0, "no_keywords": 1, "keywords_unparseable": 0},
        known_categories=known, expected_count=expected)


class WindowTest(unittest.TestCase):
    def test_daily_window_is_half_open_local_day(self):
        window = bc.daily_window(date(2026, 11, 26), "Asia/Seoul")
        self.assertEqual(window.start_iso, "2026-11-26T00:00:00+09:00")
        self.assertEqual(window.end_iso, "2026-11-27T00:00:00+09:00")
        payload = window.to_dict()
        self.assertEqual(payload["start_utc"], "2026-11-25T15:00:00Z")
        self.assertEqual(payload["end_utc"], "2026-11-26T15:00:00Z")
        self.assertEqual(payload["boundary"], "[start, end)")

    def test_consecutive_windows_share_no_instant(self):
        first = bc.daily_window(date(2026, 11, 25))
        second = bc.daily_window(date(2026, 11, 26))
        self.assertEqual(first.end, second.start)  # 종료 시각은 다음 날의 시작 → 어느 행도 두 번 세지 않는다

    def test_window_closed(self):
        window = bc.daily_window(date(2026, 11, 26))
        self.assertFalse(window.is_closed(datetime(2026, 11, 26, 23, 59, 59, tzinfo=KST)))
        self.assertTrue(window.is_closed(datetime(2026, 11, 27, 0, 0, 0, tzinfo=KST)))

    def test_target_date_is_previous_local_day(self):
        run = datetime(2026, 11, 27, 1, 0, tzinfo=KST)                 # 매일 01:00 KST 실행
        self.assertEqual(bc.resolve_target_date(run, "Asia/Seoul"), date(2026, 11, 26))

    def test_target_date_uses_local_date_not_utc_date(self):
        run = datetime(2026, 11, 26, 16, 0, tzinfo=timezone.utc)       # = 11-27 01:00 KST
        self.assertEqual(bc.resolve_target_date(run, "Asia/Seoul"), date(2026, 11, 26))
        self.assertEqual(bc.resolve_target_date(run, "UTC"), date(2026, 11, 25))

    def test_target_date_override_and_validation(self):
        run = datetime(2026, 11, 27, 1, 0, tzinfo=KST)
        self.assertEqual(bc.resolve_target_date(run, "Asia/Seoul", "2026-11-20"), date(2026, 11, 20))
        with self.assertRaises(ValueError):
            bc.resolve_target_date(run, "Asia/Seoul", "20261120")
        with self.assertRaises(ValueError):
            bc.resolve_target_date(datetime(2026, 11, 27, 1, 0), "Asia/Seoul")  # 시간대 없는 시각

    def test_date_range(self):
        self.assertEqual(bc.date_range(date(2026, 11, 26), 3),
                         [date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 26)])
        with self.assertRaises(ValueError):
            bc.date_range(date(2026, 11, 26), 0)


class SettingsTest(unittest.TestCase):
    def test_defaults_match_previous_round_storage(self):
        settings = bc.BatchSettings.from_env({})
        self.assertEqual((settings.input_table, settings.time_column), ("news_article", "collected_at"))
        self.assertEqual(settings.jdbc_url, "jdbc:postgresql://localhost:5432/news")
        self.assertEqual((settings.keyword_top_n, settings.keyword_min_count, settings.compare_days), (15, 2, 7))
        self.assertFalse(settings.fail_on_empty)

    def test_env_overrides(self):
        settings = bc.BatchSettings.from_env({
            "POSTGRES_HOST": "postgres", "POSTGRES_PORT": "5432", "POSTGRES_PASSWORD": "pw",
            "BATCH_TIME_COLUMN": "published_at", "REPORT_KEYWORD_TOP_N": "5",
            "REPORT_FAIL_ON_EMPTY": "true", "BATCH_OUTPUT_DIR": "/data/out"})
        self.assertEqual(settings.jdbc_url, "jdbc:postgresql://postgres:5432/news")
        self.assertEqual((settings.time_column, settings.keyword_top_n), ("published_at", 5))
        self.assertTrue(settings.fail_on_empty)
        self.assertEqual(settings.output_root, "/data/out")

    def test_rejects_values_that_would_change_the_query(self):
        for env in ({"BATCH_INPUT_TABLE": "news_article; DROP TABLE news_article"},
                    {"BATCH_TIME_COLUMN": "collected_at) OR (1=1"},
                    {"BATCH_TIMEZONE": "Asia/Seoul'; --"},
                    {"BATCH_TIMEZONE": "Mars/Olympus"},
                    {"REPORT_KEYWORD_MIN_COUNT": "0"},
                    {"REPORT_FAIL_ON_EMPTY": "maybe"}):
            with self.subTest(env=env):
                with self.assertRaises(Exception):
                    bc.BatchSettings.from_env(env)

    def test_load_categories(self):
        domain = Path(__file__).resolve().parents[1] / "config" / "domain.json"
        if domain.is_file():
            categories = bc.load_categories(domain)
            self.assertIn("정치", categories)
            self.assertEqual(categories[-1], "미분류")
        self.assertEqual(bc.load_categories("/no/such/domain.json"), [])
        self.assertEqual(bc.load_categories(""), [])


class QueryTest(unittest.TestCase):
    def test_input_query_uses_explicit_offsets_and_needed_columns_only(self):
        window = bc.daily_window(date(2026, 11, 26))
        sql = bc.build_input_query(SETTINGS, window)
        self.assertIn("collected_at >= TIMESTAMPTZ '2026-11-26T00:00:00+09:00'", sql)
        self.assertIn("collected_at < TIMESTAMPTZ '2026-11-27T00:00:00+09:00'", sql)
        self.assertIn("CAST(keywords AS TEXT) AS keywords_json", sql)
        self.assertNotIn("embedding", sql)   # VECTOR 는 JDBC 가 읽지 못하므로 조회하지 않는다
        self.assertNotIn("*", sql)

    def test_count_query_binds_the_same_boundary(self):
        sql = bc.build_count_query(SETTINGS)
        self.assertIn("collected_at >= %s AND collected_at < %s", sql)
        self.assertIn("COUNT(DISTINCT url)", sql)

    def test_period_count_query_groups_by_local_date(self):
        start = bc.daily_window(date(2026, 11, 20)).start
        end = bc.daily_window(date(2026, 11, 26)).end
        sql = bc.build_period_count_query(SETTINGS, start, end)
        self.assertIn("AT TIME ZONE 'Asia/Seoul'", sql)
        self.assertIn("'2026-11-20T00:00:00+09:00'", sql)
        self.assertIn("'2026-11-27T00:00:00+09:00'", sql)


class DailyMetricsTest(unittest.TestCase):
    def test_counts_are_sorted_and_checked_against_input(self):
        metrics, all_keywords = daily(known=["정치", "경제", "사회", "미분류"])
        categories = metrics["metrics"]["category_counts"]
        self.assertEqual([item["category"] for item in categories], ["정치", "경제", "미분류", "사회"])
        self.assertEqual([item["article_count"] for item in categories], [30, 12, 0, 0])
        self.assertEqual(categories[0]["share"], round(30 / 42, 4))
        self.assertTrue(metrics["checks"]["category_sum_equals_input"])
        self.assertEqual(metrics["checks"]["category_sum"], 42)
        self.assertEqual(metrics["status"], bc.STATUS_OK)
        self.assertEqual(len(all_keywords), 3)

    def test_repeated_keywords_only_and_tie_break_by_name(self):
        metrics, _ = daily()
        keywords = metrics["metrics"]["keyword_counts"]
        self.assertEqual([item["keyword"] for item in keywords], ["금리", "환율"])  # 1건짜리 '수출' 제외
        self.assertEqual(metrics["metrics"]["keyword_summary"],
                         {"distinct_keywords": 3, "repeated_keywords": 2, "min_repeat": 2, "top_n": 15})

    def test_sum_mismatch_is_reported(self):
        metrics, _ = daily(rows=42, categories=[("정치", 30), ("경제", 10)])
        self.assertFalse(metrics["checks"]["category_sum_equals_input"])

    def test_empty_input_is_a_status_not_an_error(self):
        metrics, all_keywords = daily(rows=0, categories=[], keywords=[], known=["정치"])
        self.assertEqual(metrics["status"], bc.STATUS_EMPTY)
        self.assertEqual(metrics["input"]["article_count"], 0)
        self.assertEqual(metrics["metrics"]["category_counts"],
                         [{"category": "정치", "article_count": 0, "share": 0.0}])
        self.assertEqual(all_keywords, [])
        self.assertTrue(metrics["checks"]["category_sum_equals_input"])
        self.assertIn("없습니다", bc.describe_daily(metrics)[0])

    def test_hash_ignores_row_order_and_run_info(self):
        first, _ = daily(categories=[("정치", 30), ("경제", 12)], expected=42)
        second, _ = daily(categories=[("경제", 12), ("정치", 30)])
        second["run"] = {"run_id": "another", "generated_at": "2026-11-27T02:00:00Z"}
        self.assertEqual(first["metrics_hash"], second["metrics_hash"])
        self.assertEqual(bc.compute_hash(second, bc.DAILY_HASH_KEYS), second["metrics_hash"])
        self.assertEqual(first["precheck"], {"row_count": 42, "matches": True})

    def test_hash_changes_with_the_data(self):
        first, _ = daily()
        second, _ = daily(categories=[("정치", 29), ("경제", 13)])
        self.assertNotEqual(first["metrics_hash"], second["metrics_hash"])

    def test_precheck_mismatch(self):
        metrics, _ = daily(rows=42, expected=41)
        self.assertFalse(metrics["precheck"]["matches"])

    def test_description_quotes_the_metrics(self):
        metrics, _ = daily()
        text = " ".join(bc.describe_daily(metrics))
        self.assertIn("42건", text)
        self.assertIn("정치 30건(71.4%)", text)
        self.assertIn("금리(3)", text)


class ComparisonTest(unittest.TestCase):
    def build(self, date_rows, **overrides):
        args = dict(
            base=date(2026, 11, 26), days=4, settings=SETTINGS, date_rows=date_rows,
            grid_rows=[{"dt": "2026-11-25", "category": "정치", "article_count": 10, "share": 0.25},
                       {"dt": "2026-11-26", "category": "정치", "article_count": 3, "share": 0.0714}],
            change_rows=[{"category": "정치", "base_count": 3, "base_share": 0.0714, "prev_count": 10,
                          "delta": -7, "prev_avg": 5.0, "delta_vs_avg": -2.0, "share_delta_pp": -17.86},
                         {"category": "스포츠", "base_count": 8, "base_share": 0.19, "prev_count": 2,
                          "delta": 6, "prev_avg": 1.0, "delta_vs_avg": 7.0, "share_delta_pp": 14.0}],
            trend_keywords=["리그"],
            trend_rows=[{"dt": "2026-11-26", "keyword": "리그", "article_count": 5}],
            rising_rows=[{"keyword": "리그", "base_count": 5, "prev_avg": 1.0, "delta": 4.0}],
            new_rows=[], known_categories=["정치", "스포츠", "미분류"])
        args.update(overrides)
        return bc.build_comparison(**args)

    def test_totals_and_basis(self):
        comparison = self.build([
            {"date": "2026-11-23", "result": "MISSING", "db_count": 0},
            {"date": "2026-11-24", "result": "EMPTY", "input_count": 0, "metrics_hash": "a", "db_count": 0},
            {"date": "2026-11-25", "result": "OK", "input_count": 40, "metrics_hash": "b", "db_count": 40},
            {"date": "2026-11-26", "result": "OK", "input_count": 42, "metrics_hash": "c", "db_count": 42},
        ])
        totals = comparison["totals"]
        self.assertEqual((totals["base"], totals["previous_day"], totals["delta"], totals["delta_pct"]),
                         (42, 40, 2, 5.0))
        self.assertEqual((totals["prev_days"], totals["prev_avg"], totals["delta_vs_avg"]), (2, 20.0, 22.0))
        self.assertEqual(comparison["status"], bc.STATUS_OK)
        self.assertEqual(comparison["checks"]["missing_dates"], ["2026-11-23"])
        self.assertTrue(comparison["checks"]["all_available_dates_match_db"])
        self.assertEqual([item["category"] for item in comparison["category_change"]], ["스포츠", "정치"])
        self.assertEqual(comparison["keyword_trend"][0]["counts"],
                         {"2026-11-24": 0, "2026-11-25": 0, "2026-11-26": 5})
        self.assertEqual(comparison["category_order"], ["정치", "스포츠", "미분류"])

    def test_detects_results_that_no_longer_match_the_database(self):
        comparison = self.build([
            {"date": "2026-11-24", "result": "MISSING", "db_count": 12},
            {"date": "2026-11-25", "result": "OK", "input_count": 40, "metrics_hash": "b", "db_count": 43},
            {"date": "2026-11-26", "result": "OK", "input_count": 42, "metrics_hash": "c", "db_count": 42},
        ])
        self.assertEqual(comparison["checks"]["mismatched_dates"], ["2026-11-25"])
        self.assertFalse(comparison["checks"]["all_available_dates_match_db"])
        self.assertEqual(comparison["checks"]["missing_dates_with_data"], ["2026-11-24"])

    def test_insufficient_without_earlier_results(self):
        comparison = self.build([
            {"date": "2026-11-26", "result": "OK", "input_count": 42, "metrics_hash": "c", "db_count": 42}],
            grid_rows=[], change_rows=[], trend_keywords=[], trend_rows=[], rising_rows=[])
        self.assertEqual(comparison["status"], bc.STATUS_INSUFFICIENT)
        self.assertIsNone(comparison["totals"]["delta"])
        self.assertIsNone(comparison["totals"]["prev_avg"])

    def test_missing_previous_day_is_not_treated_as_zero(self):
        comparison = self.build([
            {"date": "2026-11-24", "result": "OK", "input_count": 30, "metrics_hash": "a", "db_count": 30},
            {"date": "2026-11-26", "result": "OK", "input_count": 42, "metrics_hash": "c", "db_count": 42}])
        self.assertIsNone(comparison["totals"]["previous_day"])
        self.assertIsNone(comparison["totals"]["delta"])
        self.assertEqual(comparison["totals"]["prev_avg"], 30.0)


class PathTest(unittest.TestCase):
    def test_result_paths_are_identified_by_date(self):
        self.assertEqual(bc.daily_dir("/out", date(2026, 11, 26)).as_posix(), "/out/daily/dt=2026-11-26")
        self.assertEqual(bc.comparison_dir("/out", date(2026, 11, 26)).as_posix(), "/out/comparison/dt=2026-11-26")
        self.assertEqual(bc.daily_pdf_name(date(2026, 11, 26)), "daily_report_20261126.pdf")
        staging = bc.staging_dir("/out", "daily", date(2026, 11, 26), "scheduled__2026-11-26T16:00:00+00:00")
        self.assertEqual(staging.as_posix(),
                         "/out/_staging/daily/dt=2026-11-26/scheduled__2026-11-26T16_00_00_00_00")


if __name__ == "__main__":
    unittest.main()
