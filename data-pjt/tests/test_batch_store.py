"""8회차 결과 저장·재실행 정책과 해설 (파일시스템만 사용, Spark·DB·네트워크 불필요)."""
import io
import json
import os
import sys
import tempfile
import unittest
import urllib.error
from datetime import date
from pathlib import Path

_SCRIPTS = Path(os.environ.get("BATCH_SCRIPTS_DIR") or Path(__file__).resolve().parents[1] / "batch" / "dags" / "scripts")
if not _SCRIPTS.is_dir():
    _SCRIPTS = Path("/opt/airflow/dags/scripts")
sys.path.insert(0, str(_SCRIPTS))

import batch_commentary as commentary  # noqa: E402
import batch_common as bc  # noqa: E402

try:
    bc.validate_timezone(bc.DEFAULT_TIMEZONE)
except Exception as exc:  # Windows 호스트에는 시간대 DB 가 없을 수 있다
    raise unittest.SkipTest(f"시간대 DB 가 없어 건너뜀 (python -m pip install tzdata): {exc}")
import batch_store as store  # noqa: E402

TARGET = date(2026, 11, 26)
REQUIRED = [bc.DAILY_METRICS_FILE, bc.CATEGORY_CSV]


def stage(root: Path, token: str, politics: int = 30) -> Path:
    """임시 경로에 일간 결과 한 벌을 만든다."""
    metrics, _ = bc.build_daily_metrics(
        window=bc.daily_window(TARGET), settings=bc.BatchSettings(), raw_rows=politics + 12,
        rows=politics + 12, category_rows=[("정치", politics), ("경제", 12)],
        source_rows=[("경향신문", politics + 12)], status_rows=[("gms", politics + 12)], keyword_rows=[])
    metrics["run"] = {"run_id": token}
    staging = store.prepare_staging(bc.staging_dir(root, "daily", TARGET, token))
    store.write_json(staging / bc.DAILY_METRICS_FILE, metrics)
    store.write_csv(staging / bc.CATEGORY_CSV, ["category", "article_count"],
                    [(item["category"], item["article_count"]) for item in metrics["metrics"]["category_counts"]])
    return staging


class PublishTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.final = bc.daily_dir(self.root, TARGET)

    def tearDown(self):
        self.tmp.cleanup()

    def publish(self, staging, run_id):
        return store.publish(staging, self.final, payload_file=bc.DAILY_METRICS_FILE,
                             required_files=REQUIRED, run_id=run_id)

    def test_first_run_creates_result_identified_by_date(self):
        record = self.publish(stage(self.root, "run1"), "run1")
        self.assertEqual(record["action"], store.ACTION_CREATED)
        self.assertIsNone(record["previous_metrics_hash"])
        self.assertEqual(sorted(p.name for p in self.final.iterdir()), sorted(REQUIRED))
        self.assertFalse((self.root / "_staging").exists())           # 임시 경로는 반영 뒤 남지 않는다
        self.assertEqual(record["files"][bc.CATEGORY_CSV], bc.file_sha256(self.final / bc.CATEGORY_CSV))

    def test_rerun_replaces_without_duplicating(self):
        first = self.publish(stage(self.root, "run1"), "run1")
        same = self.publish(stage(self.root, "run2"), "run2")
        changed = self.publish(stage(self.root, "run3", politics=31), "run3")
        self.assertEqual([first["action"], same["action"], changed["action"]],
                         [store.ACTION_CREATED, store.ACTION_REPLACED_SAME, store.ACTION_REPLACED_CHANGED])
        self.assertEqual(same["metrics_hash"], first["metrics_hash"])
        self.assertEqual(changed["previous_metrics_hash"], first["metrics_hash"])
        self.assertNotEqual(changed["metrics_hash"], first["metrics_hash"])
        # 날짜 디렉터리는 하나뿐이고 교체용 임시 이름도 남지 않는다
        self.assertEqual([p.name for p in self.final.parent.iterdir() if p.is_dir()], ["dt=2026-11-26"])
        self.assertEqual(store.read_json(self.final / bc.DAILY_METRICS_FILE)["input"]["article_count"], 43)
        log = store.read_run_log(self.final.parent / bc.RUN_LOG_FILE)
        self.assertEqual([entry["run_id"] for entry in log], ["run1", "run2", "run3"])

    def test_incomplete_staging_does_not_touch_previous_result(self):
        first = self.publish(stage(self.root, "run1"), "run1")
        broken = stage(self.root, "run2", politics=99)
        (broken / bc.CATEGORY_CSV).unlink()                            # 저장 단계가 도중에 실패한 상황
        with self.assertRaises(FileNotFoundError):
            self.publish(broken, "run2")
        self.assertEqual(store.read_json(self.final / bc.DAILY_METRICS_FILE)["metrics_hash"],
                         first["metrics_hash"])
        self.assertEqual(len(store.read_run_log(self.final.parent / bc.RUN_LOG_FILE)), 1)

    def test_missing_staging_is_an_explicit_error(self):
        with self.assertRaises(FileNotFoundError):
            self.publish(self.root / "_staging" / "nothing", "run1")

    def test_prepare_staging_clears_leftovers_of_a_failed_attempt(self):
        staging = stage(self.root, "run1")
        (staging / "leftover.tmp").write_text("x", encoding="utf-8")
        again = store.prepare_staging(staging)
        self.assertEqual(list(again.iterdir()), [])

    def test_csv_is_byte_stable(self):
        path = self.root / "a.csv"
        store.write_csv(path, ["keyword", "article_count"], [("무역, 협상", 2), ('"인용"', 1)])
        self.assertEqual(path.read_bytes().decode("utf-8"),
                         'keyword,article_count\n"무역, 협상",2\n"""인용""",1\n')

    def test_load_daily_metrics(self):
        self.assertIsNone(store.load_daily_metrics(self.root, TARGET))
        self.publish(stage(self.root, "run1"), "run1")
        self.assertEqual(store.load_daily_metrics(self.root, TARGET)["target_date"], "2026-11-26")


def comparison(previous=40):
    rows = [{"date": "2026-11-26", "result": "OK", "input_count": 42, "metrics_hash": "c", "db_count": 42}]
    if previous is not None:
        rows.insert(0, {"date": "2026-11-25", "result": "OK", "input_count": previous,
                        "metrics_hash": "b", "db_count": previous})
    return bc.build_comparison(
        base=TARGET, days=2, settings=bc.BatchSettings(), date_rows=rows,
        grid_rows=[], trend_keywords=[], trend_rows=[], new_rows=[],
        change_rows=[{"category": "스포츠", "base_count": 8, "base_share": 0.19, "prev_count": 2, "delta": 6,
                      "prev_avg": 2.0, "delta_vs_avg": 6.0, "share_delta_pp": 14.0},
                     {"category": "정치", "base_count": 3, "base_share": 0.07, "prev_count": 10, "delta": -7,
                      "prev_avg": 10.0, "delta_vs_avg": -7.0, "share_delta_pp": -17.9}] if previous is not None else [],
        rising_rows=[{"keyword": "리그", "base_count": 5, "prev_avg": 2.0, "delta": 3.0}])


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def chat_response(text):
    return FakeResponse(json.dumps({"choices": [{"message": {"content": text}}]}).encode("utf-8"))


class CommentaryTest(unittest.TestCase):
    ENV = {"GMS_API_KEY": "test-key", "GMS_CHAT_MODEL": "test-model", "GMS_BASE_URL": "http://gms.test/v1"}

    def test_rule_based_sentences_quote_the_numbers(self):
        text = " ".join(commentary.rule_based(comparison()))
        self.assertIn("42건", text)
        self.assertIn("+2건, +5.0%", text)
        self.assertIn("스포츠(2 → 8건, +6)", text)
        self.assertIn("정치(10 → 3건, -7)", text)
        self.assertIn("일치합니다", text)

    def test_rule_based_without_previous_day(self):
        text = " ".join(commentary.rule_based(comparison(previous=None)))
        self.assertIn("전일 대비는 계산하지 않았습니다", text)

    def test_no_key_or_off_falls_back_to_rules(self):
        self.assertEqual(commentary.ai_commentary(comparison(), {})[:2], (None, "rule"))
        text, source, note = commentary.ai_commentary(comparison(), {**self.ENV, "REPORT_AI_COMMENTARY": "off"})
        self.assertEqual((text, source, note), (None, "rule", "REPORT_AI_COMMENTARY=off"))

    def test_successful_call_sends_only_report_numbers(self):
        seen = {}

        def opener(request, timeout):
            seen["url"] = request.full_url
            seen["body"] = json.loads(request.data.decode("utf-8"))
            seen["auth"] = request.get_header("Authorization")
            return chat_response("  기사 수는 42건으로\n전일보다 2건 늘었습니다.  ")

        text, source, note = commentary.ai_commentary(comparison(), self.ENV, opener=opener)
        self.assertEqual(text, "기사 수는 42건으로 전일보다 2건 늘었습니다.")
        self.assertEqual((source, note), ("gms:test-model", ""))
        self.assertEqual(seen["url"], "http://gms.test/v1/chat/completions")
        self.assertEqual(seen["auth"], "Bearer test-key")
        self.assertEqual(seen["body"]["model"], "test-model")
        self.assertIn('"delta": 2', seen["body"]["messages"][1]["content"])

    def test_transient_error_is_retried_and_auth_error_is_not(self):
        calls = []

        def flaky(request, timeout):
            calls.append(1)
            if len(calls) == 1:
                raise urllib.error.HTTPError(request.full_url, 503, "busy", {}, io.BytesIO(b""))
            return chat_response("해설")

        text, source, _ = commentary.ai_commentary(comparison(), self.ENV, opener=flaky, sleep=lambda s: None)
        self.assertEqual((text, source, len(calls)), ("해설", "gms:test-model", 2))

        denied = []

        def unauthorized(request, timeout):
            denied.append(1)
            raise urllib.error.HTTPError(request.full_url, 401, "no", {}, io.BytesIO(b""))

        text, source, note = commentary.ai_commentary(comparison(), self.ENV, opener=unauthorized,
                                                      sleep=lambda s: None)
        self.assertEqual((text, source, len(denied)), (None, "rule", 1))
        self.assertIn("HTTP 401", note)
        self.assertNotIn("test-key", note)

    def test_generate_never_raises_and_always_has_rule_text(self):
        def broken(request, timeout):
            raise OSError("connection refused")

        notes = commentary.generate(comparison(), {**self.ENV, "GMS_MAX_RETRIES": "0"}, opener=broken)
        self.assertIsNone(notes["ai_text"])
        self.assertEqual(notes["source"], "rule")
        self.assertTrue(notes["rule_based"])


if __name__ == "__main__":
    unittest.main()
