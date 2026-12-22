from datetime import date
import unittest

from unittest.mock import patch

from src.pipeline import runner
from src.pipeline.ops_plan import build_plan

from src.config.settings import load_ingestion_config
from src.common.validators import LoadValidationError
from src.load.connections import get_connection
from src.load.state_store import StateStore
from src.pipeline.runner import discover_runs
from src.pipeline.tasks import initialize_database_task, run_extract_task, run_load_task
from tests.fake_storage import FakeMinioStorage
from tests.log_support import isolate_logs as setUpModule

BRONZE = "tmp_plan_bronze_replay"
META = "tmp_plan_meta_replay"


class CountingApiClient:
    def __init__(self):
        self.calls = 0

    def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
        self.calls += 1
        if endpoint.endswith("/changes"):
            return {"data": {"results": [{"id": 101, "adult": False}], "total_pages": 1}, "not_found": False}
        return {"data": {"id": 101, "title": "Fight Club"}, "not_found": False}

    def close(self):
        pass


class TestForceExtractAndReplayLoad(unittest.TestCase):
    def setUp(self):
        self.cfg = load_ingestion_config()
        self.cfg["load"]["target_schema"] = BRONZE
        self.cfg["load"]["metadata_schema"] = META
        self.conn = get_connection()
        self.storage = FakeMinioStorage()
        initialize_database_task(conn=self.conn, config_override=self.cfg, storage=self.storage)
        self.store = StateStore(self.conn, metadata_schema=META)
        self.api = CountingApiClient()

    def tearDown(self):
        self.conn.rollback()
        with self.conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {BRONZE} CASCADE")
            cur.execute(f"DROP SCHEMA IF EXISTS {META} CASCADE")
        self.conn.commit()
        self.conn.close()

    def extract(self, run_id="bf_1", **kwargs):
        kwargs.setdefault("mode", "incremental")
        return run_extract_task(
            entity="movies", run_id=run_id, run_date_utc="2026-12-08", api_client=self.api,
            conn=self.conn, config_override=self.cfg, storage=self.storage, **kwargs,
        )

    def load(self, ext, **kwargs):
        return run_load_task(
            entity="movies", run_id=ext["run_id"], parquet_path=ext["parquet_path"],
            conn=self.conn, config_override=self.cfg, storage=self.storage, **kwargs,
        )

    def bronze_count(self, run_id):
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {BRONZE}.movies WHERE batch_id = %s", (run_id,))
            return cur.fetchone()[0]

    def test_airflow_scan_and_load_without_cli_or_api(self):
        self.load(self.extract("old"), update_watermark=False)
        self.extract("new")
        plan = build_plan({"source":"parquet"}, ["movies"], "stamp", "2026-12-08")
        with (
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config") as validate,
            patch.object(runner, "TMDBApiClient") as api,
            patch.object(runner, "initialize_database_task") as init,
        ):
            scan = runner.scan_entity("movies", plan)
            self.assertEqual(scan["ids"], ["new"])
            self.assertEqual(self.bronze_count("new"), 0)
            runner.execute_step("load", "movies", planned_ids=scan["ids"], no_watermark=True)
            self.assertEqual(self.bronze_count("new"), 1)
            self.assertIsNone(self.store.get_watermark("movies"))
            self.assertEqual(runner.scan_entity("movies", plan)["ids"], [])
            validate.assert_called_with(self.cfg, require_api=False)
            init.assert_not_called()
            api.assert_not_called()

    def full(self, run_id, **kwargs):
        return self.extract(run_id, mode="full", **kwargs)

    def test_full_download_uses_public_export_and_previous_day_fallback(self):
        import gzip
        import io
        import requests
        from unittest.mock import MagicMock

        missing = MagicMock(status_code=404)
        missing.raise_for_status.side_effect = requests.HTTPError(response=missing)
        valid = MagicMock()
        valid.raw = io.BytesIO(gzip.compress(
            b'{"id":1,"adult":true}\n{"id":2,"popularity":5}\n{"id":3,"popularity":7}\n'
        ))
        for response in (missing, valid):
            response.__enter__.return_value = response
        with patch("src.extract.extractor.requests.get", side_effect=[missing, valid]) as get:
            result = self.full("download")
        self.assertEqual(get.call_args.args[0], "https://files.tmdb.org/p/exports/movie_ids_12_07_2026.json.gz")
        self.assertNotIn("headers", get.call_args.kwargs)
        self.assertEqual(result["record_count"], 2)
        self.assertEqual(self.storage.get_json("movies/run_id=download/ids-000000.json"), [3, 2])

    def test_full_stop_before_first_part_has_no_manifest(self):
        with patch("src.extract.extractor.fetch_export_rows") as export:
            result = self.full("empty", should_stop=lambda: True)
        export.assert_not_called()
        self.assertEqual(result["load_ids"], [])
        self.assertFalse(self.storage.exists("movies/run_id=empty/_SUCCESS"))

    def test_full_stop_resume_and_force(self):
        self.cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        self.cfg["extract"]["api"]["max_concurrency"] = 1
        with patch("src.extract.extractor.fetch_export_rows", return_value=[(2, 3), (1, 1), (8, 4), (5, 3), (8, 1)]) as export:
            first = self.full("slice1", should_stop=lambda: self.api.calls >= 1)
            self.assertEqual(first["record_count"], 2)
            self.assertEqual(first["remaining_ids_count"], 2)
            self.assertEqual(self.storage.get_json("movies/run_id=slice1/ids-000000.json"), [8, 2, 5, 1])
            self.assertEqual(first["load_ids"], ["slice1"])
            self.load(first, synced_date="2026-12-08")
            self.assertIsNone(self.store.get_watermark("movies"))
            second = self.full("slice2")
            self.assertEqual(second["record_count"], 2)
            self.assertEqual(second["load_ids"], ["slice2"])
            self.assertEqual(second["remaining_ids_count"], 0)
            self.load(second)
            self.assertEqual(self.bronze_count("slice1"), 2)
            self.assertEqual(self.bronze_count("slice2"), 2)
            self.assertEqual(self.full("slice3")["load_ids"], [])
            self.assertEqual(self.api.calls, 4)
            export.assert_called_once()
            forced = self.full("fresh", force=True)
            self.assertEqual(forced["record_count"], 4)
            self.assertEqual(export.call_count, 2)

    def test_full_logging_distinguishes_stop_resume_and_completion(self):
        self.cfg["extract"]["checkpoint"]["detail_batch_size"] = 1
        with (
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "TMDBApiClient", return_value=self.api),
            patch("src.extract.extractor.fetch_export_rows", return_value=[(1, 0), (2, 0)]),
        ):
            with self.assertLogs("extract", "INFO") as logs:
                first = runner.execute_step("extract", "movies", run_id="slice1", mode="full",
                                            should_stop=lambda: self.api.calls > 0)
            self.assertEqual(first["movies"]["status"], "SUCCESS")
            self.assertTrue(first["movies"]["extract"]["stopped"])
            output = "\n".join(logs.output)
            self.assertIn("entity=movies | run_id=slice1 | mode=full | status=STOPPED", output)
            self.assertIn("progress=1/2 | percent=50.00%", output)
            self.assertIn("elapsed_s=", output)
            self.assertIn("completed=0 | stopped=1", output)
            self.assertNotIn("status=COMPLETED", output)
            with self.assertLogs("extract", "INFO") as logs:
                runner.execute_step("extract", "movies", run_id="slice2", mode="full")
            output = "\n".join(logs.output)
            self.assertIn("run_id=slice2 | mode=full | status=RESUMED", output)
            self.assertIn("status=COMPLETED", output)
            self.assertIn("progress=2/2 | percent=100.00%", output)
            self.assertIn("run_id=slice2 | event=SUMMARY | completed=1 | stopped=0", output)

    def test_full_failure_retries_unfinished_batch(self):
        self.cfg["extract"]["checkpoint"]["detail_batch_size"] = 1
        with patch("src.extract.extractor.fetch_export_rows", return_value=[(22,0),(9,0),(18,0)]) as export:
            ok = {"data":{"id":9}, "not_found":False}
            with patch.object(self.api, "get_json", side_effect=[ok, RuntimeError("interrupted")]):
                with self.assertRaisesRegex(RuntimeError, "interrupted"):
                    self.full("failed")
            self.assertFalse(self.storage.exists("movies/run_id=failed/_SUCCESS"))
            resumed = self.full("retry")
            self.assertEqual(resumed["run_id"], "failed")
            self.assertEqual(resumed["record_count"], 3)
            self.assertEqual(self.api.calls, 2)
            export.assert_called_once()

    def test_full_stop_closes_part_before_bronze(self):
        from threading import Event

        self.cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        stop = Event()
        original = self.storage.put_bytes

        def interrupt(key, *args, **kwargs):
            original(key, *args, **kwargs)
            if key.endswith(".parquet"):
                stop.set()

        with (
            patch.object(self.storage, "put_bytes", side_effect=interrupt),
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "TMDBApiClient", return_value=self.api),
            patch("src.extract.extractor.fetch_export_rows", return_value=[(1, 1), (2, 1), (3, 1)]),
        ):
            result = runner.execute_pipeline(
                "all",
                ["movies", "tv"],
                runner.Options(mode="full", run_id="manual", should_stop=stop.is_set),
                config=self.cfg,
            )
        self.assertEqual(list(result), ["movies"])
        self.assertEqual(self.bronze_count("manual"), 2)
        self.assertIsNone(self.store.get_watermark("movies"))

    def test_full_max_batches_per_run_commits_success_and_resumes_next_session(self):
        self.cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        self.cfg["extract"]["full"] = {"max_batches_per_run": 1, "max_duration_minutes": None}
        with patch("src.extract.extractor.fetch_export_rows", return_value=[(1, 5), (2, 4), (3, 3), (4, 2)]) as export:
            first = self.full("batch_cap_1")
            self.assertTrue(first["stopped"])
            self.assertEqual(first["record_count"], 2)
            self.assertEqual(first["remaining_ids_count"], 2)
            self.assertTrue(self.storage.exists("movies/run_id=batch_cap_1/_SUCCESS"))
            self.assertEqual(first["load_ids"], ["batch_cap_1"])

            second = self.full("batch_cap_2")
            self.assertFalse(second["stopped"])
            self.assertEqual(second["record_count"], 2)
            self.assertEqual(second["remaining_ids_count"], 0)
            self.assertTrue(self.storage.exists("movies/run_id=batch_cap_2/_SUCCESS"))
            self.assertEqual(second["load_ids"], ["batch_cap_1", "batch_cap_2"])
            export.assert_called_once()

    def test_full_max_duration_minutes_commits_success_after_crossing_cap(self):
        self.cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        self.cfg["extract"]["full"] = {"max_batches_per_run": None, "max_duration_minutes": 1}
        ticks = iter([0.0, 10.0, 70.0, 70.0, 70.0])
        with (
            patch("src.extract.extractor.fetch_export_rows", return_value=[(1, 5), (2, 4), (3, 3), (4, 2)]),
            patch("src.extract.extractor.monotonic", side_effect=lambda: next(ticks, 70.0)),
        ):
            first = self.full("time_cap_1")
        self.assertTrue(first["stopped"])
        self.assertEqual(first["record_count"], 2)
        self.assertEqual(first["remaining_ids_count"], 2)
        self.assertTrue(self.storage.exists("movies/run_id=time_cap_1/_SUCCESS"))

    def test_graceful_stop_signal_commits_success_and_restores_handlers(self):
        import signal

        self.cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        self.cfg["extract"]["full"] = {"max_batches_per_run": None, "max_duration_minutes": None}
        original_put = self.storage.put_bytes
        prev_sigint = signal.getsignal(signal.SIGINT)
        signaled = {"done": False}

        def send_sigint_after_first_part(key, *args, **kwargs):
            original_put(key, *args, **kwargs)
            if key.endswith(".parquet") and not signaled["done"]:
                signaled["done"] = True
                handler = signal.getsignal(signal.SIGINT)
                handler(signal.SIGINT, None)

        with (
            patch.object(self.storage, "put_bytes", side_effect=send_sigint_after_first_part),
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "TMDBApiClient", return_value=self.api),
            patch("src.extract.extractor.fetch_export_rows", return_value=[(1, 5), (2, 4), (3, 3), (4, 2)]),
        ):
            result = runner.execute_pipeline(
                "extract",
                ["movies", "tv"],
                runner.Options(mode="full", run_id="sig_run"),
                config=self.cfg,
            )

        self.assertEqual(signal.getsignal(signal.SIGINT), prev_sigint)
        self.assertEqual(list(result), ["movies"])
        self.assertTrue(result["movies"]["extract"]["stopped"])
        self.assertEqual(result["movies"]["extract"]["record_count"], 2)
        self.assertTrue(self.storage.exists("movies/run_id=sig_run/_SUCCESS"))

    def test_replace_reloads_success_batch_without_duplicates(self):
        ext = self.extract()
        first = self.load(ext, update_watermark=False)
        self.assertEqual(first["records_loaded"], 1)
        self.assertEqual(self.bronze_count("bf_1"), 1)

        skipped = self.load(ext, update_watermark=False)
        self.assertTrue(skipped["skipped"], "không replace thì batch SUCCESS phải bị bỏ qua")
        self.assertEqual(self.bronze_count("bf_1"), 1)

        replayed = self.load(ext, update_watermark=False, replace=True)
        self.assertFalse(replayed["skipped"])
        self.assertEqual(replayed["records_loaded"], 1)
        self.assertEqual(self.bronze_count("bf_1"), 1, "replace không được sinh dòng trùng")

    def test_replace_only_touches_its_own_batch(self):
        a = self.extract("bf_a")
        b = self.extract("bf_b")
        self.load(a, update_watermark=False)
        self.load(b, update_watermark=False)
        self.load(a, update_watermark=False, replace=True)
        self.assertEqual(self.bronze_count("bf_a"), 1)
        self.assertEqual(self.bronze_count("bf_b"), 1)

    def test_update_watermark_false_does_not_need_checkpoint_and_keeps_watermark(self):
        ext = self.extract()
        res = self.load(ext, update_watermark=False)
        self.assertIsNone(res["synced_date"])
        self.assertFalse(res["watermark_updated"])
        self.assertIsNone(self.store.get_watermark("movies"))

        self.load(ext, replace=True, synced_date="2026-12-08")
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 8))

    def test_force_calls_api_again_instead_of_reusing_completed_dataset(self):
        self.extract()
        calls_after_first = self.api.calls
        self.extract()
        self.assertEqual(self.api.calls, calls_after_first, "không force thì phải tái sử dụng dataset")
        forced = self.extract(force=True)
        self.assertGreater(self.api.calls, calls_after_first)
        self.assertEqual(forced["record_count"], 1)

    def test_discovery_finds_extracted_run_and_replay_works_without_metadata(self):
        ext = self.extract("bf_dr")
        self.load(ext, update_watermark=False)
        with self.conn.cursor() as cur:
            cur.execute(f"DELETE FROM {META}.pipeline_checkpoints")
            cur.execute(f"DELETE FROM {META}.ingestion_batches")
        self.conn.commit()

        items = discover_runs(self.storage, "movies")
        self.assertEqual([i["run_id"] for i in items], ["bf_dr"])
        with self.assertRaises(LoadValidationError):
            run_load_task(
                entity="movies", run_id=items[0]["run_id"], parquet_path=items[0]["parquet_path"],
                conn=self.conn, config_override=self.cfg, storage=self.storage,
                update_watermark=False,
            )
        self.assertEqual(self.bronze_count("bf_dr"), 1)

        again = run_load_task(
            entity="movies", run_id="bf_dr", parquet_path=items[0]["parquet_path"],
            conn=self.conn, config_override=self.cfg, storage=self.storage,
            update_watermark=False, replace=True,
        )
        self.assertFalse(again["skipped"])
        self.assertEqual(self.bronze_count("bf_dr"), 1, "replace dọn sạch dòng cũ rồi nạp lại còn 1")


if __name__ == "__main__":
    unittest.main()
