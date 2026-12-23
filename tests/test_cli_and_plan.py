import contextlib
from datetime import date, datetime, timezone
import io
import json
import unittest
from unittest.mock import ANY, patch

from src import cli
from src.pipeline import runner
from src.pipeline.ops_plan import PlanError, build_bronze_inputs, build_plan
from src.pipeline.runner import discover_runs
from tests.helpers import FakeMinioStorage


VALID_ENTITIES = ["movie_genres", "movies", "tv", "people"]
FAKE_CONFIG = {
    "pipeline": {"run_order": VALID_ENTITIES},
    "extract": {"entities": {name: {} for name in VALID_ENTITIES}},
    "load": {"entities": {name: {} for name in VALID_ENTITIES}},
}


def put_success(storage, entity, run_id, modified):
    key = f"{entity}/run_id={run_id}/_SUCCESS"
    storage.put_json(key, {"run_id": run_id, "entity": entity, "parts": [], "total_records": 0})
    storage.modified[key] = modified


class TestCliAndPlan(unittest.TestCase):
    def assert_rejected(self, argv):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                cli.main(argv)
        self.assertEqual(ctx.exception.code, 2, argv)

    def make_plan(self, **params):
        return build_plan({"entities": ["movies"], **params}, VALID_ENTITIES, "stamp", "2026-12-20")

    def test_invalid_flag_combinations_rejected(self):
        for argv in (
            ["extract", "--run-id", "r1"],
            ["extract", "--entity", "movies", "--run-id", "r1"],
            ["--run-id", "r1", "extract"],
            ["load", "--run-id", "r1"],
            ["load", "--entity", "movies,tv", "--run-id", "r1"],
            ["load", "--entity", "movies", "--run-id", " , "],
            ["all", "--run-id", "r1"],
            ["all", "--entity", "movies,tv", "--run-id", "r1"],
            ["all", "--entity", "movies", "--run-id", "a,b"],
            ["all", "--entity", "movies", "--run-id", "   "],
            ["init"],
            ["extract", "--mode", "full"],
            ["load", "--run-id", "x", "--synced-date", "2026-12-01"],
            ["load", "--run-id", "x", "--replace"],
        ):
            with self.subTest(argv=argv):
                self.assert_rejected(argv)

    def test_cli_commands_dispatch(self):
        cases = [
            (["extract"], "extract", VALID_ENTITIES, {"config": FAKE_CONFIG}, True),
            (["extract", "--entity", "movies"], "extract", ["movies"], {"config": FAKE_CONFIG}, True),
            (["load"], "load", VALID_ENTITIES, {"config": FAKE_CONFIG, "planned_ids": None}, False),
            (["load", "--entity", "movies"], "load", ["movies"], {"config": FAKE_CONFIG, "planned_ids": None}, False),
            (["load", "--entity", "movies", "--run-id", "r1,r2"], "load", ["movies"], {"config": FAKE_CONFIG, "planned_ids": ["r1", "r2"]}, False),
            (["all"], "all", VALID_ENTITIES, {"config": FAKE_CONFIG}, True),
            (["all", "--entity", "movies"], "all", ["movies"], {"config": FAKE_CONFIG}, True),
            (["all", "--entity", "movies", "--run-id", "r1"], "all", ["movies"], {"config": FAKE_CONFIG}, True),
        ]
        for argv, command, entities, expected_kwargs, has_stop in cases:
            with self.subTest(argv=argv):
                with (
                    patch.object(runner, "load_ingestion_config", return_value=FAKE_CONFIG),
                    patch.object(runner, "execute_pipeline", return_value={}) as exec_mock,
                ):
                    cli.main(argv)
                expected_run_id = "r1" if command == "all" and "--run-id" in argv else None
                expected_options = runner.Options(run_id=expected_run_id, should_stop=ANY if has_stop else None)
                exec_mock.assert_called_once_with(command, entities, expected_options, **expected_kwargs)

    def test_discover_runs_completed_and_filters(self):
        storage = FakeMinioStorage()
        put_success(storage, "movies", "tmdb_20261203", datetime(2026, 12, 3, 5, tzinfo=timezone.utc))
        put_success(storage, "movies", "tmdb_20261201", datetime(2026, 12, 1, 5, tzinfo=timezone.utc))
        put_success(storage, "movies", "tmdb_bf_x", datetime(2026, 12, 10, 5, tzinfo=timezone.utc))
        put_success(storage, "tv", "tmdb_20261201", datetime(2026, 12, 1, 5, tzinfo=timezone.utc))
        storage.put_bytes("movies/run_id=tmdb_20261204/part-00001.parquet", b"x")

        items = discover_runs(storage, "movies")
        self.assertEqual([i["run_id"] for i in items], ["tmdb_20261201", "tmdb_20261203", "tmdb_bf_x"])
        self.assertEqual(items[0]["parquet_path"], "s3://tmdb-raw/movies/run_id=tmdb_20261201/")
        self.assertEqual([i["run_id"] for i in discover_runs(storage, "movies", run_ids=["tmdb_bf_x"])], ["tmdb_bf_x"])
        by_date = discover_runs(storage, "movies", from_date=date(2026, 12, 2), to_date=date(2026, 12, 5))
        self.assertEqual([i["run_id"] for i in by_date], ["tmdb_20261203"])
        self.assertEqual([i["run_id"] for i in discover_runs(storage, "tv")], ["tmdb_20261201"])

    def test_build_plan_api_and_reload(self):
        with self.assertRaises(PlanError):
            self.make_plan(dry_run=True, scope="bad")
        plan = self.make_plan(mode="incremental", dry_run=True, scope="bad")
        self.assertTrue(plan["update_watermark"])
        self.assertFalse(plan["dry_run"])
        self.assertEqual(plan["run_id"], "tmdb_stamp")

        for params in (
            {"mode": "incremental", "start_date": "2026-11-01"},
            {"mode": "incremental", "end_date": "2026-12-07"},
            {"mode": "full"},
        ):
            self.assertFalse(self.make_plan(**params)["update_watermark"])
            self.assertEqual(
                self.make_plan(update_watermark="yes", **params)["update_watermark"],
                params.get("mode") != "full",
            )

        rows = [{"entity": "movies", "matched": ["a", "b"], "ids": ["a"]}]
        for scope, kw in (
            ("all", {}),
            ("pending_only", {}),
            ("specific_runs", {"run_ids": ["a", "b"]}),
            ("date_range", {"from_date": "2026-12-01"}),
        ):
            reload_plan = self.make_plan(source="parquet", scope=scope, mode="bad", **kw)
            self.assertFalse(reload_plan["update_watermark"])
            self.assertEqual(build_bronze_inputs(reload_plan, rows), [{"entity": "movies", "ids": ["a"]}])
            reload_plan["dry_run"] = True
            self.assertEqual(build_bronze_inputs(reload_plan, rows), [])

        for source, task in (("api", "extract_api"), ("parquet", "scan_minio")):
            with self.subTest(source=source):
                multi = self.make_plan(source=source, mode="full", entities=["movies", "tv"])
                partial_rows = [{"entity": "movies", "ids": [], "matched": []}]
                with self.assertRaisesRegex(PlanError, rf"raw_layer\.tv\.{task}"):
                    build_bronze_inputs(multi, partial_rows)
                partial_rows.append({"entity": "tv", "ids": [], "matched": []})
                self.assertEqual(build_bronze_inputs(multi, partial_rows), [])

    def test_scan_distinguishes_pending_from_all_and_only_reloads_with_replace(self):
        storage = FakeMinioStorage()
        for day, rid in enumerate(["loaded", "pending"], start=1):
            put_success(storage, "movies", rid, datetime(2026, 12, day, tzinfo=timezone.utc))
        with (
            patch.object(runner, "validate_config"),
            patch.object(runner, "build_storage", return_value=storage),
            patch.object(runner, "get_connection"),
            patch.object(runner, "StateStore") as store,
            patch.object(runner, "get_ingestion_logger"),
            patch.object(runner, "log_event") as log,
        ):
            store.return_value.get_successful_runs.return_value = {"loaded"}
            for scope, replace, matched, expected in [
                ("pending_only", False, 1, ["pending"]),
                ("all", False, 2, ["pending"]),
                ("all", True, 2, ["loaded", "pending"]),
            ]:
                plan = self.make_plan(source="parquet", scope=scope, replace=replace)
                self.assertEqual(runner.scan_entity("movies", plan)["ids"], expected)
                self.assertEqual(log.call_args.kwargs["matched"], matched)

    def test_build_plan_rejects_invalid_params(self):
        for params in (
            {"entities": []},
            {"entities": ["bad"]},
            {"run_id": "bad id"},
            {"mode": "bad"},
            {"mode": "full", "start_date": "2026-12-01"},
            {"start_date": "2026-12-04", "end_date": "2026-12-03"},
            {"start_date": "bad"},
        ):
            with self.assertRaises(PlanError, msg=json.dumps(params)):
                self.make_plan(**params)
        for params in (
            {"scope": "bad"},
            {"scope": "specific_runs"},
            {"scope": "date_range"},
            {"scope": "specific_runs", "run_ids": ["x y"]},
            {"replace": True},
            {"stop_after": "extract"},
            {"scope": "date_range", "from_date": "2026-12-04", "to_date": "2026-12-02"},
        ):
            with self.assertRaises(PlanError, msg=json.dumps(params)):
                self.make_plan(source="parquet", **params)
