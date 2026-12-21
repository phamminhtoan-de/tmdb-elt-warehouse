from datetime import date, datetime, timezone
import json
import unittest

from src.pipeline.runner import discover_runs, split_csv
from src.pipeline.ops_plan import PlanError, build_plan, build_bronze_inputs
from tests.fake_storage import FakeMinioStorage

VALID = ["movie_genres", "movies", "tv", "people"]


def put_run(storage, entity, run_id, modified):
    key = f"{entity}/run_id={run_id}/_SUCCESS"
    storage.put_json(key, {"run_id": run_id, "entity": entity, "parts": [], "total_records": 0})
    storage.modified[key] = modified


class TestDiscovery(unittest.TestCase):
    def setUp(self):
        self.storage = FakeMinioStorage()
        put_run(self.storage, "movies", "tmdb_20261203", datetime(2026, 12, 3, 5, tzinfo=timezone.utc))
        put_run(self.storage, "movies", "tmdb_20261201", datetime(2026, 12, 1, 5, tzinfo=timezone.utc))
        put_run(self.storage, "movies", "tmdb_bf_x", datetime(2026, 12, 10, 5, tzinfo=timezone.utc))
        put_run(self.storage, "tv", "tmdb_20261201", datetime(2026, 12, 1, 5, tzinfo=timezone.utc))
        self.storage.put_bytes("movies/run_id=tmdb_20261204/part-00001.parquet", b"x")

    def test_discovers_only_completed_runs_sorted_oldest_first(self):
        items = discover_runs(self.storage, "movies")
        self.assertEqual([i["run_id"] for i in items], ["tmdb_20261201", "tmdb_20261203", "tmdb_bf_x"])
        self.assertEqual(items[0]["parquet_path"], "s3://tmdb-raw/movies/run_id=tmdb_20261201/")
        self.assertTrue(all(i["entity"] == "movies" and i["end_date"] is None for i in items))

    def test_filters_by_run_ids_and_dates(self):
        by_id = discover_runs(self.storage, "movies", run_ids=["tmdb_bf_x"])
        self.assertEqual([i["run_id"] for i in by_id], ["tmdb_bf_x"])
        by_date = discover_runs(
            self.storage, "movies", from_date=date(2026, 12, 2), to_date=date(2026, 12, 5)
        )
        self.assertEqual([i["run_id"] for i in by_date], ["tmdb_20261203"])

    def test_does_not_mix_entities(self):
        self.assertEqual([i["run_id"] for i in discover_runs(self.storage, "tv")], ["tmdb_20261201"])

    def test_split_csv(self):
        self.assertEqual(split_csv(["a, b", "b", " ", "c"]), ["a", "b", "c"])


class TestPlan(unittest.TestCase):
    def plan(self, **params):
        return build_plan({"entities": ["movies"], **params}, VALID, "stamp", "2026-12-20")

    def test_api(self):
        with self.assertRaises(PlanError):
            self.plan(dry_run=True, scope="bad")
        plan = self.plan(mode="incremental", dry_run=True, scope="bad")
        self.assertTrue(plan["update_watermark"])
        self.assertFalse(plan["dry_run"])
        self.assertEqual(plan["run_id"], "tmdb_stamp")
        for params in (
            {"mode": "incremental", "start_date": "2026-11-01"},
            {"mode": "incremental", "end_date": "2026-12-07"},
            {"mode": "full"},
        ):
            self.assertFalse(self.plan(**params)["update_watermark"])
            self.assertEqual(self.plan(update_watermark="yes", **params)["update_watermark"],
                             params.get("mode") != "full")
        with self.assertRaises(PlanError):
            self.plan(mode="full", start_date="2026-12-01")
        self.assertFalse(self.plan(mode="incremental", update_watermark="no")["update_watermark"])
        plan = self.plan(mode="incremental", stop_after="extract", force=True, run_id="manual")
        self.assertTrue(plan["force"])
        self.assertEqual(plan["run_id"], "manual")
        self.assertEqual(build_bronze_inputs(plan, [{"entity": "movies", "ids": ["manual"]}]), [])

    def test_missing_xcom_identifies_source_tasks_but_empty_ids_are_valid(self):
        for source, task in (("api", "extract_api"), ("parquet", "scan_minio")):
            with self.subTest(source=source):
                plan = self.plan(source=source, mode="full", entities=["movies", "tv"])
                rows = [{"entity": "movies", "ids": [], "matched": []}]
                with self.assertRaisesRegex(PlanError, rf"raw_layer\.tv\.{task}"):
                    build_bronze_inputs(plan, rows)
                rows.append({"entity": "tv", "ids": [], "matched": []})
                self.assertEqual(build_bronze_inputs(plan, rows), [])

    def test_reload(self):
        rows = [{"entity": "movies", "matched": ["a", "b"], "ids": ["a"]}]
        for scope, kw in (("all", {}), ("pending_only", {}), ("specific_runs", {"run_ids":["a","b"]}),
                          ("date_range", {"from_date":"2026-12-01"})):
            plan = self.plan(source="parquet", scope=scope, mode="bad", **kw)
            self.assertFalse(plan["update_watermark"])
            self.assertEqual(build_bronze_inputs(plan, rows), [{"entity": "movies", "ids": ["a"]}])
            plan["dry_run"] = True
            self.assertEqual(build_bronze_inputs(plan, rows), [])
        plan = self.plan(source="parquet", scope="specific_runs", run_ids=["a","missing"])
        with self.assertRaises(PlanError):
            build_bronze_inputs(plan, rows)
        self.assertEqual(build_bronze_inputs(self.plan(source="parquet"),
                                       [{"entity":"movies","ids":[],"matched":[]}]), [])

    def test_invalid(self):
        for params in ({"entities":[]}, {"entities":["bad"]}, {"run_id":"bad id"}, {"mode":"bad"},
                       {"start_date":"2026-12-04","end_date":"2026-12-03"}, {"start_date":"bad"}):
            with self.assertRaises(PlanError, msg=json.dumps(params)):
                self.plan(**params)
        for params in ({"scope":"bad"}, {"scope":"specific_runs"}, {"scope":"date_range"},
                       {"scope":"specific_runs","run_ids":["x y"]}, {"replace":True},
                       {"stop_after":"extract"}, {"scope":"date_range","from_date":"2026-12-04","to_date":"2026-12-02"}):
            with self.assertRaises(PlanError, msg=json.dumps(params)):
                self.plan(source="parquet", **params)
