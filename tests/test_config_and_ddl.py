import unittest

from tests.log_support import isolate_logs as setUpModule

from src.config.settings import load_ingestion_config
from src.load.connections import get_connection, initialize_warehouse_schemas
from src.common.validators import REQUIRED_ENTITIES, validate_required_entities


class TestConfigAndDDL(unittest.TestCase):
    def test_config_has_4_entities_minio_storage_and_no_tv_seasons(self):
        cfg = load_ingestion_config()
        order = validate_required_entities(cfg)
        self.assertEqual(order, ["movie_genres", "movies", "tv", "people"])
        self.assertEqual(REQUIRED_ENTITIES, ("movie_genres", "movies", "tv", "people"))
        self.assertNotIn("tv_seasons", cfg["extract"]["entities"])
        self.assertNotIn("tv_seasons", cfg["load"]["entities"])
        self.assertEqual(cfg["extract"]["storage"]["bucket"], "tmdb-raw")
        self.assertNotIn("base_dir", cfg["extract"]["storage"])
        inc = cfg["extract"]["incremental"]
        self.assertEqual(inc["lookback_days"], 0)
        self.assertEqual(cfg["extract"]["default_mode"], "incremental")
        self.assertEqual(cfg["extract"]["full"]["max_batches_per_run"], 100)
        self.assertIsNone(cfg["extract"]["full"]["max_duration_minutes"])
        self.assertIsNone(cfg["extract"]["storage"]["retention_days"])
        self.assertNotIn("max_chunk_days", inc)

    def test_validate_extract_config_rejects_invalid_full_limits(self):
        from copy import deepcopy
        from src.config.settings import validate_extract_config

        base = load_ingestion_config()["extract"]
        for bad_full in (
            "invalid",
            {"max_batches_per_run": 0},
            {"max_batches_per_run": True},
            {"max_duration_minutes": 0},
            {"max_duration_minutes": -5},
            {"max_duration_minutes": False},
        ):
            with self.subTest(bad_full=bad_full):
                extract_cfg = deepcopy(base)
                extract_cfg["full"] = bad_full
                with self.assertRaises(ValueError):
                    validate_extract_config(extract_cfg)

    def test_ddl_creates_extract_batches_and_omits_tv_seasons(self):
        conn = get_connection()
        try:
            initialize_warehouse_schemas(
                conn,
                target_schema="tmp_plan_bronze_t1",
                metadata_schema="tmp_plan_meta_t1",
            )
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = 'tmp_plan_bronze_t1'
                    ORDER BY table_name
                    """
                )
                bronze_tables = [row[0] for row in cur.fetchall()]
                self.assertEqual(bronze_tables, ["movie_genres", "movies", "people", "tv"])

                cur.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'tmp_plan_meta_t1'
                      AND table_name = 'extract_batches'
                    ORDER BY ordinal_position
                    """
                )
                eb_cols = [row[0] for row in cur.fetchall()]
                self.assertEqual(
                    eb_cols,
                    [
                        "run_id",
                        "entity",
                        "batch_index",
                        "object_key",
                        "record_count",
                        "soft_deleted_count",
                        "status",
                        "updated_at",
                    ],
                )
        finally:
            conn.rollback()
            with conn.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS tmp_plan_bronze_t1 CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS tmp_plan_meta_t1 CASCADE")
            conn.commit()
            conn.close()

    def test_init_migrates_legacy_watermark_columns_in_place(self):
        conn = get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE SCHEMA IF NOT EXISTS tmp_plan_meta_mig")
                cur.execute(
                    """
                    CREATE TABLE tmp_plan_meta_mig.pipeline_watermarks (
                        entity TEXT PRIMARY KEY,
                        last_synced_date DATE NOT NULL,
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        last_run_id TEXT NOT NULL
                    )
                    """
                )
                cur.execute(
                    """
                    INSERT INTO tmp_plan_meta_mig.pipeline_watermarks
                        (entity, last_synced_date, last_run_id)
                    VALUES ('movies', '2026-12-01', 'legacy_run')
                    """
                )
            conn.commit()

            initialize_warehouse_schemas(
                conn,
                target_schema="tmp_plan_bronze_mig",
                metadata_schema="tmp_plan_meta_mig",
            )
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT entity, sync_date, run_id FROM tmp_plan_meta_mig.pipeline_watermarks"
                )
                row = cur.fetchone()
            self.assertEqual(str(row[1]), "2026-12-01")
            self.assertEqual(row[2], "legacy_run")
        finally:
            conn.rollback()
            with conn.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS tmp_plan_bronze_mig CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS tmp_plan_meta_mig CASCADE")
            conn.commit()
            conn.close()
