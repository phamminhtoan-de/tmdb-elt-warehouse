import unittest

from src.config.settings import load_ingestion_config
from src.load.database import get_connection, init_metadata_and_targets
from src.validators import validate_required_entities


class TestConfigAndDDL(unittest.TestCase):
    def test_incremental_config_uses_lookback_without_max_chunk_days(self):
        cfg = load_ingestion_config()
        validate_required_entities(cfg)
        inc = cfg["extract"]["incremental"]
        self.assertEqual(inc["lookback_days"], 1)
        self.assertNotIn("max_chunk_days", inc)
        self.assertEqual(cfg["extract"]["entities"]["movie_genres"]["strategy"], "full")
        self.assertEqual(cfg["extract"]["entities"]["movies"]["strategy"], "incremental")

    def test_watermark_table_schema_columns(self):
        conn = get_connection()
        try:
            init_metadata_and_targets(
                conn,
                target_schema="tmp_plan_bronze_t1",
                metadata_schema="tmp_plan_meta_t1",
            )
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'tmp_plan_meta_t1'
                      AND table_name = 'pipeline_watermarks'
                    ORDER BY ordinal_position
                    """
                )
                cols = [row[0] for row in cur.fetchall()]
            self.assertEqual(cols, ["entity", "sync_date", "sync_at", "run_id"])
        finally:
            conn.rollback()
            with conn.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS tmp_plan_bronze_t1 CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS tmp_plan_meta_t1 CASCADE")
            conn.commit()
            conn.close()
