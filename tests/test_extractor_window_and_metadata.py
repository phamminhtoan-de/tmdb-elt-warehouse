from datetime import date
import json
from pathlib import Path
import tempfile
import unittest

from src.config.settings import load_ingestion_config
from src.extract.extractor import (
    compute_date_window,
    extract_entity,
    extract_metadata_path,
    read_extract_metadata,
    split_date_chunks,
)


class FakeApiClient:
    def __init__(self):
        self.calls = []

    def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
        self.calls.append((endpoint, dict(params or {})))
        if endpoint.endswith("/changes"):
            return {"data": {"results": [{"id": 550, "adult": False}], "total_pages": 1}, "not_found": False}
        if endpoint == "/genre/movie/list":
            return {"data": {"genres": [{"id": 28, "name": "Action"}]}, "not_found": False}
        return {"data": {"id": 550, "title": "Fight Club"}, "not_found": False}


class TestExtractorWindowAndMetadata(unittest.TestCase):
    def test_lookback_window_uses_run_date_not_today(self):
        start, end = compute_date_window(
            mode="incremental",
            last_synced_date=date(2026, 12, 7),
            incremental_cfg={"lookback_days": 1},
            today_utc="2026-12-08",
        )
        self.assertEqual((start, end), (date(2026, 12, 6), date(2026, 12, 8)))

    def test_internal_14_day_safety_net_splits_22_day_gap(self):
        start, end = compute_date_window(
            mode="incremental",
            last_synced_date=date(2026, 11, 18),
            incremental_cfg={"lookback_days": 1},
            today_utc="2026-12-08",
        )
        self.assertEqual((start, end), (date(2026, 11, 17), date(2026, 12, 8)))
        chunks = split_date_chunks(start, end)
        self.assertEqual(
            chunks,
            [(date(2026, 11, 17), date(2026, 11, 30)), (date(2026, 12, 1), date(2026, 12, 8))],
        )

    def test_extract_entity_writes_metadata_json_with_extract_end_date(self):
        cfg = load_ingestion_config()
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg["extract"]["storage"]["base_dir"] = tmpdir
            api = FakeApiClient()
            res = extract_entity(
                entity="movies",
                run_id="scheduled__2026-12-08",
                run_date_utc="2026-12-08",
                config=cfg,
                api_client=api,
                state_store=None,
                watermark_date=date(2026, 12, 7),
                mode="incremental",
            )
            self.assertEqual(res["window_start_date"], date(2026, 12, 6))
            self.assertEqual(res["window_end_date"], date(2026, 12, 8))
            meta_path = extract_metadata_path(res["parquet_path"])
            self.assertTrue(Path(meta_path).is_file())
            self.assertEqual(
                json.loads(Path(meta_path).read_text(encoding="utf-8")),
                {
                    "run_id": "scheduled__2026-12-08",
                    "entity": "movies",
                    "start_date": "2026-12-06",
                    "end_date": "2026-12-08",
                },
            )
            self.assertEqual(read_extract_metadata(res["parquet_path"])["end_date"], "2026-12-08")
