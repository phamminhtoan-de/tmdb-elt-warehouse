# Lookback Window & Monotonic Watermark Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace public chunk configuration with a config-driven UTC lookback window (`lookback_days: 1` with internal 14-day TMDB safety-net splitting), persist per-extract JSON metadata beside each Parquet file for safe retries, and enforce monotonic (forward-only) Watermark updates inside the atomic Load transaction.

**Architecture:** `src/sql/init_metadata_and_targets.sql` and `src/store.py` standardize `metadata.pipeline_watermarks` to `(entity, sync_date, sync_at, run_id)` with a `WHERE sync_date IS NULL OR sync_date < EXCLUDED.sync_date` guard. `src/extract/extractor.py` anchors `end_date` to the Extract run date (`end_date_override` or `run_date_utc`), applies internal 14-day chunking only when the span exceeds 14 days, and atomically writes `{entity}_metadata.json` beside `{entity}.parquet`. `src/tasks.py` reads that metadata file during Extract reuse and Load retries so Watermark always reflects the original Extract `end_date` rather than the retry wall-clock date.

**Tech Stack:** Python 3.14 (`.venv\Scripts\python.exe`), `unittest`, `psycopg2`, `pyarrow`, `PyYAML`, PostgreSQL.

**Spec:** `docs/superpowers/specs/2026-12-08-lookback-window-watermark-design.md`

## Global Constraints

- Execute all Python/test commands with `.\.venv\Scripts\python.exe` (project venv; `pytest` is not installed, use `python -m unittest`).
- Keep `src/` code style consistent: zero type annotations, zero comments, fixed UTC everywhere.
- Never pollute real `bronze` / `metadata` schemas during tests: live PostgreSQL tests MUST use isolated temporary schemas dropped via `DROP SCHEMA IF EXISTS ... CASCADE` in `finally`.
- Keep all Bronze tables zero-index append-only (`id` not unique PK) and keep `bronze.*` insert + `metadata.ingestion_batches` + `metadata.pipeline_watermarks` in a single atomic DB transaction.
- Commit atomically using single-line Conventional Commits (`feat:`, `refactor:`, `test:`).

## Review Focus

- **Out-of-order retry must not rewind Watermark:** Retrying an older run (`end_date = 2026-12-08`) after a newer run (`2026-12-09`) has already committed must keep `sync_date = 2026-12-09` (tested in Task 2 & Task 4).
- **Load retry on a later day must use Extract `end_date`, not wall-clock today:** Calling `run_load_task(..., synced_date=None)` on `2026-12-09` for a `2026-12-08` Parquet file must resolve `2026-12-08` from `{entity}_metadata.json` (tested in Task 4).
- **Extract reuse on a later day must preserve original `start_date`/`end_date`:** Calling `run_extract_task` on `2026-12-09` when `detail_fetch` is already `COMPLETED` from `2026-12-08` must return the saved `2026-12-08` window from `{entity}_metadata.json` (tested in Task 4).
- **Multi-week downtime still avoids TMDB HTTP 400 without `max_chunk_days` in YAML:** A 22-day gap (`sync_date = 2026-11-18`, `run_date_utc = 2026-12-08`, `lookback_days = 1`) must internally split into `[(2026-11-17, 2026-11-30), (2026-12-01, 2026-12-08)]` (tested in Task 3).
- **Missing metadata file with `synced_date=None` must fail fast:** `run_load_task` must raise `ValueError` rather than silently falling back to `utc_today()` (tested in Task 4).

---

### Task 1: Update YAML Config (`lookback_days: 1`, remove `max_chunk_days`) & Watermark DDL (`sync_date`, `sync_at`, `run_id`)

**Files:**
- Modify: `src/config/ingestion.yaml:27-65`
- Modify: `src/sql/init_metadata_and_targets.sql:4-9`
- Test: `tests/test_config_and_ddl.py`

**Interfaces:**
- Consumes: `src.config.settings.load_ingestion_config`, `src.load.database.get_connection`, `src.load.database.init_metadata_and_targets`, `src.validators.validate_required_entities`.
- Produces:
  - `extract.incremental.lookback_days = 1` (and no `max_chunk_days` key) in `src/config/ingestion.yaml`
  - `extract.entities.*.strategy` values: `"full"`, `"incremental"`, `"cascading"`
  - `metadata.pipeline_watermarks (entity TEXT PRIMARY KEY, sync_date DATE NOT NULL, sync_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), run_id TEXT NOT NULL)`

- [ ] **Step 1: Write the failing test in `tests/test_config_and_ddl.py`**

```python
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
            with conn.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS tmp_plan_bronze_t1 CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS tmp_plan_meta_t1 CASCADE")
            conn.commit()
            conn.close()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.\.venv\Scripts\python.exe -m unittest tests/test_config_and_ddl.py -v`
Expected: FAIL (`max_chunk_days` still present in `ingestion.yaml` and `pipeline_watermarks` columns do not match `["entity", "sync_date", "sync_at", "run_id"]`).

- [ ] **Step 3: Update `src/config/ingestion.yaml` and `src/sql/init_metadata_and_targets.sql`**

- In `src/config/ingestion.yaml`: remove `max_chunk_days: 14` under `extract.incremental`, keep `lookback_days: 1` and `initial_backfill_days: 1`, and keep the shortened entity strategies (`full`, `incremental`, `cascading`).
- In `src/sql/init_metadata_and_targets.sql`: define `metadata.pipeline_watermarks` with columns `(entity TEXT PRIMARY KEY, sync_date DATE NOT NULL, sync_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), run_id TEXT NOT NULL)`.

- [ ] **Step 4: Run test to verify it passes**

Run: `.\.venv\Scripts\python.exe -m unittest tests/test_config_and_ddl.py -v`
Expected: `OK` (2 tests pass).

- [ ] **Step 5: Commit**

```powershell
git add src/config/ingestion.yaml src/sql/init_metadata_and_targets.sql tests/test_config_and_ddl.py
git commit -m "refactor: remove max_chunk_days config and standardize watermark DDL columns"
```

---

### Task 2: Enforce Monotonic (Forward-Only) Watermark Updates in `src/store.py`

**Files:**
- Modify: `src/store.py:13-50`
- Test: `tests/test_store_watermark.py`

**Interfaces:**
- Consumes: `metadata.pipeline_watermarks (entity, sync_date, sync_at, run_id)` from Task 1.
- Produces:
  - `StateStore.get_watermark(self, entity)` -> `datetime.date | None` (reads `sync_date`)
  - `StateStore.update_watermark(self, entity, sync_date, run_id, cur=None)` -> inserts on first sync or updates ONLY when `sync_date IS NULL OR sync_date < EXCLUDED.sync_date`, setting `sync_date`, `sync_at = NOW()`, `run_id`.

- [ ] **Step 1: Write the failing test in `tests/test_store_watermark.py`**

```python
from datetime import date
import unittest

from src.load.database import get_connection, init_metadata_and_targets
from src.store import StateStore


class TestMonotonicWatermark(unittest.TestCase):
    def setUp(self):
        self.conn = get_connection()
        init_metadata_and_targets(
            self.conn,
            target_schema="tmp_plan_bronze_t2",
            metadata_schema="tmp_plan_meta_t2",
        )
        self.store = StateStore(self.conn, metadata_schema="tmp_plan_meta_t2")

    def tearDown(self):
        with self.conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_bronze_t2 CASCADE")
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_meta_t2 CASCADE")
        self.conn.commit()
        self.conn.close()

    def test_watermark_advances_forward_and_never_rewinds(self):
        self.assertIsNone(self.store.get_watermark("movies"))

        self.store.update_watermark("movies", date(2026, 12, 8), "run_08")
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 8))

        self.store.update_watermark("movies", date(2026, 12, 9), "run_09")
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

        self.store.update_watermark("movies", date(2026, 12, 8), "run_08_retry")
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

        with self.conn.cursor() as cur:
            cur.execute(
                "SELECT sync_date, run_id FROM tmp_plan_meta_t2.pipeline_watermarks WHERE entity = 'movies'"
            )
            row = cur.fetchone()
        self.assertEqual(row, (date(2026, 12, 9), "run_09"))
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.\.venv\Scripts\python.exe -m unittest tests/test_store_watermark.py -v`
Expected: FAIL (`UndefinedColumn` for `last_synced_date` / `updated_at` / `last_run_id`).

- [ ] **Step 3: Update `get_watermark` and `update_watermark` in `src/store.py`**

Update `get_watermark` to select `sync_date`, and update `update_watermark(self, entity, sync_date, run_id, cur=None)` to execute:

```sql
INSERT INTO {schema}.pipeline_watermarks (entity, sync_date, sync_at, run_id)
VALUES (%s, %s, NOW(), %s)
ON CONFLICT (entity) DO UPDATE SET
    sync_date = EXCLUDED.sync_date,
    sync_at = NOW(),
    run_id = EXCLUDED.run_id
WHERE {schema}.pipeline_watermarks.sync_date IS NULL
   OR {schema}.pipeline_watermarks.sync_date < EXCLUDED.sync_date
```

- [ ] **Step 4: Run test to verify it passes**

Run: `.\.venv\Scripts\python.exe -m unittest tests/test_store_watermark.py -v`
Expected: `OK` (1 test passes).

- [ ] **Step 5: Commit**

```powershell
git add src/store.py tests/test_store_watermark.py
git commit -m "feat: enforce forward-only watermark updates using sync_date and sync_at"
```

---

### Task 3: Anchor Extract Window to Run Date, Keep Internal 14-Day Safety-Net Splitting & Persist `{entity}_metadata.json`

**Files:**
- Modify: `src/extract/extractor.py:46-110, 316-395, 620-714`
- Test: `tests/test_extractor_window_and_metadata.py`

**Interfaces:**
- Consumes: `extract.incremental.lookback_days` from Task 1.
- Produces:
  - Constant `TMDB_MAX_CHANGES_WINDOW_DAYS = 14` in `src/extract/extractor.py`
  - `extract_metadata_path(parquet_path)` -> `Path` (`<dir>/<stem>_metadata.json`)
  - `write_extract_metadata(parquet_path, run_id, entity, start_date, end_date)` -> `Path` (atomic `.tmp` -> `replace` write of `{"run_id", "entity", "start_date", "end_date"}`)
  - `read_extract_metadata(parquet_path)` -> `dict | None`
  - `extract_entity(...)` anchors `end_date` to `end_date_override or run_date_utc or utc_today()`, splits internally by `TMDB_MAX_CHANGES_WINDOW_DAYS` when span > 14 days, writes `{entity}_metadata.json` beside `{entity}.parquet` for ALL 3 strategies (`full`, `incremental`, `cascading`), and includes `"metadata_path"` in its return dict.

- [ ] **Step 1: Write the failing test in `tests/test_extractor_window_and_metadata.py`**

```python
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.\.venv\Scripts\python.exe -m unittest tests/test_extractor_window_and_metadata.py -v`
Expected: FAIL (`ImportError: cannot import name 'extract_metadata_path'`).

- [ ] **Step 3: Implement lookback-anchored windowing & metadata helpers in `src/extract/extractor.py`**

- Define `TMDB_MAX_CHANGES_WINDOW_DAYS = 14`.
- Implement `extract_metadata_path(parquet_path)`, `write_extract_metadata(parquet_path, run_id, entity, start_date, end_date)` (atomic `.tmp` -> `replace`), and `read_extract_metadata(parquet_path)`.
- In `extract_entity(...)`: compute `default_end = parse_utc_date(end_date_override) or parse_utc_date(run_date_utc) or utc_today()`. Pass `run_date_utc=run_date_utc` into `_extract_incremental_changes(...)` and pass `today_utc=run_date_utc` into `compute_date_window(...)`.
- In `_extract_incremental_changes(...)`: call `split_date_chunks(start_date, end_date, max_chunk_days=TMDB_MAX_CHANGES_WINDOW_DAYS)` (no longer reading `max_chunk_days` from YAML).
- After writing the final Parquet file in `_extract_full_refresh`, `_extract_incremental_changes`, and `_extract_cascading_seasons`, call `write_extract_metadata(output_path, run_id, entity, window_start_date, window_end_date)` and include `"metadata_path": str(meta_path)` in the returned dict.

- [ ] **Step 4: Run test to verify it passes**

Run: `.\.venv\Scripts\python.exe -m unittest tests/test_extractor_window_and_metadata.py -v`
Expected: `OK` (3 tests pass).

- [ ] **Step 5: Commit**

```powershell
git add src/extract/extractor.py tests/test_extractor_window_and_metadata.py
git commit -m "feat: anchor extract window to run_date_utc and persist extract metadata JSON"
```

---

### Task 4: Reuse Extract Metadata on Extract/Load Retries & Verify End-to-End Monotonic Watermark Behavior

**Files:**
- Modify: `src/tasks.py:100-125, 172-222`
- Test: `tests/test_tasks_retry_watermark.py`

**Interfaces:**
- Consumes: `read_extract_metadata` from Task 3, monotonic `StateStore.update_watermark` from Task 2.
- Produces:
  - `run_extract_task(...)` when reusing `COMPLETED` Parquet reads `start_date`/`end_date` from `read_extract_metadata(parquet_path)` before falling back to `parsed_end` / `effective_run_date`.
  - `run_load_task(entity, run_id, parquet_path, synced_date=None, ...)` resolves `parsed_synced_date = parse_utc_date(synced_date) or parse_utc_date((read_extract_metadata(parquet_path) or {}).get("end_date"))`, raising `ValueError` if neither provides a valid UTC date.

- [ ] **Step 1: Write the failing test in `tests/test_tasks_retry_watermark.py`**

```python
from datetime import date
import tempfile
import unittest

from src.config.settings import load_ingestion_config
from src.load.database import get_connection
from src.parquet_writer import make_record, write_parquet_file
from src.store import StateStore
from src.tasks import init_db_task, run_extract_task, run_load_task


class FakeApiClient:
    def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
        if endpoint.endswith("/changes"):
            return {"data": {"results": [{"id": 101, "adult": False}], "total_pages": 1}, "not_found": False}
        return {"data": {"id": 101, "title": "Fight Club"}, "not_found": False}

    def close(self):
        pass


class TestTasksRetryAndWatermark(unittest.TestCase):
    def setUp(self):
        self.cfg = load_ingestion_config()
        self.cfg["load"]["target_schema"] = "tmp_plan_bronze_t4"
        self.cfg["load"]["metadata_schema"] = "tmp_plan_meta_t4"
        self.conn = get_connection()
        init_db_task(conn=self.conn, config_override=self.cfg)
        self.store = StateStore(self.conn, metadata_schema="tmp_plan_meta_t4")

    def tearDown(self):
        with self.conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_bronze_t4 CASCADE")
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_meta_t4 CASCADE")
        self.conn.commit()
        self.conn.close()

    def test_load_retry_next_day_uses_extract_metadata_end_date_and_never_rewinds(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            self.cfg["extract"]["storage"]["base_dir"] = tmpdir
            api = FakeApiClient()

            ext_08 = run_extract_task(
                entity="movies",
                run_id="scheduled__2026-12-08",
                run_date_utc="2026-12-08",
                api_client=api,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(ext_08["window_end_date"], "2026-12-08")

            # Extract reuse on 2026-12-09 must return original 2026-12-08 window from metadata
            ext_08_reuse = run_extract_task(
                entity="movies",
                run_id="scheduled__2026-12-08",
                run_date_utc="2026-12-09",
                api_client=api,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(ext_08_reuse["window_end_date"], "2026-12-08")

            # Load retry on next day with synced_date=None reads 2026-12-08 from metadata
            load_08 = run_load_task(
                entity="movies",
                run_id="scheduled__2026-12-08",
                parquet_path=ext_08["parquet_path"],
                synced_date=None,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(load_08["synced_date"], "2026-12-08")
            self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 8))

            # Run 2026-12-09 advances watermark to 2026-12-09
            ext_09 = run_extract_task(
                entity="movies",
                run_id="scheduled__2026-12-09",
                run_date_utc="2026-12-09",
                api_client=api,
                conn=self.conn,
                config_override=self.cfg,
            )
            run_load_task(
                entity="movies",
                run_id="scheduled__2026-12-09",
                parquet_path=ext_09["parquet_path"],
                synced_date=None,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

            # Loading an older run (2026-12-07) must NOT rewind watermark below 2026-12-09
            ext_07 = run_extract_task(
                entity="movies",
                run_id="scheduled__2026-12-07",
                run_date_utc="2026-12-07",
                api_client=api,
                conn=self.conn,
                config_override=self.cfg,
            )
            run_load_task(
                entity="movies",
                run_id="scheduled__2026-12-07",
                parquet_path=ext_07["parquet_path"],
                synced_date=None,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

    def test_load_without_synced_date_or_metadata_raises_value_error(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            orphan_parquet = f"{tmpdir}/orphan.parquet"
            write_parquet_file([make_record(101, {"title": "A"}, "b_orphan")], orphan_parquet)
            with self.assertRaises(ValueError):
                run_load_task(
                    entity="movies",
                    run_id="b_orphan",
                    parquet_path=orphan_parquet,
                    synced_date=None,
                    conn=self.conn,
                    config_override=self.cfg,
                )
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.\.venv\Scripts\python.exe -m unittest tests/test_tasks_retry_watermark.py -v`
Expected: FAIL (`run_extract_task` reuse returns `2026-12-09` instead of `2026-12-08`, and `run_load_task(..., synced_date=None)` raises `ValueError` even when metadata JSON exists).

- [ ] **Step 3: Update `run_extract_task` and `run_load_task` in `src/tasks.py`**

- Import `read_extract_metadata` from `src.extract.extractor`.
- In `run_extract_task` reuse branch (`detail_cp["status"] == "COMPLETED"`): read `meta = read_extract_metadata(parquet_path) or {}`; resolve `start_out = parse_utc_date(meta.get("start_date")) or parsed_start or parse_utc_date(effective_run_date)` and `end_out = parse_utc_date(meta.get("end_date")) or parsed_end or parse_utc_date(effective_run_date)`.
- In `run_load_task`: make `synced_date=None` optional; resolve `meta = read_extract_metadata(parquet_path) or {}` and `parsed_synced_date = parse_utc_date(synced_date) or parse_utc_date(meta.get("end_date"))`; raise `ValueError` if still `None`.

- [ ] **Step 4: Run full test suite to verify everything passes**

Run: `.\.venv\Scripts\python.exe -m unittest discover -s tests -v`
Expected: `OK` (all tests across Tasks 1–4 pass).

- [ ] **Step 5: Commit**

```powershell
git add src/tasks.py tests/test_tasks_retry_watermark.py
git commit -m "feat: reuse extract metadata end_date on extract and load retries"
```
