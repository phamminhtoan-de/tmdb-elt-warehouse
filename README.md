# TMDB ELT Warehouse

> A movie, TV series, genre, and cast data warehouse built from The Movie Database (TMDB) API to analyze rating and revenue trends over time.

[![CI](https://github.com/phamminhtoan-de/tmdb-elt-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/phamminhtoan-de/tmdb-elt-warehouse/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.12-3776AB.svg?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![Airflow](https://img.shields.io/badge/Apache_Airflow-3.4.1-017CEE.svg?style=flat&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1.svg?style=flat&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![dbt Core](https://img.shields.io/badge/dbt_Core-1.10.15-FF694B.svg?style=flat&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![MinIO](https://img.shields.io/badge/MinIO-S3--Compatible-C72E49.svg?style=flat&logo=minio&logoColor=white)](https://min.io/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED.svg?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)
[![Power BI](https://img.shields.io/badge/Power_BI-PBIP_%7C_TMDL-F2C811.svg?style=flat&logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)

---

## 1. Overview

- **Project Name:** TMDB ELT Warehouse
- **Objective:** Build an automated ELT pipeline that extracts data from TMDB daily, lands raw Parquet files in MinIO, loads them into PostgreSQL, transforms them with dbt across the Bronze → Silver → Gold layers, and serves a 7-page Power BI executive report built on the Star Schema and operational metadata.
- **Problem Statement:** The TMDB API only returns current ratings, vote counts, and revenue at query time without providing daily historical snapshots. This system collects data on a schedule, preserves historical snapshots, deduplicates by day, and supports safe idempotent reruns without loading duplicate records.
- **Target Audience:** Data Engineers, Data Analysts, SQL users, and BI tools analyzing movie, TV, and cast data.
- **Status:** Completed

---

## 2. Architecture

The system follows an **ELT** architecture. Airflow orchestrates Python jobs that fetch data from the TMDB API, write Parquet files with a `_SUCCESS` manifest to MinIO, and load raw payloads into the PostgreSQL `bronze` schema via `COPY`. dbt runs SQL transformations directly inside PostgreSQL to clean, deduplicate, and aggregate records into a Star Schema (`gold_core`) and reporting marts (`gold_analytics`). Power BI (`TMDB Business.pbip`) connects directly to the PostgreSQL `gold_core` Star Schema and `metadata` tables for executive reporting, while `gold_analytics` provides flat OBT marts for ad-hoc SQL and BI queries. When `source=parquet` is selected, Airflow skips TMDB API calls and reads sealed batches directly from MinIO.

```mermaid
flowchart TD
    A["Airflow · tmdb_elt_pipeline"]
    A -->|source=api| B["Python Extract (TMDB API)"]
    A -->|source=parquet| R["Scan _SUCCESS batches on MinIO"]
    B --> C["MinIO · Parquet + _SUCCESS"]
    C --> D["Python Load (PostgreSQL COPY)"]
    R --> D
    subgraph PG["PostgreSQL · Data Warehouse"]
        E["bronze (4 JSONB tables)"] -->|dbt| F["silver_stg (4) → silver_int (7)"]
        F --> G["gold_core (9 Star Schema tables)"]
        G --> H["gold_analytics (7 OBT marts)"]
        M["metadata · 3 operational & 3 data quality tables"]
    end
    D --> E
    B -.-> M
    D -.-> M
    F & G & H -.->|dbt tests| M
    M -.->|Failed records| Q["MinIO · quarantine/"]
    G & M --> P["Power BI · TMDB Business (.pbip)"]
    H --> I["SQL / Ad-hoc BI"]
```

| Layer | Storage | Tables / Models | Role |
|-------|---------|-----------------|------|
| Raw | MinIO (`tmdb-raw`) | Parquet + `_SUCCESS` | Stores Snappy-compressed raw snapshots, defaulting to 100 IDs per part |
| Bronze | `bronze` | 4 tables | Stores raw JSONB `payload`, source ID, delete flag, `batch_id`, and extract/load timestamps |
| Silver Staging | `silver_stg` | 4 models | Unpacks JSONB columns, casts types, normalizes dates and missing values |
| Silver Intermediate | `silver_int` | 7 models | Selects latest versions, deduplicates by day, flattens cast/genre arrays, merges people records |
| Gold Core | `gold_core` | 9 models | 5 dimensions, 2 daily snapshot facts, and 2 many-to-many bridge tables |
| Gold Analytics | `gold_analytics` | 7 models | 7 flat OBT tables ready for SQL querying and BI |
| BI / Reporting | Power BI (`powerBI/`) | 7 pages, 134 DAX measures | Version-controlled `.pbip` project (PBIR + TMDL) querying `gold_core` and `metadata` for executive dashboards |

---

## 3. Tech Stack

| Component | Technology / Version | Role |
|-----------|----------------------|------|
| Orchestration | Apache Airflow 3.4.1 (`LocalExecutor`) | Schedules the daily `tmdb_elt_pipeline` DAG, manages extract/load/dbt tasks, and exposes run logs |
| Data Extraction & CLI | Python 3.12, `requests`, `pyarrow`, `PyYAML`, `python-dotenv` | Calls TMDB API, writes Snappy-compressed Parquet, powers the CLI (`extract`/`load`/`all`/`logs`), and runs `unittest` |
| Object Storage (Raw) | MinIO (S3-compatible) | Stores raw Parquet batches with `_SUCCESS` manifests and archives failed DQ records under `quarantine/` |
| Data Warehouse | PostgreSQL 16, `psycopg2-binary` | Hosts `bronze`, `silver_*`, `gold_*`, and `metadata` schemas with fast `COPY` loading |
| Transformation | `dbt-core` 1.10.15, `dbt-postgres` 1.10.2 | Runs 27 SQL models across Silver/Gold, `on-run-end` transform/DQ hooks, and data quality tests |
| Deployment | Docker Compose | Packages and orchestrates MinIO, the Airflow metadata DB, and Airflow |
| BI & Reporting | Power BI Desktop (`.pbip`, PBIR 2.0, TMDL) | Hosts the `TMDB Business` semantic model (PostgreSQL import via `pPgServer`/`pPgDatabase`) and 7-page interactive dashboard |

---

## 4. Data Sources

This project does not expose its own REST API server; it consumes the following public TMDB endpoints:

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/genre/movie/list` | Fetches the complete movie genre catalog (`movie_genres`) |
| `GET` | `/movie/changes` | Lists movie IDs changed within a UTC date window |
| `GET` | `/movie/{id}` | Movie details with `append_to_response=credits,translations,reviews,watch/providers` |
| `GET` | `/tv/changes` | Lists TV series IDs changed within a UTC date window |
| `GET` | `/tv/{id}` | TV series details with `append_to_response=credits` |
| `GET` | `/person/changes` | Lists person/cast IDs changed within a UTC date window |
| `GET` | `/person/{id}` | Person details with `append_to_response=combined_credits,images` |
| `GET` | `https://files.tmdb.org/p/exports/{name}_ids_{MM_DD_YYYY}.json.gz` | Daily ID Exports used in `full` mode (`movie`, `tv_series`, `person`) |

---

## 5. Project Structure

```text
tmdb-elt-warehouse/
├── .github/workflows/ci.yml
├── ci/                                # Disposable PostgreSQL regression fixtures
├── dags/
│   └── tmdb_elt_dag.py                # Main Airflow DAG: tmdb_elt_pipeline
├── dbt_transform/
│   ├── dbt_project.yml                # Schema and materialization configuration
│   ├── macros/
│   │   ├── data_quality.sql           # DQ result logging and transform linkage
│   │   ├── dq_failures.sql            # Failure samples and Parquet export staging
│   │   ├── transform_log.sql          # Model execution tracking per batch
│   │   └── generate_schema_name.sql   # Custom schema naming and Silver/Gold batch sync
│   └── models/
│       ├── staging/                   # 4 stg_* models (silver_stg)
│       ├── intermediate/              # 7 int_* models (silver_int)
│       └── marts/
│           ├── core/                  # 9 dim_*, fct_*, bridge_* models (gold_core)
│           └── analytics/             # 7 mart_*_analytics models (gold_analytics)
├── powerBI/
│   ├── TMDB Business.pbip             # Power BI Project entry point (Git-tracked)
│   ├── TMDB Business.Report/          # PBIR report definition (7 pages, 12 visuals/page, custom theme)
│   └── TMDB Business.SemanticModel/   # TMDL semantic model (tables, 32 relationships, 134 DAX measures, scripts)
├── src/
│   ├── cli.py                         # CLI entrypoint: extract / load / all / logs
│   ├── data_quality.py                # dbt DQ runner and MinIO failure archiver
│   ├── logger.py                      # Rotating UTC JSONL logging
│   ├── runner.py                      # Execution planning (DAG) and pipeline orchestration
│   ├── tasks.py                       # Infrastructure init, extract, and load tasks
│   ├── common/                        # db_client, minio_client, parquet_io
│   ├── config/
│   │   ├── ingestion.yaml             # Entity, mode, session limit, and retry settings
│   │   └── settings.py                # .env loader and configuration validation
│   ├── extract/                       # api_client, extract_tmdb
│   ├── load/                          # load_bronze, state_store
│   └── sql/                           # 001_init_metadata_and_targets.sql
├── tests/                             # Pure offline unit tests (unittest, no DB/Airflow required)
├── .env.example                       # Sample environment variables
├── docker-compose.yml                 # MinIO, Airflow DB, and Airflow services
├── Dockerfile.airflow                 # Airflow 3.4.1 + Python 3.12 + dbt image
├── requirements.txt                   # Python pipeline dependencies
└── README.md
```

### Coding Conventions

- **dbt model naming by layer:** `stg_*` (staging), `int_*` (intermediate), `dim_*` / `fct_*` / `bridge_*` (gold core), `mart_*_analytics` (gold analytics).
- **Source code layout:** Clear separation of concerns in `src/` with `cli.py`, `logger.py`, `runner.py`, and `tasks.py`, plus packages `config/`, `common/`, `extract/`, `load/`, and `sql/`.
- **Logging and retries:** Writes one UTC JSON event per line to `logs/ingestion.log` (Airflow) and `logs/cli/ingestion.log` (CLI), rotating at 5 MiB with 5 backups. On the first write after upgrade, legacy plain-text logs roll over to `.1`. HTTP, MinIO, and PostgreSQL calls use backoff retries.
- **Git commits:** Small, task-scoped Conventional Commits (`feat(scope):`, `fix:`, `refactor:`, `test:`, `chore:`, `docs:`).
- **Testing:** Standard-library `unittest` suites under `tests/` and dbt `data_tests` (`not_null`, `unique`, `relationships`, `unique_combination_of_columns`) declared in dbt YAML files.

---

## 6. Data Pipeline & Workflow

### 6.1. Daily Incremental Sync (`source=api`, `mode=incremental`)
1. `execution_plan` generates a `run_id` and builds the execution plan for the configured `entities`.
2. `init_infra` ensures the MinIO bucket, `bronze` schema, and `metadata` tables exist.
3. For `movie_genres`, the pipeline calls `/genre/movie/list` directly. For `movies`, `tv`, and `people`, it reads the watermark from `metadata.batch_log`, splits windows into at most 14 days for `/changes`, deduplicates IDs, and fetches detail endpoints in batches of 100 IDs.
4. Each batch is written to `part-*.parquet`, read back to verify schema, row count, and file size, and recorded in `metadata.file_log`.
5. Once all batches finish, the pipeline writes the `_SUCCESS` manifest, saves the JSONB checkpoint, and marks `metadata.batch_log` as `SUCCESS`.
6. `load_bronze` reads the file list from `metadata.file_log` (auto-syncing from `_SUCCESS` if missing in the DB), loads rows into `bronze` via `COPY`, reconciles row counts, updates `metadata.file_log` (`LOADED`) and `metadata.transform_log` (`raw → bronze`), and sets `watermark_applied=true` in `metadata.batch_log`.
7. If at least one new batch was loaded and `stop_after` permits, Airflow proceeds to execute each `silver_layer` model followed by `gold_layer` via `dbt build`.

Airflow queues overlapping runs (`max_active_runs=1`). Daily deduplication and latest-state models read staging independently. To recover historical rows from retained Bronze batches, set `dbt_full_refresh=true` and `stop_after=gold` on a run that reaches the load tasks. This flag defaults to false and is independent of API `mode`. It allows a rebuild when selected batches were already loaded. Dry runs never rebuild.

For a warehouse-only rebuild with no batches to load, run `dbt build --full-refresh --profiles-dir .` inside `dbt_transform/` with the database environment configured and packages installed. Run it once after upgrading, with Airflow paused. Missing Bronze history must be replayed first.

### 6.2. Full Backfill (`source=api`, `mode=full`)
1. The pipeline downloads TMDB Daily ID Exports (`.json.gz`), filters out `adult=true` records, sorts by descending `popularity`, and freezes the list into `full_ids.json` plus `ids-*.json` pages.
2. Detail records are fetched in batches and written as `part-*.parquet` files on MinIO.
3. A session stops gracefully when reaching configured batch/duration limits, receiving `SIGINT`/`SIGTERM` in CLI mode, or detecting Airflow Variable `tmdb_extract_stop=true`.
4. The pipeline finishes the in-flight batch, writes `_SUCCESS` for completed files, persists the checkpoint, and proceeds through `bronze` → `silver` → `gold`.
5. With `force=false`, subsequent runs resume the remaining ID list even across UTC day boundaries. Once an entity finishes 100% of its export list (`movies`, `tv`, `people`) or `movie_genres` finishes loading into Bronze, future `mode=full` runs with `force=false` automatically transition that entity to `incremental` (`movies`/`tv`/`people` call `/changes` from the export date or latest watermark; `movie_genres` refreshes via `/genre/movie/list` since TMDB exposes no changes endpoint) and advance its watermark after loading Bronze. Rerunning the same `run_id` still uses its checkpoint. With `force=true`, the DAG downloads fresh export files and restarts `full` from scratch.

### 6.3. MinIO Replay (`source=parquet`)
1. `scan_minio` lists directories containing `_SUCCESS` matching the selected `scope` (`pending_only`, `specific_runs`, `date_range`, `all`).
2. `pending_only` selects only unloaded batches. `all` scans every batch and reloads previously succeeded batches only when `replace=true`.
3. If `dry_run=true`, the DAG prints the matched batches without writing data; otherwise it proceeds through `load_bronze` → `silver` → `gold`.

### 6.4. Local CLI Execution
1. `python -m src.cli extract` performs only the API → MinIO step (using `default_mode` in `ingestion.yaml`).
2. `python -m src.cli load` auto-scans MinIO and loads batches not yet marked `SUCCESS` into `bronze`, or loads an explicit `--run-id` for a single `--entity`.
3. `python -m src.cli all` runs extract followed by load into PostgreSQL.

### Business Rules

- **Manifest sealing (`_SUCCESS`):** `load` and `scan_minio` only accept MinIO prefixes containing a `_SUCCESS` manifest; partially written batches are ignored.
- **Duplicate-load protection:** Any `bronze_<entity>` batch with `status = 'SUCCESS'` in `metadata.transform_log` (`target_layer = 'bronze'`) is skipped unless `replace=true` (Parquet source) or `force=true` (incremental API). When `replace=true`, downstream rows from that batch are marked `STALE`.
- **Strict watermark advancement:** `watermark_applied = true` is set in `metadata.batch_log` only for API incremental runs without explicit `start_date`/`end_date` overrides (or Parquet runs with `update_watermark=yes` and an `end_date`/`synced_date`). `full` mode never advances the incremental watermark.
- **Deleted & adult content handling:** HTTP 404 responses on detail calls set `is_deleted=true` (per `load.append.soft_delete_on_404: true`) so Silver filters them out of active tables. Daily facts retain prior dates. A deletion as the last event of a UTC day removes only that day’s observation. Movie and TV dimensions retain the last known attributes with `is_active=false`, and current reporting marts exclude inactive titles. After upgrading, run `dbt run --full-refresh` once in `dbt_transform` to restore previously pruned dates from retained Bronze data. `full` mode skips all IDs flagged `adult=true`.
- **Daily deduplication:** Snapshot dates derive from UTC `extracted_at`; each movie/TV show has at most one record per day in `fct_*_daily_snapshot` (the latest snapshot for that UTC date).
- **Default `full` limits:** Batch count and duration limits are unbounded by default. Docker Compose sets `stop_grace_period: 60s`.
- **Batch replacement:** Uses `batch_id` and `loaded_at` to detect superseded versions. For movies and TV, dbt recomputes affected intermediate tables during batch replacement or initial tracker upgrade, and Gold prunes dropped snapshots. Append-only batches continue running incrementally.
- **Revenue/ROI calculation:** `roi = (revenue - budget) / budget`. Always aggregate revenue from one-row-per-movie tables (`mart_revenue_analytics` or `mart_movie_analytics`) instead of joining genres to prevent double counting.
- **CLI flag constraints:** Passing `--run-id` to `load` or `all` requires exactly one `--entity`; `extract` does not accept `--run-id`.
- **Orchestration guard:** When `load` ingests zero new batches, the DAG skips Silver and Gold transformations.

---

## 7. Data Modeling

### 7.1. `metadata` Schema (6 Tables)

```mermaid
erDiagram
    batch_log ||--o{ file_log : batch_id
    batch_log ||--o{ transform_log : batch_id
    transform_log ||--o{ data_quality_transforms : transform_id
    data_quality_results ||--o{ data_quality_transforms : result_id
    data_quality_results ||--o{ data_quality_failures : result_id
    batch_log o|--o{ data_quality_failures : source_batch_id
```

When upgrading from the legacy 4-table layout, back up metadata and wait for running tasks to finish. Initial bootstrap moves the original tables and 4 Silver batch-tracking tables into `metadata_legacy` and migrates data into the 3 new tables inside a single PostgreSQL transaction (rolling back completely on error). Subsequent bootstrap runs skip already migrated tables.

Per-phase checkpoints live in `batch_log.checkpoint`. Only watermarks present in the legacy `pipeline_watermarks` table are marked `watermark_applied`. Unloaded files retain `PENDING` or `EXTRACTED` status, unknown legacy file sizes default to `0`, and dbt models absent from the legacy Silver tables begin recording history from their next successful build.

**`metadata.batch_log`** (tracks extract batches, watermarks, JSONB checkpoints, and retries)

| Field | Type | Description |
|-------|------|-------------|
| `batch_id` | `TEXT` | Primary key formatted as `{entity}:{run_id}` (e.g., `movies:tmdb_20261223`) |
| `run_id` | `TEXT` | Run identifier matching the MinIO path and `bronze.*.batch_id` (`UNIQUE(entity_name, run_id)`) |
| `source_name` | `TEXT` | Source system name (`tmdb`) |
| `entity_name` | `TEXT` | Entity name (`movie_genres`, `movies`, `tv`, `people`) |
| `source_type` | `TEXT` | `api_incremental`, `api_full_export`, `api_full_refresh`, `parquet_sync`, `legacy_bronze` |
| `extract_mode` | `TEXT` | `incremental` or `full` |
| `watermark_start`, `watermark_end` | `TIMESTAMPTZ` | UTC date window for the batch |
| `watermark_applied` | `BOOLEAN` | `TRUE` only after Bronze load succeeds with `update_watermark=true` |
| `checkpoint` | `JSONB` | Resume state (`change_list`, `detail_fetch`, or `full_ids` with `offset` and `has_remaining_ids`) |
| `status` | `TEXT` | `RUNNING`, `SUCCESS`, `STOPPED`, `FAILED` |
| `total_records`, `total_files`, `total_bytes` | `BIGINT`, `INT`, `BIGINT` | Total rows, Parquet file count, and byte size for the batch |
| `retry_count` | `INT` | Number of retries after a `FAILED` state |
| `started_at`, `finished_at` | `TIMESTAMPTZ` | Batch start and completion timestamps |
| `error_message` | `TEXT` | Most recent error message (when `FAILED`) |

**`metadata.file_log`** (tracks individual Parquet files in MinIO)

| Field | Type | Description |
|-------|------|-------------|
| `file_id` | `BIGSERIAL` | Auto-incrementing primary key |
| `batch_id` | `TEXT` | Foreign key referencing `metadata.batch_log(batch_id)` (`ON DELETE CASCADE`) |
| `bucket_name`, `object_path` | `TEXT` | Bucket and `part-*.parquet` object path in MinIO (`UNIQUE`) |
| `file_number` | `INT` | File sequence number within the batch (`UNIQUE(batch_id, file_number)`) |
| `row_count` | `BIGINT` | Number of records in the file |
| `soft_deleted_count` | `INT` | Number of HTTP 404 soft-deleted records |
| `file_size_bytes` | `BIGINT` | Parquet file size in bytes |
| `schema_version` | `INT` | Parquet schema version (defaults to `1`) |
| `status` | `TEXT` | `PENDING`, `EXTRACTED`, `LOADED`, `FAILED` |
| `created_at`, `updated_at` | `TIMESTAMPTZ` | Creation and update timestamps |

**`metadata.transform_log`** (tracks lineage across `raw → bronze → silver → gold`)

| Field | Type | Description |
|-------|------|-------------|
| `transform_id` | `BIGSERIAL` | Auto-incrementing primary key |
| `batch_id` | `TEXT` | Foreign key referencing `metadata.batch_log(batch_id)` (`ON DELETE CASCADE`) |
| `model_name` | `TEXT` | Model name (`bronze_<entity>`, `stg_*`, `int_*`, `dim_*`, `fct_*`, `bridge_*`, `mart_*`) |
| `source_layer`, `target_layer` | `TEXT` | Source/target layers (`raw`, `bronze`, `silver_stg`, `silver_int`, `gold_core`, `gold_analytics`) |
| `source_loaded_at` | `TIMESTAMPTZ` | `MAX(bronze.loaded_at)` marker used to detect replaced batches |
| `last_invocation_id` | `UUID` | Latest dbt invocation that wrote this transform record (nullable for Bronze and legacy history) |
| `input_records`, `output_records`, `inserted_records`, `updated_records`, `rejected_records` | `BIGINT` | Row counts for input, output, inserts, updates, and rejections |
| `status` | `TEXT` | `PENDING`, `RUNNING`, `SUCCESS`, `FAILED`, `STALE` |
| `started_at`, `finished_at` | `TIMESTAMPTZ` | Transform start and completion timestamps |
| `error_message` | `TEXT` | Error message (when `FAILED`) |

### 7.2. `bronze` Schema (4 Tables: `movie_genres`, `movies`, `tv`, `people`)

| Field | Type | Description |
|-------|------|-------------|
| `id` | `BIGINT` | Original TMDB entity ID |
| `payload` | `JSONB` | Raw JSON payload returned by the API |
| `is_deleted` | `BOOLEAN` | `TRUE` when the detail API returns HTTP 404 |
| `batch_id` | `TEXT` | Batch identifier (`run_id`) |
| `extracted_at` | `TIMESTAMPTZ` | Extraction timestamp (UTC) |
| `loaded_at` | `TIMESTAMPTZ` | PostgreSQL load timestamp |

### 7.3. Star Schema Relationships (`gold_core`)

```mermaid
erDiagram
    dim_movie ||--o{ fct_movie_daily_snapshot : "movie_key"
    dim_date ||--o{ fct_movie_daily_snapshot : "snapshot_date_key / release_date_key"
    dim_tv ||--o{ fct_tv_daily_snapshot : "tv_key"
    dim_date ||--o{ fct_tv_daily_snapshot : "snapshot_date_key / first_air_date_key"
    dim_movie ||--o{ bridge_movie_genre : "movie_key"
    dim_genre ||--o{ bridge_movie_genre : "genre_key"
    dim_movie ||--o{ bridge_movie_cast : "movie_key"
    dim_person ||--o{ bridge_movie_cast : "person_key"
```

- `dim_movie` and `dim_tv` retain the last known attributes and expose `is_active`. The current movie, TV and revenue marts filter inactive titles. Use daily facts joined to the dimensions for historical analysis. `dim_person` includes inferred cast members.
- `dim_date` generates a continuous calendar from `1870-01-01` through 10 years beyond the current date.
- `fct_movie_daily_snapshot` and `fct_tv_daily_snapshot` run incremental merge/upsert keyed on `(movie_key/tv_key, snapshot_date_key)`.

### 7.4. Reporting Marts (`gold_analytics`)

| Table | Grain | Analytical Purpose |
|-------|-------|--------------------|
| `mart_movie_analytics` | 1 movie | Compare latest popularity, rating, and vote count |
| `mart_genre_analytics` | 1 movie × 1 genre | Count movies by genre and release year |
| `mart_rating_analytics` | 1 movie × 1 genre | Compare average ratings across genres |
| `mart_revenue_analytics` | 1 movie | Budget, revenue, profit, ROI, and completeness flags |
| `mart_tv_analytics` | 1 TV series | Season counts, episode counts, and average episodes per season |
| `mart_people_analytics` | 1 person × 1 movie | Filmography lookup, roles, and cast profiles |
| `mart_cast_analytics` | 1 person × 1 movie | Identify actors appearing frequently in high-rated films |

---

## 8. Data Quality & Testing

### Data Quality Tracking Framework (`metadata.data_quality_*`)

Task `init_infra` applies the DDL in `src/sql/001_init_metadata_and_targets.sql` for both fresh and existing warehouses and must run before dbt. Two `on-run-end` hooks persist transform lineage and test outcomes:

| Table | Stored Data |
|-------|-------------|
| `metadata.data_quality_results` | One row per `(invocation_id, test_unique_id)` recording status, rule version, parameters, column, threshold, failure count, SQL, and timestamp. Use `airflow_run_id` to group tasks from the same DAG run; retries produce new invocations. |
| `metadata.data_quality_failures` | Up to 100 sample rows per result with JSONB `record_key` and `raw_data`. `source_batch_id` is nullable if the model does not retain batch provenance. |
| `metadata.data_quality_transforms` | Links each DQ result to successful transforms matching the same model and invocation alongside `source_loaded_at`. Standalone `dbt test` runs or builds without new batches add no new links. |

Rules are defined in dbt YAML files, defaulting to the dbt test ID and version `1`. When modifying a rule, keep `config.meta.rule_id` stable and bump `config.meta.rule_version`. For `stg_movies`, `R01` checks IDs across all rows, while `R02` checks title, `R03` validates rating in `[0, 10]`, `R04` validates non-negative vote counts, and `R05` checks non-null ratings on active movies. `R03` ignores NULL ratings so `R05` owns them; `R04` evaluates known vote counts only.

`evaluated_rows` is queried from the model during the hook (respecting test filters). `failure_count` comes from dbt; for uniqueness tests it counts duplicate key groups rather than individual rows. Avoid summing failure counts across rules to infer total bad movies, and aggregate results before joining sample or link tables to prevent fan-out.

```sql
SELECT invocation_id, airflow_run_id, max(executed_at) AS last_test,
       count(*) AS tests, count(*) FILTER (WHERE status = 'PASS') AS passed,
       count(*) FILTER (WHERE status IN ('FAIL','ERROR')) AS failed,
       count(*) FILTER (WHERE status = 'WARN') AS warnings,
       count(*) FILTER (WHERE status = 'SKIPPED') AS skipped
FROM metadata.data_quality_results
GROUP BY invocation_id, airflow_run_id
ORDER BY last_test DESC LIMIT 20;

SELECT r.executed_at, r.model_name, r.rule_id, r.status, r.failure_count,
       f.source_batch_id, f.record_key, f.invalid_value, f.expected_value, r.failure_path
FROM metadata.data_quality_results r
LEFT JOIN metadata.data_quality_failures f USING (result_id)
WHERE r.status IN ('FAIL','WARN','ERROR')
ORDER BY r.result_id DESC LIMIT 100;
```

### Automated Testing & Quarantine Archival

Run the full offline unit test suite (requires no PostgreSQL, MinIO, or Airflow image):

```powershell
python -m unittest discover -s tests -v
```

Run targeted test modules (`test_cli_and_plan`, `test_extract`):

```powershell
python -m unittest tests.test_cli_and_plan tests.test_extract -v
```

Airflow invokes `dbt build` through `src.data_quality`. To test Silver and Gold standalone, persist results in PostgreSQL, and export failing rows to MinIO:

```powershell
docker compose exec -T airflow /opt/venvs/pipeline/bin/python -m src.data_quality test --project-dir /opt/tmdb/dbt_transform --profiles-dir /opt/tmdb/dbt_transform --target-path /tmp/dbt_target/dq_check --log-path /tmp/dbt_logs/dq_check
```

Running `dbt test` directly still logs results and sample rows in PostgreSQL. When run via `src.data_quality`, the hook re-executes failed test SQL at completion time, stages rows into `dq_work.failed_<result_id>`, and exports Parquet files with JSON-encoded `raw_data` strings (for uniqueness tests, the file stores duplicate groups returned by the test). Avoid concurrent writes to models under test. If exported row counts differ from `failure_count`, an error is raised and the staging table is retained for investigation.

MinIO quarantine paths follow `quarantine/<model>/dt=<UTC date>/invocation_id=<uuid>/rule_id=<rule>/failures.parquet`. After verifying file size, `failure_path` is updated and the staging table is dropped in the same transaction. If MinIO is temporarily unavailable, retry unexported files using the invocation UUID from `data_quality_results`:

```powershell
docker compose exec -T airflow /opt/venvs/pipeline/bin/python -m src.data_quality archive --invocation-id <UUID>
```

---

### Regression checks

[CI](.github/workflows/ci.yml) runs the offline tests and six dbt builds in a disposable `tmdb_ci` database. Synthetic movie and TV batches cover publication, deletion and reactivation without API keys. CI compares incremental output to full refresh after deletion and restoration, repeats a load, and imports the DAG in Airflow 3.4.1.

## 9. Installation & Configuration

### Prerequisites

- Docker and Docker Compose
- PostgreSQL >= 16 (the `airflow-db` Compose service only stores Airflow metadata; create a target warehouse database such as `tmdb_warehouse` with a user permitted to create schemas and tables)
- TMDB API Read Access Token
- Python 3.12 (for local CLI runs or unit testing)
- Power BI Desktop (Windows, optional — required to open and refresh `powerBI/TMDB Business.pbip`)

### Installation

```powershell
git clone https://github.com/phamminhtoan-de/tmdb-elt-warehouse.git
cd tmdb-elt-warehouse
Copy-Item .env.example .env
```

For local CLI usage:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### Environment Configuration

Populate `.env` using `.env.example` as a reference:

```env
API_BASE_URL=https://api.themoviedb.org/3
ACCESS_TOKEN=<tmdb_read_access_token>

DB_HOST=localhost
DB_PORT=5432
DB_NAME=tmdb_warehouse
DB_USER=<db_user>
DB_PASSWORD=<db_password>

MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=<minio_user>
MINIO_SECRET_KEY=<minio_password>
MINIO_BUCKET=tmdb-raw
MINIO_SECURE=false

WAREHOUSE_DB_NAME=tmdb_warehouse
AIRFLOW_WAREHOUSE_DB_HOST=host.docker.internal
AIRFLOW_DB_NAME=airflow
AIRFLOW_DB_USER=<airflow_db_user>
AIRFLOW_DB_PASSWORD=<airflow_db_password>
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=<admin_password>
AIRFLOW_FERNET_KEY=<fernet_key>
AIRFLOW_JWT_SECRET=<jwt_secret>
```

Generate `AIRFLOW_FERNET_KEY` and `AIRFLOW_JWT_SECRET` quickly:

```powershell
python -c "import base64, secrets; print('AIRFLOW_FERNET_KEY=' + base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()); print('AIRFLOW_JWT_SECRET=' + secrets.token_hex(32))"
```

---

## 10. Execution & Monitoring

### Option 1: Apache Airflow + Docker Compose (Recommended)

```powershell
docker compose config --quiet
docker compose up -d --build
```

1. Open Airflow at <http://localhost:8080> and enable DAG `tmdb_elt_pipeline` (default schedule: `0 0 * * *` UTC).
2. Trigger the DAG with a sample config:

```json
{"source": "api", "mode": "incremental", "entities": ["movie_genres", "movies"], "stop_after": "gold"}
```

3. Verify the `_SUCCESS` manifest in the MinIO Console (<http://localhost:9001>) and check load status in `metadata.transform_log` (`target_layer = 'bronze'`).

### Option 2: Local CLI

Local CLI commands run up to the Bronze layer:

| Command | Description |
|---------|-------------|
| `python -m src.cli extract [--entity <e>]` | Extracts from TMDB to MinIO |
| `python -m src.cli load [--entity <e>]` | Auto-scans MinIO and loads pending batches |
| `python -m src.cli load --entity <e> --run-id <id1,id2>` | Loads only the specified `run_id` values |
| `python -m src.cli all [--entity <e>] [--run-id <id>]` | Runs extract followed by load |

### Monitoring & Logging

Run from the repository root to view Airflow and CLI ingestion logs together. The `logs` command only reads the two active log files without triggering the pipeline; press `Ctrl+C` to stop following.

```bash
python -m src.cli logs -f
python -m src.cli logs --tail 100 --origin airflow
python -m src.cli logs --entity people --all-batches
python -m src.cli logs --level ERROR
python -m src.cli logs --run-id a8f1c2
```

- Terminal timestamps display in Vietnam time (`UTC+7`). By default, the command shows the latest 30 matching events; pass `--tail 0 -f` to stream only new events, or set `NO_COLOR` to disable ANSI colors.
- Each session has a short `run` code. `--run-id` accepts the short code, full `run_id`, or `dag_run_id` (use the full ID to disambiguate colliding short codes). Airflow uses the DAG run ID; during replays, `batch_id` identifies the original batch.
- Console output prints the first batch, every 10th batch, and final progress, measuring throughput by IDs actually processed in the session. JSON Lines logs record every batch and full error tracebacks (`STOPPED` = controlled stop, `FAILED` = error).
- In Airflow, each task's `SUMMARY` reports its own duration. Once load tasks succeed, `SUMMARY | bronze` logs total rows and elapsed time from the earliest load task start to the latest load task finish. Scheduler and dbt logs remain available in Airflow.
- Docker Compose mounts `dags/`, `src/`, and dbt models/macros/tests/config read-only into Airflow. Apply initial mount changes with `docker compose up -d --no-deps airflow`; rebuild after Python dependency or dbt package changes with `docker compose up -d --build airflow`.

---

## 11. Power BI Dashboard & Reporting

### Project Format & Git Hygiene

The reporting layer under `powerBI/` uses the **Power BI Project (`.pbip`)** format, separating report presentation (`TMDB Business.Report/`, PBIR 2.0) and data modeling (`TMDB Business.SemanticModel/`, TMDL) into plain-text files for clean Git versioning and diffs. Binary exports (`powerBI/*.pbix`) and local desktop cache/binding files (`**/.pbi/cache.abf`, `**/.pbi/localSettings.json`) are excluded via `.gitignore`.

### Semantic Model (`TMDB Business.SemanticModel/`)

- **PostgreSQL Parameters (`definition/expressions.tmdl`):** Connects in Import mode using `pPgServer` (default `"localhost:5432"`) and `pPgDatabase` (default `"tmdb_warehouse"`).
- **Tables & Relationships:** Imports the `gold_core` Star Schema (`dim_movie`, `dim_tv`, `dim_genre`, `dim_person`, `dim_release_date`, `dim_snapshot_date`, `fct_movie_daily_snapshot`, `fct_tv_daily_snapshot`, `bridge_movie_genre`, `bridge_movie_cast`) and 4 operational/data quality tables from `metadata` (`batch_log`, `transform_log`, `data_quality_results`, `data_quality_failures`), connected across **32 relationships** in `definition/relationships.tmdl`.
- **DAX Measures (`definition/tables/_Measures.tmdl`):** Centralizes **134 measures** organized into 9 display folders: `01_Core_Catalog`, `02_BoxOffice_Finance`, `03_Rating_Popularity`, `04_TV_Analytics`, `05_Cast_Talent`, `06_Snapshot_Trends`, `07_Data_Quality_Ops`, `08_Parameters_and_UI`, and `Studio Business`.
- **Dynamic Parameters & TMDL Scripts:**
  - Field Parameters: `FP_Finance_Metric` (revenue, profit, portfolio ROI %, median ROI %, profitable movies %) and `FP_Quality_Metric` (Bayesian weighted rating, vote-weighted avg rating, avg popularity, total votes).
  - What-if / Filter Parameters: `Param_Min_Budget_Flag` (`Studio Threshold (>= $1M)` vs. `All Reported Budgets`) and `Param_Min_Vote_Count` (`0` to `2,000`, step `50`).
  - Saved TMDL View scripts under `TMDLScripts/`: `TMDL 1-click.tmdl` (full bootstrap script), `Script 1.tmdl` (`_Measures` table definition), and `Script 2.tmdl` (safe `is_active` query patch for `dim_movie` and `dim_tv`).

### 7-Page Executive Report (`TMDB Business.Report/`)

All pages use a `1440×810` canvas, the custom **`TMDB Studio Executive (Light)`** theme, and 12 visuals per page (ordered per `definition/pages/pages.json`):

| # | Page Name | Key Visuals & Metrics | Slicers |
|---|-----------|----------------------|---------|
| 1 | **Movie Performance** | Released movies, films with votes, simple avg rating, avg popularity, total votes, yearly release/popularity combo trend, rating-vs-popularity scatter, and movie detail table | Release year, original language, movie title |
| 2 | **Genre Releases** | Genre coverage, genres per film, film-genre pairs, release volume by year and decade, top genres bar chart, and genre-by-year table | Genre, release year, original language |
| 3 | **Genre Ratings** | Mean vs. vote-weighted genre ratings, rated titles and vote counts by genre, yearly rating trend, and genre comparison scatter/table | Release year, original language, genre |
| 4 | **Box Office & ROI** | Financial coverage rate, matched cost/sales, film profit, ROI %, yearly budget vs. revenue trend, `budget_tier` breakdown, and movie-level financial table | Release year, original language, movie title |
| 5 | **TV Series** | Active TV series, total/avg seasons and episodes, avg episodes per season, breakdowns by `tv_type` and `season_bucket`, yearly trend, and series detail table | Release year, TV series name, TV type |
| 6 | **People & Roles** | Performers count, film credits, character roles, first-billed counts, distributions by `cast_billing_tier` and `known_for_department`, plus person profile and filmography tables | Person ID, person name, movie title |
| 7 | **Cast in Top Films** | High-rated performers, repeat performers, high-rated film/lead/top-five credits, billing tier breakdown, qualifying top-film table, and dynamic vote threshold filtering | `Min Vote Count`, release year, person name |

### Opening & Refreshing Locally

1. Ensure the ELT pipeline has populated the `gold_core` and `metadata` schemas in PostgreSQL.
2. Open `powerBI/TMDB Business.pbip` in **Power BI Desktop**.
3. If connecting to a different PostgreSQL host or database, update `pPgServer` and `pPgDatabase` via **Transform data → Edit parameters**, then click **Refresh**.

---

## 12. Results & Future Improvements

### Results & Output

- Complete end-to-end data warehouse operating between **MinIO (`tmdb-raw`)** and **PostgreSQL** across `bronze`, `silver_stg`, `silver_int`, `gold_core`, `gold_analytics`, and `metadata` (6 operational and DQ tables).
- **27 dbt models** covering JSONB flattening, daily deduplication, Star Schema modeling, and **7 OBT reporting marts** (`gold_analytics`), backed by MinIO Parquet `quarantine/` archival and offline `unittest` coverage.
- **7-page Power BI executive dashboard** (`powerBI/TMDB Business.pbip`) with **134 DAX measures**, custom studio theme, dynamic field/threshold parameters, and Git-tracked PBIR/TMDL definitions.
- Sample query returning the top 10 movies by ROI:

```sql
SELECT title, release_year, budget, revenue, profit, round(roi * 100, 2) AS roi_pct
FROM gold_analytics.mart_revenue_analytics
WHERE budget > 0 AND revenue IS NOT NULL
ORDER BY roi DESC, movie_id
LIMIT 10;
```

## 13. References & Author

### References

- [TMDB API Documentation](https://developer.themoviedb.org/docs/getting-started)
- [TMDB Daily ID Exports](https://developer.themoviedb.org/docs/daily-id-exports)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [dbt Core Documentation](https://docs.getdbt.com/docs/introduction)
- [MinIO Documentation](https://min.io/docs/minio/container/index.html)
- [Power BI Projects (PBIP) & TMDL Documentation](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview)

### Author

- **Author:** Toan Pham ([@phamminhtoan-de](https://github.com/phamminhtoan-de) · phamminhtoan318@gmail.com)
