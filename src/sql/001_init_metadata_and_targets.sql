CREATE SCHEMA IF NOT EXISTS {metadata};
CREATE SCHEMA IF NOT EXISTS {bronze};

-- Drop legacy metadata objects and dbt helper ledger tables cleanly.
DROP VIEW IF EXISTS {metadata}.v_entity_watermarks;
DROP TABLE IF EXISTS {metadata}.pipeline_watermarks;
DROP TABLE IF EXISTS {metadata}.pipeline_checkpoints;
DROP TABLE IF EXISTS {metadata}.extract_batches;
DROP TABLE IF EXISTS {metadata}.ingestion_batches;

DO $$
BEGIN
    IF to_regnamespace('silver_int') IS NOT NULL THEN
        DROP TABLE IF EXISTS silver_int.int_movies_latest_batches;
        DROP TABLE IF EXISTS silver_int.int_movies_daily_dedup_batches;
        DROP TABLE IF EXISTS silver_int.int_tv_latest_batches;
        DROP TABLE IF EXISTS silver_int.int_tv_daily_dedup_batches;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS {metadata}.batch_log (
    batch_id           TEXT PRIMARY KEY,
    run_id             TEXT NOT NULL,
    source_name        TEXT NOT NULL DEFAULT 'tmdb',
    entity_name        TEXT NOT NULL,
    source_type        TEXT NOT NULL,
    extract_mode       TEXT NOT NULL,

    watermark_start    TIMESTAMPTZ,
    watermark_end      TIMESTAMPTZ,
    watermark_applied  BOOLEAN NOT NULL DEFAULT FALSE,
    checkpoint         JSONB NOT NULL DEFAULT '{{}}'::jsonb,

    status             TEXT NOT NULL,
    total_records      BIGINT NOT NULL DEFAULT 0,
    total_files        INT NOT NULL DEFAULT 0,
    total_bytes        BIGINT NOT NULL DEFAULT 0,

    retry_count        INT NOT NULL DEFAULT 0,
    started_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at        TIMESTAMPTZ,
    error_message      TEXT,

    UNIQUE (entity_name, run_id)
);

CREATE INDEX IF NOT EXISTS idx_batch_log_watermark
    ON {metadata}.batch_log (entity_name, watermark_end DESC)
    WHERE watermark_applied = TRUE;

CREATE INDEX IF NOT EXISTS idx_batch_log_full_latest
    ON {metadata}.batch_log (entity_name, started_at DESC)
    WHERE extract_mode = 'full';

CREATE TABLE IF NOT EXISTS {metadata}.file_log (
    file_id            BIGSERIAL PRIMARY KEY,
    batch_id           TEXT NOT NULL REFERENCES {metadata}.batch_log(batch_id) ON DELETE CASCADE,
    bucket_name        TEXT NOT NULL,
    object_path        TEXT NOT NULL,
    file_number        INT NOT NULL,

    row_count          BIGINT NOT NULL DEFAULT 0,
    soft_deleted_count INT NOT NULL DEFAULT 0,
    file_size_bytes    BIGINT NOT NULL DEFAULT 0,
    schema_version     INT NOT NULL DEFAULT 1,

    status             TEXT NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (batch_id, file_number),
    UNIQUE (bucket_name, object_path)
);

CREATE TABLE IF NOT EXISTS {metadata}.transform_log (
    transform_id       BIGSERIAL PRIMARY KEY,
    batch_id           TEXT NOT NULL REFERENCES {metadata}.batch_log(batch_id) ON DELETE CASCADE,
    model_name         TEXT NOT NULL,
    source_layer       TEXT NOT NULL,
    target_layer       TEXT NOT NULL,
    source_loaded_at   TIMESTAMPTZ,

    input_records      BIGINT,
    output_records     BIGINT,
    inserted_records   BIGINT,
    updated_records    BIGINT,
    rejected_records   BIGINT,

    status             TEXT NOT NULL,
    started_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at        TIMESTAMPTZ,
    error_message      TEXT,

    UNIQUE (batch_id, model_name, target_layer)
);

CREATE INDEX IF NOT EXISTS idx_transform_log_lookup
    ON {metadata}.transform_log (model_name, target_layer, status);

CREATE TABLE IF NOT EXISTS {bronze}.movie_genres (
    id BIGINT,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {bronze}.movies (
    id BIGINT,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {bronze}.tv (
    id BIGINT,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {bronze}.people (
    id BIGINT,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
