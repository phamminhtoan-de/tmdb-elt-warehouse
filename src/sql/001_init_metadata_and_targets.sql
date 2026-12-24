CREATE SCHEMA IF NOT EXISTS {metadata};
CREATE SCHEMA IF NOT EXISTS {bronze};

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

-- This marker changes on refresh. The bridge below keeps the historical links.
ALTER TABLE {metadata}.transform_log ADD COLUMN IF NOT EXISTS last_invocation_id UUID;

CREATE TABLE IF NOT EXISTS {metadata}.data_quality_results (
    result_id            BIGSERIAL PRIMARY KEY,
    invocation_id        UUID NOT NULL,
    airflow_run_id       TEXT,
    test_unique_id       TEXT NOT NULL,
    model_name           TEXT,
    target_layer         TEXT,
    rule_id              TEXT NOT NULL,
    rule_version         TEXT NOT NULL,
    rule_parameters      JSONB NOT NULL,
    test_name            TEXT NOT NULL,
    test_type            TEXT NOT NULL,
    dimension            TEXT,
    column_names         TEXT[],
    severity             TEXT NOT NULL,
    status               TEXT NOT NULL,
    evaluated_rows       BIGINT,
    failure_count        BIGINT,
    metric_name          TEXT NOT NULL,
    actual_value         NUMERIC,
    comparison_operator  TEXT,
    threshold_value      NUMERIC,
    metric_unit          TEXT NOT NULL,
    execution_time_s     DOUBLE PRECISION NOT NULL,
    failed_records_query TEXT,
    failure_path         TEXT,
    error_message        TEXT,
    executed_at          TIMESTAMPTZ NOT NULL,
    UNIQUE (invocation_id, test_unique_id)
);

CREATE INDEX IF NOT EXISTS idx_dq_history
    ON {metadata}.data_quality_results (model_name, rule_id, executed_at DESC);
CREATE INDEX IF NOT EXISTS idx_dq_airflow_run
    ON {metadata}.data_quality_results (airflow_run_id, status);

CREATE TABLE IF NOT EXISTS {metadata}.data_quality_failures (
    failure_id       BIGSERIAL PRIMARY KEY,
    result_id        BIGINT NOT NULL REFERENCES {metadata}.data_quality_results ON DELETE CASCADE,
    source_batch_id  TEXT REFERENCES {metadata}.batch_log ON DELETE SET NULL,
    record_key       JSONB,
    column_name      TEXT,
    invalid_value    JSONB,
    expected_value   TEXT,
    raw_data         JSONB NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_dq_failures_result
    ON {metadata}.data_quality_failures (result_id);

CREATE TABLE IF NOT EXISTS {metadata}.data_quality_transforms (
    result_id        BIGINT NOT NULL REFERENCES {metadata}.data_quality_results ON DELETE CASCADE,
    transform_id     BIGINT NOT NULL REFERENCES {metadata}.transform_log ON DELETE CASCADE,
    source_loaded_at TIMESTAMPTZ,
    PRIMARY KEY (result_id, transform_id)
);
CREATE INDEX IF NOT EXISTS idx_dq_transform
    ON {metadata}.data_quality_transforms (transform_id);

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
