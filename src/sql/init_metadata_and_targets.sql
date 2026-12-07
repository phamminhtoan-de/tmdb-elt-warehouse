CREATE SCHEMA IF NOT EXISTS metadata;
CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id TEXT NOT NULL,
    entity TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    records_extracted BIGINT NOT NULL DEFAULT 0,
    records_loaded BIGINT NOT NULL DEFAULT 0,
    error_message TEXT,
    PRIMARY KEY (run_id, entity)
);

CREATE TABLE IF NOT EXISTS metadata.pipeline_watermarks (
    entity TEXT PRIMARY KEY,
    last_synced_date DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_run_id TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS metadata.pipeline_checkpoints (
    run_id TEXT NOT NULL,
    entity TEXT NOT NULL,
    phase TEXT NOT NULL,
    chunk_index INT NOT NULL DEFAULT 0,
    last_successful_page INT NOT NULL DEFAULT 0,
    last_processed_id BIGINT,
    parquet_path TEXT,
    status TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, entity, phase)
);

CREATE TABLE IF NOT EXISTS bronze.movie_genres (
    id BIGINT PRIMARY KEY,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_movie_genres_payload CHECK (is_deleted OR payload IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS bronze.movies (
    id BIGINT PRIMARY KEY,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_movies_payload CHECK (is_deleted OR payload IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS bronze.tv (
    id BIGINT PRIMARY KEY,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_tv_payload CHECK (is_deleted OR payload IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS bronze.tv_seasons (
    id BIGINT PRIMARY KEY,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_tv_seasons_payload CHECK (is_deleted OR payload IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS bronze.people (
    id BIGINT PRIMARY KEY,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_people_payload CHECK (is_deleted OR payload IS NOT NULL)
);
