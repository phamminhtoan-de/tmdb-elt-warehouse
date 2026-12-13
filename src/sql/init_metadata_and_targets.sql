CREATE SCHEMA IF NOT EXISTS metadata;
CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS metadata.pipeline_watermarks (
    entity TEXT PRIMARY KEY,
    sync_date DATE NOT NULL,
    sync_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    run_id TEXT NOT NULL
);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'metadata.pipeline_watermarks'::regclass
          AND attname = 'last_synced_date' AND NOT attisdropped
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'metadata.pipeline_watermarks'::regclass
          AND attname = 'sync_date' AND NOT attisdropped
    ) THEN
        ALTER TABLE metadata.pipeline_watermarks RENAME COLUMN last_synced_date TO sync_date;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'metadata.pipeline_watermarks'::regclass
          AND attname = 'synced_date' AND NOT attisdropped
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'metadata.pipeline_watermarks'::regclass
          AND attname = 'sync_date' AND NOT attisdropped
    ) THEN
        ALTER TABLE metadata.pipeline_watermarks RENAME COLUMN synced_date TO sync_date;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'metadata.pipeline_watermarks'::regclass
          AND attname = 'updated_at' AND NOT attisdropped
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'metadata.pipeline_watermarks'::regclass
          AND attname = 'sync_at' AND NOT attisdropped
    ) THEN
        ALTER TABLE metadata.pipeline_watermarks RENAME COLUMN updated_at TO sync_at;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'metadata.pipeline_watermarks'::regclass
          AND attname = 'last_run_id' AND NOT attisdropped
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'metadata.pipeline_watermarks'::regclass
          AND attname = 'run_id' AND NOT attisdropped
    ) THEN
        ALTER TABLE metadata.pipeline_watermarks RENAME COLUMN last_run_id TO run_id;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS metadata.pipeline_checkpoints (
    run_id TEXT NOT NULL,
    entity TEXT NOT NULL,
    phase TEXT NOT NULL,
    chunk_index INT NOT NULL DEFAULT 0,
    last_successful_page INT NOT NULL DEFAULT 0,
    last_processed_id BIGINT,
    parquet_path TEXT,
    start_date DATE,
    end_date DATE,
    status TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, entity, phase)
);

ALTER TABLE metadata.pipeline_checkpoints ADD COLUMN IF NOT EXISTS start_date DATE;
ALTER TABLE metadata.pipeline_checkpoints ADD COLUMN IF NOT EXISTS end_date DATE;

CREATE TABLE IF NOT EXISTS metadata.ingestion_batches (
    batch_id TEXT NOT NULL,
    entity TEXT NOT NULL,
    status TEXT NOT NULL,
    records_loaded INT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (batch_id, entity)
);

CREATE TABLE IF NOT EXISTS metadata.extract_batches (
    run_id TEXT NOT NULL,
    entity TEXT NOT NULL,
    batch_index INT NOT NULL,
    object_key TEXT NOT NULL,
    record_count INT NOT NULL DEFAULT 0,
    soft_deleted_count INT NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, entity, batch_index)
);

ALTER TABLE metadata.extract_batches ADD COLUMN IF NOT EXISTS soft_deleted_count INT NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS bronze.movie_genres (
    id BIGINT,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bronze.movies (
    id BIGINT,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bronze.tv (
    id BIGINT,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bronze.people (
    id BIGINT,
    payload JSONB,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
