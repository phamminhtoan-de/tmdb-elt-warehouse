DO $$
DECLARE
    target_rel regclass := format('%I.pipeline_watermarks', {metadata_literal})::regclass;
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = target_rel
          AND attname = 'last_synced_date' AND NOT attisdropped
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = target_rel
          AND attname = 'sync_date' AND NOT attisdropped
    ) THEN
        ALTER TABLE {metadata}.pipeline_watermarks RENAME COLUMN last_synced_date TO sync_date;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = target_rel
          AND attname = 'synced_date' AND NOT attisdropped
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = target_rel
          AND attname = 'sync_date' AND NOT attisdropped
    ) THEN
        ALTER TABLE {metadata}.pipeline_watermarks RENAME COLUMN synced_date TO sync_date;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = target_rel
          AND attname = 'updated_at' AND NOT attisdropped
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = target_rel
          AND attname = 'sync_at' AND NOT attisdropped
    ) THEN
        ALTER TABLE {metadata}.pipeline_watermarks RENAME COLUMN updated_at TO sync_at;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = target_rel
          AND attname = 'last_run_id' AND NOT attisdropped
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = target_rel
          AND attname = 'run_id' AND NOT attisdropped
    ) THEN
        ALTER TABLE {metadata}.pipeline_watermarks RENAME COLUMN last_run_id TO run_id;
    END IF;
END $$;
