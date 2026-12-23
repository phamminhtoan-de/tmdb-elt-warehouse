-- Run once inside the schema initialization transaction. Moving the tables
-- locks the source rows until commit and retains the original data for audit.
ALTER TABLE {metadata}.pipeline_watermarks SET SCHEMA {archive};
ALTER TABLE {metadata}.pipeline_checkpoints SET SCHEMA {archive};
ALTER TABLE {metadata}.extract_batches SET SCHEMA {archive};
ALTER TABLE {metadata}.ingestion_batches SET SCHEMA {archive};
ALTER VIEW IF EXISTS {metadata}.v_entity_watermarks SET SCHEMA {archive};

WITH checkpoints AS (
    SELECT entity, run_id,
           jsonb_object_agg(phase, to_jsonb(c) - 'entity' - 'run_id' - 'phase')
               || jsonb_build_object('phase', (array_agg(phase ORDER BY updated_at DESC, phase))[1]) AS cp,
           min(start_date) AS start_date, max(end_date) AS end_date,
           min(updated_at) AS first_at, max(updated_at) AS last_at,
           bool_or(status = 'FAILED') AS failed
    FROM {archive}.pipeline_checkpoints c
    GROUP BY entity, run_id
), files AS (
    SELECT entity, run_id, count(*) AS file_count, sum(record_count) AS records,
           min(updated_at) AS first_at, max(updated_at) AS last_at,
           bool_or(status = 'FAILED') AS failed
    FROM {archive}.extract_batches
    GROUP BY entity, run_id
), loads AS (
    SELECT entity, batch_id AS run_id, status, records_loaded, updated_at
    FROM {archive}.ingestion_batches
)
INSERT INTO {metadata}.batch_log (
    batch_id, run_id, entity_name, source_type, extract_mode,
    watermark_start, watermark_end, watermark_applied, checkpoint,
    status, total_records, total_files, started_at, finished_at
)
SELECT entity || ':' || run_id, run_id, entity,
       CASE WHEN cp ? 'full_ids' THEN 'api_full_export'
            WHEN entity = 'movie_genres' THEN 'api_full_refresh'
            WHEN cp ? 'change_list' THEN 'api_incremental'
            ELSE 'legacy_bronze' END,
       CASE WHEN cp ? 'full_ids' THEN 'full' ELSE 'incremental' END,
       start_date::timestamp AT TIME ZONE 'UTC',
       coalesce(w.sync_date, end_date)::timestamp AT TIME ZONE 'UTC',
       w.sync_date IS NOT NULL, coalesce(cp, '{{}}'::jsonb),
       CASE WHEN cp->'detail_fetch'->>'status' = 'COMPLETED' OR l.status = 'SUCCESS' THEN 'SUCCESS'
            WHEN c.failed OR f.failed THEN 'FAILED'
            ELSE 'STOPPED' END,
       coalesce(f.records, l.records_loaded, 0), coalesce(f.file_count, 0),
       least(c.first_at, f.first_at, l.updated_at, w.sync_at),
       greatest(c.last_at, f.last_at, l.updated_at, w.sync_at)
FROM checkpoints c
FULL JOIN files f USING (entity, run_id)
FULL JOIN loads l USING (entity, run_id)
FULL JOIN {archive}.pipeline_watermarks w USING (entity, run_id);

INSERT INTO {metadata}.file_log (
    batch_id, bucket_name, object_path, file_number, row_count, soft_deleted_count,
    status, created_at, updated_at
)
SELECT e.entity || ':' || e.run_id,
       coalesce(substring(c.parquet_path FROM '^s3://([^/]+)/'), {bucket}),
       e.object_key, e.batch_index, e.record_count, e.soft_deleted_count,
       CASE WHEN e.status = 'SUCCESS' AND i.status = 'SUCCESS' THEN 'LOADED'
            WHEN e.status = 'SUCCESS' THEN 'EXTRACTED'
            ELSE e.status END,
       e.updated_at, greatest(e.updated_at, i.updated_at)
FROM {archive}.extract_batches e
LEFT JOIN {archive}.pipeline_checkpoints c
    ON c.entity = e.entity AND c.run_id = e.run_id AND c.phase = 'detail_fetch'
LEFT JOIN {archive}.ingestion_batches i ON i.entity = e.entity AND i.batch_id = e.run_id;

INSERT INTO {metadata}.transform_log (
    batch_id, model_name, source_layer, target_layer, source_loaded_at,
    output_records, status, started_at, finished_at
)
SELECT entity || ':' || batch_id, 'bronze_' || entity, 'raw', 'bronze',
       CASE WHEN status = 'SUCCESS' THEN updated_at END,
       records_loaded, status, updated_at,
       CASE WHEN status IN ('SUCCESS', 'FAILED') THEN updated_at END
FROM {archive}.ingestion_batches;
