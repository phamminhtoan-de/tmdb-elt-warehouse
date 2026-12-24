from datetime import date, datetime, timezone
import json

from psycopg2 import sql

VALID_PHASES = {"full_ids", "change_list", "detail_fetch"}
VALID_CHECKPOINT_STATUSES = {"IN_PROGRESS", "COMPLETED", "FAILED"}
VALID_BATCH_STATUSES = {"RUNNING", "SUCCESS", "STOPPED", "FAILED"}
VALID_FILE_STATUSES = {"PENDING", "EXTRACTED", "LOADED", "FAILED"}
VALID_TRANSFORM_STATUSES = {"PENDING", "RUNNING", "SUCCESS", "FAILED", "STALE"}

BATCH_COLUMNS = (
    "batch_id",
    "run_id",
    "source_name",
    "entity_name",
    "source_type",
    "extract_mode",
    "watermark_start",
    "watermark_end",
    "watermark_applied",
    "checkpoint",
    "status",
    "total_records",
    "total_files",
    "total_bytes",
    "retry_count",
    "started_at",
    "finished_at",
    "error_message",
)
BATCH_SELECT_SQL = ", ".join(BATCH_COLUMNS)


def make_batch_id(entity, run_id):
    return f"{entity}:{run_id}"


def bronze_model_name(entity):
    return f"bronze_{entity}"


def to_utc_timestamptz(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if len(text) == 10 and text[4] == "-" and text[7] == "-":
            parsed = date.fromisoformat(text)
            return datetime(parsed.year, parsed.month, parsed.day, tzinfo=timezone.utc)
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    raise ValueError(f"Thời gian UTC không hợp lệ: {value!r}")


def to_utc_date(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).date()
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if len(text) == 10 and text[4] == "-" and text[7] == "-":
            return date.fromisoformat(text)
        return to_utc_timestamptz(text).date()
    raise ValueError(f"Ngày UTC không hợp lệ: {value!r}")


def _iso_or_none(value):
    parsed = to_utc_date(value)
    return parsed.isoformat() if parsed is not None else None


def _parse_jsonb_dict(value):
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        parsed = json.loads(value)
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _build_checkpoint_dict(run_id, entity, phase, data, fallback_start=None, fallback_end=None):
    if not isinstance(data, dict):
        return None
    start_date = to_utc_date(data.get("start_date")) or to_utc_date(fallback_start)
    end_date = to_utc_date(data.get("end_date")) or to_utc_date(fallback_end)
    updated_at = data.get("updated_at")
    return {
        "run_id": run_id,
        "entity": entity,
        "phase": phase,
        "chunk_index": int(data.get("chunk_index", data.get("offset", 0)) or 0),
        "last_successful_page": int(data.get("last_successful_page", 0) or 0),
        "last_processed_id": data.get("last_processed_id"),
        "parquet_path": data.get("parquet_path") or data.get("index_uri") or data.get("run_uri"),
        "start_date": start_date,
        "end_date": end_date,
        "status": data.get("status"),
        "updated_at": updated_at,
    }


class StateStore:
    def __init__(self, conn, metadata_schema="metadata"):
        self.conn = conn
        self.metadata_schema = metadata_schema

    def execute_write(self, query, params, cur=None):
        if cur is not None:
            cur.execute(query, params)
            return cur.rowcount

        with self.conn.cursor() as own_cur:
            own_cur.execute(query, params)
            rowcount = own_cur.rowcount
        self.conn.commit()
        return rowcount

    def fetch_one(self, query, params=(), cur=None):
        if cur is not None:
            cur.execute(query, params)
            return cur.fetchone()
        with self.conn.cursor() as own_cur:
            own_cur.execute(query, params)
            return own_cur.fetchone()

    def fetch_all(self, query, params=(), cur=None):
        if cur is not None:
            cur.execute(query, params)
            return cur.fetchall()
        with self.conn.cursor() as own_cur:
            own_cur.execute(query, params)
            return own_cur.fetchall()

    # ------------------------------------------------------------------
    # batch_log operations
    # ------------------------------------------------------------------

    def start_batch(
        self,
        run_id,
        entity,
        *,
        extract_mode,
        source_type,
        source_name="tmdb",
        watermark_start=None,
        watermark_end=None,
        cur=None,
    ):
        batch_id = make_batch_id(entity, run_id)
        wm_start = to_utc_timestamptz(watermark_start)
        wm_end = to_utc_timestamptz(watermark_end)
        query = sql.SQL(
            """
            INSERT INTO {schema}.batch_log (
                batch_id,
                run_id,
                source_name,
                entity_name,
                source_type,
                extract_mode,
                watermark_start,
                watermark_end,
                status,
                retry_count,
                started_at,
                finished_at,
                error_message
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'RUNNING', 0, NOW(), NULL, NULL)
            ON CONFLICT (batch_id) DO UPDATE SET
                source_type = EXCLUDED.source_type,
                extract_mode = EXCLUDED.extract_mode,
                watermark_start = COALESCE(EXCLUDED.watermark_start, {schema}.batch_log.watermark_start),
                watermark_end = COALESCE(EXCLUDED.watermark_end, {schema}.batch_log.watermark_end),
                status = 'RUNNING',
                retry_count = CASE
                    WHEN {schema}.batch_log.status = 'FAILED'
                        THEN {schema}.batch_log.retry_count + 1
                    ELSE {schema}.batch_log.retry_count
                END,
                finished_at = NULL,
                error_message = NULL
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        self.execute_write(
            query,
            (
                batch_id,
                str(run_id),
                str(source_name),
                str(entity),
                str(source_type),
                str(extract_mode),
                wm_start,
                wm_end,
            ),
            cur=cur,
        )
        return batch_id

    def finish_batch(
        self,
        run_id,
        entity,
        status,
        *,
        total_records=None,
        total_files=None,
        total_bytes=None,
        error_message=None,
        watermark_start=None,
        watermark_end=None,
        cur=None,
    ):
        if status not in VALID_BATCH_STATUSES:
            raise ValueError(f"Trạng thái batch không hợp lệ: {status!r}")
        batch_id = make_batch_id(entity, run_id)
        wm_start = to_utc_timestamptz(watermark_start)
        wm_end = to_utc_timestamptz(watermark_end)
        clean_error = str(error_message)[:2000] if error_message else None
        query = sql.SQL(
            """
            UPDATE {schema}.batch_log
            SET
                status = %s,
                total_records = COALESCE(%s, total_records),
                total_files = COALESCE(%s, total_files),
                total_bytes = COALESCE(%s, total_bytes),
                watermark_start = COALESCE(%s, watermark_start),
                watermark_end = COALESCE(%s, watermark_end),
                finished_at = NOW(),
                error_message = %s
            WHERE batch_id = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        self.execute_write(
            query,
            (
                status,
                int(total_records) if total_records is not None else None,
                int(total_files) if total_files is not None else None,
                int(total_bytes) if total_bytes is not None else None,
                wm_start,
                wm_end,
                clean_error,
                batch_id,
            ),
            cur=cur,
        )

    def get_batch(self, run_id, entity, cur=None):
        batch_id = make_batch_id(entity, run_id)
        query = sql.SQL(
            f"SELECT {BATCH_SELECT_SQL} FROM {{schema}}.batch_log WHERE batch_id = %s"
        ).format(schema=sql.Identifier(self.metadata_schema))
        row = self.fetch_one(query, (batch_id,), cur=cur)
        if not row:
            return None
        record = dict(zip(BATCH_COLUMNS, row))
        record["checkpoint"] = _parse_jsonb_dict(record.get("checkpoint"))
        return record

    def get_watermark(self, entity):
        query = sql.SQL(
            """
            SELECT (MAX(watermark_end) AT TIME ZONE 'UTC')::date
            FROM {schema}.batch_log
            WHERE entity_name = %s
              AND watermark_applied = TRUE
              AND watermark_end IS NOT NULL
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        row = self.fetch_one(query, (entity,))
        return row[0] if row else None

    def update_watermark(self, entity, sync_date, run_id, cur=None):
        wm_end = to_utc_timestamptz(sync_date)
        if wm_end is None:
            return False
        batch_id = make_batch_id(entity, run_id)
        query = sql.SQL(
            """
            UPDATE {schema}.batch_log
            SET
                watermark_end = %s,
                watermark_applied = TRUE
            WHERE batch_id = %s
              AND entity_name = %s
              AND COALESCE(
                  (
                      SELECT MAX(b.watermark_end)
                      FROM {schema}.batch_log AS b
                      WHERE b.entity_name = %s
                        AND b.watermark_applied = TRUE
                        AND b.watermark_end IS NOT NULL
                  ),
                  '-infinity'::timestamptz
              ) < %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        return (
            self.execute_write(query, (wm_end, batch_id, str(entity), str(entity), wm_end), cur=cur)
            == 1
        )

    def save_checkpoint(
        self,
        run_id,
        entity,
        phase,
        status,
        chunk_index=0,
        last_successful_page=0,
        last_processed_id=None,
        parquet_path=None,
        start_date=None,
        end_date=None,
        extra=None,
        extract_mode=None,
        source_type=None,
    ):
        if phase not in VALID_PHASES:
            raise ValueError(f"Phase checkpoint không hợp lệ: {phase!r}")
        if status not in VALID_CHECKPOINT_STATUSES:
            raise ValueError(f"Trạng thái checkpoint không hợp lệ: {status!r}")

        batch_id = make_batch_id(entity, run_id)
        inferred_mode = extract_mode or ("full" if phase == "full_ids" else "incremental")
        inferred_source = source_type or (
            "api_full_export" if inferred_mode == "full" else "api_incremental"
        )
        wm_start = to_utc_timestamptz(start_date)
        wm_end = to_utc_timestamptz(end_date)

        phase_patch = {
            "status": status,
            "chunk_index": int(chunk_index),
            "last_successful_page": int(last_successful_page),
            "last_processed_id": int(last_processed_id) if last_processed_id is not None else None,
            "updated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }
        if parquet_path is not None:
            phase_patch["parquet_path"] = str(parquet_path)
        if start_date is not None:
            phase_patch["start_date"] = _iso_or_none(start_date)
        if end_date is not None:
            phase_patch["end_date"] = _iso_or_none(end_date)
        if extra:
            phase_patch.update(extra)

        initial_checkpoint = {"phase": phase, phase: phase_patch}
        query = sql.SQL(
            """
            INSERT INTO {schema}.batch_log (
                batch_id,
                run_id,
                source_name,
                entity_name,
                source_type,
                extract_mode,
                watermark_start,
                watermark_end,
                checkpoint,
                status,
                started_at
            )
            VALUES (%s, %s, 'tmdb', %s, %s, %s, %s, %s, %s::jsonb, 'RUNNING', NOW())
            ON CONFLICT (batch_id) DO UPDATE SET
                watermark_start = COALESCE(EXCLUDED.watermark_start, {schema}.batch_log.watermark_start),
                watermark_end = COALESCE(EXCLUDED.watermark_end, {schema}.batch_log.watermark_end),
                checkpoint = {schema}.batch_log.checkpoint || jsonb_build_object(
                    'phase', %s::text,
                    %s::text,
                    COALESCE({schema}.batch_log.checkpoint -> %s::text, '{{}}'::jsonb) || %s::jsonb
                )
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        patch_json = json.dumps(phase_patch, ensure_ascii=False)
        self.execute_write(
            query,
            (
                batch_id,
                str(run_id),
                str(entity),
                inferred_source,
                inferred_mode,
                wm_start,
                wm_end,
                json.dumps(initial_checkpoint, ensure_ascii=False),
                phase,
                phase,
                phase,
                patch_json,
            ),
        )

    def get_checkpoint(self, run_id, entity, phase):
        batch_id = make_batch_id(entity, run_id)
        query = sql.SQL(
            """
            SELECT checkpoint, watermark_start, watermark_end
            FROM {schema}.batch_log
            WHERE batch_id = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        row = self.fetch_one(query, (batch_id,))
        if not row:
            return None
        cp_root = _parse_jsonb_dict(row[0])
        if phase not in cp_root:
            return None
        return _build_checkpoint_dict(run_id, entity, phase, cp_root[phase], row[1], row[2])

    def get_entity_checkpoints(self, run_id, entity):
        batch_id = make_batch_id(entity, run_id)
        query = sql.SQL(
            """
            SELECT checkpoint, watermark_start, watermark_end
            FROM {schema}.batch_log
            WHERE batch_id = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        row = self.fetch_one(query, (batch_id,))
        if not row:
            return {}
        cp_root = _parse_jsonb_dict(row[0])
        result = {}
        for phase in VALID_PHASES:
            if phase in cp_root:
                parsed = _build_checkpoint_dict(run_id, entity, phase, cp_root[phase], row[1], row[2])
                if parsed is not None:
                    result[phase] = parsed
        return result

    def get_latest_full_checkpoint(self, entity):
        query = sql.SQL(
            """
            SELECT run_id, checkpoint, watermark_start, watermark_end
            FROM {schema}.batch_log
            WHERE entity_name = %s
              AND extract_mode = 'full'
              AND checkpoint ? 'full_ids'
            ORDER BY started_at DESC, batch_id DESC
            LIMIT 1
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        row = self.fetch_one(query, (str(entity),))
        if not row:
            return None
        cp_root = _parse_jsonb_dict(row[1])
        return _build_checkpoint_dict(row[0], entity, "full_ids", cp_root.get("full_ids"), row[2], row[3])

    def get_pending_full_runs(self, entity, index_uri):
        model_name = bronze_model_name(entity)
        query = sql.SQL(
            """
            SELECT b.run_id
            FROM {schema}.batch_log AS b
            LEFT JOIN {schema}.transform_log AS t
                ON t.batch_id = b.batch_id
               AND t.model_name = %s
               AND t.target_layer = 'bronze'
            WHERE b.entity_name = %s
              AND b.extract_mode = 'full'
              AND b.status = 'SUCCESS'
              AND COALESCE(b.checkpoint->'full_ids'->>'parquet_path', b.checkpoint->'full_ids'->>'index_uri') = %s
              AND COALESCE(t.status, '') <> 'SUCCESS'
            ORDER BY COALESCE((b.checkpoint->'full_ids'->>'chunk_index')::bigint,
                              (b.checkpoint->'full_ids'->>'offset')::bigint, 0),
                     b.run_id
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        return [row[0] for row in self.fetch_all(query, (model_name, str(entity), str(index_uri)))]

    def get_latest_bronze_load_date(self, entity):
        model_name = bronze_model_name(entity)
        query = sql.SQL(
            """
            SELECT (COALESCE(b.watermark_end, b.finished_at, t.finished_at) AT TIME ZONE 'UTC')::date
            FROM {schema}.transform_log AS t
            INNER JOIN {schema}.batch_log AS b
                ON b.batch_id = t.batch_id
            WHERE b.entity_name = %s
              AND t.model_name = %s
              AND t.target_layer = 'bronze'
              AND t.status = 'SUCCESS'
            ORDER BY COALESCE(b.watermark_end, b.finished_at, t.finished_at) DESC, b.batch_id DESC
            LIMIT 1
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        row = self.fetch_one(query, (str(entity), model_name))
        return row[0] if row else None

    def reset_run(self, run_id, entity):
        batch_id = make_batch_id(entity, run_id)
        query = sql.SQL("DELETE FROM {schema}.batch_log WHERE batch_id = %s").format(
            schema=sql.Identifier(self.metadata_schema)
        )
        self.execute_write(query, (batch_id,))

    # ------------------------------------------------------------------
    # file_log operations
    # ------------------------------------------------------------------

    def init_file_logs(self, run_id, entity, bucket_name, files):
        if not files:
            return
        batch_id = make_batch_id(entity, run_id)
        query = sql.SQL(
            """
            INSERT INTO {schema}.file_log (
                batch_id,
                bucket_name,
                object_path,
                file_number,
                row_count,
                soft_deleted_count,
                file_size_bytes,
                schema_version,
                status,
                created_at,
                updated_at
            )
            VALUES (%s, %s, %s, %s, 0, 0, 0, 1, 'PENDING', NOW(), NOW())
            ON CONFLICT (batch_id, file_number) DO NOTHING
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        with self.conn.cursor() as cur:
            for file_number, object_path in files:
                cur.execute(
                    query,
                    (batch_id, str(bucket_name), str(object_path), int(file_number)),
                )
        self.conn.commit()

    def get_file_logs(self, run_id, entity, cur=None):
        batch_id = make_batch_id(entity, run_id)
        query = sql.SQL(
            """
            SELECT file_number, bucket_name, object_path, row_count,
                   soft_deleted_count, file_size_bytes, schema_version, status
            FROM {schema}.file_log
            WHERE batch_id = %s
            ORDER BY file_number ASC
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        rows = self.fetch_all(query, (batch_id,), cur=cur)
        return {
            int(row[0]): {
                "file_number": int(row[0]),
                "bucket_name": row[1],
                "object_path": row[2],
                "row_count": int(row[3] or 0),
                "soft_deleted_count": int(row[4] or 0),
                "file_size_bytes": int(row[5] or 0),
                "schema_version": int(row[6] or 1),
                "status": row[7],
            }
            for row in rows
        }

    def upsert_file_log(
        self,
        run_id,
        entity,
        bucket_name,
        file_number,
        object_path,
        status,
        *,
        row_count=0,
        soft_deleted_count=0,
        file_size_bytes=0,
        schema_version=1,
        cur=None,
    ):
        if status not in VALID_FILE_STATUSES:
            raise ValueError(f"Trạng thái file_log không hợp lệ: {status!r}")
        batch_id = make_batch_id(entity, run_id)
        query = sql.SQL(
            """
            INSERT INTO {schema}.file_log (
                batch_id,
                bucket_name,
                object_path,
                file_number,
                row_count,
                soft_deleted_count,
                file_size_bytes,
                schema_version,
                status,
                created_at,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
            ON CONFLICT (batch_id, file_number) DO UPDATE SET
                bucket_name = EXCLUDED.bucket_name,
                object_path = EXCLUDED.object_path,
                row_count = EXCLUDED.row_count,
                soft_deleted_count = EXCLUDED.soft_deleted_count,
                file_size_bytes = EXCLUDED.file_size_bytes,
                schema_version = EXCLUDED.schema_version,
                status = EXCLUDED.status,
                updated_at = NOW()
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        self.execute_write(
            query,
            (
                batch_id,
                str(bucket_name),
                str(object_path),
                int(file_number),
                int(row_count),
                int(soft_deleted_count),
                int(file_size_bytes),
                int(schema_version),
                status,
            ),
            cur=cur,
        )

    def mark_files_loaded(self, run_id, entity, file_sizes=None, cur=None):
        batch_id = make_batch_id(entity, run_id)
        if file_sizes:
            update_one = sql.SQL(
                """
                UPDATE {schema}.file_log
                SET
                    status = 'LOADED',
                    file_size_bytes = CASE
                        WHEN file_size_bytes = 0 THEN %s
                        ELSE file_size_bytes
                    END,
                    updated_at = NOW()
                WHERE batch_id = %s AND file_number = %s
                """
            ).format(schema=sql.Identifier(self.metadata_schema))
            for file_number, size_bytes in file_sizes.items():
                self.execute_write(
                    update_one,
                    (int(size_bytes), batch_id, int(file_number)),
                    cur=cur,
                )
        update_rest = sql.SQL(
            """
            UPDATE {schema}.file_log
            SET status = 'LOADED', updated_at = NOW()
            WHERE batch_id = %s AND status <> 'LOADED'
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        self.execute_write(update_rest, (batch_id,), cur=cur)

    def sync_batch_from_manifest(
        self,
        run_id,
        entity,
        bucket_name,
        manifest,
        *,
        parquet_path=None,
        synced_date=None,
        cur=None,
    ):
        batch_id = make_batch_id(entity, run_id)
        parts = manifest.get("parts") or []
        extract_mode = "full" if manifest.get("mode") == "full" else "incremental"
        total_records = int(manifest.get("total_records", 0) or 0)
        total_bytes = int(
            manifest.get("total_bytes")
            or sum(int(part.get("file_size_bytes", 0) or 0) for part in parts)
        )
        wm_end = to_utc_timestamptz(synced_date)
        checkpoint = json.dumps(
            {"phase": "detail_fetch", "detail_fetch": {"status": "COMPLETED", "parquet_path": parquet_path}}
            if parquet_path
            else {},
            ensure_ascii=False,
        )

        insert_batch = sql.SQL(
            """
            INSERT INTO {schema}.batch_log (
                batch_id,
                run_id,
                source_name,
                entity_name,
                source_type,
                extract_mode,
                watermark_end,
                checkpoint,
                status,
                total_records,
                total_files,
                total_bytes,
                started_at,
                finished_at
            )
            VALUES (%s, %s, 'tmdb', %s, 'parquet_sync', %s, %s, %s::jsonb, 'SUCCESS', %s, %s, %s, NOW(), NOW())
            ON CONFLICT (batch_id) DO NOTHING
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        self.execute_write(
            insert_batch,
            (
                batch_id,
                str(run_id),
                str(entity),
                extract_mode,
                wm_end,
                checkpoint,
                total_records,
                len(parts),
                total_bytes,
            ),
            cur=cur,
        )

        insert_file = sql.SQL(
            """
            INSERT INTO {schema}.file_log (
                batch_id,
                bucket_name,
                object_path,
                file_number,
                row_count,
                soft_deleted_count,
                file_size_bytes,
                schema_version,
                status,
                created_at,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, 1, 'EXTRACTED', NOW(), NOW())
            ON CONFLICT (batch_id, file_number) DO NOTHING
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        for idx, part in enumerate(parts, start=1):
            file_number = int(part.get("batch_index", idx) or idx)
            self.execute_write(
                insert_file,
                (
                    batch_id,
                    str(bucket_name),
                    str(part["object_key"]),
                    file_number,
                    int(part.get("record_count", 0) or 0),
                    int(part.get("soft_deleted_count", 0) or 0),
                    int(part.get("file_size_bytes", 0) or 0),
                ),
                cur=cur,
            )

    # ------------------------------------------------------------------
    # transform_log operations (raw -> bronze)
    # ------------------------------------------------------------------

    def get_successful_runs(self, entity, run_ids):
        if not run_ids:
            return set()
        model_name = bronze_model_name(entity)
        with self.conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (f'"{self.metadata_schema}".transform_log',))
            if cur.fetchone()[0] is None:
                return set()
            cur.execute(
                sql.SQL(
                    """
                    SELECT b.run_id
                    FROM {schema}.transform_log AS t
                    JOIN {schema}.batch_log AS b ON b.batch_id = t.batch_id
                    WHERE b.entity_name = %s
                      AND t.model_name = %s
                      AND t.target_layer = 'bronze'
                      AND t.status = 'SUCCESS'
                      AND b.run_id = ANY(%s)
                    """
                ).format(schema=sql.Identifier(self.metadata_schema)),
                (str(entity), model_name, list(run_ids)),
            )
            return {row[0] for row in cur.fetchall()}

    def lock_batch_for_load(self, run_id, entity, cur):
        batch_id = make_batch_id(entity, run_id)
        model_name = bronze_model_name(entity)
        insert_query = sql.SQL(
            """
            INSERT INTO {schema}.transform_log (
                batch_id,
                model_name,
                source_layer,
                target_layer,
                status,
                started_at
            )
            VALUES (%s, %s, 'raw', 'bronze', 'PENDING', NOW())
            ON CONFLICT (batch_id, model_name, target_layer) DO NOTHING
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        select_query = sql.SQL(
            """
            SELECT status, COALESCE(output_records, 0)
            FROM {schema}.transform_log
            WHERE batch_id = %s
              AND model_name = %s
              AND target_layer = 'bronze'
            FOR UPDATE
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        cur.execute(insert_query, (batch_id, model_name))
        cur.execute(select_query, (batch_id, model_name))
        row = cur.fetchone()
        return {"status": row[0], "records_loaded": int(row[1] or 0)}

    def upsert_bronze_transform_status(
        self,
        run_id,
        entity,
        status,
        *,
        input_records=0,
        output_records=0,
        inserted_records=0,
        updated_records=0,
        rejected_records=0,
        error_message=None,
        target_schema=None,
        target_table=None,
        cur=None,
    ):
        if status not in VALID_TRANSFORM_STATUSES:
            raise ValueError(f"Trạng thái transform_log không hợp lệ: {status!r}")
        batch_id = make_batch_id(entity, run_id)
        model_name = bronze_model_name(entity)
        clean_error = str(error_message)[:2000] if error_message else None
        is_finished = status in {"SUCCESS", "FAILED"}

        if status == "SUCCESS" and target_schema and target_table:
            loaded_at_expr = sql.SQL(
                "(SELECT MAX(loaded_at) FROM {target_schema}.{target_table} WHERE batch_id = %s)"
            ).format(
                target_schema=sql.Identifier(target_schema),
                target_table=sql.Identifier(target_table),
            )
            loaded_at_params = (str(run_id),)
        else:
            loaded_at_expr = sql.SQL("NULL::timestamptz")
            loaded_at_params = ()

        query = sql.SQL(
            """
            INSERT INTO {schema}.transform_log (
                batch_id,
                model_name,
                source_layer,
                target_layer,
                source_loaded_at,
                input_records,
                output_records,
                inserted_records,
                updated_records,
                rejected_records,
                status,
                started_at,
                finished_at,
                error_message
            )
            VALUES (
                %s, %s, 'raw', 'bronze', {loaded_at_expr},
                %s, %s, %s, %s, %s, %s, NOW(),
                CASE WHEN %s THEN NOW() ELSE NULL END,
                %s
            )
            ON CONFLICT (batch_id, model_name, target_layer) DO UPDATE SET
                source_loaded_at = COALESCE(EXCLUDED.source_loaded_at, {schema}.transform_log.source_loaded_at),
                input_records = EXCLUDED.input_records,
                output_records = EXCLUDED.output_records,
                inserted_records = EXCLUDED.inserted_records,
                updated_records = EXCLUDED.updated_records,
                rejected_records = EXCLUDED.rejected_records,
                status = EXCLUDED.status,
                started_at = CASE
                    WHEN EXCLUDED.status = 'RUNNING' THEN NOW()
                    ELSE {schema}.transform_log.started_at
                END,
                finished_at = EXCLUDED.finished_at,
                error_message = EXCLUDED.error_message
            """
        ).format(
            schema=sql.Identifier(self.metadata_schema),
            loaded_at_expr=loaded_at_expr,
        )
        params = (
            batch_id,
            model_name,
            *loaded_at_params,
            int(input_records),
            int(output_records),
            int(inserted_records),
            int(updated_records),
            int(rejected_records),
            status,
            is_finished,
            clean_error,
        )
        self.execute_write(query, params, cur=cur)

    def mark_downstream_transforms_stale(self, run_id, entity, cur):
        batch_id = make_batch_id(entity, run_id)
        query = sql.SQL(
            """
            UPDATE {schema}.transform_log
            SET status = 'STALE'
            WHERE batch_id = %s
              AND target_layer <> 'bronze'
              AND status = 'SUCCESS'
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        self.execute_write(query, (batch_id,), cur=cur)
