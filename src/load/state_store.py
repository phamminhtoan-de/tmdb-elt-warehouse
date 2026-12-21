from psycopg2 import sql

VALID_PHASES = {"full_ids", "change_list", "detail_fetch"}
VALID_CHECKPOINT_STATUSES = {"IN_PROGRESS", "COMPLETED", "FAILED"}
VALID_BATCH_STATUSES = {"PENDING", "RUNNING", "SUCCESS", "FAILED"}
VALID_EXTRACT_BATCH_STATUSES = {"PENDING", "SUCCESS", "FAILED"}

CHECKPOINT_COLUMNS = (
    "run_id",
    "entity",
    "phase",
    "chunk_index",
    "last_successful_page",
    "last_processed_id",
    "parquet_path",
    "start_date",
    "end_date",
    "status",
    "updated_at",
)
CHECKPOINT_SELECT_SQL = ", ".join(CHECKPOINT_COLUMNS)


def convert_checkpoint_row_to_dict(row):
    if not row:
        return None
    return dict(zip(CHECKPOINT_COLUMNS, row))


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

    def fetch_one(self, query, params=()):
        with self.conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchone()

    def fetch_all(self, query, params=()):
        with self.conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall()

    def get_watermark(self, entity):
        query = sql.SQL(
            """
            SELECT sync_date
            FROM {schema}.pipeline_watermarks
            WHERE entity = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        row = self.fetch_one(query, (entity,))
        return row[0] if row else None

    def update_watermark(self, entity, sync_date, run_id, cur=None):
        query = sql.SQL(
            """
            INSERT INTO {schema}.pipeline_watermarks (
                entity,
                sync_date,
                sync_at,
                run_id
            )
            VALUES (%s, %s, NOW(), %s)
            ON CONFLICT (entity) DO UPDATE SET
                sync_date = EXCLUDED.sync_date,
                sync_at = NOW(),
                run_id = EXCLUDED.run_id
            WHERE {schema}.pipeline_watermarks.sync_date IS NULL
               OR {schema}.pipeline_watermarks.sync_date < EXCLUDED.sync_date
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        return self.execute_write(query, (entity, sync_date, run_id), cur=cur) == 1

    def get_successful_runs(self, entity, run_ids):
        if not run_ids:
            return set()
        with self.conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (f'"{self.metadata_schema}".ingestion_batches',))
            if cur.fetchone()[0] is None:
                return set()
            cur.execute(sql.SQL(
                "SELECT batch_id FROM {}.ingestion_batches "
                "WHERE entity = %s AND status = 'SUCCESS' AND batch_id = ANY(%s)"
            ).format(sql.Identifier(self.metadata_schema)), (entity, list(run_ids)))
            return {row[0] for row in cur.fetchall()}

    def lock_batch_for_load(self, batch_id, entity, cur):
        insert_query = sql.SQL(
            """
            INSERT INTO {schema}.ingestion_batches (
                batch_id,
                entity,
                status,
                records_loaded,
                updated_at
            )
            VALUES (%s, %s, 'PENDING', 0, NOW())
            ON CONFLICT (batch_id, entity) DO NOTHING
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        select_query = sql.SQL(
            """
            SELECT status, records_loaded
            FROM {schema}.ingestion_batches
            WHERE batch_id = %s AND entity = %s
            FOR UPDATE
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        params = (str(batch_id), str(entity))
        cur.execute(insert_query, params)
        cur.execute(select_query, params)
        row = cur.fetchone()
        return {"status": row[0], "records_loaded": row[1]}

    def upsert_batch_status(self, batch_id, entity, status, records_loaded=0, cur=None):
        if status not in VALID_BATCH_STATUSES:
            raise ValueError(f"Trạng thái batch không hợp lệ: {status!r}")

        query = sql.SQL(
            """
            INSERT INTO {schema}.ingestion_batches (
                batch_id,
                entity,
                status,
                records_loaded,
                updated_at
            )
            VALUES (%s, %s, %s, %s, NOW())
            ON CONFLICT (batch_id, entity) DO UPDATE SET
                status = EXCLUDED.status,
                records_loaded = EXCLUDED.records_loaded,
                updated_at = NOW()
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        params = (str(batch_id), str(entity), status, int(records_loaded))
        self.execute_write(query, params, cur=cur)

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
    ):
        if phase not in VALID_PHASES:
            raise ValueError(f"Phase checkpoint không hợp lệ: {phase!r}")
        if status not in VALID_CHECKPOINT_STATUSES:
            raise ValueError(f"Trạng thái checkpoint không hợp lệ: {status!r}")

        query = sql.SQL(
            """
            INSERT INTO {schema}.pipeline_checkpoints (
                run_id,
                entity,
                phase,
                chunk_index,
                last_successful_page,
                last_processed_id,
                parquet_path,
                start_date,
                end_date,
                status,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (run_id, entity, phase) DO UPDATE SET
                chunk_index = EXCLUDED.chunk_index,
                last_successful_page = EXCLUDED.last_successful_page,
                last_processed_id = EXCLUDED.last_processed_id,
                parquet_path = COALESCE(EXCLUDED.parquet_path, {schema}.pipeline_checkpoints.parquet_path),
                start_date = COALESCE(EXCLUDED.start_date, {schema}.pipeline_checkpoints.start_date),
                end_date = COALESCE(EXCLUDED.end_date, {schema}.pipeline_checkpoints.end_date),
                status = EXCLUDED.status,
                updated_at = NOW()
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        self.execute_write(
            query,
            (
                run_id,
                entity,
                phase,
                int(chunk_index),
                int(last_successful_page),
                int(last_processed_id) if last_processed_id is not None else None,
                str(parquet_path) if parquet_path is not None else None,
                start_date,
                end_date,
                status,
            ),
        )

    def reset_run(self, run_id, entity):
        with self.conn.cursor() as cur:
            for table in ("pipeline_checkpoints", "extract_batches"):
                cur.execute(
                    sql.SQL("DELETE FROM {schema}.{table} WHERE run_id = %s AND entity = %s").format(
                        schema=sql.Identifier(self.metadata_schema),
                        table=sql.Identifier(table),
                    ),
                    (str(run_id), str(entity)),
                )
        self.conn.commit()

    def get_checkpoint(self, run_id, entity, phase):
        query = sql.SQL(
            f"""
            SELECT {CHECKPOINT_SELECT_SQL}
            FROM {{schema}}.pipeline_checkpoints
            WHERE run_id = %s AND entity = %s AND phase = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        return convert_checkpoint_row_to_dict(self.fetch_one(query, (run_id, entity, phase)))

    def get_entity_checkpoints(self, run_id, entity):
        query = sql.SQL(
            f"""
            SELECT {CHECKPOINT_SELECT_SQL}
            FROM {{schema}}.pipeline_checkpoints
            WHERE run_id = %s AND entity = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        rows = self.fetch_all(query, (run_id, entity))

        return {row[2]: convert_checkpoint_row_to_dict(row) for row in rows}

    def get_latest_full_checkpoint(self, entity):
        query = sql.SQL(
            f"SELECT {CHECKPOINT_SELECT_SQL} FROM {{}}.pipeline_checkpoints "
            "WHERE entity = %s AND phase = 'full_ids' ORDER BY updated_at DESC LIMIT 1"
        ).format(sql.Identifier(self.metadata_schema))
        return convert_checkpoint_row_to_dict(self.fetch_one(query, (entity,)))

    def get_pending_full_runs(self, entity, index_uri):
        query = sql.SQL("""
            SELECT f.run_id FROM {schema}.pipeline_checkpoints f
            JOIN {schema}.pipeline_checkpoints d USING (entity, run_id)
            LEFT JOIN {schema}.ingestion_batches b ON b.entity=f.entity AND b.batch_id=f.run_id
            WHERE f.entity=%s AND f.phase='full_ids' AND f.parquet_path=%s
              AND d.phase='detail_fetch' AND d.status='COMPLETED'
              AND COALESCE(b.status,'') <> 'SUCCESS'
            ORDER BY f.chunk_index, f.run_id
        """).format(schema=sql.Identifier(self.metadata_schema))
        return [row[0] for row in self.fetch_all(query, (entity, index_uri))]

    def init_extract_batches(self, run_id, entity, batches):
        if not batches:
            return
        query = sql.SQL(
            """
            INSERT INTO {schema}.extract_batches (
                run_id,
                entity,
                batch_index,
                object_key,
                record_count,
                soft_deleted_count,
                status,
                updated_at
            )
            VALUES (%s, %s, %s, %s, 0, 0, 'PENDING', NOW())
            ON CONFLICT (run_id, entity, batch_index) DO NOTHING
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        with self.conn.cursor() as cur:
            for batch_index, object_key in batches:
                cur.execute(
                    query,
                    (str(run_id), str(entity), int(batch_index), str(object_key)),
                )
        self.conn.commit()

    def get_extract_batches(self, run_id, entity):
        query = sql.SQL(
            """
            SELECT batch_index, object_key, record_count, soft_deleted_count, status
            FROM {schema}.extract_batches
            WHERE run_id = %s AND entity = %s
            ORDER BY batch_index ASC
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        rows = self.fetch_all(query, (str(run_id), str(entity)))

        return {
            int(row[0]): {
                "batch_index": int(row[0]),
                "object_key": row[1],
                "record_count": int(row[2]),
                "soft_deleted_count": int(row[3]),
                "status": row[4],
            }
            for row in rows
        }

    def upsert_extract_batch_status(
        self,
        run_id,
        entity,
        batch_index,
        object_key,
        status,
        record_count=0,
        soft_deleted_count=0,
    ):
        if status not in VALID_EXTRACT_BATCH_STATUSES:
            raise ValueError(f"Trạng thái extract batch không hợp lệ: {status!r}")
        query = sql.SQL(
            """
            INSERT INTO {schema}.extract_batches (
                run_id,
                entity,
                batch_index,
                object_key,
                record_count,
                soft_deleted_count,
                status,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (run_id, entity, batch_index) DO UPDATE SET
                object_key = EXCLUDED.object_key,
                record_count = EXCLUDED.record_count,
                soft_deleted_count = EXCLUDED.soft_deleted_count,
                status = EXCLUDED.status,
                updated_at = NOW()
            """
        ).format(schema=sql.Identifier(self.metadata_schema))
        self.execute_write(
            query,
            (
                str(run_id),
                str(entity),
                int(batch_index),
                str(object_key),
                int(record_count),
                int(soft_deleted_count),
                status,
            ),
        )
