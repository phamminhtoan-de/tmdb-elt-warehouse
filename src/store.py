from psycopg2 import sql

VALID_PHASES = {"change_list", "detail_fetch", "remaining_ids"}
VALID_CHECKPOINT_STATUSES = {"IN_PROGRESS", "COMPLETED", "FAILED"}
VALID_BATCH_STATUSES = {"PENDING", "RUNNING", "SUCCESS", "FAILED"}
VALID_EXTRACT_BATCH_STATUSES = {"PENDING", "SUCCESS", "FAILED"}


class StateStore:
    def __init__(self, conn, metadata_schema="metadata"):
        self.conn = conn
        self.metadata_schema = metadata_schema

    def get_watermark(self, entity):
        query = sql.SQL(
            """
            SELECT sync_date
            FROM {schema}.pipeline_watermarks
            WHERE entity = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        with self.conn.cursor() as cur:
            cur.execute(query, (entity,))
            row = cur.fetchone()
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

        if cur is not None:
            cur.execute(query, (entity, sync_date, run_id))
            return cur.rowcount == 1

        with self.conn.cursor() as own_cur:
            own_cur.execute(query, (entity, sync_date, run_id))
            updated = own_cur.rowcount == 1
        self.conn.commit()
        return updated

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
        if cur is not None:
            cur.execute(query, params)
            return

        with self.conn.cursor() as own_cur:
            own_cur.execute(query, params)
        self.conn.commit()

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

        with self.conn.cursor() as cur:
            cur.execute(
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
        self.conn.commit()

    def get_checkpoint(self, run_id, entity, phase):
        query = sql.SQL(
            """
            SELECT run_id, entity, phase, chunk_index, last_successful_page,
                   last_processed_id, parquet_path, start_date, end_date, status, updated_at
            FROM {schema}.pipeline_checkpoints
            WHERE run_id = %s AND entity = %s AND phase = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        with self.conn.cursor() as cur:
            cur.execute(query, (run_id, entity, phase))
            row = cur.fetchone()
        if not row:
            return None
        return {
            "run_id": row[0],
            "entity": row[1],
            "phase": row[2],
            "chunk_index": row[3],
            "last_successful_page": row[4],
            "last_processed_id": row[5],
            "parquet_path": row[6],
            "start_date": row[7],
            "end_date": row[8],
            "status": row[9],
            "updated_at": row[10],
        }

    def get_entity_checkpoints(self, run_id, entity):
        query = sql.SQL(
            """
            SELECT run_id, entity, phase, chunk_index, last_successful_page,
                   last_processed_id, parquet_path, start_date, end_date, status, updated_at
            FROM {schema}.pipeline_checkpoints
            WHERE run_id = %s AND entity = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        with self.conn.cursor() as cur:
            cur.execute(query, (run_id, entity))
            rows = cur.fetchall()

        result = {}
        for row in rows:
            result[row[2]] = {
                "run_id": row[0],
                "entity": row[1],
                "phase": row[2],
                "chunk_index": row[3],
                "last_successful_page": row[4],
                "last_processed_id": row[5],
                "parquet_path": row[6],
                "start_date": row[7],
                "end_date": row[8],
                "status": row[9],
                "updated_at": row[10],
            }
        return result

    def get_pending_remaining_ids_checkpoint(self, entity):
        query = sql.SQL(
            """
            SELECT run_id, entity, phase, chunk_index, last_successful_page,
                   last_processed_id, parquet_path, start_date, end_date, status, updated_at
            FROM {schema}.pipeline_checkpoints
            WHERE entity = %s AND phase = 'remaining_ids' AND status = 'IN_PROGRESS'
            ORDER BY updated_at DESC
            LIMIT 1
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        with self.conn.cursor() as cur:
            cur.execute(query, (entity,))
            row = cur.fetchone()
        if not row:
            return None
        return {
            "run_id": row[0],
            "entity": row[1],
            "phase": row[2],
            "chunk_index": row[3],
            "last_successful_page": row[4],
            "last_processed_id": row[5],
            "parquet_path": row[6],
            "start_date": row[7],
            "end_date": row[8],
            "status": row[9],
            "updated_at": row[10],
        }

    def get_pending_load_checkpoints(self, entities=None):
        entity_list = [str(e) for e in entities] if entities else []
        if entity_list:
            query = sql.SQL(
                """
                SELECT c.run_id, c.entity, c.parquet_path, c.start_date, c.end_date, c.updated_at
                FROM {schema}.pipeline_checkpoints AS c
                LEFT JOIN {schema}.ingestion_batches AS b
                  ON b.batch_id = c.run_id AND b.entity = c.entity
                WHERE c.phase = 'detail_fetch'
                  AND c.status = 'COMPLETED'
                  AND LEFT(c.parquet_path, 5) = 's3://'
                  AND COALESCE(b.status, '') <> 'SUCCESS'
                  AND c.entity = ANY(%s)
                ORDER BY c.end_date ASC NULLS LAST, c.updated_at ASC, c.run_id ASC
                """
            ).format(schema=sql.Identifier(self.metadata_schema))
            params = (entity_list,)
        else:
            query = sql.SQL(
                """
                SELECT c.run_id, c.entity, c.parquet_path, c.start_date, c.end_date, c.updated_at
                FROM {schema}.pipeline_checkpoints AS c
                LEFT JOIN {schema}.ingestion_batches AS b
                  ON b.batch_id = c.run_id AND b.entity = c.entity
                WHERE c.phase = 'detail_fetch'
                  AND c.status = 'COMPLETED'
                  AND LEFT(c.parquet_path, 5) = 's3://'
                  AND COALESCE(b.status, '') <> 'SUCCESS'
                ORDER BY c.end_date ASC NULLS LAST, c.updated_at ASC, c.run_id ASC
                """
            ).format(schema=sql.Identifier(self.metadata_schema))
            params = ()

        with self.conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()

        return [
            {
                "run_id": row[0],
                "entity": row[1],
                "parquet_path": row[2],
                "start_date": row[3],
                "end_date": row[4],
                "updated_at": row[5],
            }
            for row in rows
        ]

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
        with self.conn.cursor() as cur:
            cur.execute(query, (str(run_id), str(entity)))
            rows = cur.fetchall()

        result = {}
        for row in rows:
            result[int(row[0])] = {
                "batch_index": int(row[0]),
                "object_key": row[1],
                "record_count": int(row[2]),
                "soft_deleted_count": int(row[3]),
                "status": row[4],
            }
        return result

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
        with self.conn.cursor() as cur:
            cur.execute(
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
        self.conn.commit()
