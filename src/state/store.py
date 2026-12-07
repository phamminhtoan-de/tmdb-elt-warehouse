from psycopg2 import sql

VALID_PHASES = {"change_list", "detail_fetch"}
VALID_CHECKPOINT_STATUSES = {"IN_PROGRESS", "COMPLETED", "FAILED"}


class StateStore:
    def __init__(self, conn, metadata_schema="metadata"):
        self.conn = conn
        self.metadata_schema = metadata_schema

    def get_watermark(self, entity):
        query = sql.SQL(
            """
            SELECT last_synced_date
            FROM {schema}.pipeline_watermarks
            WHERE entity = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        with self.conn.cursor() as cur:
            cur.execute(query, (entity,))
            row = cur.fetchone()
        return row[0] if row else None

    def update_watermark(self, entity, last_synced_date, run_id):
        query = sql.SQL(
            """
            INSERT INTO {schema}.pipeline_watermarks (
                entity,
                last_synced_date,
                updated_at,
                last_run_id
            )
            VALUES (%s, %s, NOW(), %s)
            ON CONFLICT (entity) DO UPDATE SET
                last_synced_date = EXCLUDED.last_synced_date,
                updated_at = NOW(),
                last_run_id = EXCLUDED.last_run_id
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        with self.conn.cursor() as cur:
            cur.execute(query, (entity, last_synced_date, run_id))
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
                status,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (run_id, entity, phase) DO UPDATE SET
                chunk_index = EXCLUDED.chunk_index,
                last_successful_page = EXCLUDED.last_successful_page,
                last_processed_id = EXCLUDED.last_processed_id,
                parquet_path = COALESCE(EXCLUDED.parquet_path, {schema}.pipeline_checkpoints.parquet_path),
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
                    status,
                ),
            )
        self.conn.commit()

    def get_checkpoint(self, run_id, entity, phase):
        query = sql.SQL(
            """
            SELECT run_id, entity, phase, chunk_index, last_successful_page,
                   last_processed_id, parquet_path, status, updated_at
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
            "status": row[7],
            "updated_at": row[8],
        }

    def get_entity_checkpoints(self, run_id, entity):
        query = sql.SQL(
            """
            SELECT run_id, entity, phase, chunk_index, last_successful_page,
                   last_processed_id, parquet_path, status, updated_at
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
                "status": row[7],
                "updated_at": row[8],
            }
        return result
