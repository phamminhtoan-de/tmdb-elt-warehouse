from psycopg2 import sql

VALID_RUN_STATUSES = {
    "RUNNING",
    "EXTRACTED",
    "VALIDATED",
    "LOADED",
    "SUCCESS",
    "EXTRACT_FAILED",
    "VALIDATION_FAILED",
    "LOAD_FAILED",
}

TERMINAL_STATUSES = {
    "SUCCESS",
    "EXTRACT_FAILED",
    "VALIDATION_FAILED",
    "LOAD_FAILED",
}

FAILED_STATUSES = (
    "EXTRACT_FAILED",
    "VALIDATION_FAILED",
    "LOAD_FAILED",
)


class StateManager:
    def __init__(self, conn, metadata_schema="metadata"):
        self.conn = conn
        self.metadata_schema = metadata_schema

    def start_run(self, run_id, entity):
        query = sql.SQL(
            """
            INSERT INTO {schema}.pipeline_runs (
                run_id,
                entity,
                status,
                started_at,
                finished_at,
                error_message
            )
            VALUES (%s, %s, 'RUNNING', NOW(), NULL, NULL)
            ON CONFLICT (run_id, entity) DO UPDATE SET
                status = 'RUNNING',
                started_at = NOW(),
                finished_at = NULL,
                error_message = NULL
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        with self.conn.cursor() as cur:
            cur.execute(query, (run_id, entity))
        self.conn.commit()

    def update_status(
        self,
        run_id,
        entity,
        status,
        records_extracted=None,
        records_loaded=None,
        error_message=None,
    ):
        if status not in VALID_RUN_STATUSES:
            raise ValueError(f"Trạng thái run không hợp lệ: {status!r}")

        set_clauses = [sql.SQL("status = %s")]
        params = [status]

        if records_extracted is not None:
            set_clauses.append(sql.SQL("records_extracted = %s"))
            params.append(int(records_extracted))

        if records_loaded is not None:
            set_clauses.append(sql.SQL("records_loaded = %s"))
            params.append(int(records_loaded))

        if error_message is not None:
            set_clauses.append(sql.SQL("error_message = %s"))
            params.append(str(error_message))

        if status in TERMINAL_STATUSES:
            set_clauses.append(sql.SQL("finished_at = NOW()"))

        query = sql.SQL(
            "UPDATE {schema}.pipeline_runs SET {sets} WHERE run_id = %s AND entity = %s"
        ).format(
            schema=sql.Identifier(self.metadata_schema),
            sets=sql.SQL(", ").join(set_clauses),
        )
        params.extend([run_id, entity])

        with self.conn.cursor() as cur:
            cur.execute(query, params)
        self.conn.commit()

    def get_run_status(self, run_id, entity):
        query = sql.SQL(
            """
            SELECT run_id, entity, status, started_at, finished_at,
                   records_extracted, records_loaded, error_message
            FROM {schema}.pipeline_runs
            WHERE run_id = %s AND entity = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        with self.conn.cursor() as cur:
            cur.execute(query, (run_id, entity))
            row = cur.fetchone()
        if not row:
            return None
        return {
            "run_id": row[0],
            "entity": row[1],
            "status": row[2],
            "started_at": row[3],
            "finished_at": row[4],
            "records_extracted": row[5],
            "records_loaded": row[6],
            "error_message": row[7],
        }

    def get_run_entities(self, run_id):
        query = sql.SQL(
            """
            SELECT run_id, entity, status, started_at, finished_at,
                   records_extracted, records_loaded, error_message
            FROM {schema}.pipeline_runs
            WHERE run_id = %s
            """
        ).format(schema=sql.Identifier(self.metadata_schema))

        with self.conn.cursor() as cur:
            cur.execute(query, (run_id,))
            rows = cur.fetchall()

        result = {}
        for row in rows:
            result[row[1]] = {
                "run_id": row[0],
                "entity": row[1],
                "status": row[2],
                "started_at": row[3],
                "finished_at": row[4],
                "records_extracted": row[5],
                "records_loaded": row[6],
                "error_message": row[7],
            }
        return result

    def find_latest_failed_run(self, entities=None):
        if entities:
            query = sql.SQL(
                """
                SELECT run_id
                FROM {schema}.pipeline_runs
                WHERE status IN %s AND entity = ANY(%s)
                ORDER BY started_at DESC
                LIMIT 1
                """
            ).format(schema=sql.Identifier(self.metadata_schema))
            params = (FAILED_STATUSES, list(entities))
        else:
            query = sql.SQL(
                """
                SELECT run_id
                FROM {schema}.pipeline_runs
                WHERE status IN %s
                ORDER BY started_at DESC
                LIMIT 1
                """
            ).format(schema=sql.Identifier(self.metadata_schema))
            params = (FAILED_STATUSES,)

        with self.conn.cursor() as cur:
            cur.execute(query, params)
            row = cur.fetchone()
        return row[0] if row else None
