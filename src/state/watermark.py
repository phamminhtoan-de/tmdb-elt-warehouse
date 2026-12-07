from psycopg2 import sql


class WatermarkManager:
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
