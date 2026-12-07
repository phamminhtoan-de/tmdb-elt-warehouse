from psycopg2 import sql
from psycopg2.extras import execute_values


def create_staging_table(cur, staging_table):
    query = sql.SQL(
        """
        CREATE TEMP TABLE {stg} (
            id BIGINT,
            payload JSONB,
            is_deleted BOOLEAN,
            batch_id TEXT,
            extracted_at TIMESTAMPTZ
        ) ON COMMIT DROP
        """
    ).format(stg=sql.Identifier(staging_table))
    cur.execute(query)


def insert_into_staging(cur, staging_table, rows, batch_size=500):
    query = sql.SQL(
        """
        INSERT INTO {stg} (
            id,
            payload,
            is_deleted,
            batch_id,
            extracted_at
        )
        VALUES %s
        """
    ).format(stg=sql.Identifier(staging_table))

    execute_values(
        cur,
        query,
        rows,
        template="(%s, %s::jsonb, %s, %s, %s)",
        page_size=int(batch_size),
    )


def merge_staging_to_target(
    cur,
    staging_table,
    target_schema,
    target_table,
    preserve_payload_on_soft_delete=True,
):
    stg = sql.Identifier(staging_table)
    schema_id = sql.Identifier(target_schema)
    table_id = sql.Identifier(target_table)

    if preserve_payload_on_soft_delete:
        payload_expr = sql.SQL(
            """
            CASE
                WHEN EXCLUDED.is_deleted THEN COALESCE({schema}.{table}.payload, EXCLUDED.payload)
                ELSE EXCLUDED.payload
            END
            """
        ).format(schema=schema_id, table=table_id)
    else:
        payload_expr = sql.SQL("EXCLUDED.payload")

    query = sql.SQL(
        """
        INSERT INTO {schema}.{table} (
            id,
            payload,
            is_deleted,
            batch_id,
            extracted_at,
            loaded_at
        )
        SELECT
            id,
            payload,
            is_deleted,
            batch_id,
            extracted_at,
            NOW()
        FROM {stg}
        ON CONFLICT (id) DO UPDATE SET
            payload = {payload_expr},
            is_deleted = EXCLUDED.is_deleted,
            batch_id = EXCLUDED.batch_id,
            extracted_at = EXCLUDED.extracted_at,
            loaded_at = NOW()
        """
    ).format(
        schema=schema_id,
        table=table_id,
        stg=stg,
        payload_expr=payload_expr,
    )
    cur.execute(query)
