from psycopg2 import sql


class LoadValidationError(Exception):
    pass


def validate_pre_load(
    cur,
    staging_table,
    check_duplicate_pk=True,
    check_required_not_null=True,
):
    stg = sql.Identifier(staging_table)

    if check_duplicate_pk:
        dup_query = sql.SQL(
            """
            SELECT id, COUNT(*)
            FROM {stg}
            GROUP BY id
            HAVING COUNT(*) > 1
            LIMIT 5
            """
        ).format(stg=stg)
        cur.execute(dup_query)
        dups = cur.fetchall()
        if dups:
            raise LoadValidationError(
                f"Phát hiện trùng Primary Key 'id' trong staging {staging_table}: {dups}"
            )

    if check_required_not_null:
        null_query = sql.SQL(
            """
            SELECT COUNT(*)
            FROM {stg}
            WHERE id IS NULL
               OR is_deleted IS NULL
               OR batch_id IS NULL
               OR extracted_at IS NULL
               OR (NOT is_deleted AND payload IS NULL)
            """
        ).format(stg=stg)
        cur.execute(null_query)
        null_count = cur.fetchone()[0]
        if null_count > 0:
            raise LoadValidationError(
                f"Phát hiện {null_count} dòng vi phạm NOT NULL trong staging {staging_table}"
            )


def validate_post_load(cur, staging_table, target_schema, target_table, batch_id):
    stg = sql.Identifier(staging_table)
    schema_id = sql.Identifier(target_schema)
    table_id = sql.Identifier(target_table)

    cur.execute(sql.SQL("SELECT COUNT(*) FROM {stg}").format(stg=stg))
    staged_count = cur.fetchone()[0]

    missing_query = sql.SQL(
        """
        SELECT COUNT(*)
        FROM {stg} s
        LEFT JOIN {schema}.{table} t ON t.id = s.id
        WHERE t.id IS NULL
        """
    ).format(stg=stg, schema=schema_id, table=table_id)
    cur.execute(missing_query)
    missing_count = cur.fetchone()[0]
    if missing_count > 0:
        raise LoadValidationError(
            f"Post-load mismatch tại {target_schema}.{target_table}: thiếu {missing_count} bản ghi từ staging"
        )

    matched_query = sql.SQL(
        """
        SELECT COUNT(*)
        FROM {stg} s
        JOIN {schema}.{table} t ON t.id = s.id
        WHERE t.batch_id = %s
        """
    ).format(stg=stg, schema=schema_id, table=table_id)
    cur.execute(matched_query, (batch_id,))
    matched_count = cur.fetchone()[0]
    if matched_count != staged_count:
        raise LoadValidationError(
            f"Post-load batch mismatch tại {target_schema}.{target_table}: "
            f"staged={staged_count}, matched_in_target={matched_count}"
        )

    return staged_count
