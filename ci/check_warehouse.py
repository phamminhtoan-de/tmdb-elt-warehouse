"""Exercise dbt using synthetic Bronze data in an empty tmdb_ci database."""
from contextlib import closing
import os
from pathlib import Path
import subprocess

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

from ci.check_reload import check_reload


def check_rows(actual, expected):
    if actual != expected:
        raise AssertionError(f"Expected {expected!r}, received {actual!r}")


def load(cur, day, deleted):
    batch = f"day{day}"
    for entity in ("movies", "tv"):
        cur.execute("""
            insert into metadata.batch_log
            (batch_id, run_id, entity_name, source_type, extract_mode, status)
            values (%s, %s, %s, 'api_incremental', 'incremental', 'SUCCESS')
        """, (f"{entity}:{batch}", batch, entity))
        payload = {} if deleted else {"title": "Movie", "name": "TV", "vote_average": 7}
        cur.execute(sql.SQL("""
            insert into bronze.{} (id, payload, is_deleted, batch_id, extracted_at)
            values (1, %s, %s, %s, %s)
        """).format(sql.Identifier(entity)), (Json(payload), deleted, batch, f"2025-01-0{day}T00:00:00Z"))


def verify(cur, active, dates):
    subprocess.run(["dbt", "build", "--profiles-dir", "."], cwd="dbt_transform", check=True)
    for kind in ("movie", "tv"):
        cur.execute(f"select is_active from gold_core.dim_{kind}")
        check_rows(cur.fetchall(), [(active,)])
        cur.execute(f"select snapshot_date_key from gold_core.fct_{kind}_daily_snapshot order by 1")
        check_rows(cur.fetchall(), [(day,) for day in dates])
        cur.execute(f"select count(*) from gold_analytics.mart_{kind}_analytics")
        check_rows(cur.fetchone(), (int(active),))
    cur.execute("select count(*) from gold_analytics.mart_revenue_analytics")
    check_rows(cur.fetchone(), (int(active),))


if __name__ == "__main__":
    if os.environ["DB_NAME"] != "tmdb_ci":
        raise SystemExit("Use an empty tmdb_ci database")
    conn = psycopg2.connect(
        host=os.environ["DB_HOST"], port=os.environ["DB_PORT"], dbname="tmdb_ci",
        user=os.environ["DB_USER"], password=os.environ["DB_PASSWORD"],
    )
    conn.autocommit = True
    with closing(conn), conn.cursor() as cursor:
        cursor.execute("create schema bronze")
        ddl = Path("src/sql/001_init_metadata_and_targets.sql").read_text()
        cursor.execute(ddl.format(metadata="metadata", bronze="bronze"))
        check_reload(cursor)
        load(cursor, 1, False)
        verify(cursor, True, [20250101])
        load(cursor, 2, True)
        verify(cursor, False, [20250101])
        load(cursor, 3, False)
        verify(cursor, True, [20250101, 20250103])
