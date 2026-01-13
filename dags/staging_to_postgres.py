from __future__ import annotations

import csv
import io
import logging

from datetime import datetime, timedelta
from utils.dates import get_ds

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook

AWS_CONN_ID = "minio_s3"
PG_CONN_ID = "dwh_postgres"
BUCKET = "lake"

default_args = {
    "owner": "maxim",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}

log = logging.getLogger(__name__)

def ensure_stg_table(**context) -> None:
    pg = PostgresHook(postgres_conn_id=PG_CONN_ID)
    pg.run(
        """
        create table if not exists stg_posts (
            ds date not null,
            user_id integer not null,
            id integer not null,
            title text,
            body text,
            primary key (ds, id)
        );
        """
    )


def load_staging_csv(**context) -> int:
    # ✅ единый способ получения ds

    ds = get_ds(context)

    key = f"staging/jsonplaceholder/posts/ds={ds}/posts.csv"

    log.info("Starting load from staging CSV to Postgres stg_posts, ds=%s", ds)

    s3 = S3Hook(aws_conn_id=AWS_CONN_ID)
    obj = s3.get_key(key=key, bucket_name=BUCKET)
    if obj is None:
        raise FileNotFoundError(f"Not found: s3://{BUCKET}/{key}")

    csv_text = obj.get()["Body"].read().decode("utf-8")
    reader = csv.DictReader(io.StringIO(csv_text))

    rows = []
    for r in reader:
        rows.append(
            (
                ds,
                int(r["userId"]),
                int(r["id"]),
                r.get("title"),
                r.get("body"),
            )
        )

    log.info(
        "Read %s rows from s3://%s/%s for ds=%s",
        len(rows),
        BUCKET,
        key,
        ds,
    )

    pg = PostgresHook(postgres_conn_id=PG_CONN_ID)

    log.info("Deleting existing rows from stg_posts for ds=%s", ds)

    # идемпотентно перезаливаем только этот ds
    pg.run("delete from stg_posts where ds = %(ds)s::date;", parameters={"ds": ds})

    log.info("Inserting %s rows into stg_posts for ds=%s", len(rows), ds)

    pg.insert_rows(
        table="stg_posts",
        rows=rows,
        target_fields=["ds", "user_id", "id", "title", "body"],
        commit_every=1000,
    )

    log.info(
        "Successfully loaded %s rows into stg_posts for ds=%s",
        len(rows),
        ds,
    )

    return len(rows)


with DAG(
    dag_id="staging_to_postgres_stg_posts",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["postgres", "staging->dwh"],
) as dag:
    t1 = PythonOperator(task_id="ensure_stg_table", python_callable=ensure_stg_table)
    t2 = PythonOperator(task_id="load_staging_csv", python_callable=load_staging_csv)

    t1 >> t2
