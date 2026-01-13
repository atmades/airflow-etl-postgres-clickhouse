from __future__ import annotations

from datetime import datetime, timedelta
import logging
from utils.dates import get_ds

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

PG_CONN_ID = "dwh_postgres"

default_args = {
    "owner": "maxim",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}

log = logging.getLogger(__name__)

def ensure_mart_table(**context) -> None:
    pg = PostgresHook(postgres_conn_id=PG_CONN_ID)
    pg.run(
        """
        create table if not exists mart_user_posts (
            ds date not null,
            user_id integer not null,
            posts_cnt integer not null,
            primary key (ds, user_id)
        );
        """
    )
    log.info("Table mart_user_posts is ready")


def build_mart(**context) -> None:

    ds = get_ds(context)
    pg = PostgresHook(postgres_conn_id=PG_CONN_ID)

    pg.run("delete from mart_user_posts where ds = %(ds)s::date;", parameters={"ds": ds})

    pg.run(
        """
        insert into mart_user_posts (ds, user_id, posts_cnt)
        select
            %(ds)s::date as ds,
            user_id,
            count(*) as posts_cnt
        from stg_posts
        where ds = %(ds)s::date
        group by user_id
        order by user_id;
        """,
        parameters={"ds": ds},
    )


with DAG(
    dag_id="mart_user_posts",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["postgres", "mart"],
) as dag:
    t1 = PythonOperator(task_id="ensure_mart_table", python_callable=ensure_mart_table)
    t2 = PythonOperator(task_id="build_mart", python_callable=build_mart)

    t1 >> t2
