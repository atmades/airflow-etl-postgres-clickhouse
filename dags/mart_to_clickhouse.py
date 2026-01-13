from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Tuple
from utils.dates import get_ds

import requests
from airflow import DAG
from airflow.hooks.base import BaseHook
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

CH_CONN_ID = "clickhouse_http"
DEFAULT_CH_DB = "dwh"
CH_TABLE = "mart_user_posts"


def get_clickhouse_base_and_db() -> Tuple[str, str]:
    """
    Reads ClickHouse connection details from Airflow Connection.
    Returns (base_url, database_name).
    """
    c = BaseHook.get_connection(CH_CONN_ID)

    schema = c.schema or "http"
    if not c.host:
        raise ValueError(f"ClickHouse connection '{CH_CONN_ID}' has empty host")

    port = c.port or 8123
    base_url = f"{schema}://{c.host}:{port}"

    extra = c.extra_dejson or {}
    db = extra.get("database") or DEFAULT_CH_DB

    return base_url, db


def ch_request(query: str, data: bytes | None = None, timeout: int = 60) -> None:
    base_url, _db = get_clickhouse_base_and_db()
    auth = None
    c = BaseHook.get_connection(CH_CONN_ID)
    if c.login:
        auth = (c.login, c.password or "")

    r = requests.post(
        f"{base_url}/",
        params={"query": query},
        data=data,
        auth=auth,
        timeout=timeout,
    )
    r.raise_for_status()


def ch_insert_json_each_row(table: str, rows: List[Dict]) -> None:
    if not rows:
        log.info("No rows to insert into ClickHouse table %s", table)
        return

    log.debug("Preparing JSONEachRow payload for %s rows", len(rows))

    base_url, db = get_clickhouse_base_and_db()
    c = BaseHook.get_connection(CH_CONN_ID)
    auth = (c.login, c.password or "") if c.login else None

    payload = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n"
    query = f"INSERT INTO {db}.{table} FORMAT JSONEachRow"

    r = requests.post(
        f"{base_url}/",
        params={"query": query},
        data=payload.encode("utf-8"),
        auth=auth,
        timeout=120,
    )
    r.raise_for_status()


def ensure_clickhouse_objects(**context) -> None:
    _base_url, db = get_clickhouse_base_and_db()

    log.info("Ensuring ClickHouse database '%s' exists", db)

    ch_request(f"CREATE DATABASE IF NOT EXISTS {db}")

    log.info("Ensuring ClickHouse table '%s.%s' exists", db, CH_TABLE)

    ch_request(
        f"""
        CREATE TABLE IF NOT EXISTS {db}.{CH_TABLE} (
            ds Date,
            user_id Int32,
            posts_cnt Int32
        )
        ENGINE = MergeTree
        PARTITION BY ds
        ORDER BY (ds, user_id)
        """
    )
    log.info("ClickHouse objects are ready: %s.%s", db, CH_TABLE)


def load_mart_to_clickhouse(**context) -> int:
    ds = get_ds(context)
    log.info(
        "Task %s started for ds=%s",
        context["task"].task_id,
        ds,
    )
    _base_url, db = get_clickhouse_base_and_db()

    # 1) Read mart rows from Postgres for this ds
    pg = PostgresHook(postgres_conn_id=PG_CONN_ID)
    rows = pg.get_records(
        """
        select ds::date, user_id, posts_cnt
        from mart_user_posts
        where ds = %(ds)s::date
        order by user_id
        """,
        parameters={"ds": ds},
    )

    row_count = len(rows)
    log.info(
        "Fetched %s rows from Postgres mart_user_posts for ds=%s",
        row_count,
        ds,
    )

    if row_count == 0:
        log.warning(
            "No rows found in mart_user_posts for ds=%s. Nothing to load to ClickHouse.",
            ds,
        )
        return 0

    payload = [{"ds": str(r[0]), "user_id": int(r[1]), "posts_cnt": int(r[2])} for r in rows]

    # 2) Idempotency: delete ClickHouse rows for this ds then insert
    # Note: DELETE is async in ClickHouse; for this demo it's fine.
    log.info(
        "Deleting ClickHouse rows from %s.%s for ds=%s",
        db,
        CH_TABLE,
        ds,
    )
    ch_request(f"ALTER TABLE {db}.{CH_TABLE} DELETE WHERE ds = toDate('{ds}')", timeout=120)

    # 3) Insert data
    log.info(
        "Inserting %s rows into ClickHouse table %s.%s for ds=%s",
        row_count,
        db,
        CH_TABLE,
        ds,
    )

    ch_insert_json_each_row(CH_TABLE, payload)

    log.info(
        "Successfully loaded %s rows into ClickHouse table %s.%s for ds=%s",
        row_count,
        db,
        CH_TABLE,
        ds,
    )

    return len(payload)


with DAG(
    dag_id="mart_to_clickhouse",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["clickhouse", "mart", "postgres->clickhouse"],
) as dag:
    t1 = PythonOperator(
        task_id="ensure_clickhouse_objects",
        python_callable=ensure_clickhouse_objects,
    )

    t2 = PythonOperator(
        task_id="load_mart_to_clickhouse",
        python_callable=load_mart_to_clickhouse,
    )

    t1 >> t2
