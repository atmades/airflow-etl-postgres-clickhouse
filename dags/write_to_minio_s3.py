from __future__ import annotations

import json
import logging

from datetime import datetime, timedelta
from utils.dates import get_ds

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

default_args = {
    "owner": "maxim",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}

log = logging.getLogger(__name__)

def upload_test_json(**context) -> str:
    """
    Пишем маленький JSON в MinIO (S3-compatible) в bucket 'lake'.

    """

    ds = get_ds(context)

    log.info(
        "Task %s started for ds=%s",
        context["task"].task_id,
        ds,
    )

    hook = S3Hook(aws_conn_id="minio_s3")


    key = f"raw/airflow_smoke_test/ds={ds}/hello.json"

    payload = {
        "ts_utc": datetime.utcnow().isoformat(),
        "dag_id": context["dag"].dag_id,
        "run_id": context["run_id"],
        "ds": ds,
        "message": "hello from airflow -> minio",
    }

    log.info(
        "Writing smoke test JSON to s3://lake/%s, ds=%s",
        key, ds,
    )

    hook.load_string(
        string_data=json.dumps(payload, ensure_ascii=False, indent=2),
        key=key,
        bucket_name="lake",
        replace=True,
    )

    log.info("Successfully written smoke test JSON, ds=%s", ds)

    return key


with DAG(
    dag_id="write_to_minio_s3",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["smoke", "minio", "s3"],
) as dag:

    PythonOperator(
        task_id="upload_test_json",
        python_callable=upload_test_json,
    )
