from __future__ import annotations

import csv
import io
import json
import logging

from datetime import datetime, timedelta
from typing import Any, Dict, List
from utils.dates import get_ds

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

AWS_CONN_ID = "minio_s3"
BUCKET = "lake"

default_args = {
    "owner": "maxim",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}

log = logging.getLogger(__name__)


def _read_s3_json(hook: S3Hook, bucket: str, key: str) -> Any:
    obj = hook.get_key(key=key, bucket_name=bucket)
    if obj is None:
        raise FileNotFoundError(f"S3 object not found: s3://{bucket}/{key}")
    body = obj.get()["Body"].read().decode("utf-8")
    return json.loads(body)


def build_staging_csv(**context) -> Dict[str, Any]:
    """
    Берем raw JSON за ds и готовим CSV (в памяти).
    """
    hook = S3Hook(aws_conn_id=AWS_CONN_ID)

    ds = get_ds(context)

    raw_key = f"raw/jsonplaceholder/posts/ds={ds}/posts.json"
    posts: List[Dict[str, Any]] = _read_s3_json(hook, BUCKET, raw_key)

    if not posts:
        raise ValueError("Raw posts is empty")

    fieldnames = ["userId", "id", "title", "body"]

    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()

    for p in posts:
        writer.writerow({k: p.get(k) for k in fieldnames})

    csv_text = buf.getvalue()

    log.info("Prepared %s rows for staging CSV, ds=%s", len(posts), ds)

    return {
        "ds": ds,
        "row_count": len(posts),
        "raw_key": raw_key,
        "csv_text": csv_text,
    }


def publish_staging_to_s3(payload: Dict[str, Any], **context) -> str:
    """
    Публикуем staging CSV + метрики.
    """
    hook = S3Hook(aws_conn_id=AWS_CONN_ID)
    ds = payload["ds"]

    staging_prefix = f"staging/jsonplaceholder/posts/ds={ds}"
    csv_key = f"{staging_prefix}/posts.csv"
    metrics_key = f"{staging_prefix}/staging_metrics.json"

    hook.load_string(
        string_data=payload["csv_text"],
        key=csv_key,
        bucket_name=BUCKET,
        replace=True,
    )

    metrics = {
        "row_count": payload["row_count"],
        "raw_key": payload["raw_key"],
        "staging_key": csv_key,
        "published_utc": datetime.utcnow().isoformat(),
        "dag_id": context["dag"].dag_id,
        "run_id": context["run_id"],
        "ds": ds,
    }

    hook.load_string(
        string_data=json.dumps(metrics, ensure_ascii=False, indent=2),
        key=metrics_key,
        bucket_name=BUCKET,
        replace=True,
    )

    log.info("Published staging CSV to s3://%s/%s", BUCKET, csv_key)

    return csv_key


with DAG(
    dag_id="raw_to_staging_csv",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["etl", "staging", "minio", "raw->staging"],
) as dag:

    t_build = PythonOperator(
        task_id="build_staging_csv",
        python_callable=build_staging_csv,
    )

    t_publish = PythonOperator(
        task_id="publish_staging_to_s3",
        python_callable=publish_staging_to_s3,
        op_args=[t_build.output],
    )

    t_build >> t_publish
