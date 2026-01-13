from __future__ import annotations

import json
import logging
from utils.dates import get_ds

from datetime import datetime, timedelta
from typing import Any, Dict, List

import requests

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


def extract_posts(**context) -> List[Dict[str, Any]]:

    ds = get_ds(context)
    log.info(
        "Task %s started for ds=%s",
        context["task"].task_id,
        ds,
    )

    """
    Тянем данные из публичного API.
    Возвращаем список словарей (пойдет в XCom).
    """
    url = "https://jsonplaceholder.typicode.com/posts"
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    data = r.json()

    # На всякий случай ограничим объем
    rows = data[:50]
    log.info(
        "Extracted %s posts from API for ds=%s",
        len(rows),
        ds,
    )

    return rows


def validate_posts(posts: List[Dict[str, Any]], **context) -> Dict[str, Any]:

    ds = get_ds(context)
    log.info(
        "Task %s started for ds=%s",
        context["task"].task_id,
        ds,
    )

    """
    Простой data quality чек:
    - не пусто
    - есть обязательные поля
    """
    if not posts:
        log.error("Validation failed: no posts extracted for ds=%s", ds)
        raise ValueError("No posts extracted")

    required = {"userId", "id", "title", "body"}
    bad = [p for p in posts if not required.issubset(p.keys())]

    log.info(
        "Validation results for ds=%s: total=%s, bad_rows=%s",
        ds,
        len(posts),
        len(bad),
    )

    if bad:
        raise ValueError(f"Validation failed: {len(bad)} rows missing required fields")

    # Вернем метрики
    return {"row_count": len(posts), "bad_rows": len(bad)}


def publish_to_s3(posts: List[Dict[str, Any]], metrics: Dict[str, Any], **context) -> str:

    ds = get_ds(context)
    log.info(
        "Task %s started for ds=%s",
        context["task"].task_id,
        ds,
    )

    """
    Пишем raw-слой в MinIO:
    - raw/jsonplaceholder/posts/ds=YYYY-MM-DD/posts.json
    + рядом metrics.json
    """
    hook = S3Hook(aws_conn_id=AWS_CONN_ID)

    base_prefix = f"raw/jsonplaceholder/posts/ds={ds}"
    posts_key = f"{base_prefix}/posts.json"
    metrics_key = f"{base_prefix}/metrics.json"

    log.info(
        "Writing %s raw posts to s3://%s/%s",
        len(posts),
        BUCKET,
        posts_key,
    )

    hook.load_string(
        string_data=json.dumps(posts, ensure_ascii=False),
        key=posts_key,
        bucket_name=BUCKET,
        replace=True,
    )

    # добавим время публикации
    metrics_out = dict(metrics)
    metrics_out["published_utc"] = datetime.utcnow().isoformat()
    metrics_out["dag_id"] = context["dag"].dag_id
    metrics_out["run_id"] = context["run_id"]

    hook.load_string(
        string_data=json.dumps(metrics_out, ensure_ascii=False, indent=2),
        key=metrics_key,
        bucket_name=BUCKET,
        replace=True,
    )

    log.info(
        "Successfully written raw data and metrics to s3://%s/%s for ds=%s",
        BUCKET,
        base_prefix,
        ds,
    )

    return posts_key


with DAG(
    dag_id="api_to_minio_raw",
    start_date=datetime(2025, 1, 1),
    schedule=None,   # вручную
    catchup=False,
    default_args=default_args,
    tags=["etl", "raw", "minio", "api"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract_posts",
        python_callable=extract_posts,
    )

    t_validate = PythonOperator(
        task_id="validate_posts",
        python_callable=validate_posts,
        op_args=[t_extract.output],
    )

    t_publish = PythonOperator(
        task_id="publish_to_s3",
        python_callable=publish_to_s3,
        op_args=[t_extract.output, t_validate.output],
    )

    t_extract >> t_validate >> t_publish
