from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

default_args = {
    "owner": "maxim",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}

DS_CONF = "{{ dag_run.conf.get('ds', ds) }}"
RUN_ID = "manual__{{ dag_run.conf.get('ds', ds) }}"

with DAG(
    dag_id="full_pipeline_daily",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["pipeline", "end-to-end"],
    description="End-to-end pipeline: API -> MinIO(raw) -> MinIO(staging) -> Postgres(stg/mart) -> ClickHouse",
) as dag:

    start = EmptyOperator(task_id="start")

    t_api_to_raw = TriggerDagRunOperator(
        task_id="trigger_api_to_minio_raw",
        trigger_dag_id="api_to_minio_raw",
        conf={"ds": DS_CONF},
        trigger_run_id=RUN_ID,
        reset_dag_run=True,
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    t_raw_to_staging = TriggerDagRunOperator(
        task_id="trigger_raw_to_staging_csv",
        trigger_dag_id="raw_to_staging_csv",
        conf={"ds": DS_CONF},
        trigger_run_id=RUN_ID,
        reset_dag_run=True,
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    t_staging_to_pg = TriggerDagRunOperator(
        task_id="trigger_staging_to_postgres_stg_posts",
        trigger_dag_id="staging_to_postgres_stg_posts",
        conf={"ds": DS_CONF},
        trigger_run_id=RUN_ID,
        reset_dag_run=True,
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    t_build_mart = TriggerDagRunOperator(
        task_id="trigger_mart_user_posts",
        trigger_dag_id="mart_user_posts",
        conf={"ds": DS_CONF},
        trigger_run_id=RUN_ID,
        reset_dag_run=True,
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    t_mart_to_ch = TriggerDagRunOperator(
        task_id="trigger_mart_to_clickhouse",
        trigger_dag_id="mart_to_clickhouse",
        conf={"ds": DS_CONF},
        trigger_run_id=RUN_ID,
        reset_dag_run=True,
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    done = EmptyOperator(task_id="done")

    start >> t_api_to_raw >> t_raw_to_staging >> t_staging_to_pg >> t_build_mart >> t_mart_to_ch >> done
