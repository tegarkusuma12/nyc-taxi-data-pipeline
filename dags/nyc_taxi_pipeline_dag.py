import logging
import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

from src.analytics.run_analytics import run_analytics
from src.ingestion.ingest_nyc_taxi import run_ingestion
from src.modeling.load_star_schema import run_modeling
from src.transformation.transform_nyc_taxi import run_transformation
from src.validation.validate_nyc_taxi import run_validation

logger = logging.getLogger(__name__)


def notify_failure(context: dict) -> None:
    msg = (
        f"[ALERT] DAG `{context['dag'].dag_id}` gagal pada task "
        f"`{context['task_instance'].task_id}` | Error: {context.get('exception')}"
    )
    logger.error(msg)
    webhook = os.getenv("ALERT_WEBHOOK_URL", "")
    if webhook and "REPLACE_ME" not in webhook:
        try:
            requests.post(webhook, json={"content": msg}, timeout=10)
        except requests.RequestException as exc:
            logger.warning("Webhook gagal: %s", exc)


default_args = {
    "owner": "tegar-dpw",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="nyc_taxi_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@monthly",
    catchup=False,
    tags=["final-project", "nyc-taxi"],
) as dag:
    t_ingest = PythonOperator(
        task_id="ingest_nyc_taxi",
        python_callable=run_ingestion,
        op_kwargs={"periods": ["2026-01", "2026-02", "2026-03"]},
    )
    t_validate = PythonOperator(
        task_id="validate_and_quarantine", python_callable=run_validation
    )
    t_transform = PythonOperator(
        task_id="clean_and_transform", python_callable=run_transformation
    )
    t_load = PythonOperator(task_id="load_star_schema", python_callable=run_modeling)
    t_analytics = PythonOperator(task_id="run_analytics", python_callable=run_analytics)

    t_ingest >> t_validate >> t_transform >> t_load >> t_analytics
