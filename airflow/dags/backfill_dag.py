from __future__ import annotations

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # pragma: no cover
    DAG = None
    PythonOperator = None

from datetime import datetime


def run_backfill() -> None:
    print("Backfill re-scoring historical windows")


if DAG is not None and PythonOperator is not None:
    with DAG("backfill_fraud_windows", start_date=datetime(2024, 1, 1), schedule=None, catchup=False) as dag:
        PythonOperator(task_id="run_backfill", python_callable=run_backfill)
else:
    dag = None
