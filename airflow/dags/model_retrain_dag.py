from __future__ import annotations

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # pragma: no cover
    DAG = None
    PythonOperator = None

from datetime import datetime


def retrain_model() -> None:
    print("Retraining fraud model and registering a new version")


if DAG is not None and PythonOperator is not None:
    with DAG("retrain_fraud_model", start_date=datetime(2024, 1, 1), schedule=None, catchup=False) as dag:
        PythonOperator(task_id="retrain_model", python_callable=retrain_model)
else:
    dag = None
