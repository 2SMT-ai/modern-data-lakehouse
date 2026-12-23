"""DAG 1 - Rafraichit les tables Gold toutes les 15 minutes.

Bronze et Silver tournent en continu (streaming). Gold, lui, est un traitement BATCH :
Airflow le declenche a intervalle regulier. max_active_runs=1 evite deux calculs simultanes.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="gold_refresh",
    description="Recalcule les agregats Gold depuis Silver (toutes les 15 min)",
    start_date=datetime(2026, 12, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "gold"],
) as dag:
    BashOperator(
        task_id="refresh_gold",
        bash_command="python /opt/jobs/gold_batch.py",
        execution_timeout=timedelta(minutes=10),
    )
