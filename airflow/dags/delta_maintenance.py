"""DAG 3 - Maintenance quotidienne des tables Delta.

Le streaming ecrit un petit fichier a chaque micro-batch : au bout d'une journee il y en a
des milliers, ce qui ralentit les lectures ("small files problem").
OPTIMIZE les regroupe, VACUUM supprime les anciens fichiers devenus inutiles.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="delta_maintenance",
    description="OPTIMIZE + VACUUM de toutes les tables Delta (quotidien)",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["lakehouse", "maintenance"],
) as dag:
    BashOperator(
        task_id="optimize_and_vacuum",
        bash_command="python /opt/jobs/delta_maintenance.py",
        execution_timeout=timedelta(minutes=30),
    )
