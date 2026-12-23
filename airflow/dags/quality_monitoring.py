"""DAG 2 - Surveillance de la qualite des donnees (toutes les 30 minutes).

quality_gate   : echoue si le pipeline est arrete ou si le taux de rejet depasse le seuil.
                 Une tache en echec est visible dans l'interface Airflow = alerte.
quality_report : imprime le rapport de qualite dans les logs, meme si le controle a echoue.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="quality_monitoring",
    description="Controle fraicheur et taux de rejet, puis rapport qualite",
    start_date=datetime(2026, 12, 1),
    schedule="*/30 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 0},
    tags=["lakehouse", "quality"],
) as dag:
    gate = BashOperator(
        task_id="quality_gate",
        bash_command="python /opt/jobs/quality_gate.py",
        execution_timeout=timedelta(minutes=10),
    )
    report = BashOperator(
        task_id="quality_report",
        bash_command="python /opt/jobs/quality_report.py",
        trigger_rule="all_done",  # s'execute meme si le controle a echoue
        execution_timeout=timedelta(minutes=10),
    )
    gate >> report
