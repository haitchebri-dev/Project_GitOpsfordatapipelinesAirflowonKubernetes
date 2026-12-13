"""DAG VOLONTAIREMENT CASSÉ (démo) : a >> b >> c >> a forme un cycle.

Démo : copier ce fichier dans dags/ sur une branche, ouvrir une pull request
-> Airflow refuse le DAG (cycle) -> test_no_import_errors échoue -> PR bloquée.
"""
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(dag_id="broken_cycle", start_date=datetime(2026, 1, 1), schedule=None,
         tags=["gitops", "airflow3"], default_args={"owner": "demo", "retries": 1}):
    a = EmptyOperator(task_id="a")
    b = EmptyOperator(task_id="b")
    c = EmptyOperator(task_id="c")
    a >> b >> c >> a  # <- cycle
