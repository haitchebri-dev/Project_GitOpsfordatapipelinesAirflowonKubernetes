"""DAG VOLONTAIREMENT CASSÉ (démo) : import d'un module inexistant.

Démo : copier ce fichier dans dags/ sur une branche, ouvrir une pull request
-> le test test_no_import_errors échoue -> la PR est bloquée.
Ce dossier n'est PAS chargé par Airflow (il est hors de dags/).
"""
from datetime import datetime

from airflow.sdk import dag, task

import module_qui_nexiste_pas  # noqa: F401  <- erreur d'import


@dag(dag_id="broken_import", start_date=datetime(2026, 1, 1), schedule=None,
     tags=["gitops", "airflow3"], default_args={"owner": "demo", "retries": 1})
def broken_import():
    @task
    def hello():
        print("ne s'exécutera jamais")

    hello()


broken_import()
