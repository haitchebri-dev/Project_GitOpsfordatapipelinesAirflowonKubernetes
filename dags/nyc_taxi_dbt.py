"""Transformations dbt, déclenchées par l'asset `raw.green_trips` (pas d'horaire fixe).

dbt build = run des modèles + tests dbt (not_null, accepted_values, ...).
Les identifiants viennent de la connexion Airflow `warehouse`, elle-même injectée
depuis un Secret Kubernetes créé par External Secrets (rien en clair dans Git).
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag

RAW_GREEN_TRIPS = Asset(name="raw.green_trips")
MARTS = Asset(name="marts.fct_daily_trips")

DBT_PROJECT_DIR = Path(__file__).parent / "dbt" / "nyc_taxi"

DBT_ENV = {
    "WAREHOUSE_HOST": "{{ conn.warehouse.host }}",
    "WAREHOUSE_PORT": "{{ conn.warehouse.port or 5432 }}",
    "WAREHOUSE_USER": "{{ conn.warehouse.login }}",
    "WAREHOUSE_PASSWORD": "{{ conn.warehouse.password }}",
    "WAREHOUSE_DB": "{{ conn.warehouse.schema }}",
    # le dossier du bundle peut être en lecture seule : dbt écrit dans /tmp
    "DBT_TARGET_PATH": "/tmp/dbt/target",
    "DBT_LOG_PATH": "/tmp/dbt/logs",
}


@dag(
    dag_id="nyc_taxi_dbt",
    description="Modèles dbt (staging + marts) sur raw.green_trips",
    start_date=datetime(2024, 1, 1),
    schedule=[RAW_GREEN_TRIPS],
    catchup=False,
    max_active_runs=1,
    tags=["gitops", "airflow3", "nyc-taxi", "dbt"],
    default_args={
        "owner": "hajar-haytam",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    doc_md=__doc__,
)
def nyc_taxi_dbt() -> None:
    BashOperator(
        task_id="dbt_build",
        bash_command=(
            '"${DBT_BIN:-dbt}" build '
            f"--project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
        env=DBT_ENV,
        append_env=True,
        outlets=[MARTS],
    )


nyc_taxi_dbt()
