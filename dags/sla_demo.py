"""DAG de démonstration du monitoring : dure ~90 s alors que son SLA est de 60 s
(règle airflow:dag_sla_seconds dans base/prometheusrule.yaml).
Déclencher à la main -> l'alerte AirflowDagRunSlaMiss apparaît dans Grafana.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta

from airflow.sdk import dag, task


@dag(
    dag_id="sla_demo",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["gitops", "airflow3", "demo", "monitoring"],
    default_args={"owner": "hajar-haytam", "retries": 1, "retry_delay": timedelta(seconds=30)},
    params={"sleep_seconds": 90},
    doc_md=__doc__,
)
def sla_demo() -> None:
    @task
    def slow_step(params=None) -> int:
        seconds = int((params or {}).get("sleep_seconds", 90))
        time.sleep(seconds)
        return seconds

    slow_step()


sla_demo()
