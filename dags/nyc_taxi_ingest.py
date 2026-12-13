"""Ingestion mensuelle NYC Green Taxi -> Postgres (raw.green_trips).

land -> validate -> publish, une exécution par mois (catchup sur le 1er semestre 2024).
Chaque tâche tourne dans son propre pod (KubernetesExecutor) : les données transitent
par Postgres (table de landing), jamais par XCom.
La tâche publish met à jour l'asset `raw.green_trips`, ce qui déclenche le DAG dbt.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task

from common import taxi

WAREHOUSE_CONN_ID = "warehouse"
RAW_GREEN_TRIPS = Asset(name="raw.green_trips")


def _month(data_interval_start) -> "datetime.date":
    return data_interval_start.date().replace(day=1)


def _conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_conn()


@dag(
    dag_id="nyc_taxi_ingest",
    description="Ingestion mensuelle des courses NYC Green Taxi (ELT, landing -> raw)",
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 6, 30),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1,
    tags=["gitops", "airflow3", "nyc-taxi", "ingestion"],
    default_args={
        "owner": "hajar-haytam",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    doc_md=__doc__,
)
def nyc_taxi_ingest() -> None:
    @task
    def land(data_interval_start=None) -> int:
        month = _month(data_interval_start)
        url = taxi.build_source_url(month)
        df = taxi.normalize(taxi.read_source(url))
        conn = _conn()
        try:
            return taxi.land(conn, month, df)
        finally:
            conn.close()

    @task
    def validate(data_interval_start=None) -> dict:
        conn = _conn()
        try:
            return taxi.validate(conn, _month(data_interval_start))
        finally:
            conn.close()

    @task(outlets=[RAW_GREEN_TRIPS])
    def publish(data_interval_start=None) -> int:
        conn = _conn()
        try:
            return taxi.publish(conn, _month(data_interval_start))
        finally:
            conn.close()

    land() >> validate() >> publish()


nyc_taxi_ingest()
