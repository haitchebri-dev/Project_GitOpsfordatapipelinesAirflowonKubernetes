"""Dry run de bout en bout sur données d'exemple (CI : service Postgres).

1. dag.test() exécute le vrai DAG nyc_taxi_ingest pour janvier 2024
   avec le fichier tests/data/ au lieu du téléchargement NYC ;
2. dbt build tourne sur le résultat (modèles + tests dbt) ;
3. un mois de mauvaise qualité est rejeté et rien n'est publié.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from datetime import date, datetime, timezone
from urllib.parse import urlparse

import pandas as pd
import pytest
from airflow.models import DagBag

from common import taxi
from conftest import DAGS_DIR, SAMPLE_DATA_DIR

pytestmark = pytest.mark.integration

DBT_DIR = DAGS_DIR / "dbt" / "nyc_taxi"


@pytest.fixture()
def airflow_env(monkeypatch: pytest.MonkeyPatch, warehouse_uri: str) -> None:
    monkeypatch.setenv("AIRFLOW_CONN_WAREHOUSE", warehouse_uri)
    monkeypatch.setenv(
        "TAXI_SOURCE_URL_TEMPLATE", str(SAMPLE_DATA_DIR / "green_tripdata_{month}.parquet")
    )


def test_ingest_dag_dry_run(airflow_env, warehouse_conn) -> None:
    dag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False).dags["nyc_taxi_ingest"]
    run = dag.test(logical_date=datetime(2024, 1, 1, tzinfo=timezone.utc))
    assert run.state == "success"

    with warehouse_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.green_trips WHERE trip_month = '2024-01-01'")
        assert cur.fetchone()[0] == 500

    # Idempotence : relancer le même mois ne duplique pas les lignes
    run = dag.test(logical_date=datetime(2024, 1, 1, tzinfo=timezone.utc))
    assert run.state == "success"
    with warehouse_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.green_trips WHERE trip_month = '2024-01-01'")
        assert cur.fetchone()[0] == 500


def test_dbt_build_on_sample(warehouse_uri: str, warehouse_conn) -> None:
    dbt_bin = os.environ.get("DBT_BIN") or shutil.which("dbt")
    if not dbt_bin:
        pytest.skip("dbt introuvable (définir DBT_BIN)")
    u = urlparse(warehouse_uri)
    env = {
        **os.environ,
        "WAREHOUSE_HOST": u.hostname or "localhost",
        "WAREHOUSE_PORT": str(u.port or 5432),
        "WAREHOUSE_USER": u.username or "",
        "WAREHOUSE_PASSWORD": u.password or "",
        "WAREHOUSE_DB": u.path.lstrip("/"),
        "DBT_TARGET_PATH": "/tmp/dbt-ci/target",
        "DBT_LOG_PATH": "/tmp/dbt-ci/logs",
    }
    res = subprocess.run(
        [dbt_bin, "build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)],
        env=env, capture_output=True, text=True,
    )
    assert res.returncode == 0, res.stdout[-3000:] + res.stderr[-2000:]

    with warehouse_conn.cursor() as cur:
        cur.execute("SELECT sum(trips) FROM marts.fct_daily_trips")
        assert cur.fetchone()[0] > 0


def test_bad_month_is_rejected_and_not_published(warehouse_conn) -> None:
    month = date(2023, 12, 1)
    df = taxi.normalize(taxi.read_source(str(SAMPLE_DATA_DIR / "green_tripdata_2024-01.parquet")))
    # les dates sont en janvier 2024 alors qu'on traite décembre 2023 -> rejet
    taxi.land(warehouse_conn, month, df)
    with pytest.raises(taxi.DataQualityError, match="dans le mois"):
        taxi.validate(warehouse_conn, month)
    warehouse_conn.rollback()
    with warehouse_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.green_trips WHERE trip_month = %s", (month,))
        assert cur.fetchone()[0] == 0
        cur.execute(f"DROP TABLE IF EXISTS {taxi.landing_table(month)}")
    warehouse_conn.commit()
    assert isinstance(df, pd.DataFrame)
