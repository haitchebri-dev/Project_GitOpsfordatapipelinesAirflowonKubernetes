from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "dags"
BROKEN_DAGS_DIR = REPO_ROOT / "ci" / "broken_dags"
SAMPLE_DATA_DIR = REPO_ROOT / "tests" / "data"

# Le dossier dags/ est la racine du DAG bundle : "from common import taxi" doit marcher
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

# Le bundle local par défaut ("dags-folder") doit pointer sur dags/ du dépôt
os.environ.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(DAGS_DIR))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")


@pytest.fixture(scope="session", autouse=True)
def serialized_dags() -> None:
    """Airflow 3.2 : dag.test() exige que le DAG soit sérialisé en base.
    Nécessite `airflow db migrate` au préalable (fait par la CI)."""
    import subprocess

    res = subprocess.run(
        ["airflow", "dags", "reserialize"], capture_output=True, text=True, env=os.environ.copy()
    )
    assert res.returncode == 0, res.stderr[-2000:]


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers", "integration: nécessite un Postgres (variable WAREHOUSE_URI)"
    )


@pytest.fixture(scope="session")
def warehouse_uri() -> str:
    uri = os.environ.get("WAREHOUSE_URI")
    if not uri:
        pytest.skip("WAREHOUSE_URI non défini : tests d'intégration ignorés")
    return uri


@pytest.fixture()
def warehouse_conn(warehouse_uri: str):
    import psycopg2

    conn = psycopg2.connect(warehouse_uri)
    yield conn
    conn.close()
