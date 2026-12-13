"""Porte de qualité des DAGs : si un de ces tests échoue, la CI est rouge
et la pull request ne peut pas être fusionnée (branch protection).

Ce qui est bloqué :
  - erreur d'import / de syntaxe dans un DAG
  - cycle dans un DAG
  - tags obligatoires manquants, owner par défaut, retries < 1
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from airflow.models import DagBag

from conftest import BROKEN_DAGS_DIR, DAGS_DIR

REQUIRED_TAGS = {"gitops", "airflow3"}


@pytest.fixture(scope="module")
def dag_bag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_no_import_errors(dag_bag: DagBag) -> None:
    """Bloque la CI si un DAG a une erreur d'import ou de syntaxe (ou un cycle)."""
    assert dag_bag.import_errors == {}, f"Erreurs d'import : {dag_bag.import_errors}"


def test_expected_dags_present(dag_bag: DagBag) -> None:
    expected = {"gitops_data_pipeline_dag", "nyc_taxi_ingest", "nyc_taxi_dbt", "sla_demo"}
    assert expected.issubset(dag_bag.dag_ids), f"DAGs trouvés : {dag_bag.dag_ids}"


def test_no_cycles_in_dags(dag_bag: DagBag) -> None:
    """Bloque la CI si un DAG contient un cycle."""
    for dag in dag_bag.dags.values():
        dag.check_cycle()


@pytest.mark.parametrize(
    "dag_id", ["gitops_data_pipeline_dag", "nyc_taxi_ingest", "nyc_taxi_dbt", "sla_demo"]
)
def test_required_tags_owner_and_retries(dag_bag: DagBag, dag_id: str) -> None:
    dag = dag_bag.dags[dag_id]
    tags = set(dag.tags or [])
    assert REQUIRED_TAGS.issubset(tags), f"{dag_id} doit avoir les tags {REQUIRED_TAGS}, a {tags}"
    for task in dag.tasks:
        assert task.owner not in ("", "airflow"), f"{dag_id}.{task.task_id} : owner obligatoire"
        assert task.retries >= 1, f"{dag_id}.{task.task_id} doit avoir retries >= 1"


def test_all_dags_checked(dag_bag: DagBag) -> None:
    """Tout nouveau DAG doit respecter les mêmes règles (pas seulement ceux listés)."""
    for dag_id, dag in dag_bag.dags.items():
        assert REQUIRED_TAGS.issubset(set(dag.tags or [])), f"{dag_id} : tags manquants"


def test_gate_detects_broken_dags() -> None:
    """Prouve que la porte fonctionne : les DAGs volontairement cassés de
    ci/broken_dags/ (import error + cycle) sont bien détectés."""
    broken = DagBag(dag_folder=str(BROKEN_DAGS_DIR), include_examples=False)
    files = {p.rsplit("/", 1)[-1] for p in broken.import_errors}
    assert "dag_with_import_error.py" in files, broken.import_errors
    assert "dag_with_cycle.py" in files, broken.import_errors
    assert any("cycle" in str(err).lower() for err in broken.import_errors.values())


# ----------------------------------------------------------- DAG d'exemple (projet initial)
def test_toy_pipeline_logic_and_dry_run(dag_bag: DagBag) -> None:
    from gitops_data_pipeline_dag import extract_sample_data, load_orders, transform_orders

    transformed = transform_orders(extract_sample_data())
    assert len(transformed) == 2
    assert transformed[0] == {"order_id": 101, "amount_ht": 120.0, "amount_ttc": 144.0, "currency": "EUR"}
    assert load_orders(transformed) == {"loaded_count": 2, "total_ttc": 444.6}

    dag_run = dag_bag.dags["gitops_data_pipeline_dag"].test(
        logical_date=datetime(2026, 1, 2, tzinfo=timezone.utc)
    )
    assert dag_run.state == "success"
