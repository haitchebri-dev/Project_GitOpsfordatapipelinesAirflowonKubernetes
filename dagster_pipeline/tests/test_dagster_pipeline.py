"""Mêmes scénarios que tests/test_pipeline_dry_run.py, version Dagster."""
from __future__ import annotations

import os
from pathlib import Path

import pytest

SAMPLE = Path(__file__).resolve().parents[2] / "tests" / "data" / "green_tripdata_{month}.parquet"


@pytest.fixture(scope="module")
def env():
    if not os.environ.get("WAREHOUSE_URI"):
        pytest.skip("WAREHOUSE_URI non défini")
    os.environ["TAXI_SOURCE_URL_TEMPLATE"] = str(SAMPLE)


def test_definitions_load(env) -> None:
    from taxi_dagster.definitions import defs

    graph = defs.resolve_asset_graph()
    keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    assert {"raw/green_trips", "staging/stg_green_trips", "marts/fct_daily_trips", "marts/fct_payment_mix"} <= keys, keys


def test_ingest_partition_then_dbt(env) -> None:
    from dagster import AssetSelection, materialize
    from dagster_dbt import DbtCliResource

    from taxi_dagster.assets import (
        dbt_project, green_trips, green_trips_partition_not_empty, nyc_taxi_dbt,
    )
    from taxi_dagster.resources import WarehouseResource

    warehouse = WarehouseResource(uri=os.environ["WAREHOUSE_URI"])
    res = materialize(
        [green_trips, green_trips_partition_not_empty],
        partition_key="2024-01-01",
        resources={"warehouse": warehouse},
    )
    assert res.success
    checks = res.get_asset_check_evaluations()
    assert checks and all(c.passed for c in checks)

    res = materialize([nyc_taxi_dbt], resources={"dbt": DbtCliResource(project_dir=dbt_project)})
    assert res.success
