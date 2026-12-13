from __future__ import annotations

from dagster import (
    AssetSelection,
    Definitions,
    build_schedule_from_partitioned_job,
    define_asset_job,
)
from dagster_dbt import DbtCliResource

from .assets import dbt_project, green_trips, green_trips_partition_not_empty, nyc_taxi_dbt
from .resources import warehouse_from_env

ingest_job = define_asset_job(
    "nyc_taxi_ingest", selection=AssetSelection.assets(green_trips), partitions_def=green_trips.partitions_def
)

defs = Definitions(
    assets=[green_trips, nyc_taxi_dbt],
    asset_checks=[green_trips_partition_not_empty],
    jobs=[ingest_job],
    schedules=[build_schedule_from_partitioned_job(ingest_job)],
    resources={
        "warehouse": warehouse_from_env(),
        "dbt": DbtCliResource(project_dir=dbt_project),
    },
)
