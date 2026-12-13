# Pas de "from __future__ import annotations" : Dagster lit les annotations de type.
from datetime import date

from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    AssetKey,
    AutomationCondition,
    MaterializeResult,
    MetadataValue,
    MonthlyPartitionsDefinition,
    asset,
    asset_check,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from common import taxi  # logique partagée avec Airflow

from . import DAGS_DIR
from .resources import WarehouseResource, export_dbt_env

monthly = MonthlyPartitionsDefinition(start_date="2024-01-01", end_date="2024-07-01")

RAW_KEY = AssetKey(["raw", "green_trips"])  # = la "source" raw.green_trips de dbt


@asset(
    key=RAW_KEY,
    partitions_def=monthly,
    group_name="ingestion",
    description="Courses NYC Green Taxi d'un mois : land -> validate -> publish",
    kinds={"python", "postgres"},
)
def green_trips(context: AssetExecutionContext, warehouse: WarehouseResource) -> MaterializeResult:
    month = date.fromisoformat(context.partition_key)
    df = taxi.normalize(taxi.read_source(taxi.build_source_url(month)))
    with warehouse.connect() as conn:
        taxi.land(conn, month, df)
        report = taxi.validate(conn, month)  # lève DataQualityError -> rien n'est publié
        published = taxi.publish(conn, month)
    return MaterializeResult(
        metadata={
            "rows_published": published,
            **{k: MetadataValue.float(float(v)) for k, v in report.items()},
        }
    )


@asset_check(asset=RAW_KEY, blocking=True, description="La partition publiée n'est pas vide")
def green_trips_partition_not_empty(warehouse: WarehouseResource) -> AssetCheckResult:
    with warehouse.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT trip_month, count(*) FROM raw.green_trips GROUP BY 1")
        counts = {str(m): n for m, n in cur.fetchall()}
    return AssetCheckResult(
        passed=bool(counts) and all(n > 0 for n in counts.values()),
        severity=AssetCheckSeverity.ERROR,
        metadata={"rows_by_month": MetadataValue.json(counts)},
    )


# ------------------------------------------------------------------- dbt
export_dbt_env()
dbt_project = DbtProject(
    project_dir=DAGS_DIR / "dbt" / "nyc_taxi",
    profiles_dir=DAGS_DIR / "dbt" / "nyc_taxi",
    target_path="/tmp/dagster-dbt/target",
)
if not dbt_project.manifest_path.exists():
    dbt_project.preparer.prepare(dbt_project)  # dbt parse -> manifest.json


class EagerTranslator(DagsterDbtTranslator):
    """Équivalent du déclenchement par Asset d'Airflow : les modèles dbt se
    recalculent automatiquement dès que raw.green_trips change."""

    def get_automation_condition(self, dbt_resource_props):
        return AutomationCondition.eager()


@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=EagerTranslator())
def nyc_taxi_dbt(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()
