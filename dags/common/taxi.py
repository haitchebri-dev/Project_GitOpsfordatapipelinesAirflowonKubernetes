"""Logique métier du pipeline NYC Green Taxi.

Ce module ne dépend PAS d'Airflow : il est importé à la fois par les DAGs Airflow
et par les assets Dagster, et il est testé unitairement avec pytest.

Flux ELT (un mois = une partition) :
    land     -> télécharge le parquet du mois et le charge dans landing.green_trips_<yyyymm>
    validate -> contrôles qualité SQL sur la table de landing
    publish  -> remplace la partition du mois dans raw.green_trips (idempotent)
"""

from __future__ import annotations

import io
import os
from dataclasses import dataclass
from datetime import date
from typing import Any

import pandas as pd

DEFAULT_SOURCE_URL_TEMPLATE = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_{month}.parquet"
)

# Colonnes source (TLC) -> colonnes cibles (snake_case)
COLUMN_MAPPING: dict[str, str] = {
    "VendorID": "vendor_id",
    "lpep_pickup_datetime": "pickup_at",
    "lpep_dropoff_datetime": "dropoff_at",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "fare_amount": "fare_amount",
    "tip_amount": "tip_amount",
    "total_amount": "total_amount",
    "payment_type": "payment_type",
}
TARGET_COLUMNS: list[str] = list(COLUMN_MAPPING.values())

RAW_TABLE_DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS landing;
CREATE TABLE IF NOT EXISTS raw.green_trips (
    trip_month      DATE             NOT NULL,
    vendor_id       INTEGER,
    pickup_at       TIMESTAMP        NOT NULL,
    dropoff_at      TIMESTAMP,
    pu_location_id  INTEGER,
    do_location_id  INTEGER,
    passenger_count DOUBLE PRECISION,
    trip_distance   DOUBLE PRECISION,
    fare_amount     DOUBLE PRECISION,
    tip_amount      DOUBLE PRECISION,
    total_amount    DOUBLE PRECISION,
    payment_type    DOUBLE PRECISION,
    loaded_at       TIMESTAMP        NOT NULL DEFAULT now()
);
"""

# Seuils de qualité (documentés dans docs/ARCHITECTURE.md)
MAX_INVALID_FARE_RATIO = 0.05      # max 5 % de tarifs négatifs
MIN_IN_MONTH_RATIO = 0.98          # min 98 % des courses dans le mois traité
MAX_NULL_PICKUP = 0                # aucune date de prise en charge nulle


class DataQualityError(Exception):
    """Levée quand un contrôle qualité échoue : la tâche échoue, rien n'est publié."""


@dataclass(frozen=True)
class QualityReport:
    row_count: int
    null_pickup: int
    invalid_fare_ratio: float
    in_month_ratio: float

    @property
    def failures(self) -> list[str]:
        errors: list[str] = []
        if self.row_count == 0:
            errors.append("aucune ligne chargée")
        if self.null_pickup > MAX_NULL_PICKUP:
            errors.append(f"{self.null_pickup} pickup_at nuls")
        if self.invalid_fare_ratio > MAX_INVALID_FARE_RATIO:
            errors.append(
                f"tarifs négatifs {self.invalid_fare_ratio:.1%} > {MAX_INVALID_FARE_RATIO:.0%}"
            )
        if self.row_count and self.in_month_ratio < MIN_IN_MONTH_RATIO:
            errors.append(
                f"courses dans le mois {self.in_month_ratio:.1%} < {MIN_IN_MONTH_RATIO:.0%}"
            )
        return errors

    def as_dict(self) -> dict[str, Any]:
        return {
            "row_count": self.row_count,
            "null_pickup": self.null_pickup,
            "invalid_fare_ratio": round(self.invalid_fare_ratio, 4),
            "in_month_ratio": round(self.in_month_ratio, 4),
        }


# --------------------------------------------------------------------------- utils
def month_key(month_start: date) -> str:
    """date(2024, 1, 1) -> '2024-01'."""
    return f"{month_start.year:04d}-{month_start.month:02d}"


def landing_table(month_start: date) -> str:
    return f"landing.green_trips_{month_start.year:04d}{month_start.month:02d}"


def build_source_url(month_start: date, template: str | None = None) -> str:
    """URL (ou chemin local) du fichier du mois. Surcharge possible par variable d'env."""
    template = template or os.environ.get("TAXI_SOURCE_URL_TEMPLATE", DEFAULT_SOURCE_URL_TEMPLATE)
    return template.format(month=month_key(month_start))


def normalize(df: pd.DataFrame) -> pd.DataFrame:
    """Sélectionne et renomme les colonnes utiles ; échoue si une colonne manque."""
    missing = [c for c in COLUMN_MAPPING if c not in df.columns]
    if missing:
        raise DataQualityError(f"colonnes manquantes dans la source : {missing}")
    out = df[list(COLUMN_MAPPING)].rename(columns=COLUMN_MAPPING)
    out["pickup_at"] = pd.to_datetime(out["pickup_at"])
    out["dropoff_at"] = pd.to_datetime(out["dropoff_at"])
    for col in ("vendor_id", "pu_location_id", "do_location_id"):
        out[col] = out[col].astype("Int64")
    return out[TARGET_COLUMNS]


def read_source(url: str) -> pd.DataFrame:
    """Lit un parquet depuis une URL http(s) ou un chemin local."""
    if url.startswith(("http://", "https://")):
        import requests

        resp = requests.get(url, timeout=120)
        resp.raise_for_status()
        return pd.read_parquet(io.BytesIO(resp.content))
    return pd.read_parquet(url.removeprefix("file://"))


# --------------------------------------------------------------------- DB steps
# Les fonctions ci-dessous reçoivent une connexion DB-API (psycopg2) : elles
# fonctionnent avec PostgresHook (Airflow), une ressource Dagster ou un test.
def ensure_tables(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(RAW_TABLE_DDL)
    conn.commit()


def land(conn, month_start: date, df: pd.DataFrame) -> int:
    """Charge le DataFrame normalisé dans une table de landing propre au mois."""
    ensure_tables(conn)
    table = landing_table(month_start)
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        cur.execute(
            f"CREATE TABLE {table} (LIKE raw.green_trips INCLUDING DEFAULTS)"
        )
        cur.execute(f"ALTER TABLE {table} DROP COLUMN trip_month, DROP COLUMN loaded_at")
        cur.copy_expert(
            f"COPY {table} ({', '.join(TARGET_COLUMNS)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')",
            buf,
        )
    conn.commit()
    return len(df)


def compute_quality(conn, month_start: date) -> QualityReport:
    table = landing_table(month_start)
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT count(*),
                   count(*) FILTER (WHERE pickup_at IS NULL),
                   coalesce(avg((fare_amount < 0)::int), 0),
                   coalesce(avg((date_trunc('month', pickup_at) = %s::timestamp)::int), 0)
            FROM {table}
            """,
            (month_start.isoformat(),),
        )
        rows, null_pickup, bad_fare, in_month = cur.fetchone()
    return QualityReport(int(rows), int(null_pickup), float(bad_fare), float(in_month))


def validate(conn, month_start: date) -> dict[str, Any]:
    report = compute_quality(conn, month_start)
    if report.failures:
        raise DataQualityError(
            f"{month_key(month_start)} rejeté : " + "; ".join(report.failures)
        )
    return report.as_dict()


def publish(conn, month_start: date) -> int:
    """Remplace atomiquement la partition du mois dans raw.green_trips."""
    table = landing_table(month_start)
    with conn.cursor() as cur:
        cur.execute("DELETE FROM raw.green_trips WHERE trip_month = %s", (month_start,))
        cur.execute(
            f"""
            INSERT INTO raw.green_trips (trip_month, {', '.join(TARGET_COLUMNS)})
            SELECT %s, {', '.join(TARGET_COLUMNS)} FROM {table}
            WHERE date_trunc('month', pickup_at) = %s::timestamp
            """,
            (month_start, month_start.isoformat()),
        )
        inserted = cur.rowcount
        cur.execute(f"DROP TABLE {table}")
    conn.commit()
    return inserted
