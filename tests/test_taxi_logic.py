"""Tests unitaires de la logique métier (sans base de données)."""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from common import taxi
from conftest import SAMPLE_DATA_DIR

SAMPLE = SAMPLE_DATA_DIR / "green_tripdata_2024-01.parquet"


def test_month_helpers() -> None:
    assert taxi.month_key(date(2024, 3, 1)) == "2024-03"
    assert taxi.landing_table(date(2024, 3, 1)) == "landing.green_trips_202403"


def test_build_source_url_default_and_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TAXI_SOURCE_URL_TEMPLATE", raising=False)
    assert taxi.build_source_url(date(2024, 1, 1)).endswith("green_tripdata_2024-01.parquet")
    monkeypatch.setenv("TAXI_SOURCE_URL_TEMPLATE", "/data/green_{month}.parquet")
    assert taxi.build_source_url(date(2024, 2, 1)) == "/data/green_2024-02.parquet"


def test_normalize_sample_file() -> None:
    df = taxi.normalize(taxi.read_source(str(SAMPLE)))
    assert list(df.columns) == taxi.TARGET_COLUMNS
    assert len(df) == 500
    assert pd.api.types.is_datetime64_any_dtype(df["pickup_at"])


def test_normalize_rejects_missing_columns() -> None:
    df = pd.DataFrame({"VendorID": [1]})
    with pytest.raises(taxi.DataQualityError, match="colonnes manquantes"):
        taxi.normalize(df)


@pytest.mark.parametrize(
    ("report", "expected"),
    [
        (taxi.QualityReport(100, 0, 0.01, 1.0), []),
        (taxi.QualityReport(0, 0, 0.0, 0.0), ["aucune ligne"]),
        (taxi.QualityReport(100, 3, 0.0, 1.0), ["pickup_at nuls"]),
        (taxi.QualityReport(100, 0, 0.20, 1.0), ["tarifs négatifs"]),
        (taxi.QualityReport(100, 0, 0.0, 0.50), ["dans le mois"]),
    ],
)
def test_quality_rules(report: taxi.QualityReport, expected: list[str]) -> None:
    failures = report.failures
    assert len(failures) == len(expected)
    for fragment, failure in zip(expected, failures):
        assert fragment in failure
