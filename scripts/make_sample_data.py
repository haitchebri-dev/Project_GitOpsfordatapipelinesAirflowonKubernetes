"""Génère tests/data/green_tripdata_2024-01.parquet : 500 courses synthétiques
au format exact des fichiers NYC TLC (mêmes noms de colonnes), pour la CI.
Usage : python scripts/make_sample_data.py
"""
from pathlib import Path

import numpy as np
import pandas as pd

rng = np.random.default_rng(42)
n = 500
pickup = pd.Timestamp("2024-01-01") + pd.to_timedelta(rng.integers(0, 31 * 24 * 3600, n), unit="s")
duration = pd.to_timedelta(rng.integers(3 * 60, 45 * 60, n), unit="s")
distance = rng.gamma(2.0, 1.5, n).round(2)
fare = (3 + distance * 2.5 + rng.normal(0, 1, n)).round(2)
fare[:10] = -fare[:10]  # 2 % de tarifs négatifs : doit passer la validation (< 5 %)
tip = np.where(rng.random(n) < 0.6, (fare.clip(0) * 0.18).round(2), 0.0)

df = pd.DataFrame({
    "VendorID": rng.choice([1, 2], n).astype("int32"),
    "lpep_pickup_datetime": pickup,
    "lpep_dropoff_datetime": pickup + duration,
    "store_and_fwd_flag": "N",
    "RatecodeID": 1.0,
    "PULocationID": rng.integers(1, 266, n).astype("int32"),
    "DOLocationID": rng.integers(1, 266, n).astype("int32"),
    "passenger_count": rng.choice([1.0, 2.0, 3.0, np.nan], n, p=[0.7, 0.15, 0.1, 0.05]),
    "trip_distance": distance,
    "fare_amount": fare,
    "extra": 0.0,
    "mta_tax": 0.5,
    "tip_amount": tip,
    "tolls_amount": 0.0,
    "ehail_fee": np.nan,
    "improvement_surcharge": 1.0,
    "total_amount": (fare + tip + 1.5).round(2),
    "payment_type": rng.choice([1.0, 2.0, 3.0, 4.0], n, p=[0.6, 0.35, 0.03, 0.02]),
    "trip_type": 1.0,
    "congestion_surcharge": 0.0,
})
out = Path(__file__).resolve().parents[1] / "tests" / "data" / "green_tripdata_2024-01.parquet"
out.parent.mkdir(parents=True, exist_ok=True)
df.to_parquet(out, index=False)
print(f"écrit {out} ({len(df)} lignes)")
