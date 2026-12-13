"""Version Dagster du pipeline NYC Taxi.

La logique métier n'est PAS dupliquée : on réutilise dags/common/taxi.py et le
projet dbt dags/dbt/nyc_taxi. Seule l'orchestration change -> comparaison honnête.
"""
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = REPO_ROOT / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))
