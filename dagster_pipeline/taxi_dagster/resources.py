from __future__ import annotations

import os
from contextlib import contextmanager
from urllib.parse import urlparse

import psycopg2
from dagster import ConfigurableResource, EnvVar


class WarehouseResource(ConfigurableResource):
    """Connexion au Postgres "warehouse" (URI fournie par variable d'environnement)."""

    uri: str

    @contextmanager
    def connect(self):
        conn = psycopg2.connect(self.uri)
        try:
            yield conn
        finally:
            conn.close()

    def dbt_env(self) -> dict[str, str]:
        u = urlparse(self.uri)
        return {
            "WAREHOUSE_HOST": u.hostname or "localhost",
            "WAREHOUSE_PORT": str(u.port or 5432),
            "WAREHOUSE_USER": u.username or "",
            "WAREHOUSE_PASSWORD": u.password or "",
            "WAREHOUSE_DB": u.path.lstrip("/"),
        }


def warehouse_from_env() -> WarehouseResource:
    return WarehouseResource(uri=EnvVar("WAREHOUSE_URI"))


def export_dbt_env() -> None:
    """dbt lit son profil via des variables d'environnement (profiles.yml partagé)."""
    uri = os.environ.get("WAREHOUSE_URI", "postgresql://user:pass@localhost:5432/warehouse")
    for k, v in WarehouseResource(uri=uri).dbt_env().items():
        os.environ.setdefault(k, v)
