"""Remplit le magasin de secrets local (namespace "secret-store").

Joue le rôle de l'équipe sécurité qui dépose les secrets dans Vault : les
valeurs ne sont JAMAIS commitées. Elles sont générées une fois et gardées dans
.secrets/secrets.json (ignoré par Git) pour que les reconstructions réutilisent
les mêmes mots de passe.

Usage :  python scripts/seed_secrets.py | kubectl apply -f -
         python scripts/seed_secrets.py --show     (affiche les mots de passe)
"""

from __future__ import annotations

import base64
import json
import secrets
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STORE = ROOT / ".secrets" / "secrets.json"
ENVS = ("dev", "prod")


def _token(n: int = 24) -> str:
    return secrets.token_urlsafe(n)


def _fernet() -> str:
    return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()


def generate_env() -> dict[str, str]:
    pg = _token(18)
    return {
        "fernet-key": _fernet(),
        "api-secret-key": _token(32),
        "jwt-secret": _token(32),
        "admin-password": _token(12),
        "postgres-password": pg,
        "connection": f"postgresql://airflow:{pg}@airflow-postgres:5432/airflow",
        "warehouse-conn": f"postgresql://airflow:{pg}@airflow-postgres:5432/warehouse",
    }


def load_or_create() -> dict[str, dict[str, str]]:
    if STORE.exists():
        data = json.loads(STORE.read_text(encoding="utf-8"))
    else:
        data = {}
    changed = False
    for env in ENVS:
        if f"airflow-{env}" not in data:
            data[f"airflow-{env}"] = generate_env()
            changed = True
    if "grafana-admin" not in data:
        data["grafana-admin"] = {"admin-user": "admin", "admin-password": _token(12)}
        changed = True
    if changed:
        STORE.parent.mkdir(parents=True, exist_ok=True)
        STORE.write_text(json.dumps(data, indent=2), encoding="utf-8")
    return data


def to_manifests(data: dict[str, dict[str, str]]) -> str:
    docs = [
        "apiVersion: v1\nkind: Namespace\nmetadata:\n  name: secret-store\n"
    ]
    for name, values in data.items():
        lines = [
            "apiVersion: v1",
            "kind: Secret",
            "metadata:",
            f"  name: {name}",
            "  namespace: secret-store",
            "type: Opaque",
            "stringData:",
        ]
        lines += [f"  {k}: {json.dumps(v)}" for k, v in values.items()]
        docs.append("\n".join(lines) + "\n")
    return "---\n".join(docs)


def main() -> None:
    data = load_or_create()
    if "--show" in sys.argv:
        print(f"Airflow dev  : admin / {data['airflow-dev']['admin-password']}")
        print(f"Airflow prod : admin / {data['airflow-prod']['admin-password']}")
        print(f"Grafana      : admin / {data['grafana-admin']['admin-password']}")
        return
    sys.stdout.write(to_manifests(data))


if __name__ == "__main__":
    main()
