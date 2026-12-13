"""Ordre de déploiement Argo CD (sync-waves) des ressources de base/.

Argo CD crée une vague, ATTEND qu'elle soit saine, puis passe à la suivante.
Si un workload de la vague N monte une ConfigMap/un Secret d'une vague > N,
le déploiement se bloque pour toujours (bug rencontré au 1er déploiement :
Postgres en vague -1 attendait la ConfigMap airflow-postgres-init en vague 0).
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKLOADS = {"StatefulSet", "Deployment", "Job", "DaemonSet"}


def _docs() -> list[dict]:
    docs: list[dict] = []
    for f in sorted((ROOT / "base").glob("*.yaml")):
        if f.name in ("kustomization.yaml", "airflow-values.yaml"):
            continue
        docs += [d for d in yaml.safe_load_all(f.read_text(encoding="utf-8")) if d]
    return docs


def _wave(doc: dict) -> int:
    ann = (doc.get("metadata") or {}).get("annotations") or {}
    return int(ann.get("argocd.argoproj.io/sync-wave", "0"))


def _secret_target_names(docs: list[dict]) -> dict[str, int]:
    """Secrets créés par un ExternalSecret -> vague de l'ExternalSecret."""
    return {d["spec"]["target"]["name"]: _wave(d) for d in docs if d["kind"] == "ExternalSecret"}


def _dependencies(pod_spec: dict) -> list[tuple[str, str]]:
    deps: list[tuple[str, str]] = []
    for vol in pod_spec.get("volumes", []) or []:
        if "configMap" in vol:
            deps.append(("ConfigMap", vol["configMap"]["name"]))
        if "secret" in vol:
            deps.append(("Secret", vol["secret"]["secretName"]))
    for c in pod_spec.get("containers", []) + pod_spec.get("initContainers", []):
        for env in c.get("env", []) or []:
            ref = (env.get("valueFrom") or {})
            if "secretKeyRef" in ref:
                deps.append(("Secret", ref["secretKeyRef"]["name"]))
            if "configMapKeyRef" in ref:
                deps.append(("ConfigMap", ref["configMapKeyRef"]["name"]))
    return deps


@pytest.mark.parametrize("workload", [d for d in _docs() if d["kind"] in WORKLOADS],
                         ids=lambda d: f'{d["kind"]}/{d["metadata"]["name"]}')
def test_dependencies_are_created_before_or_with_the_workload(workload: dict) -> None:
    docs = _docs()
    waves = {(d["kind"], d["metadata"]["name"]): _wave(d) for d in docs}
    waves.update({("Secret", n): w for n, w in _secret_target_names(docs).items()})

    w = _wave(workload)
    for kind, name in _dependencies(workload["spec"]["template"]["spec"]):
        assert (kind, name) in waves, f"{kind}/{name} introuvable dans base/"
        assert waves[(kind, name)] <= w, (
            f'{workload["kind"]}/{workload["metadata"]["name"]} (vague {w}) dépend de '
            f"{kind}/{name} (vague {waves[(kind, name)]}) : blocage Argo CD"
        )
