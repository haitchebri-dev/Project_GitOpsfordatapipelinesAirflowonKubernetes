"""Garde-fous sur les valeurs Helm (sans cluster).

Le chart Airflow recopie chaque valeur de `config` sur UNE ligne dans airflow.cfg
(`{{ $key }} = {{ $val }}`). Une valeur sur plusieurs lignes casse le YAML de la
ConfigMap et Argo CD ne peut plus générer les manifests (bug rencontré au 1er déploiement).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
ENVS = {"dev": "develop", "prod": "main"}


def _merged(env: str) -> dict:
    base = yaml.safe_load((ROOT / "base" / "airflow-values.yaml").read_text(encoding="utf-8"))
    over = yaml.safe_load((ROOT / "overlays" / env / "airflow-values.yaml").read_text(encoding="utf-8"))

    def merge(a: dict, b: dict) -> dict:
        out = dict(a)
        for k, v in b.items():
            out[k] = merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
        return out

    return merge(base, over)


@pytest.mark.parametrize("env", ENVS)
def test_config_values_are_single_line(env: str) -> None:
    config = _merged(env)["config"]
    multi = [f"{s}.{k}" for s, kv in config.items() for k, v in kv.items() if "\n" in str(v)]
    assert not multi, f"{env} : valeurs sur plusieurs lignes (casse airflow.cfg) : {multi}"


@pytest.mark.parametrize(("env", "branch"), ENVS.items())
def test_dag_bundle_tracks_the_right_branch(env: str, branch: str) -> None:
    raw = _merged(env)["config"]["dag_processor"]["dag_bundle_config_list"]
    bundles = json.loads(raw)
    assert bundles[0]["classpath"] == "airflow.providers.git.bundles.git.GitDagBundle"
    assert bundles[0]["kwargs"]["tracking_ref"] == branch
    assert bundles[0]["kwargs"]["subdir"] == "dags"
