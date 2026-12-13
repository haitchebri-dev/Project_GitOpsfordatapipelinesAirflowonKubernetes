#!/usr/bin/env bash
# Détruit complètement le cluster (les secrets locaux dans .secrets/ sont conservés)
set -euo pipefail
k3d cluster delete airflow-gitops
