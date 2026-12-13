#!/usr/bin/env bash
# =============================================================================
# Reconstruit TOUTE la plateforme depuis Git, en une commande :
#     ./scripts/bootstrap.sh          (Linux, macOS, WSL, Git Bash)
# Équivalent Windows PowerShell : .\scripts\bootstrap.ps1
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=airflow-gitops
IMAGE=airflow-gitops:3.2.2-1          # doit correspondre à images.airflow.tag
ARGOCD_CHART_VERSION=10.20.9
PYTHON=${PYTHON:-python3}
START=$(date +%s)

step() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }

step "0/6 Vérification des outils"
for t in docker k3d kubectl helm "$PYTHON"; do
  command -v "$t" >/dev/null || { echo "Outil manquant : $t"; exit 1; }
done

git ls-remote --exit-code --heads origin develop >/dev/null 2>&1 || \
  echo "ATTENTION : la branche 'develop' n'existe pas sur GitHub (git checkout -b develop && git push -u origin develop)"

step "1/6 Cluster k3d"
if k3d cluster list | grep -q "^$CLUSTER "; then
  echo "Cluster $CLUSTER déjà présent"
else
  k3d cluster create --config scripts/k3d-config.yaml --wait
fi
kubectl config use-context "k3d-$CLUSTER"

step "2/6 Image Airflow ($IMAGE)"
docker build -t "$IMAGE" image/
k3d image import "$IMAGE" -c "$CLUSTER"

step "3/6 Argo CD"
helm repo add argo https://argoproj.github.io/argo-helm >/dev/null 2>&1 || true
helm repo update argo >/dev/null
helm upgrade --install argocd argo/argo-cd --version "$ARGOCD_CHART_VERSION" \
  -n argocd --create-namespace -f scripts/argocd-values.yaml --wait --timeout 10m

step "4/6 Secrets (magasin local, hors Git)"
"$PYTHON" scripts/seed_secrets.py | kubectl apply -f -

step "5/6 App-of-apps (tout le reste vient de Git)"
kubectl apply -f argocd/root-app.yaml

step "6/6 Attente de la synchronisation (max 25 min)"
deadline=$(( $(date +%s) + 1500 ))
while :; do
  status=$(kubectl get applications.argoproj.io -n argocd \
    -o jsonpath='{range .items[*]}{.metadata.name}={.status.sync.status}/{.status.health.status}{"\n"}{end}' 2>/dev/null || true)
  clear 2>/dev/null || true
  echo "$status"
  total=$(echo "$status" | grep -c '=' || true)
  ok=$(echo "$status" | grep -c '=Synced/Healthy' || true)
  if [ "$total" -ge 6 ] && [ "$ok" -eq "$total" ]; then break; fi
  if [ "$(date +%s)" -gt "$deadline" ]; then
    echo "Délai dépassé. Voir : kubectl get applications -n argocd ; kubectl get pods -A"; exit 1
  fi
  sleep 15
done

ELAPSED=$(( $(date +%s) - START ))
step "Plateforme prête en $((ELAPSED / 60)) min $((ELAPSED % 60)) s"
"$PYTHON" scripts/seed_secrets.py --show
echo "Argo CD      : admin / $(kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d)"
cat <<'TXT'

Accès (une commande par terminal) :
  kubectl -n argocd       port-forward svc/argocd-server          8081:80    -> http://localhost:8081
  kubectl -n airflow-dev  port-forward svc/airflow-api-server     8080:8080  -> http://localhost:8080
  kubectl -n airflow-prod port-forward svc/airflow-api-server     8082:8080  -> http://localhost:8082
  kubectl -n monitoring   port-forward svc/monitoring-grafana     3000:80    -> http://localhost:3000
TXT
