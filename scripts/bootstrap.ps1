# =============================================================================
# Reconstruit TOUTE la plateforme depuis Git, en une commande (Windows) :
#     powershell -ExecutionPolicy Bypass -File .\scripts\bootstrap.ps1
# Prérequis : Docker Desktop démarré, k3d, kubectl, helm, python dans le PATH.
# =============================================================================
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

$Cluster = "airflow-gitops"
$Image = "airflow-gitops:3.2.2-1"          # doit correspondre à images.airflow.tag
$ArgoCdChartVersion = "10.20.9"
$Python = if ($env:PYTHON) { $env:PYTHON } else { "python" }
$Start = Get-Date

function Step($msg) { Write-Host "`n==> $msg" -ForegroundColor Cyan }
function Check($what) { if ($LASTEXITCODE -ne 0) { throw "Échec : $what" } }

Step "0/6 Vérification des outils"
foreach ($t in @("docker", "k3d", "kubectl", "helm", $Python)) {
    if (-not (Get-Command $t -ErrorAction SilentlyContinue)) { throw "Outil manquant : $t" }
}
git ls-remote --exit-code --heads origin develop *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Warning "La branche 'develop' n'existe pas sur GitHub : airflow-dev ne pourra pas se synchroniser.`n  git checkout -b develop; git push -u origin develop"
}

Step "1/6 Cluster k3d"
$existing = k3d cluster list -o json | ConvertFrom-Json
if ($existing | Where-Object { $_.name -eq $Cluster }) {
    Write-Host "Cluster $Cluster déjà présent"
} else {
    k3d cluster create --config scripts/k3d-config.yaml --wait; Check "création du cluster"
}
kubectl config use-context "k3d-$Cluster" | Out-Null

Step "2/6 Image Airflow ($Image)"
docker build -t $Image image/; Check "docker build"
k3d image import $Image -c $Cluster; Check "k3d image import"

Step "3/6 Argo CD"
helm repo add argo https://argoproj.github.io/argo-helm 2>$null | Out-Null
helm repo update argo | Out-Null
helm upgrade --install argocd argo/argo-cd --version $ArgoCdChartVersion `
    -n argocd --create-namespace -f scripts/argocd-values.yaml --wait --timeout 10m
Check "installation Argo CD"

Step "4/6 Secrets (magasin local, hors Git)"
& $Python scripts/seed_secrets.py | kubectl apply -f -; Check "secrets"

Step "5/6 App-of-apps (tout le reste vient de Git)"
kubectl apply -f argocd/root-app.yaml; Check "root app"

Step "6/6 Attente de la synchronisation (max 25 min)"
$deadline = (Get-Date).AddMinutes(25)
while ($true) {
    $apps = (kubectl get applications.argoproj.io -n argocd -o json | ConvertFrom-Json).items
    Clear-Host
    $apps | ForEach-Object { "{0,-18} {1,-10} {2}" -f $_.metadata.name, $_.status.sync.status, $_.status.health.status }
    $ok = @($apps | Where-Object { $_.status.sync.status -eq "Synced" -and $_.status.health.status -eq "Healthy" }).Count
    if ($apps.Count -ge 6 -and $ok -eq $apps.Count) { break }
    if ((Get-Date) -gt $deadline) {
        throw "Délai dépassé. Voir : kubectl get applications -n argocd ; kubectl get pods -A"
    }
    Start-Sleep -Seconds 15
}

$elapsed = (Get-Date) - $Start
Step ("Plateforme prête en {0} min {1} s" -f [int][math]::Floor($elapsed.TotalMinutes), $elapsed.Seconds)
& $Python scripts/seed_secrets.py --show
$argoPwd = kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath="{.data.password}"
Write-Host ("Argo CD      : admin / " + [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($argoPwd)))
Write-Host @"

Accès (une commande par terminal) :
  kubectl -n argocd       port-forward svc/argocd-server          8081:80    -> http://localhost:8081
  kubectl -n airflow-dev  port-forward svc/airflow-api-server     8080:8080  -> http://localhost:8080
  kubectl -n airflow-prod port-forward svc/airflow-api-server     8082:8080  -> http://localhost:8082
  kubectl -n monitoring   port-forward svc/monitoring-grafana     3000:80    -> http://localhost:3000
"@
