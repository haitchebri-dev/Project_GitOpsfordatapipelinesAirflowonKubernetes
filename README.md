# GitOps pour pipelines de données : Airflow 3 sur Kubernetes

**Projet 20 — MLOps 2027** · Hajar Ait Chebri & Ghoutani Haytam

Airflow 3.2 tourne sur un cluster Kubernetes local (k3d). Il est déployé **uniquement depuis Git** par Argo CD, avec deux environnements séparés : **dev** et **prod**. Chaque modification de DAG passe par une pull request testée en CI. Le même pipeline est aussi réécrit avec **Dagster** pour comparer les deux outils.

```mermaid
flowchart LR
  dev[Développeur] -->|PR| gh[(GitHub)]
  gh -->|CI : tests DAG, dbt, helm, kustomize| ci{CI verte ?}
  ci -- non --> block[PR bloquée]
  ci -- oui --> merge[merge develop / main]
  merge --> argo[Argo CD]
  argo -->|branche develop| d[airflow-dev]
  argo -->|branche main| p[airflow-prod]
  gh -.->|GitDagBundle : DAGs versionnés par commit| d & p
  d & p -->|StatsD| prom[Prometheus] --> graf[Grafana]
  vault[(magasin de secrets)] -->|External Secrets| d & p
```

## Critères d'acceptation

| Critère du sujet | Comment c'est fait | Démo |
|---|---|---|
| Plateforme reconstruite depuis Git **en une commande** | `scripts/bootstrap.ps1` (ou `.sh`) : cluster, image, Argo CD, puis app-of-apps. Tout le reste vient de Git | [DEMO §1](docs/DEMO.md#1-reconstruire-toute-la-plateforme-en-une-commande) |
| Un DAG avec une **erreur d'import ou un cycle bloqué en CI** | `tests/test_dags_integrity.py` + branch protection ; exemples cassés dans `ci/broken_dags/` | [DEMO §2](docs/DEMO.md#2-un-dag-cassé-est-bloqué-par-la-ci) |
| **Comparaison écrite** Airflow vs Dagster | `dagster_pipeline/` (même pipeline) + [docs/COMPARISON.md](docs/COMPARISON.md) | [DEMO §7](docs/DEMO.md#7-comparaison-dagster) |
| Airflow 3 + KubernetesExecutor via chart Helm officiel | `base/airflow-values.yaml`, chart 1.22.0 | — |
| Une Application Argo CD par environnement | `argocd/apps/30-airflow-dev.yaml`, `40-airflow-prod.yaml` | — |
| DAG bundles : chaque exécution enregistre la version du DAG | `GitDagBundle` (dev → `develop`, prod → `main`) | [DEMO §4](docs/DEMO.md#4-chaque-exécution-enregistre-la-version-du-dag) |
| CI : intégrité, tests unitaires, **dry run sur données d'exemple** | `.github/workflows/ci-gitops-airflow.yaml` | — |
| Promotion d'environnement | PR `develop` → `main` (workflow `promote-to-prod.yaml`) | [DEMO §3](docs/DEMO.md#3-promotion-dev--prod) |
| Secrets via External Secrets | `base/external-secret.yaml`, `platform/secret-store/` | — |
| Métriques : durée DAG, échecs, SLA | StatsD → Prometheus → Grafana, `base/prometheusrule.yaml` | [DEMO §5](docs/DEMO.md#5-monitoring--durée-échecs-sla) |

## Le pipeline de données

Les données sont les **courses NYC Green Taxi**, janvier à juin 2024 (fichiers publics).

| DAG | Rôle | Déclenchement |
|---|---|---|
| `nyc_taxi_ingest` | `land` → `validate` → `publish` : téléchargement, contrôles qualité, publication dans `raw.green_trips` (idempotent) | `@monthly`, rattrapage de 6 mois |
| `nyc_taxi_dbt` | `dbt build` : modèle de staging et deux marts, plus les tests dbt | par **Asset** `raw.green_trips` |
| `sla_demo` | dure 90 s pour un SLA de 60 s, pour montrer l'alerte | manuel |
| `gitops_data_pipeline_dag` | ETL d'exemple du début du projet | `@daily` |

La logique métier (`dags/common/taxi.py`) et le projet dbt sont **partagés** entre Airflow et Dagster.

## Démarrage rapide (Windows)

**Prérequis :** Docker Desktop avec 10 à 12 Go de RAM, plus [k3d](https://k3d.io), kubectl, helm, git et Python 3.11 ou plus récent.

```powershell
# 1. Une seule fois : créer la branche develop (suivie par l'environnement dev)
git checkout -b develop
git push -u origin develop
git checkout main

# 2. Tout construire (environ 10 à 20 min la première fois)
powershell -ExecutionPolicy Bypass -File .\scripts\bootstrap.ps1

# 3. Ouvrir les interfaces (une commande par terminal)
kubectl -n argocd       port-forward svc/argocd-server      8081:80     # Argo CD
kubectl -n airflow-dev  port-forward svc/airflow-api-server 8080:8080   # Airflow dev
kubectl -n airflow-prod port-forward svc/airflow-api-server 8082:8080   # Airflow prod
kubectl -n monitoring   port-forward svc/monitoring-grafana 3000:80     # Grafana

# Mots de passe
python scripts\seed_secrets.py --show
```

Sous Linux, macOS, WSL ou Git Bash : `make up`, ou `./scripts/bootstrap.sh`.

**Arrêter et libérer la mémoire :** `.\scripts\teardown.ps1` (ou `make down`). Comme tout est dans Git, `bootstrap` recrée la plateforme à l'identique.

### Configuration GitHub (une fois)

1. Le dépôt doit être **public**. Argo CD et le GitDagBundle le lisent sans jeton.
2. Dans *Settings → Branches → Add rule*, pour `main` **et** `develop` : cocher *Require a pull request* et *Require status checks to pass*, puis choisir `dag-tests` et `manifests`.
3. Dans *Settings → Actions → General → Workflow permissions* : cocher *Allow GitHub Actions to create pull requests*. C'est nécessaire pour le workflow de promotion.

## Tests en local

```bash
pip install "apache-airflow==3.2.2" -r image/requirements.txt pytest \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt
airflow db migrate
pytest tests -m "not integration"      # sans base de données
# Avec un Postgres local, ajouter : WAREHOUSE_URI=postgresql://user:pass@localhost:5432/warehouse
```

## Organisation du dépôt

```
argocd/root-app.yaml          app-of-apps : la seule ressource appliquée à la main
argocd/apps/                  external-secrets, secret-store, monitoring, airflow-dev, airflow-prod
base/                         valeurs Helm communes + Postgres, ExternalSecret, PVC logs, ServiceMonitor, alertes
overlays/{dev,prod}/          valeurs Helm et patchs Kustomize par environnement
platform/secret-store/        ClusterSecretStore + RBAC (magasin de secrets local)
platform/monitoring/          valeurs kube-prometheus-stack + tableau de bord Grafana
image/                        Dockerfile : Airflow 3.2.2 + provider git + dbt
dags/                         DAGs (racine du GitDagBundle), common/ (logique), dbt/ (projet dbt)
tests/                        porte de qualité CI (intégrité, unitaires, dry run)
ci/broken_dags/               DAGs volontairement cassés pour la démo
dagster_pipeline/             le même pipeline en Dagster
scripts/                      bootstrap, teardown, génération des secrets, données d'exemple, tableau de bord
docs/                         ARCHITECTURE, COMPARISON, DEMO, SOUTENANCE
```

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) : choix techniques et justifications
- [docs/DEMO.md](docs/DEMO.md) : script de démo, critère par critère
- [docs/COMPARISON.md](docs/COMPARISON.md) : comparaison Airflow / Dagster
- [docs/SOUTENANCE.md](docs/SOUTENANCE.md) : questions probables et réponses
