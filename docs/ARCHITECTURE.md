# Architecture et choix techniques

## 1. Composants et versions

| Composant | Version | Installé par |
|---|---|---|
| k3d (k3s) | dernière | bootstrap |
| Argo CD (chart `argo/argo-cd`) | 10.20.9 | bootstrap (helm) |
| External Secrets Operator | 2.15.0 | Argo CD |
| kube-prometheus-stack | 96.2.1 | Argo CD |
| Chart Airflow officiel | 1.22.0, pour Airflow 3.2.2 | Argo CD |
| Image Airflow | `airflow-gitops:3.2.2-1` (`image/Dockerfile`) | bootstrap (build + `k3d image import`) |
| dbt-core / dbt-postgres | 1.10 | dans l'image (venv séparé) |
| Postgres | 16 | Argo CD (`base/postgres.yaml`) |

Le bootstrap n'installe qu'Argo CD. Il applique ensuite `argocd/root-app.yaml` (**app-of-apps**), et Argo CD installe tout le reste depuis Git, dans l'ordre des *sync-waves* :

```
vague 0  external-secrets      (CRDs + opérateur)
vague 1  secret-store          (ClusterSecretStore + RBAC)
vague 2  monitoring            (Prometheus, Grafana, tableau de bord)
vague 3  airflow-dev           (branche develop)
vague 4  airflow-prod          (branche main)
```

Les vagues n'attendent la santé des Applications enfants que grâce à la vérification de santé ajoutée dans `scripts/argocd-values.yaml` : Argo CD ne la fournit plus par défaut depuis la version 1.8.

## 2. Une Application Argo CD par environnement, avec trois sources

```yaml
sources:
  - chart: airflow 1.22.0 (https://airflow.apache.org)    # le chart officiel, non copié dans le dépôt
    valueFiles: [$values/base/airflow-values.yaml, $values/overlays/<env>/airflow-values.yaml]
  - repo Git, ref: values                                 # nos fichiers de valeurs
  - repo Git, path: overlays/<env>                        # Kustomize : Postgres, ExternalSecret, PVC, monitoring
```

- **Helm** gère Airflow lui-même, avec le chart officiel maintenu par Apache.
- **Kustomize** gère ce qui entoure Airflow et varie par environnement : namespace, nom du secret distant.
- Les jobs `migrate-database` et `create-user` utilisent `useHelmHooks: false` et deviennent des **hooks Argo CD** (`Sync` + `BeforeHookCreation`). C'est la configuration recommandée pour le chart Airflow avec Argo CD.

## 3. Dev et prod : séparés par branche Git

| | dev | prod |
|---|---|---|
| Namespace | `airflow-dev` | `airflow-prod` |
| Manifests (Argo CD `targetRevision`) | `develop` | `main` |
| DAGs (`GitDagBundle.tracking_ref`) | `develop` | `main` |
| Secret distant | `airflow-dev` | `airflow-prod` |
| Base Postgres | dédiée | dédiée |

**Promotion :** une PR `develop` → `main`, ouverte à la main ou par le workflow `promote-to-prod.yaml`. Une fois la PR fusionnée avec la CI verte (branch protection), Argo CD synchronise `airflow-prod` et le bundle de prod passe au nouveau commit.

Pourquoi des branches plutôt que des dossiers ? Ça correspond au flux « dev d'abord, prod ensuite » et la promotion devient visible et relue dans GitHub. La limite : une configuration propre à la prod doit vivre dans `overlays/prod`, sinon elle remonterait vers dev au merge suivant.

## 4. DAG bundles (Airflow 3)

```json
{"name": "dags", "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
 "kwargs": {"repo_url": "...", "tracking_ref": "develop", "subdir": "dags", "refresh_interval": 60}}
```

- Le dag-processor clone le dépôt et parse `dags/`. Chaque version de DAG enregistre le **SHA du commit** (`dag_version.bundle_version`), et chaque DagRun garde la version qu'il a utilisée.
- Les pods workers (KubernetesExecutor) récupèrent **exactement** ce commit, même si `develop` a avancé entre-temps.
- C'est la différence avec git-sync + `LocalDagBundle` (la première version du projet) : avec git-sync, les DAGs ne sont pas versionnés.
- Testé ici : en clonant un dépôt local, les 4 DAGs ont été enregistrés avec le SHA du commit.

## 5. Secrets

```
scripts/seed_secrets.py ──> namespace "secret-store"  (joue le rôle de Vault ; jamais dans Git)
                                  │  ClusterSecretStore "local-secret-store" (provider kubernetes, RBAC lecture seule)
                                  ▼
ExternalSecret (base + patch par env) ──> Secret "airflow-secrets" dans airflow-<env>
   fernet-key, api-secret-key, jwt-secret, connection (métadonnées), warehouse-conn,
   admin-password, postgres-password
```

Pour passer à un vrai Vault ou à AWS Secrets Manager, seul `platform/secret-store/cluster-secret-store.yaml` change. Les ExternalSecret restent identiques. Le mot de passe admin d'Airflow est lu depuis le secret par le job `create-user` : il n'est jamais écrit dans les valeurs Helm.

## 6. Exécution des tâches : KubernetesExecutor

- Chaque tâche tourne dans **son propre pod**, créé puis détruit. Il n'y a ni Redis ni Celery.
- Les données ne passent donc **pas par XCom** : `land` écrit dans une table de landing Postgres, `validate` la contrôle, `publish` la recopie dans `raw.green_trips` puis la supprime. Le tout est idempotent : relancer un mois ne crée pas de doublons, et c'est testé.
- Les logs sont gardés sur un PVC `airflow-logs` (ReadWriteOnce), ce qui suffit sur un cluster k3d à un seul nœud. En production multi-nœuds, il faudrait des logs distants (S3 ou MinIO).
- Les pods de tâches en échec sont conservés (`delete_worker_pods_on_failure: False`) pour faciliter le débogage.

## 7. Contrôles qualité

| Niveau | Contrôle | Où |
|---|---|---|
| Code | imports, cycles, tags `gitops` + `airflow3`, owner, retries ≥ 1 | CI (`test_dags_integrity.py`) |
| Données (ingestion) | lignes > 0 ; 0 `pickup_at` nul ; tarifs négatifs ≤ 5 % ; au moins 98 % des courses dans le mois | tâche `validate` |
| Données (modèles) | `not_null`, `unique`, `accepted_values`, `non_negative` | `dbt build` |
| Manifests | `kustomize build`, `helm template`, kubeconform | CI (`manifests`) |

## 8. Observabilité

- Le chart active l'exporter StatsD. `base/servicemonitor.yaml` le fait scraper par Prometheus dans chaque namespace.
- **SLA :** Airflow 3 a supprimé les « SLA miss » d'Airflow 2. Les SLA sont donc définis dans Prometheus (`airflow:dag_sla_seconds`, par DAG). L'alerte `AirflowDagRunSlaMiss` se déclenche quand la durée p99 d'un DagRun dépasse ce seuil.
- Autres alertes : `AirflowTaskFailures` et `AirflowSchedulerDown`.
- Le tableau de bord Grafana *Airflow GitOps — dev & prod* montre la santé du scheduler, les alertes SLA, les échecs, la durée des DAGs et des tâches. Un filtre permet de choisir le namespace.

## 9. Limites connues (à dire honnêtement à l'oral)

- L'image est importée dans k3d (`k3d image import`) au lieu d'être poussée dans un registre. Changer le tag d'image demande donc de relancer le bootstrap.
- Argo CD lui-même est installé par helm dans le bootstrap. Il n'est pas autogéré par GitOps : c'est possible, mais ça complique le bootstrap.
- Les 2 environnements et le monitoring demandent environ 10 Go de RAM. Pour une machine de 8 Go, retirer temporairement `argocd/apps/40-airflow-prod.yaml`.
- Les données NYC TLC brutes contiennent des distances aberrantes (plusieurs milliers de miles), qui faussent `avg_distance_mi` certains jours. Amélioration possible : un filtre `trip_distance < 100` dans `stg_green_trips` et un test dbt.

## 10. Retour d'expérience : incidents du premier déploiement

Deux erreurs ont été trouvées au premier déploiement réel. Chacune a été corrigée par le flux GitOps normal : branche, PR, CI verte, approbation du binôme, merge, puis application automatique par Argo CD. Chacune est aujourd'hui couverte par un test.

| # | Symptôme | Cause | Correctif | Garde-fou ajouté |
|---|---|---|---|---|
| 1 | `airflow-dev` et `airflow-prod` en *Unknown* : `YAML parse error on configmap.yaml` | `dag_bundle_config_list` écrit sur plusieurs lignes : le chart recopie la valeur telle quelle dans `airflow.cfg` | valeur sur une seule ligne (PR #2) | `tests/test_helm_values.py` ; `pipefail` en CI, car l'erreur de `helm template` était masquée par le pipe vers kubeconform |
| 2 | Synchronisation bloquée : `waiting for healthy state of StatefulSet/airflow-postgres` | Postgres en vague -1 montait une ConfigMap restée en vague 0 : attente mutuelle | ConfigMap et Service en vague -1 (PR #3, puis back-merge de `main` vers `develop` en PR #4) | `tests/test_sync_waves.py`, qui vérifie qu'aucune ressource ne dépend d'une vague ultérieure |

Leçon retenue : `helm template` et `kustomize build` vérifient chaque fichier séparément, mais pas l'**ordre** dans lequel Argo CD crée les ressources. Ces problèmes n'apparaissent qu'au premier déploiement réel, d'où l'intérêt d'un test qui vérifie les sync-waves.
