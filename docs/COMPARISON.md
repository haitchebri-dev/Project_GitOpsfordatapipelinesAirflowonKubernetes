# Comparaison Airflow 3 vs Dagster, sur le même pipeline

**Méthode.** Le même pipeline (ingestion mensuelle NYC Green Taxi, contrôles qualité, puis dbt) a été écrit deux fois :

- `dags/nyc_taxi_ingest.py` et `dags/nyc_taxi_dbt.py` pour Airflow 3.2.2 ;
- `dagster_pipeline/taxi_dagster/` pour Dagster 1.13 et dagster-dbt 0.29.

La logique métier (`dags/common/taxi.py`, 175 lignes) et le projet dbt sont **les mêmes fichiers** dans les deux cas. Seule l'orchestration change, ce qui rend la comparaison équitable.

## Chiffres mesurés

| Mesure | Airflow 3.2 | Dagster 1.13 |
|---|---|---|
| Lignes de code d'orchestration (hors lignes vides et commentaires, docstrings comprises) | 109 (2 fichiers DAG) | 120 (assets, definitions, resources) |
| Tests : nombre / durée de la suite complète, avec Postgres et dbt | 22 tests / environ 29 s | 2 tests / environ 11 s |
| Tests sans base de données | 19 tests / environ 13 s | — (tout passe par `materialize`) |
| Préparation nécessaire avant `dag.test()` / `materialize()` | `airflow db migrate` + `airflow dags reserialize` | aucune (instance éphémère) |
| Taille de l'environnement Python installé | environ 560 Mo | environ 630 Mo (dbt compris) |

> Les mesures du tableau ci-dessus ont été prises sur une machine Linux à 2 cœurs.

### Mesures sur la plateforme réelle (k3d, Windows, Docker Desktop, 13/12/2026)

| Mesure | Valeur |
|---|---|
| Reconstruction complète depuis Git (cluster vide → 6 applications Synced/Healthy) | **17 min 48 s**, une commande, aucune intervention manuelle |
| Relance du bootstrap sur une plateforme existante (idempotence) | **52 s**, rien de modifié |
| Données traitées (NYC Green Taxi, janvier à juin 2024) | **339 763 courses**, 6 runs d'ingestion et 6 runs dbt, tous en succès |
| Durée d'un run d'ingestion (`land` → `validate` → `publish`) | environ **35 s**, dont 5 à 8 s par tâche |
| Démarrage d'un pod de tâche (KubernetesExecutor) | environ **1 s**, de `Pending` à `Running` |
| Correction automatique d'une dérive (self-heal Argo CD) | moins d'**1 min** |
| Détection d'un dépassement de SLA (`sla_demo` : 98 s pour un SLA de 60 s) | alerte Prometheus `AirflowDagRunSlaMiss` en FIRING en environ 2 min |

La version Dagster n'a pas été déployée sur Kubernetes : elle est exécutée et testée en CI (`dagster-tests`). Avec Dagster, chaque modification du code demanderait en plus de construire une nouvelle image Docker (voir §4).

## 1. Écriture du pipeline

| | Airflow | Dagster |
|---|---|---|
| Unité de base | la **tâche** (que faire) | l'**asset** (quelle donnée produire) |
| Notre pipeline | 2 DAGs : 3 tâches + 1 tâche dbt | 1 asset partitionné + assets dbt générés automatiquement |
| Partition par mois | implicite : `@monthly` + `catchup`, le mois se lit dans `data_interval_start` | explicite : `MonthlyPartitionsDefinition`, `context.partition_key` |
| Lien entre ingestion et dbt | `Asset("raw.green_trips")` : outlet d'un côté, `schedule=[...]` de l'autre | automatique : la source dbt `raw.green_trips` correspond à la clé de l'asset |
| Intégration dbt | `BashOperator` qui lance `dbt build` : **une seule tâche**, on ne voit pas les modèles | `@dbt_assets` : **chaque modèle dbt devient un asset** visible, avec ses tests |
| Transmission de données | pas de XCom avec KubernetesExecutor, on passe par Postgres | même choix, via une ressource `WarehouseResource` injectée |
| Piège rencontré | `dag.test()` exige un DAG sérialisé en base (Airflow 3.2) | `from __future__ import annotations` casse la détection du type de `context` |

**Bilan :** Dagster décrit mieux un pipeline **centré sur les données** (lignage, dbt modèle par modèle). Airflow reste plus simple pour des **workflows d'actions** (appeler des API, lancer des jobs) et il est beaucoup plus répandu.

## 2. Tests

| | Airflow | Dagster |
|---|---|---|
| Test d'intégrité | `DagBag` : imports, cycles, règles maison (tags, owner, retries) | `Definitions` qui se chargent = intégrité ; les cycles d'assets sont impossibles par construction |
| Test unitaire | les fonctions métier (indépendantes de l'orchestrateur) | idem, plus les ressources injectables (`WarehouseResource`) faciles à remplacer |
| Exécution locale | `dag.test()` : nécessite une base de métadonnées et la sérialisation | `materialize([...], partition_key=..., resources=...)` : rien à préparer |
| Contrôle qualité | tâche `validate` qui lève une exception | `@asset_check(blocking=True)` : résultat visible dans l'interface et dans l'historique |

**Bilan :** tester est **plus simple avec Dagster** grâce à l'injection de ressources et aux asset checks natifs. Airflow demande plus de préparation, mais `DagBag` est une porte de CI très efficace, avec des règles maison faciles à ajouter.

## 3. Observabilité

| | Airflow | Dagster |
|---|---|---|
| Interface | grille des runs, graphe, **versions de DAG** (bundle), code par version | graphe d'assets, **lignage**, métadonnées par matérialisation (lignes publiées, ratios qualité) |
| Métriques | **StatsD / OpenTelemetry natifs**, branchés ici sur Prometheus et Grafana | pas d'export Prometheus natif en open source (passe par les logs ou des outils tiers) |
| SLA | supprimés en Airflow 3 ; remplacés ici par des règles Prometheus (des « Deadline Alerts » existent depuis Airflow 3.1) | « freshness policies » sur les assets |
| Qualité des données visible | non (il faut lire les logs de `validate`) | oui (asset checks, métadonnées dans l'interface) |

**Bilan :** Airflow s'intègre mieux à une stack d'exploitation classique (Prometheus et Grafana). Dagster montre mieux **l'état des données**.

## 4. Exploitation (Kubernetes / GitOps)

| | Airflow | Dagster |
|---|---|---|
| Chart Helm | officiel, très complet (KubernetesExecutor, StatsD, jobs de migration) | officiel (`dagster/dagster`), `K8sRunLauncher` |
| Code sur le cluster | **GitDagBundle** : DAGs lus directement depuis Git, versionnés, sans reconstruire l'image | code dans une **image Docker** (code location) : chaque modification de code demande de construire une image |
| Composants | api-server, scheduler, dag-processor, (triggerer), Postgres, StatsD | webserver, daemon, code server(s), Postgres |
| GitOps du code | changer un DAG = un commit (pas de build) | changer un asset = un commit + un build d'image + un changement de tag |
| Maturité / écosystème | très grand (centaines de providers), standard du marché | plus jeune, communauté active, très orienté données |

**Bilan :** pour un flux **GitOps**, les DAG bundles d'Airflow 3 sont un vrai avantage : on déploie du code de pipeline sans construire d'image. Dagster demande une chaîne CI de build d'image pour la même chose.

## Conclusion

| Critère | Préférence |
|---|---|
| Écriture d'un pipeline orienté données + dbt | **Dagster** |
| Facilité de test | **Dagster** |
| Observabilité opérationnelle (Prometheus / Grafana) | **Airflow** |
| Déploiement GitOps du code (sans build) | **Airflow** |
| Écosystème, recrutement, existant en entreprise | **Airflow** |

Pour ce projet (une plateforme GitOps sur Kubernetes avec des environnements séparés), **Airflow 3 est le meilleur choix**, grâce aux DAG bundles et à l'intégration StatsD. Pour une équipe data dont le cœur est dbt, et qui privilégie le lignage et la qualité des données, **Dagster** serait plus productif.
