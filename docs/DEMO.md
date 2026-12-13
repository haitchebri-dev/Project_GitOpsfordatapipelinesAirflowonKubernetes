# Script de démo (soutenance)

Ordre conseillé : environ 15 minutes. Lancez le bootstrap **avant** la soutenance, puis enregistrez l'étape 1 à part en vidéo, car elle prend plus de 10 minutes.

Garder ouverts : Argo CD (http://localhost:8081), Airflow dev (http://localhost:8080), Airflow prod (http://localhost:8082), Grafana (http://localhost:3000) et GitHub.

---

## 1. Reconstruire toute la plateforme en une commande

```powershell
.\scripts\teardown.ps1                                                   # tout détruire
powershell -ExecutionPolicy Bypass -File .\scripts\bootstrap.ps1         # tout recréer
```

À montrer :
- Le script se termine par **« Plateforme prête en X min Y s »**. Notez ce temps dans le rapport.
- Dans Argo CD : les 6 Applications en `Synced / Healthy`.
- `kubectl get pods -n airflow-dev` et `kubectl get pods -n airflow-prod`.
- Le dépôt ne contient **aucun secret** : `git grep -i password` ne renvoie que des noms de clés.

## 2. Un DAG cassé est bloqué par la CI

```powershell
git checkout develop; git pull
git checkout -b demo/dag-casse
copy ci\broken_dags\dag_with_cycle.py dags\
git add dags\dag_with_cycle.py
git commit -m "demo: DAG avec un cycle"
git push -u origin demo/dag-casse
```

Ouvrir une PR `demo/dag-casse` → `develop`, puis montrer :
- le job **dag-tests** en rouge : `test_no_import_errors` affiche le message *Cycle detected in DAG* ;
- le bouton **Merge bloqué** grâce à la branch protection ;
- le même scénario avec `dag_with_import_error.py` : `ModuleNotFoundError`.

Argument clé : le DAG cassé n'est **jamais** arrivé dans le cluster, car Argo CD et le bundle ne lisent que `develop` et `main`, toutes deux protégées.

Pour finir : fermer la PR et supprimer la branche.

## 3. Promotion dev → prod

1. Faire une petite modification visible, par exemple ajouter le tag `"v2"` au DAG `sla_demo`. Passer par une PR vers `develop` et fusionner une fois la CI verte.
2. Environ 1 minute plus tard, le tag apparaît dans **Airflow dev** mais **pas en prod**.
3. Dans GitHub, aller dans *Actions → « Promouvoir dev -> prod » → Run workflow*. Cela ouvre la PR `develop` → `main` avec la liste des commits.
4. Fusionner. Environ 5 minutes plus tard (`refresh_interval: 300` en prod), le tag apparaît en prod.

## 4. Chaque exécution enregistre la version du DAG

Dans Airflow dev, ouvrir un DAG, aller dans l'onglet **Runs** et regarder la colonne / le détail **Bundle version** : c'est le SHA du commit. Après la modification de l'étape 3, les nouveaux runs ont un SHA différent, et l'onglet *Code* permet d'afficher le code de chaque version.

En ligne de commande :
```powershell
kubectl -n airflow-dev exec deploy/airflow-scheduler -- airflow dags list-runs nyc_taxi_ingest -o table
```

## 5. Monitoring : durée, échecs, SLA

1. Dans Airflow dev, activer (*unpause*) `nyc_taxi_ingest`. Le rattrapage lance les 6 mois, puis `nyc_taxi_dbt` démarre automatiquement grâce à l'Asset.
2. Dans Airflow dev, déclencher `sla_demo` : il dure 90 s pour un SLA de 60 s.
3. Dans Grafana, ouvrir *Dashboards → Airflow GitOps — dev & prod* et montrer :
   - la durée des DagRuns, et la courbe « Durée vs SLA » ;
   - **Alertes SLA actives = 1** après `sla_demo` ;
   - les échecs de tâches. Pour en provoquer un : déclencher `nyc_taxi_ingest` avec un mois hors de la plage de données, ou couper Postgres quelques secondes avec `kubectl -n airflow-dev scale sts airflow-postgres --replicas=0`, puis remettre `--replicas=1`.

## 6. Bonus GitOps : self-heal

```powershell
kubectl -n airflow-dev scale deploy airflow-scheduler --replicas=0
```

Argo CD détecte la différence avec Git et remet `replicas: 1` en quelques secondes (`selfHeal: true`). C'est la preuve que Git est la seule source de vérité.

## 7. Comparaison Dagster

```bash
cd dagster_pipeline
pip install -e ".[test]"
set WAREHOUSE_URI=postgresql://airflow:<mdp>@localhost:5433/warehouse
# dans un autre terminal : kubectl -n airflow-dev port-forward svc/airflow-postgres 5433:5432
dagster dev                # http://localhost:3000 (couper le port-forward Grafana avant)
```

Montrer le graphe d'assets (raw/green_trips → staging → marts), matérialiser la partition `2024-01-01`, puis le résultat de l'asset check. Enchaîner ensuite sur le tableau de [COMPARISON.md](COMPARISON.md).
