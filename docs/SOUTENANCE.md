# Questions probables à la soutenance, avec réponses

**1. C'est quoi le GitOps ?**
Git est la seule source de vérité. Un agent dans le cluster (Argo CD) **tire** l'état voulu depuis Git et l'applique en continu (mode *pull*). Personne ne fait `kubectl apply` ou `helm install` à la main, sauf le bootstrap d'Argo CD lui-même. Toute modification est un commit relu.

**2. Pourquoi Argo CD plutôt que `helm install` lancé par la CI (mode push) ?**
- La CI n'a pas besoin des identifiants du cluster.
- La dérive est corrigée automatiquement (*self-heal*, démo §6).
- On voit l'état de synchronisation en continu.
- Le rollback se fait par un simple `git revert`.

**3. C'est quoi l'app-of-apps ?**
Une Application Argo CD dont le contenu est… d'autres Applications (`argocd/apps/`). On n'applique qu'un seul fichier à la main, et les *sync-waves* imposent l'ordre : opérateur de secrets, magasin de secrets, monitoring, puis Airflow.

**4. Pourquoi KubernetesExecutor ?**
Chaque tâche tourne dans un pod isolé, avec ses propres ressources, créé à la demande et détruit ensuite. Il n'y a pas de workers permanents ni de Redis/Celery, donc pas de coût au repos. Les inconvénients : environ 5 à 15 s de démarrage par tâche, et pas de partage de fichiers entre tâches. C'est pour ça que nos données transitent par Postgres.

**5. C'est quoi un DAG bundle ? Pourquoi GitDagBundle plutôt que git-sync ?**
C'est une nouveauté d'Airflow 3 : une source de DAGs versionnée. Avec GitDagBundle, chaque DagRun enregistre le commit qu'il utilise, et les workers exécutent exactement ce commit. Avec git-sync, les fichiers sont juste copiés sur disque : pas de version, et un run peut changer de code en cours d'exécution.

**6. Comment sont séparés dev et prod ?**
Deux namespaces, deux Applications Argo CD, deux bases Postgres, deux jeux de secrets. Dev suit la branche `develop`, prod suit `main`. La promotion se fait par une PR `develop` → `main`, protégée par la CI.

**7. Où sont les secrets ? Il y en a dans Git ?**
Non. Git ne contient que des *références* (ExternalSecret → clé `airflow-dev`). Les valeurs sont dans le magasin de secrets : localement le namespace `secret-store`, en entreprise ce serait Vault ou AWS Secrets Manager. External Secrets Operator crée le Secret Kubernetes. Pour changer de fournisseur, on ne modifie que le ClusterSecretStore.

**8. Qu'est-ce que la CI vérifie exactement ?**
- `dag-tests` : imports, cycles, tags obligatoires, owner, retries, tests unitaires, puis un **dry run** (`dag.test()` du vrai DAG sur un fichier d'exemple) et `dbt build` sur Postgres.
- `manifests` : `kustomize build` et `helm template` validés par kubeconform.
- `image` : construction de l'image Docker.
- `dagster-tests`.

**9. Comment prouvez-vous que la porte de CI marche vraiment ?**
Le test `test_gate_detects_broken_dags` charge `ci/broken_dags/` et vérifie que l'erreur d'import et le cycle sont détectés. Et la démo §2 montre une vraie PR bloquée.

**10. Pourquoi des SLA dans Prometheus et pas dans Airflow ?**
Airflow 3 a supprimé `sla_miss_callback` et les SLA d'Airflow 2. Nous définissons donc un seuil par DAG (`airflow:dag_sla_seconds`) et une alerte qui compare la durée p99 des DagRuns à ce seuil. Airflow 3.1 propose aussi les *Deadline Alerts*, une évolution possible.

**11. Que se passe-t-il si un fichier de données est mauvais ?**
La tâche `validate` lève `DataQualityError` (seuils : tarifs négatifs ≤ 5 %, au moins 98 % des courses dans le mois, pas de date nulle). `publish` ne s'exécute pas, `raw.green_trips` n'est pas modifiée et dbt n'est pas déclenché. C'est testé dans `test_bad_month_is_rejected_and_not_published`.

**12. Le pipeline est-il idempotent ?**
Oui. `publish` supprime la partition du mois puis la réinsère, dans une seule transaction. Le test lance deux fois le même mois et vérifie qu'il y a toujours 500 lignes.

**13. Pourquoi Airflow plutôt que Dagster au final ?**
Voir COMPARISON.md. Dagster est meilleur pour écrire et tester un pipeline centré sur les données et dbt. Airflow est meilleur pour le GitOps (DAG bundles sans reconstruire d'image), pour les métriques (StatsD/Prometheus) et pour l'écosystème.

**14. Limites et améliorations ?**
- Registre d'images au lieu de `k3d image import`.
- Argo CD autogéré.
- Logs distants (MinIO ou S3) pour un cluster multi-nœuds.
- Autoscaling KEDA (bonus du sujet ; peu utile avec KubernetesExecutor, qui crée déjà un pod par tâche).
- Remote execution d'Airflow 3 (bonus du sujet).

**15. Pourquoi votre propre Postgres et pas celui du chart ?**
Le Postgres du chart utilise des images Bitnami, désormais en mode « legacy ». Le nôtre utilise l'image officielle `postgres:16`, avec son mot de passe venant d'External Secrets, et il héberge aussi la base `warehouse` du pipeline.
