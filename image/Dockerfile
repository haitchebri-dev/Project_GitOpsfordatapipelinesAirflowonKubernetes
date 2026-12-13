# Image Airflow du projet : Airflow 3.2.2 + provider Git (DAG bundles) + dbt.
# Construite par scripts/bootstrap.* puis importée dans le cluster k3d.
# Toute modification -> nouveau tag (ex. 3.2.2-2) -> mise à jour de
# overlays/<env>/airflow-values.yaml -> Argo CD déploie.
FROM apache/airflow:3.2.2-python3.12

USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"

# dbt dans un venv séparé (évite les conflits de dépendances avec Airflow)
RUN python -m venv /opt/airflow/dbt-venv \
 && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core==1.10.*" "dbt-postgres==1.10.*"

ENV DBT_BIN=/opt/airflow/dbt-venv/bin/dbt \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false
