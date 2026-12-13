"""Génère platform/monitoring/dashboards/airflow.json (tableau de bord Grafana).
Usage : python scripts/make_grafana_dashboard.py
"""
import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "${datasource}"}
NS = 'namespace=~"$namespace"'


def panel(pid, title, exprs, x, y, w=12, h=8, kind="timeseries", unit="short", legend="{{namespace}} {{dag_id}}"):
    return {
        "id": pid, "type": kind, "title": title, "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}} if kind == "timeseries" else {},
        "targets": [
            {"refId": chr(65 + i), "datasource": DS, "expr": e, "legendFormat": legend}
            for i, e in enumerate(exprs)
        ],
    }


panels = [
    panel(1, "Scheduler vivant (heartbeats/min)",
          [f"sum by (namespace) (rate(airflow_scheduler_heartbeat{{{NS}}}[5m])) * 60"],
          0, 0, w=6, kind="stat", legend="{{namespace}}"),
    panel(2, "Alertes SLA actives",
          [f'count(ALERTS{{alertname="AirflowDagRunSlaMiss",alertstate="firing",{NS}}}) or vector(0)'],
          6, 0, w=6, kind="stat", legend="SLA miss"),
    panel(3, "Tâches en échec (1 h)",
          [f"sum(increase(airflow_ti_failures{{{NS}}}[1h])) or vector(0)"],
          12, 0, w=6, kind="stat", legend="échecs"),
    panel(4, "Tâches en cours / en file",
          [f"sum by (namespace) (airflow_executor_running_tasks{{{NS}}})",
           f"sum by (namespace) (airflow_executor_queued_tasks{{{NS}}})"],
          18, 0, w=6, kind="stat", legend="{{namespace}}"),
    panel(5, "Durée des DagRuns réussis (p50 / p99)",
          [f'airflow_dagrun_duration{{quantile="0.5",{NS}}}',
           f'airflow_dagrun_duration{{quantile="0.99",{NS}}}'],
          0, 8, unit="s"),
    panel(6, "Durée vs SLA",
          [f'max by (namespace, dag_id) (airflow_dagrun_duration{{quantile="0.99",{NS}}})',
           "airflow:dag_sla_seconds"],
          12, 8, unit="s"),
    panel(7, "Échecs de tâches par 15 min",
          [f"sum by (namespace) (increase(airflow_ti_failures{{{NS}}}[15m]))"],
          0, 16, legend="{{namespace}}"),
    panel(8, "DagRuns en échec (cumul)",
          [f"sum by (namespace, dag_id) (airflow_dagrun_failed_count{{{NS}}})"],
          12, 16),
    panel(9, "Durée des tâches (p50)",
          [f'airflow_task_duration{{quantile="0.5",{NS}}}'],
          0, 24, w=24, unit="s", legend="{{namespace}} {{dag_id}}.{{task_id}}"),
]

dashboard = {
    "uid": "airflow-gitops",
    "title": "Airflow GitOps — dev & prod",
    "tags": ["airflow", "gitops"],
    "timezone": "browser",
    "schemaVersion": 39,
    "refresh": "30s",
    "time": {"from": "now-6h", "to": "now"},
    "templating": {"list": [
        {"name": "datasource", "type": "datasource", "query": "prometheus", "current": {}},
        {"name": "namespace", "type": "query", "datasource": DS, "includeAll": True, "multi": True,
         "query": {"query": "label_values(airflow_scheduler_heartbeat, namespace)", "refId": "ns"},
         "refresh": 2, "current": {"text": "All", "value": "$__all"}},
    ]},
    "panels": panels,
}
out = Path(__file__).resolve().parents[1] / "platform" / "monitoring" / "dashboards" / "airflow.json"
out.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
print(f"écrit {out}")
