"""Crée la base, les jeux de données, les graphiques et le tableau de bord métier via l'API.

  docker compose exec superset python /app/buscare/setup_dashboard.py
"""
import json

import requests

BASE = "http://localhost:8088/api/v1"
s = requests.Session()
token = s.post(f"{BASE}/security/login", json={"username": "admin", "password": "admin", "provider": "db"},
               timeout=30).json()["access_token"]
s.headers["Authorization"] = f"Bearer {token}"
s.headers["X-CSRFToken"] = s.get(f"{BASE}/security/csrf_token/", timeout=30).json()["result"]
s.headers["Referer"] = BASE


def post(endpoint, body):
    r = s.post(f"{BASE}/{endpoint}/", json=body, timeout=60)
    if not r.ok:
        raise SystemExit(f"{endpoint}: {r.status_code} {r.text}")
    return r.json()["id"]


def metric(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


db = post("database", {"database_name": "BusCare Gold",
                       "sqlalchemy_uri": "postgresql://bi_reader:bi_reader@postgres:5432/buscare"})
datasets = {t: post("dataset", {"database": db, "schema": "gold", "table_name": t})
            for t in ("kpis", "cube", "to_inspect")}
dashboard = post("dashboard", {"dashboard_title": "BusCare - pilotage de la flotte", "published": True})


def chart(name, table, viz, params):
    ds = datasets[table]
    params.update(viz_type=viz, datasource=f"{ds}__table", row_limit=1000)
    post("chart", {"slice_name": name, "viz_type": viz, "datasource_id": ds, "datasource_type": "table",
                   "params": json.dumps(params), "dashboards": [dashboard]})


for title, sql in [("Disponibilité de la flotte", "AVG(disponibilite)"), ("Pannes par jour", "SUM(pannes)"),
                   ("Coût correctif (MAD)", "SUM(cout_correctif)")]:
    chart(title, "kpis", "echarts_timeseries_line", {"x_axis": "jour", "metrics": [metric(sql, title)]})
chart("Pannes par modèle", "cube", "table",
      {"query_mode": "aggregate", "groupby": ["modele"], "metrics": [metric("SUM(pannes)", "pannes")],
       "adhoc_filters": [{"expressionType": "SQL", "clause": "WHERE",
                          "sqlExpression": "modele IS NOT NULL AND jour IS NULL"}]})
chart("Bus à inspecter", "to_inspect", "table",
      {"query_mode": "raw", "all_columns": ["bus_id", "hour", "probability"]})
print("tableau de bord créé : http://localhost:8088/superset/dashboard/%s/" % dashboard)
