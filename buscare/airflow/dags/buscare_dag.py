"""Orchestration de la chaîne : CDC -> données -> Silver/Gold -> qualité -> ML -> publication."""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

RUN = "cd /opt/buscare && /opt/venv/bin/python -m "

BACKFILL = """cd /opt/buscare && /opt/venv/bin/python - <<'PY'
import subprocess, sys
from simulator.simulator import connect_db
db = connect_db()
with db.cursor() as cur:
    cur.execute("SELECT count(*) FROM pannes")
    empty = cur.fetchone()[0] == 0
if empty:
    subprocess.run([sys.executable, "-m", "simulator.simulator", "backfill", "--days", "60"], check=True)
else:
    print("historique déjà présent")
PY"""

# Si le service `stream` tourne, il alimente déjà Gold : ne pas lancer un second écrivain.
INGEST = """cd /opt/buscare && /opt/venv/bin/python - <<'PY'
import subprocess, sys
from simulator.simulator import connect_db
db = connect_db()
with db.cursor() as cur:
    cur.execute("SELECT count(*) FROM gold.heartbeat WHERE at > (now() AT TIME ZONE 'UTC') - interval '3 minutes'")
    running = cur.fetchone()[0] > 0
if running:
    print("flux continu actif")
else:
    subprocess.run([sys.executable, "-m", "pipeline.stream", "--once"], check=True)
PY"""

with DAG("buscare_chaine_complete", start_date=datetime(2026, 12, 1), schedule="@daily",
         catchup=False, max_active_runs=1) as dag:
    steps = [
        BashOperator(task_id="connecteur_cdc", bash_command=RUN + "pipeline.register_connector"),
        BashOperator(task_id="historique", bash_command=BACKFILL),
        BashOperator(task_id="bronze_silver_gold", bash_command=INGEST),
        BashOperator(task_id="qualite", bash_command=RUN + "pipeline.quality_gate"),
        BashOperator(task_id="entrainement_mlflow", bash_command=RUN + "ml.train"),
        BashOperator(task_id="cube_et_indicateurs", bash_command=RUN + "pipeline.publish"),
    ]
    for before, after in zip(steps, steps[1:]):
        before >> after
