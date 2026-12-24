# BusCare Casa : maintenance prédictive d'une flotte de bus

Imane Elouali (ingestion, lakehouse, qualité), Sanaa Kasstas (analytics, ML),
Amira Rmaili (orchestration, visualisation, gouvernance). EMSI, Processus décisionnel Big Data.

**Question** : un bus aura-t-il une panne du circuit d'air comprimé dans les 48 h ?
Les données des bus sont **simulées** (`simulator/model.py`).

## Architecture Kappa en médaillon
```mermaid
flowchart LR
  S[Simulateur] --> K[(Kafka)]
  P[(PostgreSQL maintenance)] -->|Debezium CDC| K
  K --> B[Bronze] --> V[Silver + Great Expectations] --> G[Gold]
  G --> ML[Spark MLlib + MLflow] --> G
  G --> PG[(PostgreSQL gold)] --> GF[Grafana] & SS[Superset]
  A[Airflow] -.orchestre.-> B & ML
```
Bronze, Silver et Gold sont des tables Delta sur MinIO.

## Démarrage
Prérequis : Docker Desktop avec 8 Go de mémoire au minimum, et une connexion Internet au premier build.

Linux / macOS / Git Bash :
```bash
cp .env.example .env                      # puis changer PSEUDO_SALT
docker compose build connect-init
docker compose up -d                      # socle
docker compose --profile ml up -d         # Airflow + MLflow
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Windows (PowerShell) :
```powershell
Copy-Item .env.example .env               # puis changer PSEUDO_SALT
docker compose build connect-init
docker compose up -d
docker compose --profile ml up -d
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

1. Airflow (http://localhost:8080, utilisateur `admin`) : activer et lancer `buscare_chaine_complete`.
   La tâche `historique` génère 60 jours de données, puis la chaîne va jusqu'à la publication.
2. Temps réel : `docker compose --profile live up -d`, puis Grafana http://localhost:3000 (admin / admin).
   Le simulateur n'émet qu'entre 05:00 et 23:00 UTC (heures de service).
3. Superset : `docker compose --profile bi up -d --build`, attendre environ 2 minutes, puis
   `docker compose exec superset python /app/buscare/setup_dashboard.py` (http://localhost:8088).
4. MLflow : http://localhost:5000. MinIO : http://localhost:9001.

Sur une machine de 8 Go, ne pas lancer tous les profils à la fois.

**Conflits de ports.** Si un port est déjà utilisé sur votre machine, changez le premier chiffre
dans `docker-compose.yml` (par exemple `8081:8080` pour Airflow, `3001:3000` pour Grafana) et
utilisez le nouveau port dans l'URL. C'est ce qui a été fait lors du test sous Windows
(Airflow sur 8081, Grafana sur 3001).

## Démonstration du rejeu Kappa
```bash
docker compose --profile live stop stream
docker compose run --rm -e PIPELINE_VERSION=v2 -e WINDOW_SHORT_H=3 --entrypoint /opt/venv/bin/python connect-init -m pipeline.stream --once
docker compose run --rm --entrypoint /opt/venv/bin/python connect-init -m pipeline.replay_compare v1 v2
```
v2 relit Kafka depuis le début dans de nouvelles tables ; v1 et PostgreSQL ne changent pas.
Limite : le rejeu ne remonte pas au-delà de la rétention Kafka (30 jours).

## MetroPT-3 (données réelles)
Placer le CSV dans `data/MetroPT3.csv` ([UCI](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset), CC BY 4.0), puis :
```bash
docker compose run --rm --entrypoint /opt/venv/bin/python connect-init -m ml.metropt_eval data/MetroPT3.csv
docker compose run --rm --entrypoint /opt/venv/bin/python connect-init -m simulator.metropt_replay data/MetroPT3.csv
```

## Résultats sur données simulées (100 bus, 60 jours, sans Docker)
648 707 messages bruts, 642 138 lignes Silver, 3 224 rejets en quarantaine, 231 pannes simulées.
Découpage chronologique ; 49 pannes dans la période de test.

| Test | Précision | Rappel | F1 | AUC-PR | Pannes détectées | Anticipation moyenne |
| --- | --- | --- | --- | --- | --- | --- |
| GBT (retenu sur validation) | 0,87 | 0,65 | 0,75 | 0,80 | 90 % | 35 h |
| Random Forest | 0,87 | 0,66 | 0,75 | 0,81 | 90 % | 35 h |
| Seuil fixe sur la pression | 0,73 | 0,67 | 0,70 | - | - | - |

Précision et rappel sont comptés par heure et par bus. Ces chiffres dépendent des hypothèses du
simulateur : ils montrent que la chaîne fonctionne, pas la performance sur de vrais bus.

Reproduire : `pip install -r docker/requirements.txt pytest` (Python 3.11, Java 17),
puis `pytest tests` et `python -m tests.run_local 100 60`.

## État de vérification
| Élément | État |
| --- | --- |
| Simulation, qualité, features, labels, cube, KPI, MLlib | exécuté (hors Docker) |
| Schéma PostgreSQL, droits `bi_reader`, insertion des pannes | exécuté |
| Fichier docker-compose | syntaxe validée, démarré sous Windows avec Docker Desktop |
| Build de l'image, PostgreSQL, Kafka, MinIO, MLflow, Airflow | exécuté (conteneurs démarrés, interface Airflow accessible) |
| DAG `buscare_chaine_complete` | lancé depuis Airflow ; résultat : **À COMPLÉTER (voir ci-dessous)** |
| Debezium, streaming temps réel, Grafana, Superset | non testé |
| Évaluation MetroPT-3 | code essayé sur un faux CSV, pas sur les vraies données |
| OpenMetadata | fichier d'ingestion fourni, à installer et tester |

## Gouvernance
Voir `governance/catalogue.md`.