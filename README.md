# DriveSafe Insure

Plateforme décisionnelle Big Data d'assurance automobile connectée (**Architecture Kappa** & **Lakehouse Médaillon**), exécutable en local via Docker Compose.

**Binôme :** Rihab Assouli & Reyane Chamseddine — EMSI

---

## Architecture

```text
Simulateur Python ──▶ Kafka (telematics_events) ──┐
                                                  ├──▶ Spark Streaming ──▶ Bronze / Silver (RGPD) / Gold (Delta Lake sur MinIO)
PostgreSQL 15 ──────▶ Debezium CDC (4 tables) ────┘          │                       │
                                                             ▼                       ├──▶ Spark MLlib + MLflow (Scoring risque)
                                                     Great Expectations              ├──▶ PostgreSQL (analytics) ──▶ Apache Superset
                                                     & Grafana (Temps réel)          └──▶ Apache Airflow (Orchestration & VACUUM)
```

---

## Structure du dépôt

- `ingestion/` : simulateur télématique Kafka (`simulator.py`) et connecteur Debezium (`debezium-config.json`)
- `postgres/` : schéma opérationnel initial (`init.sql`)
- `quality/` : contrôles qualité Great Expectations (`gx_checks.py`)
- `spark/` : jobs Bronze, Silver (hachage SHA-256 RGPD), Gold, MLlib/MLflow, rejeu Kappa (`kappa_replay.py`), purge Delta (`delta_vacuum.py`) et export BI (`export_gold_to_postgres.py`)
- `airflow/` : DAG d'orchestration de bout en bout (`drivesafe_medallion_ml_pipeline`)
- `superset/` : Dockerfile et export du dashboard métier (`dashboard_export_20261226T160347.zip`)
- `monitoring/` & `grafana/` : collecteur temps réel Kafka → PostgreSQL et dashboard Grafana auto-provisionné
- `governance/` : catalogue de métadonnées et conformité RGPD (`CATALOGUE_RGPD.md`, `metadata_catalog.json`)

---

## Démarrage rapide

### 1. Lancer la stack Docker

```bash
docker compose up -d --build
```

### 2. Lancer le simulateur télématique (temps réel)

```bash
python ingestion/simulator.py
```

Le flux et les alertes (excès de vitesse > 130 km/h, freinages critiques, rejets qualité) s'affichent en direct sur **Grafana**.

### 3. Exécuter le pipeline complet

Ouvrir **Apache Airflow** (`[http://127.0.0.1:8080](http://127.0.0.1:8080)`), activer le DAG `drivesafe_medallion_ml_pipeline` et cliquer sur **Trigger DAG** (`Bronze → Silver RGPD → Gold → MLlib/MLflow → Export PostgreSQL → Delta VACUUM`).

### 4. Démonstration Rejeu Kappa & Purge Delta (optionnel)

```bash
# Rejeu Kafka avec nouveau seuil de freinage brusque (-3.5 m/s² au lieu de -4.5 m/s²)
docker exec -it drivesafe-spark /opt/spark/bin/spark-submit \
  --master local[2] --driver-memory 768m --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/kappa_replay.py --threshold -3.5

# Purge immédiate Delta Lake (mode démo)
docker exec -it drivesafe-spark /opt/spark/bin/spark-submit \
  --master local[2] --driver-memory 768m --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/delta_vacuum.py --retention-hours 0
```

---

## Interfaces & Accès

| Service | URL | Identifiants |
| :--- | :--- | :--- |
| **Grafana** (Monitoring temps réel) | `[http://127.0.0.1:3000](http://127.0.0.1:3000)` | `admin` / `admin` |
| **MLflow** (Suivi modèles MLlib) | `[http://127.0.0.1:5000](http://127.0.0.1:5000)` | — |
| **Apache Airflow** (Orchestration) | `[http://127.0.0.1:8080](http://127.0.0.1:8080)` | `admin` / `admin` |
| **Apache Superset** (BI Métier) | `[http://127.0.0.1:8088](http://127.0.0.1:8088)` | `admin` / `admin` |
| **Debezium Connect** (API CDC) | `[http://127.0.0.1:8083](http://127.0.0.1:8083)` | — |
| **PostgreSQL** (Opérationnel & Analytics) | `localhost:5433` (`drivesafe_db`) | `drivesafe` / `drivesafe_pwd` |

> **Dashboard Superset :** importer `superset/dashboard_export_20261226T160347.zip` depuis **Dashboards → Import** (mot de passe DB : `drivesafe_pwd`).

---

## Gouvernance & RGPD

- **Pseudonymisation (Silver) :** hachage SHA-256 salé des identifiants directs (`nom`, `immatriculation`, `contract_id`).
- **Minimisation (Gold) :** agrégation par ville, zone et tranche d'âge sans coordonnées GPS fines.
- **Rétention & Catalogue :** purge via `delta_vacuum.py` et documentation complète dans [`governance/CATALOGUE_RGPD.md`](governance/CATALOGUE_RGPD.md).
