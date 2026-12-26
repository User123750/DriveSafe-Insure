# Catalogue de Métadonnées & Conformité RGPD — DriveSafe Insure

## 1. Lignage des Données (Data Lineage)

```text
[Simulateur Python] ──▶ Kafka (telematics_events) ──┐
                                                    ├──▶ Bronze (Delta/MinIO) ──▶ Great Expectations
[PostgreSQL 15] ──────▶ Debezium CDC (4 topics) ────┘          │
                                                               ▼
                                                    Silver (Delta/MinIO)
                                             [Décodage CDC · Dédup · SHA-256]
                                                    ├──▶ quarantine_telematics ──▶ Grafana
                                                    └──▶ telematics_enriched
                                                               │
                                                               ▼
                                                     Gold (Delta/MinIO)
                                        ┌──────────────────────┼──────────────────────┐
                                        ▼                      ▼                      ▼
                                 analytics_cube          trip_features         driver_features
                                        │                      │                      │
                                        │                      ▼                      ▼
                                        │             Spark MLlib + MLflow ──▶ driver_risk_scores
                                        └──────────────────────┬──────────────────────┘
                                                               ▼
                                                    PostgreSQL (analytics)
                                                               │
                                                               ▼
                                                        Apache Superset