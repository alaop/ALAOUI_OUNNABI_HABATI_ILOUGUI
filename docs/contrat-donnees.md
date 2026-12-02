# Contrat de données — Phase 1

## Topics Kafka
| Topic | Producteur | Contenu |
|---|---|---|
| `raw_data` | simulateur | mesure brute d'un capteur |
| `processed_data` | consumer | mesure validée + moyennes 1h |
| `anomalies` | consumer | anomalie détectée |

- Clé des messages : `sensor_id` · 3 partitions par topic
- Depuis le PC : `localhost:9092` · Depuis un conteneur : `kafka:29092`

## Format `raw_data`
```json
{
  "sensor_id": "CAP_001",
  "timestamp": "2026-12-02T14:30:00Z",
  "location": {"lat": 30.4410, "lon": -9.6560},
  "measurements": {
    "pm2_5": 12.5, "pm10": 25.3, "no2": 40.2,
    "o3": 80.1, "temperature": 22.5, "humidity": 65
  },
  "status": "active"
}
```

## Tables PostgreSQL (base `air_quality`)
| Table | Écrite par | Utilisée par |
|---|---|---|
| `sensors` | init SQL | M3 (clustering), M4 |
| `raw_measurements` | consumer | M4 (lignée) |
| `processed_measurements` | consumer | M3 (entraînement), M4 |
| `anomalies` | consumer | M4 (dashboard) |
| `ground_truth_anomalies` | simulateur | M3 (labels) |
| `daily_aggregates` | batch quotidien | M2 (DAG), M4 |
| `stream_progress` | consumer | M2 (Sensors Airflow) |
| `pipeline_metrics` | consumer, batch | M4 (dashboard DataOps) |

Schéma complet : `sql/01_schema.sql`