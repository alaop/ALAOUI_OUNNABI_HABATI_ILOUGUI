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
## Pour M2 : Sensors Airflow (table `stream_progress`)

Le consumer met à jour une ligne `consumer_name = 'phase1-consumer'` :
- `last_event_ts` : timestamp du dernier message traité (avance seulement)
- `last_heartbeat` : mis à jour après chaque lot, et toutes les 15 s même sans message
- `messages_processed` : total cumulé

**Fin du traitement streaming d'une période** (le consumer est vivant et a dépassé la fin de l'intervalle) :
```python
from airflow.providers.common.sql.sensors.sql import SqlSensor

attendre_fin_streaming = SqlSensor(
    task_id="attendre_fin_streaming",
    conn_id="postgres_air_quality",
    sql="""
        SELECT COUNT(*) FROM stream_progress
        WHERE consumer_name = 'phase1-consumer'
          AND last_event_ts >= '{{ data_interval_end }}'
          AND last_heartbeat > NOW() - INTERVAL '2 minutes'
    """,
    poke_interval=60, timeout=3600, mode="reschedule",
)
```

**Disponibilité de nouvelles données** pour l'intervalle :
```sql
SELECT COUNT(*) FROM processed_measurements
WHERE event_ts >= '{{ data_interval_start }}' AND event_ts < '{{ data_interval_end }}'
```

Connexion Airflow → PostgreSQL : base `air_quality`, utilisateur `aq_user` (voir `.env.example`).
Hôte `postgres:5432` si Airflow est dans le même `docker-compose.yml`, sinon `host.docker.internal:5432`.

## Pour M4 : métriques DataOps (table `pipeline_metrics`)

Une ligne par minute pour `pipeline = 'streaming_consumer'` : `nb_messages`, `nb_invalid`, `nb_anomalies`,
`avg_latency_ms` et `p95_latency_ms` (latence capteur → consumer). Mesuré en streaming : ~550 ms en moyenne, p95 ~890 ms.

## Pour M2 : batch quotidien (`streaming/daily_batch.py`)

Agrège une journée UTC de `processed_measurements` (mesures valides) dans `daily_aggregates`
(moyenne, min, max, nb de mesures et nb d'anomalies par capteur et par métrique).
**Idempotent** : on peut relancer la même journée (DAG de backfill) sans créer de doublons.
Chaque exécution ajoute une ligne `pipeline = 'daily_batch'` dans `pipeline_metrics` (`duration_ms`, `status`).

Dans un DAG :
```python
from airflow.operators.bash import BashOperator

batch_quotidien = BashOperator(
    task_id="batch_quotidien",
    bash_command="python /opt/project/streaming/daily_batch.py --date {{ ds }}",
)
```
ou, si le dossier `streaming/` est dans le `PYTHONPATH` d'Airflow :
```python
from daily_batch import run_daily_aggregation
PythonOperator(task_id="batch_quotidien", python_callable=run_daily_aggregation, op_args=["{{ ds }}"])
```
Variables d'environnement lues : `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`.
Backfill en ligne de commande : `python streaming/daily_batch.py --start 2026-12-01 --end 2026-12-10`.
