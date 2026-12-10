"""
Consumer streaming (Phase 1 - KAN-12, KAN-13, KAN-14).

- Lit le topic Kafka `raw_data`
- Valide chaque mesure (types, plages physiques, cohérence PM, timestamp)
- Calcule les moyennes glissantes sur 1h par capteur
- Écrit dans `raw_measurements` et `processed_measurements`
- Publie les mesures traitées sur le topic `processed_data`
- Détecte les anomalies (anomaly_rules.py) : table `anomalies` + topic `anomalies`

Usage :
    python streaming/consumer.py
"""
import argparse
import json
import logging
import os
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
from confluent_kafka import Consumer, KafkaError, Producer
from dotenv import load_dotenv
from psycopg2.extras import Json, execute_values

from anomaly_rules import AnomalyDetector

# ---------- Configuration ----------
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_IN = "raw_data"
TOPIC_OUT = "processed_data"
TOPIC_ANOMALIES = "anomalies"
GROUP_ID = "phase1-consumer"
PG_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "air_quality"),
    "user": os.getenv("POSTGRES_USER", "aq_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "aq_password"),
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("consumer")

METRICS = ["pm2_5", "pm10", "no2", "o3", "temperature", "humidity"]
RANGES = {                      # plages physiquement possibles
    "pm2_5": (0, 1000), "pm10": (0, 1000), "no2": (0, 1000), "o3": (0, 1000),
    "temperature": (-40, 60), "humidity": (0, 100),
}
AVG_METRICS = ["pm2_5", "pm10", "no2"]
WINDOW = timedelta(hours=1)
LATENCY_MAX_AGE = timedelta(minutes=10)   # au-delà : message historique (backfill), exclu de la latence


# ---------- Validation ----------
def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def validate(msg: dict, known_sensors: set, now: datetime):
    """Retourne (timestamp, valeurs, liste d'erreurs). timestamp = None si inutilisable."""
    errors = []
    if msg.get("sensor_id") not in known_sensors:
        errors.append("capteur_inconnu")

    try:
        ts = parse_ts(msg["timestamp"])
    except (KeyError, TypeError, ValueError):
        return None, None, ["timestamp_invalide"]
    if ts > now + timedelta(seconds=60):
        errors.append("timestamp_futur")

    m = msg.get("measurements") or {}
    values = {}
    for k in METRICS:
        v = m.get(k)
        if v is None:
            errors.append(f"valeur_manquante:{k}")
            values[k] = None
        elif not isinstance(v, (int, float)):
            errors.append(f"type_invalide:{k}")
            values[k] = None
        else:
            lo, hi = RANGES[k]
            if not lo <= v <= hi:
                errors.append(f"hors_plage:{k}")
            values[k] = float(v)

    if values.get("pm2_5") is not None and values.get("pm10") is not None and values["pm2_5"] > values["pm10"]:
        errors.append("incoherence_pm")

    return ts, values, errors


# ---------- Moyennes glissantes ----------
class RollingWindow:
    """Garde les mesures valides de la dernière heure pour chaque capteur."""

    def __init__(self):
        self.data = defaultdict(deque)

    def add(self, sensor_id: str, ts: datetime, values: dict):
        q = self.data[sensor_id]
        q.append((ts, values))
        while q and q[0][0] < ts - WINDOW:
            q.popleft()

    def means(self, sensor_id: str) -> dict:
        q = self.data[sensor_id]
        result = {}
        for k in AVG_METRICS:
            vals = [v[k] for _, v in q if v.get(k) is not None]
            result[k] = round(sum(vals) / len(vals), 2) if vals else None
        return result


# ---------- PostgreSQL ----------
def load_sensors(conn) -> set:
    with conn.cursor() as cur:
        cur.execute("SELECT sensor_id FROM sensors")
        return {r[0] for r in cur.fetchall()}


INSERT_RAW = "INSERT INTO raw_measurements (sensor_id, event_ts, payload, ingested_at) VALUES %s"
INSERT_PROCESSED = """
    INSERT INTO processed_measurements (
        sensor_id, event_ts, pm2_5, pm10, no2, o3, temperature, humidity, status,
        is_valid, validation_errors, pm2_5_avg_1h, pm10_avg_1h, no2_avg_1h, is_anomaly, ingested_at
    ) VALUES %s
    ON CONFLICT (sensor_id, event_ts) DO NOTHING
"""
INSERT_ANOMALIES = """
    INSERT INTO anomalies (sensor_id, event_ts, category, anomaly_type, metric, value, threshold, severity)
    VALUES %s
"""

UPSERT_PROGRESS = """
    INSERT INTO stream_progress (consumer_name, last_event_ts, last_heartbeat, messages_processed)
    VALUES (%s, %s, %s, %s)
    ON CONFLICT (consumer_name) DO UPDATE SET
        last_event_ts      = GREATEST(stream_progress.last_event_ts, EXCLUDED.last_event_ts),
        last_heartbeat     = EXCLUDED.last_heartbeat,
        messages_processed = stream_progress.messages_processed + EXCLUDED.messages_processed
"""
INSERT_METRICS = """
    INSERT INTO pipeline_metrics (pipeline, window_start, window_end, nb_messages, nb_invalid,
                                  nb_anomalies, avg_latency_ms, p95_latency_ms, status)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
"""
HEARTBEAT_PERIOD = timedelta(seconds=15)   # heartbeat même sans messages
METRICS_PERIOD = timedelta(seconds=60)     # une ligne pipeline_metrics par minute


class MetricsWindow:
    """Accumule les métriques DataOps et les écrit dans pipeline_metrics toutes les 60 s."""

    def __init__(self, start: datetime):
        self.reset(start)

    def reset(self, start: datetime):
        self.start = start
        self.nb = self.invalid = self.anomalies = 0
        self.latencies = []

    def add(self, nb: int, invalid: int, latencies: list, anomalies: int = 0):
        self.nb += nb
        self.invalid += invalid
        self.anomalies += anomalies
        self.latencies.extend(latencies)

    def flush_if_due(self, cur, now: datetime):
        if now - self.start < METRICS_PERIOD:
            return
        if self.nb > 0:
            lat = sorted(self.latencies)
            avg = round(sum(lat) / len(lat), 1) if lat else None
            p95 = round(lat[int(0.95 * (len(lat) - 1))], 1) if lat else None
            cur.execute(INSERT_METRICS, ("streaming_consumer", self.start, now, self.nb,
                                         self.invalid, self.anomalies, avg, p95, "success"))
            log.info("Métriques : %d msg/min, latence moy %.0f ms, p95 %.0f ms",
                     self.nb, avg or 0, p95 or 0)
        self.reset(now)


# ---------- Boucle principale ----------
def main():
    parser = argparse.ArgumentParser(description="Consumer streaming Phase 1")
    parser.add_argument("--batch", type=int, default=500, help="nombre max de messages par lot")
    args = parser.parse_args()

    conn = psycopg2.connect(**PG_CONFIG)
    known_sensors = load_sensors(conn)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",   # relit depuis le début la première fois
        "enable.auto.commit": False,       # on valide l'offset après l'écriture en base
    })
    consumer.subscribe([TOPIC_IN])
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "client.id": "phase1-consumer"})
    window = RollingWindow()
    detector = AnomalyDetector()

    log.info("Consumer démarré : %s -> PostgreSQL + %s (%d capteurs connus)", TOPIC_IN, TOPIC_OUT, len(known_sensors))
    total = total_invalid = total_anomalies = 0
    last_heartbeat = datetime.now(timezone.utc)
    metrics = MetricsWindow(last_heartbeat)

    try:
        while True:
            msgs = consumer.consume(num_messages=args.batch, timeout=1.0)
            now = datetime.now(timezone.utc)

            # Pas de message : heartbeat périodique pour signaler que le consumer est vivant
            if not msgs:
                if now - last_heartbeat >= HEARTBEAT_PERIOD:
                    with conn:
                        with conn.cursor() as cur:
                            cur.execute(UPSERT_PROGRESS, (GROUP_ID, None, now, 0))
                            metrics.flush_if_due(cur, now)
                    last_heartbeat = now
                continue

            raw_rows, proc_rows, out_records, latencies = [], [], [], []
            anomaly_rows, anomaly_records = [], []
            batch_invalid = 0
            max_ts = None

            for km in msgs:
                if km.error():
                    if km.error().code() != KafkaError._PARTITION_EOF:
                        log.error("Erreur Kafka : %s", km.error())
                    continue

                text = km.value().decode("utf-8", errors="replace")
                try:
                    msg = json.loads(text)
                except json.JSONDecodeError:
                    raw_rows.append((None, None, Json({"raw": text}), now))
                    batch_invalid += 1
                    continue

                sid = msg.get("sensor_id")
                ts, values, errors = validate(msg, known_sensors, now)
                raw_rows.append((sid, ts, Json(msg), now))

                if ts is None or sid is None:     # inutilisable : reste seulement en brut
                    batch_invalid += 1
                    continue

                if now - ts < LATENCY_MAX_AGE:
                    latencies.append((now - ts).total_seconds() * 1000)   # latence capteur -> consumer (ms)
                max_ts = ts if max_ts is None or ts > max_ts else max_ts

                is_valid = not errors
                prev_means, n_window = window.means(sid), len(window.data[sid])
                if is_valid:
                    window.add(sid, ts, values)
                else:
                    batch_invalid += 1
                means = window.means(sid)

                # Règles d'anomalies (KAN-13)
                found = detector.detect(sid, ts, values, errors, prev_means, n_window)
                is_anomaly = bool(found)
                for a in found:
                    anomaly_rows.append((a["sensor_id"], a["event_ts"], a["category"], a["anomaly_type"],
                                         a["metric"], a["value"], a["threshold"], a["severity"]))
                    anomaly_records.append({**a, "event_ts": ts.isoformat()})

                proc_rows.append((
                    sid, ts, values["pm2_5"], values["pm10"], values["no2"], values["o3"],
                    values["temperature"], values["humidity"], msg.get("status"),
                    is_valid, errors or None,
                    means["pm2_5"], means["pm10"], means["no2"],
                    is_anomaly, now,
                ))
                out_records.append({
                    "sensor_id": sid,
                    "timestamp": ts.isoformat(),
                    **values,
                    "is_valid": is_valid,
                    "validation_errors": errors,
                    "pm2_5_avg_1h": means["pm2_5"],
                    "pm10_avg_1h": means["pm10"],
                    "no2_avg_1h": means["no2"],
                    "is_anomaly": is_anomaly,
                })

            # Écriture en base (une transaction par lot) + avancement + métriques
            with conn:
                with conn.cursor() as cur:
                    if raw_rows:
                        execute_values(cur, INSERT_RAW, raw_rows)
                    if proc_rows:
                        execute_values(cur, INSERT_PROCESSED, proc_rows)
                    if anomaly_rows:
                        execute_values(cur, INSERT_ANOMALIES, anomaly_rows)
                    cur.execute(UPSERT_PROGRESS, (GROUP_ID, max_ts, now, len(raw_rows)))
                    metrics.add(len(raw_rows), batch_invalid, latencies, len(anomaly_rows))
                    metrics.flush_if_due(cur, now)
            last_heartbeat = now

            # Publication sur processed_data
            for rec in out_records:
                producer.produce(TOPIC_OUT, key=rec["sensor_id"], value=json.dumps(rec))
            for rec in anomaly_records:
                producer.produce(TOPIC_ANOMALIES, key=rec["sensor_id"], value=json.dumps(rec))
            producer.poll(0)

            # Offset validé seulement après l'écriture : aucun message perdu
            consumer.commit(asynchronous=False)

            total += len(raw_rows)
            total_invalid += batch_invalid
            total_anomalies += len(anomaly_rows)
            log.info("Lot : %d messages (%d invalides, %d anomalies) | total : %d (%d invalides, %d anomalies)",
                     len(raw_rows), batch_invalid, len(anomaly_rows), total, total_invalid, total_anomalies)

    except KeyboardInterrupt:
        log.info("Arrêt demandé (Ctrl+C)")
    finally:
        consumer.close()
        producer.flush(10)
        conn.close()
        log.info("Consumer arrêté. Total : %d messages traités.", total)


if __name__ == "__main__":
    main()
