
"""
Air Quality Streaming Consumer
- Reads raw_data from Kafka
- Validates sensor measurements
- Calculates rolling averages over one hour
- Stores raw and processed measurements in PostgreSQL
- Detects anomalies (PM2.5 > 100)
- Publishes processed records and anomalies to Kafka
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

# Configuration
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")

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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger("consumer")

METRICS = [
    "pm2_5", "pm10", "no2", "o3",
    "temperature", "humidity"
]

RANGES = {
    "pm2_5": (0, 1000),
    "pm10": (0, 1000),
    "no2": (0, 1000),
    "o3": (0, 1000),
    "temperature": (-40, 60),
    "humidity": (0, 100),
}

AVG_METRICS = ["pm2_5", "pm10", "no2"]
WINDOW = timedelta(hours=1)


# Timestamp parsing
def parse_ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


# Data validation
def validate(msg, known_sensors, now):

    errors = []

    if not isinstance(msg, dict):
        return None, None, ["invalid_record"]

    sid = msg.get("sensor_id")

    if sid not in known_sensors:
        errors.append("unknown_sensor")

    try:
        ts = parse_ts(msg["timestamp"])
    except (KeyError, TypeError, ValueError):
        return None, None, ["invalid_timestamp"]

    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)

    if ts > now + timedelta(seconds=60):
        errors.append("future_timestamp")

    measurements = msg.get("measurements") or {}

    if not isinstance(measurements, dict):
        return ts, None, errors + ["invalid_measurements"]

    values = {}

    for field in METRICS:

        value = measurements.get(field)

        if isinstance(value, bool) or value is None:
            errors.append(f"invalid_value:{field}")
            values[field] = None
            continue

        try:
            value = float(value)
        except (ValueError, TypeError):
            errors.append(f"non_numeric:{field}")
            values[field] = None
            continue

        if not (RANGES[field][0] <= value <= RANGES[field][1]):
            errors.append(f"out_of_range:{field}")

        values[field] = value

    pm25 = values.get("pm2_5")
    pm10 = values.get("pm10")

    if pm25 is not None and pm10 is not None and pm25 > pm10:
        errors.append("inconsistent_pm")

    return ts, values, errors


# Anomaly detection
def detect_anomalies(values):

    reasons = []

    pm25 = values.get("pm2_5")

    if pm25 is not None and pm25 > 100:
        reasons.append("High PM2.5 concentration")

    return reasons


# Rolling averages
class RollingWindow:

    def __init__(self):
        self.data = defaultdict(deque)

    def add(self, sensor_id, ts, values):

        queue = self.data[sensor_id]
        queue.append((ts, values))

        while queue and queue[0][0] < ts - WINDOW:
            queue.popleft()

    def means(self, sensor_id):

        queue = self.data[sensor_id]
        result = {}

        for field in AVG_METRICS:

            vals = [
                item[field]
                for _, item in queue
                if item.get(field) is not None
            ]

            result[field] = (
                round(sum(vals) / len(vals), 2)
                if vals else None
            )

        return result


# PostgreSQL operations
def load_sensors(conn):

    with conn.cursor() as cur:
        cur.execute("SELECT sensor_id FROM sensors")
        return {row[0] for row in cur.fetchall()}


INSERT_RAW = """
INSERT INTO raw_measurements
(sensor_id, event_ts, payload, ingested_at)
VALUES %s
"""

INSERT_PROCESSED = """
INSERT INTO processed_measurements (
    sensor_id, event_ts,
    pm2_5, pm10, no2, o3,
    temperature, humidity, status,
    is_valid, validation_errors,
    pm2_5_avg_1h, pm10_avg_1h, no2_avg_1h,
    is_anomaly, ingested_at
)
VALUES %s
ON CONFLICT (sensor_id, event_ts) DO NOTHING
"""


# Main consumer
def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=int, default=500)
    args = parser.parse_args()

    conn = psycopg2.connect(**PG_CONFIG)
    known_sensors = load_sensors(conn)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    consumer.subscribe([TOPIC_IN])

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "phase1-consumer",
    })

    window = RollingWindow()

    total = 0
    total_invalid = 0

    log.info(
        "Consumer started: %s -> PostgreSQL + %s + %s",
        TOPIC_IN, TOPIC_OUT, TOPIC_ANOMALIES
    )

    try:

        while True:

            messages = consumer.consume(
                num_messages=args.batch,
                timeout=1.0
            )

            if not messages:
                continue

            now = datetime.now(timezone.utc)

            raw_rows = []
            processed_rows = []
            output_records = []
            batch_invalid = 0

            for kafka_message in messages:

                if kafka_message.error():

                    if kafka_message.error().code() != KafkaError._PARTITION_EOF:
                        log.error("Kafka error: %s", kafka_message.error())

                    continue

                text = kafka_message.value().decode(
                    "utf-8", errors="replace"
                )

                try:
                    message = json.loads(text)
                except json.JSONDecodeError:

                    raw_rows.append((
                        None, None, Json({"raw": text}), now
                    ))

                    batch_invalid += 1
                    continue

                sid = message.get("sensor_id")

                ts, values, errors = validate(
                    message, known_sensors, now
                )

                raw_rows.append((
                    sid, ts, Json(message), now
                ))

                if ts is None or sid is None or values is None:
                    batch_invalid += 1
                    continue

                is_valid = not errors

                if is_valid:
                    window.add(sid, ts, values)
                else:
                    batch_invalid += 1

                means = window.means(sid)

                anomaly_reasons = (
                    detect_anomalies(values)
                    if is_valid else []
                )

                is_anomaly = bool(anomaly_reasons)

                record = {
                    "sensor_id": sid,
                    "timestamp": ts.isoformat(),
                    "measurements": values,
                    "is_valid": is_valid,
                    "validation_errors": errors,
                    "pm2_5_avg_1h": means["pm2_5"],
                    "pm10_avg_1h": means["pm10"],
                    "no2_avg_1h": means["no2"],
                    "is_anomaly": is_anomaly,
                    "anomaly_reasons": anomaly_reasons,
                }

                processed_rows.append((
                    sid, ts,
                    values["pm2_5"],
                    values["pm10"],
                    values["no2"],
                    values["o3"],
                    values["temperature"],
                    values["humidity"],
                    message.get("status"),
                    is_valid,
                    errors or None,
                    means["pm2_5"],
                    means["pm10"],
                    means["no2"],
                    is_anomaly,
                    now,
                ))

                output_records.append(record)

            # Save data to PostgreSQL
            with conn:
                with conn.cursor() as cur:

                    if raw_rows:
                        execute_values(cur, INSERT_RAW, raw_rows)

                    if processed_rows:
                        execute_values(
                            cur, INSERT_PROCESSED, processed_rows
                        )

            # Publish only after successful database transaction
            for record in output_records:

                key = record["sensor_id"]

                producer.produce(
                    TOPIC_OUT,
                    key=key,
                    value=json.dumps(record)
                )

                if record["is_anomaly"]:

                    producer.produce(
                        TOPIC_ANOMALIES,
                        key=key,
                        value=json.dumps(record)
                    )

                    log.warning(
                        "ANOMALY: %s | %s",
                        key,
                        record["anomaly_reasons"]
                    )

            producer.flush(10)

            consumer.commit(asynchronous=False)

            total += len(raw_rows)
            total_invalid += batch_invalid

            log.info(
                "Batch: %d messages | Invalid: %d | Total: %d",
                len(raw_rows),
                batch_invalid,
                total
            )

    except KeyboardInterrupt:
        log.info("Consumer stopped by user")

    finally:

        consumer.close()
        producer.flush(10)
        conn.close()

        log.info(
            "Consumer stopped. Total=%d Invalid=%d",
            total, total_invalid
        )


if __name__ == "__main__":
    main()
