
import json
import os
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import OffsetAndMetadata
import psycopg2
from psycopg2.extras import Json

from etl.processor import process_record


INPUT_TOPIC = "raw_data"
PROCESSED_TOPIC = "processed_data"
ANOMALIES_TOPIC = "anomalies"

BATCH_SIZE = 10
IDLE_POLLS_LIMIT = 3


def get_db_connection():
    password = os.getenv("POSTGRES_PASSWORD")

    if not password:
        raise ValueError("POSTGRES_PASSWORD is missing")

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "airflow"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=password,
    )


def parse_timestamp(value):
    if not value:
        raise ValueError("Missing timestamp")

    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp


def insert_raw_record(cursor, data, event_ts):
    cursor.execute(
        """
        INSERT INTO raw_measurements
            (sensor_id, event_ts, payload, ingested_at)
        SELECT %s, %s, %s, NOW()
        WHERE NOT EXISTS (
            SELECT 1
            FROM raw_measurements
            WHERE sensor_id = %s
              AND event_ts = %s
        )
        """,
        (
            data.get("sensor_id"),
            event_ts,
            Json(data),
            data.get("sensor_id"),
            event_ts,
        ),
    )


def get_rolling_average(cursor, sensor_id, event_ts, metric, current_value):
    allowed_metrics = {"pm2_5", "pm10", "no2"}

    if metric not in allowed_metrics:
        raise ValueError("Invalid metric")

    cursor.execute(
        f"""
        SELECT AVG({metric}), COUNT(*)
        FROM processed_measurements
        WHERE sensor_id = %s
          AND event_ts >= %s - INTERVAL '1 hour'
          AND event_ts < %s
          AND is_valid = TRUE
        """,
        (sensor_id, event_ts, event_ts),
    )

    previous_avg, previous_count = cursor.fetchone()

    if previous_count:
        return (
            float(
                (previous_avg * previous_count + current_value)
                / (previous_count + 1)
            )
        )

    return float(current_value)


def insert_processed_record(cursor, result, event_ts):
    measurements = result["measurements"]
    sensor_id = result["sensor_id"]

    pm25_avg = get_rolling_average(
        cursor, sensor_id, event_ts, "pm2_5",
        measurements["pm2_5"]
    )

    pm10_avg = get_rolling_average(
        cursor, sensor_id, event_ts, "pm10",
        measurements["pm10"]
    )

    no2_avg = get_rolling_average(
        cursor, sensor_id, event_ts, "no2",
        measurements["no2"]
    )

    cursor.execute(
        """
        INSERT INTO processed_measurements (
            sensor_id, event_ts,
            pm2_5, pm10, no2, o3,
            temperature, humidity,
            status, is_valid, validation_errors,
            pm2_5_avg_1h, pm10_avg_1h, no2_avg_1h,
            is_anomaly, ingested_at, processed_at
        )
        VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, TRUE, %s,
            %s, %s, %s, %s, NOW(), NOW()
        )
        ON CONFLICT (sensor_id, event_ts) DO NOTHING
        """,
        (
            sensor_id,
            event_ts,
            measurements["pm2_5"],
            measurements["pm10"],
            measurements["no2"],
            measurements["o3"],
            measurements["temperature"],
            measurements["humidity"],
            result.get("status", "active"),
            [],
            pm25_avg,
            pm10_avg,
            no2_avg,
            result["is_anomaly"],
        ),
    )


def insert_anomalies(cursor, result, event_ts):
    measurements = result["measurements"]

    for reason in result.get("anomaly_reasons", []):
        cursor.execute(
            """
            INSERT INTO anomalies (
                sensor_id, event_ts, category,
                anomaly_type, metric, value,
                threshold, severity, detected_at
            )
            SELECT %s, %s, %s, %s, %s, %s, %s, %s, NOW()
            WHERE NOT EXISTS (
                SELECT 1
                FROM anomalies
                WHERE sensor_id = %s
                  AND event_ts = %s
                  AND anomaly_type = %s
            )
            """,
            (
                result["sensor_id"],
                event_ts,
                "pollution",
                reason,
                "pm2_5",
                measurements["pm2_5"],
                100,
                "elevee",
                result["sensor_id"],
                event_ts,
                reason,
            ),
        )


def run_batch(batch_size=BATCH_SIZE, bootstrap_servers=None):
    # Le traitement historique reste assure par le consumer Phase 1.
    # Ce batch alternatif ne doit etre active que dans un environnement dedie.
    if os.getenv("DATAMLOPS_ENABLE_LEGACY_BATCH") != "1":
        raise RuntimeError(
            "Batch alternatif desactive : utiliser le consumer Phase 1."
        )

    kafka_servers = bootstrap_servers or os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
    )

    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=kafka_servers,
        group_id="air-quality-batch-group-v2",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        ),
        consumer_timeout_ms=5000,
    )

    producer = None
    db_connection = None

    processed_count = 0
    rejected_count = 0
    anomaly_count = 0
    handled_count = 0

    try:
        producer = KafkaProducer(
            bootstrap_servers=kafka_servers,
            value_serializer=lambda value: json.dumps(
                value
            ).encode("utf-8"),
            acks="all",
            retries=5,
        )

        db_connection = get_db_connection()

        print("AIR QUALITY BATCH PROCESSING STARTED")
        print("Kafka servers:", kafka_servers)
        print("Batch size:", batch_size)

        idle_polls = 0
        offsets_to_commit = {}

        with db_connection:
            with db_connection.cursor() as cursor:

                while idle_polls < IDLE_POLLS_LIMIT:
                    records = consumer.poll(
                        timeout_ms=5000,
                        max_records=batch_size,
                    )

                    current_count = sum(
                        len(messages)
                        for messages in records.values()
                    )

                    if current_count == 0:
                        idle_polls += 1
                        print("Idle poll:", idle_polls)
                        continue

                    idle_polls = 0
                    handled_count += current_count

                    for topic_partition, messages in records.items():
                        for message in messages:
                            data = message.value

                            event_ts = parse_timestamp(
                                data.get("timestamp")
                            )

                            insert_raw_record(
                                cursor, data, event_ts
                            )

                            result, errors = process_record(data)

                            if errors:
                                rejected_count += 1
                                print("REJECTED:", errors)
                                continue

                            insert_processed_record(
                                cursor, result, event_ts
                            )

                            insert_anomalies(
                                cursor, result, event_ts
                            )

                            producer.send(
                                PROCESSED_TOPIC,
                                value=result,
                            ).get(timeout=10)

                            processed_count += 1

                            if result["is_anomaly"]:
                                producer.send(
                                    ANOMALIES_TOPIC,
                                    value=result,
                                ).get(timeout=10)

                                anomaly_count += 1

                            print(
                                "PROCESSED:",
                                result["sensor_id"],
                                "| PM2.5:",
                                result["measurements"]["pm2_5"],
                            )

                        offsets_to_commit[topic_partition] = (
                            OffsetAndMetadata(
                                messages[-1].offset + 1,
                                "",
                            )
                        )

        producer.flush()

        if offsets_to_commit:
            consumer.commit(offsets=offsets_to_commit)

        print("BATCH PROCESSING COMPLETED")
        print("Received:", handled_count)
        print("Processed:", processed_count)
        print("Rejected:", rejected_count)
        print("Anomalies:", anomaly_count)

        return {
            "processed": processed_count,
            "rejected": rejected_count,
            "anomalies": anomaly_count,
        }

    finally:
        if db_connection is not None:
            db_connection.close()

        if producer is not None:
            producer.close()

        consumer.close()


if __name__ == "__main__":
    run_batch()
