
import json
import math

from kafka import KafkaConsumer, KafkaProducer


# Configuration
BOOTSTRAP_SERVERS = ["localhost:29092"]

INPUT_TOPIC = "raw_data"
PROCESSED_TOPIC = "processed_data"
ANOMALIES_TOPIC = "anomalies"

# Fields that must be present
REQUIRED_FIELDS = [
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity"
]


# 1. Validate and clean data
def validate_and_clean(data):

    if not isinstance(data, dict):
        return None, ["Invalid record format"]

    if not data.get("sensor_id"):
        return None, ["Missing sensor_id"]

    if not data.get("timestamp"):
        return None, ["Missing timestamp"]

    measurements = data.get("measurements")

    if not isinstance(measurements, dict):
        return None, ["Missing or invalid measurements"]

    cleaned_measurements = {}

    for field in REQUIRED_FIELDS:

        value = measurements.get(field)

        if isinstance(value, bool) or value is None:
            return None, [f"Invalid value: {field}"]

        try:
            value = float(value)
        except (ValueError, TypeError):
            return None, [f"Non-numeric value: {field}"]

        if not math.isfinite(value) or value < 0:
            return None, [f"Invalid measurement: {field}"]

        cleaned_measurements[field] = value

    cleaned_data = data.copy()
    cleaned_data["measurements"] = cleaned_measurements

    return cleaned_data, []


# 2. Detect anomalies
def detect_anomalies(data):

    reasons = []

    pm2_5 = data["measurements"]["pm2_5"]

    if pm2_5 > 100:
        reasons.append("High PM2.5 concentration")

    return reasons


# 3. Create Kafka Consumer
consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="air-quality-etl-group",
    auto_offset_reset="earliest",
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    )
)


# 4. Create Kafka Producer for output
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
    retries=5
)


print("===================================")
print(" AIR QUALITY ETL CONSUMER STARTED")
print("===================================")

try:

    for message in consumer:

        data = message.value

        # EXTRACT + TRANSFORM
        cleaned_data, errors = validate_and_clean(data)

        if errors:
            print("REJECTED:", errors)
            continue

        reasons = detect_anomalies(cleaned_data)

        cleaned_data["is_anomaly"] = bool(reasons)
        cleaned_data["anomaly_reasons"] = reasons

        # LOAD: Send every valid record to processed_data
        producer.send(
            PROCESSED_TOPIC,
            value=cleaned_data
        ).get(timeout=10)

        print(
            f"PROCESSED: {cleaned_data['sensor_id']} "
            f"| PM2.5: {cleaned_data['measurements']['pm2_5']}"
        )

        # Also send anomalous records to anomalies
        if reasons:

            producer.send(
                ANOMALIES_TOPIC,
                value=cleaned_data
            ).get(timeout=10)

            print(
                f"ANOMALY DETECTED: "
                f"{cleaned_data['sensor_id']} | {reasons}"
            )

except KeyboardInterrupt:

    print("\nConsumer stopped!")

finally:

    producer.close()
    consumer.close()
