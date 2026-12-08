
import json
import os

from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import TopicPartition, OffsetAndMetadata

from etl.processor import process_record


# Kafka configuration
# Windows: localhost:29092
# Docker: kafka:9092
INPUT_TOPIC = "raw_data"
PROCESSED_TOPIC = "processed_data"
ANOMALIES_TOPIC = "anomalies"

BATCH_SIZE = 10


def run_batch(batch_size=BATCH_SIZE, bootstrap_servers=None):

    # Read Kafka address from environment variable
    kafka_servers = bootstrap_servers or os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:29092"
    )

    if isinstance(kafka_servers, str):
        kafka_servers = [
            server.strip()
            for server in kafka_servers.split(",")
        ]

    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=kafka_servers,
        group_id="air-quality-batch-group",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        )
    )

    producer = None

    processed_count = 0
    rejected_count = 0
    anomaly_count = 0

    try:
        producer = KafkaProducer(
            bootstrap_servers=kafka_servers,
            value_serializer=lambda value: json.dumps(
                value
            ).encode("utf-8"),
            acks="all",
            retries=5
        )

        print("AIR QUALITY BATCH PROCESSING STARTED")
        print("Kafka servers:", kafka_servers)
        print("Batch size:", batch_size)

        # Fetch one batch of messages
        records = consumer.poll(
            timeout_ms=5000,
            max_records=batch_size
        )

        # Store the last successfully handled offset per partition
        offsets_to_commit = {}

        for topic_partition, messages in records.items():

            for message in messages:

                result, errors = process_record(message.value)

                if errors:
                    print(
                        "REJECTED:",
                        message.value,
                        "| Errors:",
                        errors
                    )
                    rejected_count += 1

                else:

                    # Send processed record
                    producer.send(
                        PROCESSED_TOPIC,
                        value=result
                    ).get(timeout=10)

                    processed_count += 1

                    print(
                        f"PROCESSED: {result['sensor_id']} "
                        f"| PM2.5: "
                        f"{result['measurements']['pm2_5']}"
                    )

                    # Send anomalies separately
                    if result["is_anomaly"]:

                        producer.send(
                            ANOMALIES_TOPIC,
                            value=result
                        ).get(timeout=10)

                        anomaly_count += 1

                        print(
                            f"ANOMALY: {result['sensor_id']} "
                            f"| {result['anomaly_reasons']}"
                        )

                # Record the next offset after this handled message
                offsets_to_commit[topic_partition] = OffsetAndMetadata(
                    message.offset + 1,
                    None
                )

        # Ensure all produced messages are acknowledged first
        producer.flush()

        # Commit only offsets corresponding to handled messages
        if offsets_to_commit:
            consumer.commit(offsets=offsets_to_commit)

        print("BATCH PROCESSING COMPLETED")
        print("Processed:", processed_count)
        print("Rejected:", rejected_count)
        print("Anomalies:", anomaly_count)

        return {
            "processed": processed_count,
            "rejected": rejected_count,
            "anomalies": anomaly_count
        }

    finally:
        if producer is not None:
            producer.close()

        consumer.close()


if __name__ == "__main__":
    run_batch()
