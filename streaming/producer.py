
import json
import time

from kafka import KafkaProducer
from simulator.sensor_simulator import (
    generate_sensor_data,
    SENSORS
)

# 1. Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers=["localhost:29092"],

    # Convert Python dictionary to JSON
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),

    acks="all",
    retries=5
)

print("Kafka Producer connected successfully!")

try:
    while True:

        for sensor_id in SENSORS:

            # 2. Generate sensor data
            data = generate_sensor_data(sensor_id)

            # 3. Send data to Kafka
            future = producer.send(
                "raw_data",
                value=data
            )

            # 4. Wait for confirmation
            metadata = future.get(timeout=10)

            print(
                f"Sent {sensor_id} | "
                f"Topic: {metadata.topic} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset}"
            )

        producer.flush()
        time.sleep(2)

except KeyboardInterrupt:
    print("\nProducer stopped!")

finally:
    producer.close()
