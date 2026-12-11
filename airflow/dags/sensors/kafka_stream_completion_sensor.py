import os


import time

from airflow.sensors.base import BaseSensorOperator
from airflow.utils.context import Context
from kafka import KafkaConsumer


class KafkaStreamCompletionSensor(BaseSensorOperator):

    def __init__(
        self,
        topic: str,
        inactivity_timeout: int = 30,
        bootstrap_servers: str | None = None,
        **kwargs
    ):
        super().__init__(**kwargs)

        self.topic = topic
        self.inactivity_timeout = inactivity_timeout
        self.bootstrap_servers = (
            bootstrap_servers
            or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
            or os.getenv("KAFKA_BOOTSTRAP")
            or "kafka:9092"
        )

        self.last_message_time = None
        self.consumer = None

    def poke(self, context: Context) -> bool:

        if self.consumer is None:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=None,
                enable_auto_commit=False,
                auto_offset_reset="latest",
                consumer_timeout_ms=1000
            )

            self.last_message_time = time.monotonic()

            self.log.info(
                "Monitoring Kafka stream: %s",
                self.topic
            )

        messages = self.consumer.poll(
            timeout_ms=1000,
            max_records=100
        )

        message_count = sum(
            len(records)
            for records in messages.values()
        )

        if message_count > 0:

            self.last_message_time = time.monotonic()

            self.log.info(
                "Received %s new messages",
                message_count
            )

            return False

        elapsed = time.monotonic() - self.last_message_time

        self.log.info(
            "No new messages for %.1f seconds",
            elapsed
        )

        if elapsed >= self.inactivity_timeout:

            self.log.info(
                "Kafka stream inactivity timeout reached"
            )

            self.consumer.close()
            self.consumer = None

            return True

        return False

    def execute(self, context: Context):

        try:
            return super().execute(context)

        finally:
            if self.consumer is not None:
                self.consumer.close()
                self.consumer = None
