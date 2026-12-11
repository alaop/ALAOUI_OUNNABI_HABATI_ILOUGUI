import os

from airflow.sensors.base import BaseSensorOperator
from airflow.utils.context import Context
from kafka import KafkaConsumer


class KafkaAvailabilitySensor(BaseSensorOperator):

    def __init__(
        self,
        topic: str,
        bootstrap_servers: str | None = None,
        **kwargs
    ):
        super().__init__(**kwargs)
        self.topic = topic
        self.bootstrap_servers = (
            bootstrap_servers
            or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
            or os.getenv("KAFKA_BOOTSTRAP")
            or "kafka:9092"
        )

    def poke(self, context: Context) -> bool:

        self.log.info(
            "Checking Kafka topic: %s",
            self.topic
        )

        consumer = None

        try:
            consumer = KafkaConsumer(
                bootstrap_servers=self.bootstrap_servers,
                group_id=None,
                enable_auto_commit=False,
                consumer_timeout_ms=3000,
                auto_offset_reset="earliest"
            )

            partitions = consumer.partitions_for_topic(
                self.topic
            )

            if not partitions:
                self.log.warning(
                    "Topic %s is not available yet",
                    self.topic
                )
                return False

            consumer.subscribe([self.topic])

            messages = consumer.poll(
                timeout_ms=3000,
                max_records=1
            )

            if messages:
                self.log.info(
                    "Data available in topic %s",
                    self.topic
                )
                return True

            self.log.info(
                "No messages available yet in %s",
                self.topic
            )
            return False

        except Exception as error:
            self.log.warning(
                "Kafka availability check failed: %s",
                error
            )
            return False

        finally:
            if consumer is not None:
                consumer.close()