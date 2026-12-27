import sys
sys.path.insert(0, "/opt/airflow")
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task

from sensors.kafka_availability_sensor import (
    KafkaAvailabilitySensor
)

from sensors.kafka_stream_completion_sensor import (
    KafkaStreamCompletionSensor
)


default_args = {
    "owner": "dataops-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="air_quality_daily_pipeline",
    description="Daily air quality pipeline with Kafka sensors",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    tags=["air-quality", "dataops", "kafka"],
) as dag:

    # SENSOR 1: Check Kafka data availability
    availability_sensor = KafkaAvailabilitySensor(
        task_id="kafka_availability_sensor",
        topic="raw_data",
        bootstrap_servers="kafka:9092",
        poke_interval=5,
        timeout=600,
        mode="poke",
    )

    # SENSOR 2: Detect streaming inactivity
    completion_sensor = KafkaStreamCompletionSensor(
        task_id="kafka_stream_completion_sensor",
        topic="raw_data",
        bootstrap_servers="kafka:9092",
        inactivity_timeout=30,
        poke_interval=5,
        timeout=3600,
        mode="poke",
    )

    # TASK 3: Process Kafka batch
    @task
    def process_batch():

        from streaming.batch_consumer import run_batch

        print("Starting Air Quality Batch Processing...")

        results = run_batch(
            batch_size=10,
            bootstrap_servers="kafka:9092"
        )

        print("Batch processing finished:", results)

        return results

    # TASK 4: Validate processing results
    @task
    def validate_batch_results(results):

        required_fields = [
            "processed",
            "rejected",
            "anomalies"
        ]

        for field in required_fields:

            if field not in results:
                raise ValueError(
                    f"Missing result field: {field}"
                )

            if not isinstance(results[field], int):
                raise ValueError(
                    f"Invalid result value: {field}"
                )

            if results[field] < 0:
                raise ValueError(
                    f"Negative result value: {field}"
                )

        print("Batch results validation: SUCCESS")

        return results

    # TASK 5: Generate final report
    @task
    def report_results(results):

        total = results["processed"] + results["rejected"]

        print("=" * 45)
        print("AIR QUALITY PIPELINE REPORT")
        print("=" * 45)

        print("Total records handled:", total)
        print("Processed records:", results["processed"])
        print("Rejected records:", results["rejected"])
        print("Detected anomalies:", results["anomalies"])

        print("=" * 45)
        print("AIR QUALITY PIPELINE COMPLETED")
        print("=" * 45)

    # Define task dependencies
    batch_results = process_batch()

    validation_results = validate_batch_results(
        batch_results
    )

    report = report_results(
        validation_results
    )

    availability_sensor >> completion_sensor >> batch_results
