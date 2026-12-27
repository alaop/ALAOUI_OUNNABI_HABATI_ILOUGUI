"""Recalcul manuel des agregats historiques, sans entrainement MLOps."""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

from dataops_schedule_support import notify_task_failure, parse_backfill_days


def verify_backfill_days(**context):
    from air_quality_daily_pipeline import verify_day

    days = parse_backfill_days(context["dag_run"].conf)
    # Tous les jours sont verifies avant la premiere ecriture.
    return [verify_day({"day": day}) for day in days]


def aggregate_backfill_days(**context):
    from air_quality_daily_pipeline import aggregate_verified_day, validate_aggregation_contract

    readiness = context["ti"].xcom_pull(task_ids="verify_backfill_days")
    days = parse_backfill_days(context["dag_run"].conf)
    if not isinstance(readiness, list) or len(readiness) != len(days):
        raise AirflowException("Controles backfill absents.")
    if any(not isinstance(item, dict) or item.get("day") != day
           or item.get("database_correspondence_verified") is not True
           for item, day in zip(readiness, days)):
        raise AirflowException("Controles backfill incoherents.")
    results = []
    for item in readiness:
        result = aggregate_verified_day(item)
        validate_aggregation_contract(item, result)
        results.append(result)
    return results


with DAG(
    dag_id="air_quality_backfill_pipeline",
    description="Recalcul manuel des agregats UTC historiques",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "dataops-team",
        # Ne pas relancer automatiquement toute une plage partiellement ecrite.
        "retries": 0,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": notify_task_failure,
    },
    tags=["dataops", "air-quality", "backfill"],
) as dag:
    verify = PythonOperator(task_id="verify_backfill_days",
                            python_callable=verify_backfill_days)
    aggregate = PythonOperator(task_id="aggregate_backfill_days",
                               python_callable=aggregate_backfill_days)
    verify >> aggregate
