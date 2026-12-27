"""Orchestration quotidienne des donnees de qualite de l'air."""

import os
from datetime import date, datetime, time, timedelta, timezone

import pendulum
import psycopg2

from airflow import DAG
from airflow.exceptions import AirflowException
from dataops_schedule_support import notify_task_failure, daily_run_conf, is_scheduled_run

from dataops_mlops_contract import (
    database_fingerprint,
    validate_dataops_context,
    validate_kafka_observation,
)
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


DAG_ID = "air_quality_daily_pipeline"


def get_connection():
    """Ouvre une connexion vers la base metier configuree."""

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
    )


def resolve_interval(conf):
    """Valide une journee UTC explicitement demandee."""

    if not isinstance(conf, dict):
        raise AirflowException("Configuration invalide.")

    value = conf.get("day")

    if not isinstance(value, str):
        raise AirflowException("Le parametre day est obligatoire.")

    try:
        day = date.fromisoformat(value)
    except ValueError as exc:
        raise AirflowException("Date invalide.") from exc

    if day.isoformat() != value:
        raise AirflowException("Format attendu : YYYY-MM-DD.")

    start = datetime.combine(
        day, time.min, tzinfo=timezone.utc
    )

    end = start + timedelta(days=1)

    if end > datetime.now(timezone.utc):
        raise AirflowException(
            "La journee demandee doit etre terminee."
        )

    return day, start, end


def verify_processing_completeness(**context):
    """Controle les donnees deja traitees par le consumer Phase 1."""

    return verify_day(daily_run_conf(context))


def verify_day(conf):
    """Controle commun des journees quotidiennes et de backfill."""

    day, start, end = resolve_interval(conf)

    connection = get_connection()

    try:
        connection.set_session(
            readonly=True,
            autocommit=False,
            isolation_level="REPEATABLE READ",
        )

        with connection.cursor() as cursor:
            cursor.execute(
                """
                WITH raw_keys AS (
                    SELECT sensor_id, event_ts, COUNT(*) AS n
                    FROM raw_measurements
                    WHERE event_ts >= %s AND event_ts < %s
                    GROUP BY sensor_id, event_ts
                ),
                processed_keys AS (
                    SELECT sensor_id, event_ts, COUNT(*) AS n
                    FROM processed_measurements
                    WHERE event_ts >= %s AND event_ts < %s
                    GROUP BY sensor_id, event_ts
                )
                SELECT
                    COALESCE(SUM(r.n), 0),
                    COALESCE(SUM(p.n), 0),
                    COUNT(*) FILTER (WHERE p.n IS NULL),
                    COUNT(*) FILTER (WHERE r.n IS NULL),
                    COALESCE(SUM(GREATEST(r.n - 1, 0)), 0),
                    COALESCE(SUM(GREATEST(p.n - 1, 0)), 0)
                FROM raw_keys r
                FULL OUTER JOIN processed_keys p
                    ON r.sensor_id = p.sensor_id
                   AND r.event_ts = p.event_ts
                """,
                (start, end, start, end),
            )

            values = tuple(
                int(value) for value in cursor.fetchone()
            )

        connection.rollback()

    finally:
        connection.close()

    (
        raw_count,
        processed_count,
        missing_processed,
        orphan_processed,
        raw_duplicates,
        processed_duplicates,
    ) = values

    complete = (
        raw_count > 0
        and raw_count == processed_count
        and missing_processed == 0
        and orphan_processed == 0
        and raw_duplicates == 0
        and processed_duplicates == 0
    )

    if not complete:
        raise AirflowException(
            "Correspondance des mesures non validee."
        )

    return {
        "day": day.isoformat(),
        "start": start.isoformat(),
        "end": end.isoformat(),
        "raw_count": raw_count,
        "processed_count": processed_count,
        "missing_processed": missing_processed,
        "orphan_processed": orphan_processed,
        "raw_duplicates": raw_duplicates,
        "processed_duplicates": processed_duplicates,
        "database_correspondence_verified": True,
        "kafka_completion_verified": False,
    }


def aggregate_daily_data(**context):
    """Reutilise le traitement quotidien existant."""

    readiness = context["ti"].xcom_pull(
        task_ids="verify_processing_completeness"
    )

    return aggregate_verified_day(readiness)


def aggregate_verified_day(readiness):
    """Agregation partagee, serialisee entre les DAGs DataOps."""
    from streaming.daily_batch import run_daily_aggregation

    if not isinstance(readiness, dict):
        raise AirflowException("Controle prealable absent.")

    if readiness.get("database_correspondence_verified") is not True:
        raise AirflowException("Controle prealable invalide.")

    day = date.fromisoformat(readiness["day"])

    connection = get_connection()

    try:
        # Verrou de session: survit aux commits internes de daily_batch.
        # Commun aux deux DAGs, libere par la fermeture de la connexion.
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(1346653260, 1)")
            if not cursor.fetchone()[0]:
                raise AirflowException("Agregation DataOps deja en cours.")

        result = run_daily_aggregation(
            day,
            conn=connection,
        )

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    if not isinstance(result, dict):
        raise AirflowException(
            "Resume du traitement quotidien invalide."
        )

    return result


def validate_aggregation_contract(readiness, aggregation):
    """Valide le contrat reel du traitement quotidien."""

    import math

    if not isinstance(readiness, dict):
        raise AirflowException("Controle DataOps absent.")

    if readiness.get("database_correspondence_verified") is not True:
        raise AirflowException("Correspondance non validee.")

    if not isinstance(aggregation, dict):
        raise AirflowException("Resultat d'agregation absent.")

    required = {
        "day",
        "mesures_valides",
        "mesures_invalides",
        "lignes_agregees",
        "duration_ms",
    }

    if not required <= set(aggregation):
        raise AirflowException("Contrat d'agregation incomplet.")

    if aggregation["day"] != readiness["day"]:
        raise AirflowException("Journee d'agregation incoherente.")

    for key in (
        "mesures_valides",
        "mesures_invalides",
        "lignes_agregees",
    ):
        value = aggregation[key]

        if type(value) is not int or value < 0:
            raise AirflowException(
                "Comptage d'agregation invalide."
            )

    if (
        aggregation["mesures_valides"]
        + aggregation["mesures_invalides"]
        != readiness["processed_count"]
    ):
        raise AirflowException(
            "Volume agrege incoherent."
        )

    if aggregation["lignes_agregees"] <= 0:
        raise AirflowException("Aucun agregat disponible.")

    duration = aggregation["duration_ms"]

    if (
        type(duration) not in (int, float)
        or not math.isfinite(duration)
        or duration < 0
    ):
        raise AirflowException("Duree invalide.")

    return True


def verify_kafka_offsets():
    """Controle les offsets du consumer de reference."""

    from kafka import KafkaConsumer, TopicPartition
    from kafka.admin import KafkaAdminClient

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")

    if not bootstrap:
        raise AirflowException(
            "Configuration Kafka obligatoire."
        )

    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap,
        group_id=None,
        enable_auto_commit=False,
        request_timeout_ms=10000,
        api_version_auto_timeout_ms=5000,
    )

    admin = None

    try:
        partitions = consumer.partitions_for_topic(
            "raw_data"
        )

        if not partitions:
            raise AirflowException(
                "Partitions Kafka indisponibles."
            )

        tps = [
            TopicPartition("raw_data", partition)
            for partition in sorted(partitions)
        ]

        beginnings = consumer.beginning_offsets(tps)
        ends = consumer.end_offsets(tps)

        admin = KafkaAdminClient(
            bootstrap_servers=bootstrap,
            request_timeout_ms=10000,
            api_version_auto_timeout_ms=5000,
        )

        committed = admin.list_consumer_group_offsets(
            "phase1-consumer"
        )

        details = []

        for tp in tps:

            offset = committed.get(tp)

            if offset is None:
                raise AirflowException(
                    "Offset de reference absent."
                )

            if not (
                beginnings[tp]
                <= offset.offset
                <= ends[tp]
            ):
                raise AirflowException(
                    "Offset Kafka hors limites."
                )

            if offset.offset != ends[tp]:
                raise AirflowException(
                    "Retard de consommation Kafka."
                )

            details.append({
                "partition": tp.partition,
                "end_offset": ends[tp],
                "committed_offset": offset.offset,
                "lag": 0,
            })

        return {
            "group_id": "phase1-consumer",
            "topic": "raw_data",
            "partition_count": len(details),
            "total_lag": 0,
            "partitions": details,
            "observed_at": datetime.now(
                timezone.utc
            ).isoformat(),
        }

    finally:
        consumer.close()

        if admin is not None:
            admin.close()


def parse_ml_timestamp(value):
    """Normalise une borne temporelle explicite."""

    if not isinstance(value, str):
        raise AirflowException(
            "Borne temporelle MLOps obligatoire."
        )

    try:
        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
    except ValueError as exc:
        raise AirflowException(
            "Borne temporelle MLOps invalide."
        ) from exc

    if parsed.tzinfo is None:
        raise AirflowException(
            "Fuseau horaire obligatoire."
        )

    return parsed.astimezone(timezone.utc)


def validate_dataops_results(**context):
    """Valide les resultats et prepare le contexte MLOps."""

    import hashlib

    ti = context["ti"]

    readiness = ti.xcom_pull(
        task_ids="verify_processing_completeness"
    )

    aggregation = ti.xcom_pull(
        task_ids="aggregate_daily_data"
    )

    validate_aggregation_contract(
        readiness,
        aggregation,
    )

    conf = daily_run_conf(context)

    requested = conf.get("trigger_mlops", False)

    if type(requested) is not bool:
        raise AirflowException(
            "Autorisation MLOps booleenne obligatoire."
        )

    result = {
        "day": readiness["day"],
        "start": readiness["start"],
        "end": readiness["end"],
        "processed_count": readiness["processed_count"],
        "aggregate_count": aggregation["lignes_agregees"],
        "database_correspondence_verified": True,
        "aggregation_task_completed": True,
        "kafka_completion_verified": False,
        "mlops_trigger_authorized": False,
        "automatic_promotion": False,
    }

    if not requested:
        return result

    if os.getenv(
        "DATAMLOPS_ENABLE_MLOPS_TRIGGER"
    ) != "1":
        raise AirflowException(
            "Declenchement MLOps desactive."
        )

    ml_start = parse_ml_timestamp(
        conf.get("ml_start")
    )

    ml_end = parse_ml_timestamp(
        conf.get("ml_end")
    )

    day_start = parse_ml_timestamp(
        readiness["start"]
    )

    day_end = parse_ml_timestamp(
        readiness["end"]
    )

    if not (
        day_start <= ml_start < ml_end <= day_end
    ):
        raise AirflowException(
            "Intervalle MLOps hors de la journee DataOps."
        )

    if conf.get("dataops_mode") != "historical_replay":
        raise AirflowException(
            "Mode historique explicite obligatoire."
        )

    kafka = verify_kafka_offsets()

    validate_kafka_observation(
        kafka,
        require_fresh=True,
    )

    result["kafka_completion_verified"] = True
    result["mlops_trigger_authorized"] = True

    parent_run_id = context["dag_run"].run_id

    digest = hashlib.sha256(
        f"{DAG_ID}:{parent_run_id}".encode()
    ).hexdigest()

    result["mlops_run_id"] = f"dataops__{digest}"

    result["mlops_conf"] = {
        "start": ml_start.isoformat(),
        "end": ml_end.isoformat(),
        "dataops_context": {
            "source_dag_id": DAG_ID,
            "mode": "historical_replay",
            "database_fingerprint": database_fingerprint(
                os.environ
            ),
            "source_run_id": parent_run_id,
            "day": readiness["day"],
            "processed_count": readiness["processed_count"],
            "aggregate_count": aggregation["lignes_agregees"],
            "database_correspondence_verified": True,
            "aggregation_task_completed": True,
            "kafka_zero_lag_observed": True,
            "kafka_observation": kafka,
            "automatic_promotion": False,
        },
    }

    return result



def should_trigger_mlops(**context):
    """Verifie les protections avant le declenchement."""

    if is_scheduled_run(context):
        return False

    result = context["ti"].xcom_pull(
        task_ids="validate_dataops_results"
    )

    if not (
        isinstance(result, dict)
        and result.get("mlops_trigger_authorized") is True
        and result.get("database_correspondence_verified") is True
        and result.get("aggregation_task_completed") is True
        and result.get("kafka_completion_verified") is True
        and result.get("automatic_promotion") is False
        and os.getenv(
            "DATAMLOPS_ENABLE_MLOPS_TRIGGER"
        ) == "1"
    ):
        return False

    configuration = result.get("mlops_conf")

    if not isinstance(configuration, dict):
        raise AirflowException(
            "Configuration inter-DAG absente."
        )

    if validate_dataops_context(
        configuration,
        database_fingerprint(os.environ),
    ) != "historical_replay":
        raise AirflowException(
            "Contexte DataOps obligatoire."
        )

    validate_kafka_observation(
        configuration["dataops_context"]["kafka_observation"],
        require_fresh=True,
    )

    return True



with DAG(
    dag_id=DAG_ID,
    description="Agregation et validation quotidienne DataOps",
    start_date=pendulum.datetime(
        2026, 12, 1, tz="UTC"
    ),
    schedule="0 2 * * *",
    render_template_as_native_obj=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "dataops-team",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": notify_task_failure,
    },
    tags=["dataops", "air-quality"],
) as dag:

    verify_task = PythonOperator(
        task_id="verify_processing_completeness",
        python_callable=verify_processing_completeness,
    )

    aggregate_task = PythonOperator(
        task_id="aggregate_daily_data",
        python_callable=aggregate_daily_data,
    )

    validate_task = PythonOperator(
        task_id="validate_dataops_results",
        python_callable=validate_dataops_results,
    )


    authorization_task = ShortCircuitOperator(
        task_id="authorize_mlops_trigger",
        python_callable=should_trigger_mlops,
    )

    trigger_task = TriggerDagRunOperator(
        task_id="trigger_mlops_pipeline",
        trigger_dag_id="air_quality_ml_pipeline",
        trigger_run_id=(
            "{{ ti.xcom_pull("
            "task_ids='validate_dataops_results'"
            ")['mlops_run_id'] }}"
        ),
        conf=(
            "{{ ti.xcom_pull("
            "task_ids='validate_dataops_results'"
            ")['mlops_conf'] }}"
        ),
        reset_dag_run=False,
        wait_for_completion=False,
        skip_when_already_exists=True,
    )

    (
        verify_task
        >> aggregate_task
        >> validate_task
        >> authorization_task
        >> trigger_task
    )
