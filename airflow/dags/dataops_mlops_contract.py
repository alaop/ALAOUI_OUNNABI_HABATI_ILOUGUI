"""Contrat de liaison entre DataOps et MLOps."""

from datetime import date, datetime, timedelta, timezone
import hashlib
import json

from airflow.exceptions import AirflowException


MAX_KAFKA_OBSERVATION_AGE = 30


def parse_contract_timestamp(value):
    """Normalise une date avec fuseau horaire."""

    if not isinstance(value, str):
        raise AirflowException("Date du contrat invalide.")

    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError as error:
        raise AirflowException(
            "Format temporel du contrat invalide."
        ) from error

    if timestamp.utcoffset() is None:
        raise AirflowException(
            "Fuseau horaire du contrat obligatoire."
        )

    return timestamp.astimezone(timezone.utc)


def database_fingerprint(config):
    """Identifie la configuration PostgreSQL sans secret."""

    fields = (
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
    )

    values = {}

    for field in fields:
        value = config.get(field)

        if not isinstance(value, str) or not value.strip():
            raise AirflowException(
                f"Configuration PostgreSQL incomplete : {field}"
            )

        values[field] = value.strip()

    if values["POSTGRES_HOST"] == "localhost":
        values["POSTGRES_HOST"] = "127.0.0.1"

    try:
        port = int(values["POSTGRES_PORT"])
    except ValueError as error:
        raise AirflowException(
            "Port PostgreSQL invalide."
        ) from error

    if not 1 <= port <= 65535:
        raise AirflowException(
            "Port PostgreSQL hors limites."
        )

    values["POSTGRES_PORT"] = str(port)

    payload = json.dumps(
        values,
        sort_keys=True,
        separators=(",", ":"),
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()


def validate_kafka_observation(
    observation,
    require_fresh=False,
    now=None,
):
    """Valide les offsets et leur date d'observation."""

    if not isinstance(observation, dict):
        raise AirflowException("Observation Kafka absente.")

    if observation.get("group_id") != "phase1-consumer":
        raise AirflowException("Groupe Kafka invalide.")

    if observation.get("topic") != "raw_data":
        raise AirflowException("Topic Kafka invalide.")

    if (
        type(observation.get("total_lag")) is not int
        or observation["total_lag"] != 0
    ):
        raise AirflowException("Retard Kafka non nul.")

    partitions = observation.get("partitions")

    if not isinstance(partitions, list) or not partitions:
        raise AirflowException("Partitions Kafka absentes.")

    count = observation.get("partition_count")

    if type(count) is not int or count != len(partitions):
        raise AirflowException(
            "Nombre de partitions incoherent."
        )

    identifiers = set()

    for item in partitions:

        if not isinstance(item, dict):
            raise AirflowException(
                "Partition Kafka invalide."
            )

        for key in (
            "partition",
            "end_offset",
            "committed_offset",
            "lag",
        ):
            value = item.get(key)

            if type(value) is not int or value < 0:
                raise AirflowException(
                    "Offset Kafka invalide."
                )

        partition = item["partition"]

        if partition in identifiers:
            raise AirflowException(
                "Partition Kafka dupliquee."
            )

        identifiers.add(partition)

        if (
            item["lag"] != 0
            or item["committed_offset"]
            != item["end_offset"]
        ):
            raise AirflowException(
                "Offsets Kafka incoherents."
            )

    observed_at = parse_contract_timestamp(
        observation.get("observed_at")
    )

    reference = now or datetime.now(timezone.utc)

    age = (reference - observed_at).total_seconds()

    if age < 0:
        raise AirflowException(
            "Observation Kafka situee dans le futur."
        )

    if require_fresh and age > MAX_KAFKA_OBSERVATION_AGE:
        raise AirflowException(
            "Observation Kafka expiree."
        )

    return age


def validate_dataops_context(
    configuration,
    expected_fingerprint,
):
    """Valide le contexte transmis au pipeline ML."""

    if not isinstance(configuration, dict):
        raise AirflowException(
            "Configuration MLOps invalide."
        )

    if "dataops_context" not in configuration:
        return "manual"

    context = configuration["dataops_context"]

    if not isinstance(context, dict):
        raise AirflowException(
            "Contexte DataOps invalide."
        )

    if context.get("mode") != "historical_replay":
        raise AirflowException(
            "Mode DataOps non pris en charge."
        )

    if (
        context.get("source_dag_id")
        != "air_quality_daily_pipeline"
    ):
        raise AirflowException(
            "DAG source invalide."
        )

    run_id = context.get("source_run_id")

    if not isinstance(run_id, str) or not run_id.strip():
        raise AirflowException(
            "Identifiant DataOps absent."
        )

    for field in (
        "database_correspondence_verified",
        "aggregation_task_completed",
        "kafka_zero_lag_observed",
    ):
        if context.get(field) is not True:
            raise AirflowException(
                f"Controle DataOps non valide : {field}"
            )

    if context.get("automatic_promotion") is not False:
        raise AirflowException(
            "Promotion automatique interdite."
        )

    for field in (
        "processed_count",
        "aggregate_count",
    ):
        value = context.get(field)

        if type(value) is not int or value <= 0:
            raise AirflowException(
                f"Comptage DataOps invalide : {field}"
            )

    try:
        day = date.fromisoformat(context["day"])
    except (KeyError, TypeError, ValueError) as error:
        raise AirflowException(
            "Journee DataOps invalide."
        ) from error

    day_start = datetime(
        day.year,
        day.month,
        day.day,
        tzinfo=timezone.utc,
    )

    day_end = day_start + timedelta(days=1)

    start = parse_contract_timestamp(
        configuration.get("start")
    )

    end = parse_contract_timestamp(
        configuration.get("end")
    )

    if not day_start <= start < end <= day_end:
        raise AirflowException(
            "Intervalle MLOps hors de la journee DataOps."
        )

    if (
        context.get("database_fingerprint")
        != expected_fingerprint
    ):
        raise AirflowException(
            "Sources PostgreSQL DataOps/MLOps incompatibles."
        )

    validate_kafka_observation(
        context.get("kafka_observation"),
        require_fresh=False,
    )

    return "historical_replay"
