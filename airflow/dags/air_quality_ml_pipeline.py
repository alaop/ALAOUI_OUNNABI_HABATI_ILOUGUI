"""Orchestration du pipeline Machine Learning de qualite de l'air."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pendulum

from airflow import DAG
from airflow.exceptions import AirflowException

from dataops_mlops_contract import (
    database_fingerprint,
    validate_dataops_context,
    validate_kafka_observation,
)
from airflow.operators.python import PythonOperator

from operators import MLflowTrackingOperator


DAG_ID = "air_quality_ml_pipeline"

PROJECT_ROOT = Path(
    os.environ.get(
        "DATAMLOPS_PROJECT_ROOT",
        str(Path(__file__).resolve().parents[2]),
    )
).resolve()

ML_PYTHON = os.environ.get(
    "DATAMLOPS_ML_PYTHON",
    str(PROJECT_ROOT / ".venv/bin/python"),
)

OUTPUT_ROOT = os.environ.get(
    "DATAMLOPS_PIPELINE_OUTPUT_ROOT",
    str(
        Path.home()
        / "DataMLOps-backups"
        / "lot11-airflow"
        / "pipeline-runs"
    ),
)

ENV_FILE = os.environ.get(
    "DATAMLOPS_PIPELINE_ENV_FILE",
    str(
        Path.home()
        / "DataMLOps-backups"
        / "lot04-lab"
        / "sources"
        / ".env"
    ),
)

TRACKING_URI = os.environ.get(
    "DATAMLOPS_TRACKING_URI",
    "http://127.0.0.1:5000",
)

RESULT_PREFIX = "DATAMLOPS_RESULT="

PIPELINE_COMMANDS = (
    "verify_data_readiness",
    "extract_dataset",
    "prepare_dataset",
    "train_models",
    "evaluate_models",
)


def make_pipeline_run_id(
    airflow_run_id: str,
) -> str:
    """Construit un identifiant stable compatible avec le pipeline."""

    if (
        not isinstance(airflow_run_id, str)
        or not airflow_run_id.strip()
    ):
        raise AirflowException(
            "Identifiant Airflow invalide."
        )

    digest = hashlib.sha256(
        f"{DAG_ID}:{airflow_run_id}".encode("utf-8")
    ).hexdigest()

    return f"airflow-{digest}"


def normalize_timestamp(value: str) -> str:
    """Convertit une date explicite vers UTC."""

    if not isinstance(value, str):
        raise AirflowException(
            "Date du pipeline invalide."
        )

    try:

        timestamp = datetime.fromisoformat(value)

    except ValueError as error:

        raise AirflowException(
            "Format temporel invalide."
        ) from error

    if timestamp.utcoffset() is None:
        raise AirflowException(
            "Le fuseau horaire est obligatoire."
        )

    return timestamp.astimezone(
        timezone.utc
    ).isoformat()


def resolve_interval(
    configuration: dict,
) -> tuple[str, str]:
    """Controle la fenetre temporelle du declenchement manuel."""

    if not isinstance(configuration, dict):
        raise AirflowException(
            "Configuration du DAG invalide."
        )

    if (
        "start" not in configuration
        or "end" not in configuration
    ):
        raise AirflowException(
            "Les dates start et end sont obligatoires."
        )

    start = normalize_timestamp(
        configuration["start"]
    )

    end = normalize_timestamp(
        configuration["end"]
    )

    if (
        datetime.fromisoformat(start)
        >= datetime.fromisoformat(end)
    ):
        raise AirflowException(
            "La date de debut doit preceder la date de fin."
        )

    if "dataops_context" in configuration:

        from dotenv import dotenv_values

        if not Path(ENV_FILE).is_file():
            raise AirflowException(
                "Configuration PostgreSQL introuvable."
            )

        expected = database_fingerprint(
            dotenv_values(ENV_FILE)
        )

        validate_dataops_context(
            configuration,
            expected,
        )

    return start, end


def interval_start(configuration: dict) -> str:
    return resolve_interval(configuration)[0]


def interval_end(configuration: dict) -> str:
    return resolve_interval(configuration)[1]


def current_git_commit() -> str:
    """Identifie le commit de reference du projet."""

    configured_commit = os.getenv(
        "DATAMLOPS_GIT_COMMIT"
    )

    if configured_commit is not None:

        if (
            len(configured_commit) != 40
            or any(
                char not in "0123456789abcdef"
                for char in configured_commit
            )
        ):
            raise AirflowException(
                "Commit de reference configure invalide."
            )

        return configured_commit


    try:

        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )

    except (
        OSError,
        subprocess.SubprocessError,
    ) as error:

        raise AirflowException(
            "Impossible de determiner le commit Git."
        ) from error

    commit = result.stdout.strip()

    if (
        len(commit) != 40
        or any(
            char not in "0123456789abcdef"
            for char in commit
        )
    ):
        raise AirflowException(
            "Empreinte Git invalide."
        )

    return commit


def build_ml_environment() -> dict[str, str]:
    """Separe les environnements Airflow et Machine Learning."""

    environment = os.environ.copy()

    for key in (
        "PYTHONHOME",
        "PYTHONPATH",
        "VIRTUAL_ENV",
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    ):
        environment.pop(key, None)

    executable = Path(ML_PYTHON)

    environment["VIRTUAL_ENV"] = str(
        executable.parent.parent
    )

    environment["PATH"] = (
        str(executable.parent)
        + os.pathsep
        + environment.get("PATH", "")
    )

    environment.update({
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONUNBUFFERED": "1",
        "OMP_NUM_THREADS": "2",
        "OPENBLAS_NUM_THREADS": "2",
        "MKL_NUM_THREADS": "2",
    })

    return environment


def parse_stage_result(
    output: str,
    command: str,
    pipeline_run_id: str,
) -> dict[str, Any]:
    """Controle le resultat leger retourne par le CLI."""

    results = [
        line[len(RESULT_PREFIX):]
        for line in output.splitlines()
        if line.startswith(RESULT_PREFIX)
    ]

    if len(results) != 1:
        raise AirflowException(
            "Resultat du pipeline absent ou ambigu."
        )

    try:

        result = json.loads(results[0])

    except json.JSONDecodeError as error:

        raise AirflowException(
            "Resultat JSON invalide."
        ) from error

    if not isinstance(result, dict):
        raise AirflowException(
            "Structure du resultat invalide."
        )

    expected = {
        "command": command,
        "run_id": pipeline_run_id,
        "status": "success",
    }

    for key, value in expected.items():

        if result.get(key) != value:

            raise AirflowException(
                f"Resultat non conforme : {key}"
            )

    if (
        "automatic_promotion" in result
        and result["automatic_promotion"] is not False
    ):
        raise AirflowException(
            "Promotion automatique interdite."
        )

    expected_stages = {
        "extract_dataset": "extraction",
        "prepare_dataset": "preparation",
        "train_models": "training",
        "evaluate_models": "evaluation",
    }

    if command == "verify_data_readiness":

        if "stage" in result:

            raise AirflowException(
                "Etape inattendue pour le controle de disponibilite."
            )

        if result.get("stage_status") != "data_available":

            raise AirflowException(
                "Disponibilite des donnees non confirmee."
            )

    elif command in expected_stages:

        if result.get("stage") != expected_stages[command]:

            raise AirflowException(
                "Correspondance commande-etape invalide."
            )

        if result.get("stage_status") != "complete":

            raise AirflowException(
                "Etape du pipeline incomplete."
            )

        if command in {"train_models", "evaluate_models"}:

            if result.get("automatic_promotion") is not False:

                raise AirflowException(
                    "Absence de garantie de non-promotion."
                )

    else:

        raise AirflowException(
            "Commande du pipeline non autorisee."
        )

    summary = expected.copy()

    for key in (
        "stage",
        "stage_status",
        "automatic_promotion",
    ):

        if key in result:
            summary[key] = result[key]

    return summary


def execute_pipeline_stage(
    command: str,
    **context: Any,
) -> dict[str, Any]:
    """Execute une etape ML hors de l'environnement Airflow."""

    if command not in PIPELINE_COMMANDS:

        raise AirflowException(
            "Commande du pipeline non autorisee."
        )

    dag_run = context.get("dag_run")

    if dag_run is None:

        raise AirflowException(
            "Contexte DagRun obligatoire."
        )

    start, end = resolve_interval(
        dag_run.conf or {}
    )

    pipeline_run_id = make_pipeline_run_id(
        dag_run.run_id
    )

    executable = Path(ML_PYTHON)

    if (
        not executable.is_absolute()
        or not executable.is_file()
        or not os.access(executable, os.X_OK)
    ):
        raise AirflowException(
            "Executable Python ML invalide."
        )

    if not Path(OUTPUT_ROOT).is_absolute():

        raise AirflowException(
            "Repertoire de sortie invalide."
        )

    arguments = [
        ML_PYTHON,
        "-u",
        "-m",
        "ml.pipeline_cli",
        command,
        "--run-id",
        pipeline_run_id,
        "--start",
        start,
        "--end",
        end,
        "--output-root",
        OUTPUT_ROOT,
    ]

    if command in {
        "verify_data_readiness",
        "extract_dataset",
    }:

        if not Path(ENV_FILE).is_file():

            raise AirflowException(
                "Configuration PostgreSQL introuvable."
            )

        arguments.extend([
            "--env-file",
            ENV_FILE,
        ])

    try:

        process = subprocess.run(
            arguments,
            cwd=PROJECT_ROOT,
            env=build_ml_environment(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=900,
            shell=False,
            check=False,
        )

    except subprocess.TimeoutExpired as error:

        raise AirflowException(
            f"Delai maximal depasse : {command}"
        ) from error

    except OSError as error:

        raise AirflowException(
            f"Impossible d'executer : {command}"
        ) from error

    if process.returncode != 0:

        raise AirflowException(
            f"Echec de {command} : "
            f"code {process.returncode}"
        )

    return parse_stage_result(
        process.stdout,
        command,
        pipeline_run_id,
    )


default_args = {
    "owner": "mlops-team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id=DAG_ID,
    description=(
        "Entrainement, evaluation et suivi MLflow "
        "des modeles de detection d'anomalies."
    ),
    start_date=pendulum.datetime(
        2026, 12, 1, tz="UTC"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=default_args,
    tags=[
        "datamlops",
        "mlops",
        "air-quality",
    ],
    user_defined_macros={
        "make_pipeline_run_id": make_pipeline_run_id,
        "interval_start": interval_start,
        "interval_end": interval_end,
        "current_git_commit": current_git_commit,
    },
) as dag:

    verify_data_readiness_task = PythonOperator(
        task_id="verify_data_readiness",
        python_callable=execute_pipeline_stage,
        op_kwargs={
            "command": "verify_data_readiness",
        },
        show_return_value_in_logs=False,
    )

    extract_dataset_task = PythonOperator(
        task_id="extract_dataset",
        python_callable=execute_pipeline_stage,
        op_kwargs={
            "command": "extract_dataset",
        },
        show_return_value_in_logs=False,
    )

    prepare_dataset_task = PythonOperator(
        task_id="prepare_dataset",
        python_callable=execute_pipeline_stage,
        op_kwargs={
            "command": "prepare_dataset",
        },
        show_return_value_in_logs=False,
    )

    train_models_task = PythonOperator(
        task_id="train_models",
        python_callable=execute_pipeline_stage,
        op_kwargs={
            "command": "train_models",
        },
        show_return_value_in_logs=False,
    )

    evaluate_models_task = PythonOperator(
        task_id="evaluate_models",
        python_callable=execute_pipeline_stage,
        op_kwargs={
            "command": "evaluate_models",
        },
        show_return_value_in_logs=False,
    )

    log_mlflow_experiments_task = MLflowTrackingOperator(
        task_id="log_mlflow_experiments",
        pipeline_run_id=(
            "{{ make_pipeline_run_id(run_id) }}"
        ),
        start=(
            "{{ interval_start(dag_run.conf) }}"
        ),
        end=(
            "{{ interval_end(dag_run.conf) }}"
        ),
        output_root=OUTPUT_ROOT,
        tracking_uri=TRACKING_URI,
        git_commit="{{ current_git_commit() }}",
        project_root=str(PROJECT_ROOT),
        python_executable=ML_PYTHON,
        process_timeout=900,
    )

    (
        verify_data_readiness_task
        >> extract_dataset_task
        >> prepare_dataset_task
        >> train_models_task
        >> evaluate_models_task
        >> log_mlflow_experiments_task
    )
