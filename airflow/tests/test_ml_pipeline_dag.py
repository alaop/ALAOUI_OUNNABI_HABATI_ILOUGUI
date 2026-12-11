"""Tests fonctionnels du DAG Machine Learning de qualite de l'air."""

from __future__ import annotations

import hashlib
import re

import pytest

from airflow.exceptions import AirflowException

from air_quality_ml_pipeline import (
    DAG_ID,
    interval_end,
    interval_start,
    make_pipeline_run_id,
    normalize_timestamp,
    resolve_interval,
)


# C.2.1 - Identifiants stables et intervalles temporels.


@pytest.mark.parametrize(
    "airflow_run_id",
    [
        "manual__2026-12-10T12:00:00+00:00",
        "scheduled__2026-12-10T12:00:00+00:00",
        "backfill__2026-12-10T12:00:00+00:00",
        "validation-lot11",
        "execution avec espaces",
        "execution/" + "a" * 250,
    ],
)
def test_pipeline_run_id_format(airflow_run_id):
    """Verifie la compatibilite avec les identifiants du pipeline."""

    result = make_pipeline_run_id(airflow_run_id)

    assert re.fullmatch(
        r"airflow-[0-9a-f]{64}",
        result,
    )

    assert len(result) == 72


def test_pipeline_run_id_is_deterministic():
    """Garantit la stabilite de l'identifiant pendant les retries."""

    airflow_run_id = (
        "manual__2026-12-10T12:00:00+00:00"
    )

    first = make_pipeline_run_id(airflow_run_id)

    for _ in range(10):

        assert make_pipeline_run_id(
            airflow_run_id
        ) == first


def test_pipeline_run_id_expected_hash():
    """Controle la construction exacte de l'identifiant."""

    airflow_run_id = "validation-c2-1"

    expected = hashlib.sha256(
        f"{DAG_ID}:{airflow_run_id}".encode("utf-8")
    ).hexdigest()

    assert make_pipeline_run_id(
        airflow_run_id
    ) == f"airflow-{expected}"


def test_distinct_airflow_runs_have_distinct_ids():
    """Verifie la separation des executions distinctes."""

    identifiers = {
        make_pipeline_run_id(f"manual__{index}")
        for index in range(100)
    }

    assert len(identifiers) == 100


@pytest.mark.parametrize(
    "invalid_run_id",
    [
        None,
        "",
        " ",
        "\t\n",
        123,
        True,
        [],
        {},
    ],
)
def test_invalid_pipeline_run_id(invalid_run_id):

    with pytest.raises(AirflowException):

        make_pipeline_run_id(invalid_run_id)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (
            "2026-12-10T12:00:00+00:00",
            "2026-12-10T12:00:00+00:00",
        ),
        (
            "2026-12-10T13:00:00+01:00",
            "2026-12-10T12:00:00+00:00",
        ),
        (
            "2026-12-10T07:00:00-05:00",
            "2026-12-10T12:00:00+00:00",
        ),
        (
            "2026-12-10T12:00:00Z",
            "2026-12-10T12:00:00+00:00",
        ),
        (
            "2026-12-10T12:05:41.695000+00:00",
            "2026-12-10T12:05:41.695000+00:00",
        ),
        (
            "2026-12-11T00:30:00+02:00",
            "2026-12-10T22:30:00+00:00",
        ),
        (
            "2026-12-10T17:30:00+05:30",
            "2026-12-10T12:00:00+00:00",
        ),
    ],
)
def test_timestamp_normalization(value, expected):

    assert normalize_timestamp(value) == expected


@pytest.mark.parametrize(
    "invalid_timestamp",
    [
        None,
        123,
        True,
        [],
        {},
        "",
        "invalid-date",
        "2026-12-10",
        "2026-12-10T12:00:00",
        "2026-02-30T12:00:00+00:00",
        "2026-12-10T25:00:00+00:00",
        "2026-12-10T12:00:00+25:00",
    ],
)
def test_invalid_timestamp(invalid_timestamp):

    with pytest.raises(AirflowException):

        normalize_timestamp(invalid_timestamp)


def test_resolve_valid_interval():

    configuration = {
        "start": "2026-12-10T12:05:41.695000+00:00",
        "end": "2026-12-10T12:35:41.561000+00:00",
    }

    assert resolve_interval(configuration) == (
        configuration["start"],
        configuration["end"],
    )


def test_resolve_interval_with_different_offsets():

    configuration = {
        "start": "2026-12-10T13:00:00+01:00",
        "end": "2026-12-10T07:30:00-05:00",
    }

    assert resolve_interval(configuration) == (
        "2026-12-10T12:00:00+00:00",
        "2026-12-10T12:30:00+00:00",
    )


@pytest.mark.parametrize(
    "invalid_configuration",
    [
        None,
        [],
        "invalid",
        {},
        {
            "start": "2026-12-10T12:00:00Z",
        },
        {
            "end": "2026-12-10T12:30:00Z",
        },
        {
            "start": "2026-12-10T12:00:00",
            "end": "2026-12-10T12:30:00Z",
        },
        {
            "start": "2026-12-10T12:00:00Z",
            "end": "2026-12-10T12:30:00",
        },
        {
            "start": "2026-12-10T12:30:00Z",
            "end": "2026-12-10T12:00:00Z",
        },
        {
            "start": "2026-12-10T12:00:00Z",
            "end": "2026-12-10T12:00:00Z",
        },
        {
            "start": "2026-12-10T13:00:00+01:00",
            "end": "2026-12-10T12:00:00Z",
        },
        {
            "start": None,
            "end": "2026-12-10T12:30:00Z",
        },
    ],
)
def test_invalid_interval(invalid_configuration):

    with pytest.raises(AirflowException):

        resolve_interval(invalid_configuration)


def test_interval_macros():

    configuration = {
        "start": "2026-12-10T13:00:00+01:00",
        "end": "2026-12-10T13:30:00+01:00",
    }

    assert interval_start(configuration) == (
        "2026-12-10T12:00:00+00:00"
    )

    assert interval_end(configuration) == (
        "2026-12-10T12:30:00+00:00"
    )


@pytest.mark.parametrize(
    "macro",
    [
        interval_start,
        interval_end,
    ],
)
def test_interval_macros_reject_invalid_configuration(macro):

    with pytest.raises(AirflowException):

        macro({})


def test_interval_configuration_is_not_modified():

    configuration = {
        "start": "2026-12-10T13:00:00+01:00",
        "end": "2026-12-10T13:30:00+01:00",
    }

    original = configuration.copy()

    resolve_interval(configuration)

    assert configuration == original


# C.2.2 - Construction et isolation des commandes CLI.

import json
import os
import subprocess

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import air_quality_ml_pipeline as pipeline_dag


POSTGRES_VARIABLES = (
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "POSTGRES_DB",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
)


@pytest.fixture
def c22_environment(tmp_path, monkeypatch):
    """Prepare un environnement de test sans services externes."""

    project = tmp_path / "project"
    project.mkdir()

    executable = (
        project / ".venv" / "bin" / "python"
    )

    executable.parent.mkdir(parents=True)

    executable.write_text(
        "#!/bin/sh\nexit 0\n",
        encoding="utf-8",
    )

    executable.chmod(0o700)

    output_root = tmp_path / "pipeline-runs"

    env_file = tmp_path / "database.env"

    env_file.write_text(
        "POSTGRES_HOST=database-test\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(
        pipeline_dag,
        "PROJECT_ROOT",
        project,
    )

    monkeypatch.setattr(
        pipeline_dag,
        "ML_PYTHON",
        str(executable),
    )

    monkeypatch.setattr(
        pipeline_dag,
        "OUTPUT_ROOT",
        str(output_root),
    )

    monkeypatch.setattr(
        pipeline_dag,
        "ENV_FILE",
        str(env_file),
    )

    dag_run = SimpleNamespace(
        run_id="manual__validation-c2-2",
        conf={
            "start": "2026-12-10T13:00:00+01:00",
            "end": "2026-12-10T13:30:00+01:00",
        },
    )

    return SimpleNamespace(
        project=project,
        executable=executable,
        output_root=output_root,
        env_file=env_file,
        dag_run=dag_run,
        run_id=make_pipeline_run_id(
            dag_run.run_id
        ),
    )


@pytest.mark.parametrize(
    "variable",
    [
        "PYTHONHOME",
        "PYTHONPATH",
        *POSTGRES_VARIABLES,
    ],
)
def test_c22_inherited_variable_removed(
    variable,
    monkeypatch,
    c22_environment,
):

    monkeypatch.setenv(
        variable,
        "inherited-test-value",
    )

    environment = (
        pipeline_dag.build_ml_environment()
    )

    assert variable not in environment

    assert os.environ[variable] == (
        "inherited-test-value"
    )


def test_c22_virtual_environment_replaced(
    monkeypatch,
    c22_environment,
):

    monkeypatch.setenv(
        "VIRTUAL_ENV",
        "/invalid/airflow/environment",
    )

    environment = (
        pipeline_dag.build_ml_environment()
    )

    assert environment["VIRTUAL_ENV"] == str(
        c22_environment.executable.parent.parent
    )

    assert os.environ["VIRTUAL_ENV"] == (
        "/invalid/airflow/environment"
    )


def test_c22_ml_path_priority(
    monkeypatch,
    c22_environment,
):

    monkeypatch.setenv(
        "PATH",
        "/usr/bin:/bin",
    )

    environment = (
        pipeline_dag.build_ml_environment()
    )

    assert environment["PATH"].split(
        os.pathsep
    ) == [
        str(c22_environment.executable.parent),
        "/usr/bin",
        "/bin",
    ]


@pytest.mark.parametrize(
    ("variable", "expected"),
    [
        ("PYTHONDONTWRITEBYTECODE", "1"),
        ("PYTHONUNBUFFERED", "1"),
        ("OMP_NUM_THREADS", "2"),
        ("OPENBLAS_NUM_THREADS", "2"),
        ("MKL_NUM_THREADS", "2"),
    ],
)
def test_c22_runtime_environment(
    variable,
    expected,
    monkeypatch,
    c22_environment,
):

    monkeypatch.setenv(
        variable,
        "99",
    )

    environment = (
        pipeline_dag.build_ml_environment()
    )

    assert environment[variable] == expected

    assert os.environ[variable] == "99"


def test_c22_unrelated_environment_preserved(
    monkeypatch,
    c22_environment,
):

    monkeypatch.setenv(
        "DATAMLOPS_TEST_MARKER",
        "preserved",
    )

    environment = (
        pipeline_dag.build_ml_environment()
    )

    assert environment[
        "DATAMLOPS_TEST_MARKER"
    ] == "preserved"


def test_c22_parent_environment_unchanged(
    monkeypatch,
    c22_environment,
):

    for variable in POSTGRES_VARIABLES:

        monkeypatch.setenv(
            variable,
            "test-value",
        )

    original = os.environ.copy()

    environment = (
        pipeline_dag.build_ml_environment()
    )

    assert os.environ.copy() == original

    assert all(
        variable not in environment
        for variable in POSTGRES_VARIABLES
    )


@pytest.mark.parametrize(
    ("command", "stage"),
    [
        ("verify_data_readiness", "readiness"),
        ("extract_dataset", "extraction"),
        ("prepare_dataset", "preparation"),
        ("train_models", "training"),
        ("evaluate_models", "evaluation"),
    ],
)
def test_c22_exact_cli_command(
    command,
    stage,
    monkeypatch,
    c22_environment,
):

    configuration = c22_environment

    response = {
        "command": command,
        "run_id": configuration.run_id,
        "status": "success",
        "stage": stage,
        "stage_status": "complete",
        "automatic_promotion": False,
    }

    if command == "verify_data_readiness":

        response.pop("stage")
        response["stage_status"] = "data_available"
        response.pop("automatic_promotion")

    process = subprocess.CompletedProcess(
        args=[],
        returncode=0,
        stdout=(
            "DATAMLOPS_RESULT="
            + json.dumps(response)
            + "\n"
        ),
        stderr="",
    )

    runner = Mock(return_value=process)

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    for variable in POSTGRES_VARIABLES:

        monkeypatch.setenv(
            variable,
            "unexpected-database",
        )

    result = pipeline_dag.execute_pipeline_stage(
        command,
        dag_run=configuration.dag_run,
    )

    expected = [
        str(configuration.executable),
        "-u",
        "-m",
        "ml.pipeline_cli",
        command,
        "--run-id",
        configuration.run_id,
        "--start",
        "2026-12-10T12:00:00+00:00",
        "--end",
        "2026-12-10T12:30:00+00:00",
        "--output-root",
        str(configuration.output_root),
    ]

    if command in {
        "verify_data_readiness",
        "extract_dataset",
    }:

        expected.extend([
            "--env-file",
            str(configuration.env_file),
        ])

    runner.assert_called_once()

    args, kwargs = runner.call_args

    assert args == (expected,)

    assert kwargs["cwd"] == configuration.project

    assert kwargs["shell"] is False

    assert kwargs["check"] is False

    assert kwargs["timeout"] == 900

    assert kwargs["capture_output"] is True

    assert kwargs["text"] is True

    assert kwargs["encoding"] == "utf-8"

    assert kwargs["errors"] == "replace"

    assert all(
        variable not in kwargs["env"]
        for variable in POSTGRES_VARIABLES
    )

    assert result == response


@pytest.mark.parametrize(
    "command",
    [
        "",
        "invalid_command",
        "log_mlflow_experiments",
        "train_models; echo invalid",
        None,
    ],
)
def test_c22_unauthorized_command(
    command,
    monkeypatch,
    c22_environment,
):

    runner = Mock()

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(AirflowException):

        pipeline_dag.execute_pipeline_stage(
            command,
            dag_run=c22_environment.dag_run,
        )

    runner.assert_not_called()


def test_c22_missing_dag_run(
    monkeypatch,
    c22_environment,
):

    runner = Mock()

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(AirflowException):

        pipeline_dag.execute_pipeline_stage(
            "train_models",
        )

    runner.assert_not_called()


def test_c22_invalid_interval_before_execution(
    monkeypatch,
    c22_environment,
):

    runner = Mock()

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    c22_environment.dag_run.conf = {}

    with pytest.raises(AirflowException):

        pipeline_dag.execute_pipeline_stage(
            "train_models",
            dag_run=c22_environment.dag_run,
        )

    runner.assert_not_called()


@pytest.mark.parametrize(
    "invalid_path",
    [
        "relative-python",
        "/nonexistent/python",
        "",
    ],
)
def test_c22_invalid_executable(
    invalid_path,
    monkeypatch,
    c22_environment,
):

    runner = Mock()

    monkeypatch.setattr(
        pipeline_dag,
        "ML_PYTHON",
        invalid_path,
    )

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(AirflowException):

        pipeline_dag.execute_pipeline_stage(
            "train_models",
            dag_run=c22_environment.dag_run,
        )

    runner.assert_not_called()


def test_c22_non_executable_file(
    monkeypatch,
    c22_environment,
):

    c22_environment.executable.chmod(0o600)

    runner = Mock()

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(AirflowException):

        pipeline_dag.execute_pipeline_stage(
            "train_models",
            dag_run=c22_environment.dag_run,
        )

    runner.assert_not_called()


def test_c22_relative_output_root(
    monkeypatch,
    c22_environment,
):

    monkeypatch.setattr(
        pipeline_dag,
        "OUTPUT_ROOT",
        "relative-output",
    )

    runner = Mock()

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(AirflowException):

        pipeline_dag.execute_pipeline_stage(
            "train_models",
            dag_run=c22_environment.dag_run,
        )

    runner.assert_not_called()


@pytest.mark.parametrize(
    "command",
    [
        "verify_data_readiness",
        "extract_dataset",
    ],
)
def test_c22_missing_database_env_file(
    command,
    monkeypatch,
    c22_environment,
):

    c22_environment.env_file.unlink()

    runner = Mock()

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(AirflowException):

        pipeline_dag.execute_pipeline_stage(
            command,
            dag_run=c22_environment.dag_run,
        )

    runner.assert_not_called()


@pytest.mark.parametrize(
    ("command", "stage"),
    [
        ("prepare_dataset", "preparation"),
        ("train_models", "training"),
        ("evaluate_models", "evaluation"),
    ],
)
def test_c22_non_database_stage_without_env_file(
    command,
    stage,
    monkeypatch,
    c22_environment,
):

    c22_environment.env_file.unlink()

    response = {
        "command": command,
        "run_id": c22_environment.run_id,
        "status": "success",
        "stage": stage,
        "stage_status": "complete",
        "automatic_promotion": False,
    }

    runner = Mock(
        return_value=subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout=(
                "DATAMLOPS_RESULT="
                + json.dumps(response)
            ),
            stderr="",
        )
    )

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    result = pipeline_dag.execute_pipeline_stage(
        command,
        dag_run=c22_environment.dag_run,
    )

    runner.assert_called_once()

    args, _ = runner.call_args

    assert "--env-file" not in args[0]

    assert result["status"] == "success"


def test_c22_paths_with_spaces(
    monkeypatch,
    c22_environment,
):

    output_root = (
        c22_environment.project
        / "output with spaces"
    )

    monkeypatch.setattr(
        pipeline_dag,
        "OUTPUT_ROOT",
        str(output_root),
    )

    response = {
        "command": "train_models",
        "run_id": c22_environment.run_id,
        "status": "success",
        "stage": "training",
        "stage_status": "complete",
        "automatic_promotion": False,
    }

    runner = Mock(
        return_value=subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout=(
                "DATAMLOPS_RESULT="
                + json.dumps(response)
            ),
            stderr="",
        )
    )

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    pipeline_dag.execute_pipeline_stage(
        "train_models",
        dag_run=c22_environment.dag_run,
    )

    args, kwargs = runner.call_args

    arguments = args[0]

    index = arguments.index("--output-root")

    assert arguments[index + 1] == str(
        output_root
    )

    assert kwargs["shell"] is False


# C.2.3 - Validation des resultats et gestion des erreurs.


C23_RUN_ID = "airflow-validation-c23"


def c23_result(command="train_models"):
    """Construit un resultat conforme au contrat CLI."""

    result = {
        "command": command,
        "run_id": C23_RUN_ID,
        "status": "success",
    }

    stages = {
        "extract_dataset": "extraction",
        "prepare_dataset": "preparation",
        "train_models": "training",
        "evaluate_models": "evaluation",
    }

    if command == "verify_data_readiness":

        result["stage_status"] = "data_available"

    else:

        result["stage"] = stages[command]
        result["stage_status"] = "complete"

    if command in {
        "train_models",
        "evaluate_models",
    }:

        result["automatic_promotion"] = False

    return result


def c23_encode(result):

    return (
        "DATAMLOPS_RESULT="
        + json.dumps(result)
        + "\n"
    )


@pytest.mark.parametrize(
    "command",
    pipeline_dag.PIPELINE_COMMANDS,
)
def test_c23_valid_stage_result(command):

    result = c23_result(command)

    assert pipeline_dag.parse_stage_result(
        c23_encode(result),
        command,
        C23_RUN_ID,
    ) == result


@pytest.mark.parametrize(
    "output",
    [
        "",
        "Message sans resultat",
        "DATAMLOPS_RESULT=",
        "DATAMLOPS_RESULT={invalid",
        "DATAMLOPS_RESULT=null",
        "DATAMLOPS_RESULT=[]",
        "DATAMLOPS_RESULT=123",
        "DATAMLOPS_RESULT=true",
        'DATAMLOPS_RESULT="success"',
    ],
)
def test_c23_invalid_json_result(output):

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            output,
            "train_models",
            C23_RUN_ID,
        )


def test_c23_duplicate_results():

    output = c23_encode(c23_result()) * 2

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            output,
            "train_models",
            C23_RUN_ID,
        )


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("command", "extract_dataset"),
        ("command", None),
        ("run_id", "incorrect-run"),
        ("run_id", None),
        ("status", "failed"),
        ("status", True),
        ("stage", "extraction"),
        ("stage", None),
        ("stage_status", "running"),
        ("stage_status", "failed"),
        ("stage_status", None),
        ("automatic_promotion", True),
        ("automatic_promotion", 0),
        ("automatic_promotion", "false"),
        ("automatic_promotion", None),
    ],
)
def test_c23_invalid_result_field(key, value):

    result = c23_result()

    result[key] = value

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            c23_encode(result),
            "train_models",
            C23_RUN_ID,
        )


@pytest.mark.parametrize(
    "key",
    [
        "command",
        "run_id",
        "status",
        "stage",
        "stage_status",
        "automatic_promotion",
    ],
)
def test_c23_missing_required_field(key):

    result = c23_result()

    result.pop(key)

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            c23_encode(result),
            "train_models",
            C23_RUN_ID,
        )


@pytest.mark.parametrize(
    "status",
    [
        "complete",
        "failed",
        "running",
        None,
        True,
    ],
)
def test_c23_invalid_readiness_status(status):

    result = c23_result(
        "verify_data_readiness"
    )

    result["stage_status"] = status

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            c23_encode(result),
            "verify_data_readiness",
            C23_RUN_ID,
        )


def test_c23_missing_readiness_status():

    result = c23_result(
        "verify_data_readiness"
    )

    result.pop("stage_status")

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            c23_encode(result),
            "verify_data_readiness",
            C23_RUN_ID,
        )


def test_c23_unexpected_readiness_stage():

    result = c23_result(
        "verify_data_readiness"
    )

    result["stage"] = "readiness"

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            c23_encode(result),
            "verify_data_readiness",
            C23_RUN_ID,
        )


@pytest.mark.parametrize(
    "command",
    [
        "extract_dataset",
        "prepare_dataset",
        "train_models",
        "evaluate_models",
    ],
)
def test_c23_stage_mismatch(command):

    result = c23_result(command)

    result["stage"] = "tracking"

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            c23_encode(result),
            command,
            C23_RUN_ID,
        )


def test_c23_evaluation_requires_no_promotion():

    result = c23_result("evaluate_models")

    result.pop("automatic_promotion")

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            c23_encode(result),
            "evaluate_models",
            C23_RUN_ID,
        )


def test_c23_unknown_command():

    result = c23_result()

    result["command"] = "unknown_command"

    with pytest.raises(AirflowException):

        pipeline_dag.parse_stage_result(
            c23_encode(result),
            "unknown_command",
            C23_RUN_ID,
        )


def test_c23_lightweight_summary():

    result = c23_result()

    expected = result.copy()

    result["unexpected_payload"] = [
        1, 2, 3
    ]

    assert pipeline_dag.parse_stage_result(
        c23_encode(result),
        "train_models",
        C23_RUN_ID,
    ) == expected


def test_c23_result_with_normal_logs():

    result = c23_result()

    output = (
        "Debut du traitement\n"
        + c23_encode(result)
        + "Fin du traitement\n"
    )

    assert pipeline_dag.parse_stage_result(
        output,
        "train_models",
        C23_RUN_ID,
    ) == result


@pytest.mark.parametrize(
    "returncode",
    [1, 2, 7, -15],
)
def test_c23_nonzero_exit_code(
    returncode,
    monkeypatch,
    c22_environment,
):

    result = c23_result()

    result["run_id"] = (
        c22_environment.run_id
    )

    runner = Mock(
        return_value=subprocess.CompletedProcess(
            args=[],
            returncode=returncode,
            stdout=c23_encode(result),
            stderr="Erreur simulee",
        )
    )

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(
        AirflowException,
        match=f"code {returncode}",
    ):

        pipeline_dag.execute_pipeline_stage(
            "train_models",
            dag_run=c22_environment.dag_run,
        )

    runner.assert_called_once()


def test_c23_subprocess_timeout(
    monkeypatch,
    c22_environment,
):

    runner = Mock(
        side_effect=subprocess.TimeoutExpired(
            cmd=["python"],
            timeout=900,
        )
    )

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(
        AirflowException,
        match="Delai maximal depasse",
    ):

        pipeline_dag.execute_pipeline_stage(
            "train_models",
            dag_run=c22_environment.dag_run,
        )


@pytest.mark.parametrize(
    "error",
    [
        OSError("Erreur simulee"),
        FileNotFoundError("Fichier absent"),
        PermissionError("Acces refuse"),
    ],
)
def test_c23_subprocess_launch_error(
    error,
    monkeypatch,
    c22_environment,
):

    runner = Mock(side_effect=error)

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(
        AirflowException,
        match="Impossible d'executer",
    ):

        pipeline_dag.execute_pipeline_stage(
            "train_models",
            dag_run=c22_environment.dag_run,
        )


def test_c23_success_exit_without_result(
    monkeypatch,
    c22_environment,
):

    runner = Mock(
        return_value=subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout="Aucun resultat",
            stderr="",
        )
    )

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(AirflowException):

        pipeline_dag.execute_pipeline_stage(
            "train_models",
            dag_run=c22_environment.dag_run,
        )


# C.2.4 - Rendu reel des templates Airflow.

from copy import deepcopy

from jinja2.exceptions import UndefinedError

from operators import MLflowTrackingOperator


C24_GIT_COMMIT = (
    "f6bcb7b17d230b17bf9b2792fa3993871dda1f75"
)

C24_AIRFLOW_RUN_ID = (
    "manual__2026-12-10T22:00:00+00:00"
)

C24_CONFIGURATION = {
    "start": "2026-12-10T13:05:41.695000+01:00",
    "end": "2026-12-10T13:35:41.561000+01:00",
}

C24_TEMPLATE_FIELDS = (
    "pipeline_run_id",
    "start",
    "end",
    "output_root",
    "tracking_uri",
    "git_commit",
)


@pytest.fixture
def c24_operator():
    """Isole une copie de la tache sans creer de DagRun."""

    original = pipeline_dag.dag.get_task(
        "log_mlflow_experiments"
    )

    return deepcopy(original)


def c24_context(
    run_id=C24_AIRFLOW_RUN_ID,
    configuration=None,
):

    if configuration is None:

        configuration = (
            C24_CONFIGURATION.copy()
        )

    return {
        "run_id": run_id,
        "dag_run": SimpleNamespace(
            run_id=run_id,
            conf=configuration,
        ),
    }


def c24_render(operator, context=None):
    """Utilise le moteur de rendu natif d'Airflow."""

    if context is None:

        context = c24_context()

    operator.render_template_fields(
        context=context,
        jinja_env=(
            pipeline_dag.dag.get_template_env()
        ),
    )

    return operator


def test_c24_operator_type(c24_operator):

    assert isinstance(
        c24_operator,
        MLflowTrackingOperator,
    )


def test_c24_template_fields(c24_operator):

    assert set(
        c24_operator.template_fields
    ) == set(C24_TEMPLATE_FIELDS)


@pytest.mark.parametrize(
    "field",
    [
        "pipeline_run_id",
        "start",
        "end",
        "git_commit",
    ],
)
def test_c24_initial_dynamic_template(
    field,
    c24_operator,
):

    value = getattr(c24_operator, field)

    assert isinstance(value, str)

    assert "{{" in value

    assert "}}" in value


def test_c24_render_pipeline_run_id(
    c24_operator,
):

    c24_render(c24_operator)

    assert c24_operator.pipeline_run_id == (
        make_pipeline_run_id(
            C24_AIRFLOW_RUN_ID
        )
    )


def test_c24_render_start_utc(c24_operator):

    c24_render(c24_operator)

    assert c24_operator.start == (
        "2026-12-10T12:05:41.695000+00:00"
    )


def test_c24_render_end_utc(c24_operator):

    c24_render(c24_operator)

    assert c24_operator.end == (
        "2026-12-10T12:35:41.561000+00:00"
    )


def test_c24_render_git_commit(c24_operator):

    c24_render(c24_operator)

    assert c24_operator.git_commit == (
        pipeline_dag.current_git_commit()
    )


@pytest.mark.parametrize(
    ("field", "configuration_name"),
    [
        ("output_root", "OUTPUT_ROOT"),
        ("tracking_uri", "TRACKING_URI"),
        ("python_executable", "ML_PYTHON"),
        ("project_root", "PROJECT_ROOT"),
    ],
)
def test_c24_configuration_preserved(
    field,
    configuration_name,
    c24_operator,
):

    c24_render(c24_operator)

    assert getattr(
        c24_operator,
        field,
    ) == str(
        getattr(
            pipeline_dag,
            configuration_name,
        )
    )


def test_c24_timeout_preserved(c24_operator):

    c24_render(c24_operator)

    assert c24_operator.process_timeout == 900


@pytest.mark.parametrize(
    "field",
    C24_TEMPLATE_FIELDS,
)
def test_c24_no_unresolved_template(
    field,
    c24_operator,
):

    c24_render(c24_operator)

    value = getattr(
        c24_operator,
        field,
    )

    assert isinstance(value, str)

    assert "{{" not in value

    assert "}}" not in value


def test_c24_rendered_configuration_valid(
    c24_operator,
):

    c24_render(c24_operator)

    c24_operator._validate_configuration()


def test_c24_exact_tracking_command(
    c24_operator,
):

    c24_render(c24_operator)

    c24_operator._validate_configuration()

    expected = [
        pipeline_dag.ML_PYTHON,
        "-u",
        "-m",
        "ml.pipeline_cli",
        "log_mlflow_experiments",
        "--run-id",
        make_pipeline_run_id(
            C24_AIRFLOW_RUN_ID
        ),
        "--start",
        "2026-12-10T12:05:41.695000+00:00",
        "--end",
        "2026-12-10T12:35:41.561000+00:00",
        "--output-root",
        pipeline_dag.OUTPUT_ROOT,
        "--tracking-uri",
        pipeline_dag.TRACKING_URI,
        "--git-commit",
        pipeline_dag.current_git_commit(),
    ]

    assert (
        c24_operator._build_command()
        == expected
    )


def test_c24_retry_template_stability():

    original = pipeline_dag.dag.get_task(
        "log_mlflow_experiments"
    )

    first_attempt = deepcopy(original)

    second_attempt = deepcopy(original)

    c24_render(first_attempt)

    c24_render(second_attempt)

    for field in C24_TEMPLATE_FIELDS:

        assert getattr(
            first_attempt,
            field,
        ) == getattr(
            second_attempt,
            field,
        )


def test_c24_distinct_runs_are_isolated():

    original = pipeline_dag.dag.get_task(
        "log_mlflow_experiments"
    )

    first = deepcopy(original)

    second = deepcopy(original)

    c24_render(
        first,
        c24_context(
            run_id="manual__first-run",
        ),
    )

    c24_render(
        second,
        c24_context(
            run_id="manual__second-run",
        ),
    )

    assert (
        first.pipeline_run_id
        != second.pipeline_run_id
    )


def test_c24_original_task_preserved(
    c24_operator,
):

    original = pipeline_dag.dag.get_task(
        "log_mlflow_experiments"
    )

    before = {
        field: getattr(original, field)
        for field in C24_TEMPLATE_FIELDS
    }

    c24_render(c24_operator)

    after = {
        field: getattr(original, field)
        for field in C24_TEMPLATE_FIELDS
    }

    assert before == after


def test_c24_configuration_not_modified(
    c24_operator,
):

    configuration = (
        C24_CONFIGURATION.copy()
    )

    before = configuration.copy()

    c24_render(
        c24_operator,
        c24_context(
            configuration=configuration,
        ),
    )

    assert configuration == before


@pytest.mark.parametrize(
    "configuration",
    [
        {},
        {
            "start": "2026-12-10T12:00:00Z",
        },
        {
            "end": "2026-12-10T12:30:00Z",
        },
        {
            "start": "2026-12-10T12:00:00",
            "end": "2026-12-10T12:30:00Z",
        },
        {
            "start": "2026-12-10T12:30:00Z",
            "end": "2026-12-10T12:00:00Z",
        },
        {
            "start": "2026-12-10T12:00:00Z",
            "end": "2026-12-10T12:00:00Z",
        },
    ],
)
def test_c24_invalid_interval_rejected(
    configuration,
    c24_operator,
):

    with pytest.raises(AirflowException):

        c24_render(
            c24_operator,
            c24_context(
                configuration=configuration,
            ),
        )


@pytest.mark.parametrize(
    "run_id",
    [
        "",
        " ",
        None,
    ],
)
def test_c24_invalid_run_id_rejected(
    run_id,
    c24_operator,
):

    with pytest.raises(AirflowException):

        c24_render(
            c24_operator,
            c24_context(
                run_id=run_id,
            ),
        )


def test_c24_missing_run_id_context(
    c24_operator,
):

    context = c24_context()

    context.pop("run_id")

    with pytest.raises(
        AirflowException,
        match="Identifiant Airflow invalide",
    ):

        c24_render(
            c24_operator,
            context,
        )


def test_c24_missing_dag_run_context(
    c24_operator,
):

    context = c24_context()

    context.pop("dag_run")

    with pytest.raises(UndefinedError):

        c24_render(
            c24_operator,
            context,
        )


def test_c24_no_execution_during_render(
    monkeypatch,
    c24_operator,
):

    execution = Mock(
        side_effect=AssertionError(
            "Execution interdite pendant le rendu"
        )
    )

    monkeypatch.setattr(
        c24_operator,
        "execute",
        execution,
    )

    c24_render(c24_operator)

    execution.assert_not_called()


def test_c24_git_reference_failure(
    monkeypatch,
    c24_operator,
):

    runner = Mock(
        side_effect=subprocess.CalledProcessError(
            returncode=128,
            cmd=["git", "rev-parse", "HEAD"],
        )
    )

    monkeypatch.setattr(
        pipeline_dag.subprocess,
        "run",
        runner,
    )

    with pytest.raises(
        AirflowException,
        match="Impossible de determiner",
    ):

        c24_render(c24_operator)
