"""Tests unitaires de l'operateur personnalise MLflow."""

import json
import signal
import subprocess

from pathlib import Path
from unittest.mock import Mock

import pytest

from airflow.exceptions import AirflowException
from airflow.models import BaseOperator

from operators import MLflowTrackingOperator


@pytest.fixture
def operator(tmp_path):
    """Construit un operateur dans un environnement de test."""

    project = Path(__file__).resolve().parents[2]

    return MLflowTrackingOperator(
        task_id="test_mlflow_tracking",
        pipeline_run_id="test-operator-001",
        start="2026-12-10T12:00:00+00:00",
        end="2026-12-10T12:30:00+00:00",
        output_root=str(tmp_path / "runs"),
        tracking_uri="http://127.0.0.1:5000",
        git_commit="a" * 40,
        project_root=str(project),
        python_executable=str(
            project / ".venv/bin/python"
        ),
        process_timeout=900,
    )


@pytest.fixture
def payload(operator):
    """Construit un resultat MLflow conforme."""

    return {
        "command": "log_mlflow_experiments",
        "run_id": operator.pipeline_run_id,
        "status": "success",
        "stage": "tracking",
        "stage_status": "complete",
        "runs_completed": 9,
        "native_models_verified": 9,
        "automatic_promotion": False,
        "mlflow_experiment_id": "42",
    }


def encode_result(payload):
    return (
        "DATAMLOPS_RESULT="
        + json.dumps(payload)
        + "\n"
    )


@pytest.fixture
def simulated_process(monkeypatch, payload):
    """Simule un processus ML sans connexion distante."""

    process = Mock()

    process.pid = 12345

    process.returncode = 0

    process.poll.return_value = 0

    process.communicate.return_value = (
        encode_result(payload),
        "",
    )

    launcher = Mock(return_value=process)

    monkeypatch.setattr(
        "operators.mlflow_operator.subprocess.Popen",
        launcher,
    )

    return launcher, process


def test_operator_inheritance(operator):
    assert isinstance(operator, BaseOperator)


def test_template_fields(operator):
    assert set(operator.template_fields) == {
        "pipeline_run_id",
        "start",
        "end",
        "output_root",
        "tracking_uri",
        "git_commit",
    }


def test_valid_configuration(operator):
    operator._validate_configuration()


@pytest.mark.parametrize(
    "run_id",
    [
        "",
        "../outside",
        "/tmp/outside",
        "manual__2026:12:10",
        "a" * 129,
        None,
    ],
)
def test_invalid_run_id(operator, run_id):
    operator.pipeline_run_id = run_id

    with pytest.raises(AirflowException):
        operator._validate_configuration()


@pytest.mark.parametrize(
    "start,end",
    [
        (
            "invalid",
            "2026-12-10T12:30:00+00:00",
        ),
        (
            "2026-12-10T12:00:00",
            "2026-12-10T12:30:00",
        ),
        (
            "2026-12-10T12:30:00+00:00",
            "2026-12-10T12:30:00+00:00",
        ),
        (
            "2026-12-10T13:00:00+00:00",
            "2026-12-10T12:30:00+00:00",
        ),
    ],
)
def test_invalid_time_interval(operator, start, end):
    operator.start = start
    operator.end = end

    with pytest.raises(AirflowException):
        operator._validate_configuration()


@pytest.mark.parametrize(
    "commit",
    ["", "abc123", "z" * 40, None],
)
def test_invalid_git_commit(operator, commit):
    operator.git_commit = commit

    with pytest.raises(AirflowException):
        operator._validate_configuration()


@pytest.mark.parametrize(
    "uri",
    [
        "",
        "file:///tmp/mlruns",
        "sqlite:///mlflow.db",
        "ftp://localhost",
        "http://",
        "http://user:password@localhost:5000",
        "http://localhost:5000?token=secret",
        "http://localhost:5000#fragment",
        "http://localhost:invalid",
    ],
)
def test_invalid_tracking_uri(operator, uri):
    operator.tracking_uri = uri

    with pytest.raises(AirflowException):
        operator._validate_configuration()


@pytest.mark.parametrize(
    "timeout",
    [0, -1, True, 1.5, "900"],
)
def test_invalid_timeout(operator, timeout):
    operator.process_timeout = timeout

    with pytest.raises(AirflowException):
        operator._validate_configuration()


def test_relative_output_root_rejected(operator):
    operator.output_root = "relative/runs"

    with pytest.raises(AirflowException):
        operator._validate_configuration()


def test_invalid_project_root(operator, tmp_path):
    operator.project_root = str(
        tmp_path / "missing-project"
    )

    with pytest.raises(AirflowException):
        operator._validate_configuration()


def test_invalid_python_executable(operator, tmp_path):
    operator.python_executable = str(
        tmp_path / "missing-python"
    )

    with pytest.raises(AirflowException):
        operator._validate_configuration()


def test_command_structure(operator):
    command = operator._build_command()

    assert command == [
        operator.python_executable,
        "-u",
        "-m",
        "ml.pipeline_cli",
        "log_mlflow_experiments",
        "--run-id",
        operator.pipeline_run_id,
        "--start",
        operator.start,
        "--end",
        operator.end,
        "--output-root",
        operator.output_root,
        "--tracking-uri",
        operator.tracking_uri,
        "--git-commit",
        operator.git_commit,
    ]


def test_environment_isolation(operator, monkeypatch):
    keys = [
        "PYTHONHOME",
        "PYTHONPATH",
        "VIRTUAL_ENV",
        "MLFLOW_TRACKING_URI",
        "MLFLOW_REGISTRY_URI",
    ]

    for key in keys:
        monkeypatch.setenv(key, "original-value")

    environment = operator._build_environment()

    for key in keys:
        if key != "VIRTUAL_ENV":
            assert key not in environment

    assert environment["VIRTUAL_ENV"] == str(
        Path(operator.python_executable).parent.parent
    )

    assert environment["OMP_NUM_THREADS"] == "2"
    assert environment["OPENBLAS_NUM_THREADS"] == "2"
    assert environment["MKL_NUM_THREADS"] == "2"

    import os

    for key in keys:
        assert os.environ[key] == "original-value"


def test_valid_result(operator, payload):
    assert operator._parse_result(
        encode_result(payload)
    ) == payload


def test_result_with_additional_logs(operator, payload):
    output = (
        "Demarrage du suivi\n"
        + encode_result(payload)
        + "Fin du traitement\n"
    )

    assert operator._parse_result(output) == payload


def test_missing_result(operator):
    with pytest.raises(AirflowException):
        operator._parse_result("Aucun resultat")


def test_duplicate_result(operator, payload):
    output = encode_result(payload) * 2

    with pytest.raises(AirflowException):
        operator._parse_result(output)


@pytest.mark.parametrize(
    "output",
    [
        "DATAMLOPS_RESULT={invalid}",
        "DATAMLOPS_RESULT=[]",
        "DATAMLOPS_RESULT=null",
        "DATAMLOPS_RESULT=42",
    ],
)
def test_invalid_json_result(operator, output):
    with pytest.raises(AirflowException):
        operator._parse_result(output)


@pytest.mark.parametrize(
    "field,value",
    [
        ("command", "train_models"),
        ("run_id", "another-run"),
        ("status", "failed"),
        ("stage", "training"),
        ("stage_status", "running"),
        ("runs_completed", 8),
        ("runs_completed", 9.0),
        ("native_models_verified", 8),
        ("automatic_promotion", True),
        ("automatic_promotion", 0),
        ("mlflow_experiment_id", ""),
        ("mlflow_experiment_id", 42),
        ("mlflow_experiment_id", "invalid"),
    ],
)
def test_incompatible_result(
    operator,
    payload,
    field,
    value,
):
    payload[field] = value

    with pytest.raises(AirflowException):
        operator._parse_result(
            encode_result(payload)
        )


@pytest.mark.parametrize(
    "field",
    [
        "command",
        "run_id",
        "status",
        "stage",
        "stage_status",
        "runs_completed",
        "native_models_verified",
        "automatic_promotion",
        "mlflow_experiment_id",
    ],
)
def test_missing_result_field(
    operator,
    payload,
    field,
):
    del payload[field]

    with pytest.raises(AirflowException):
        operator._parse_result(
            encode_result(payload)
        )


def test_result_excludes_unexpected_data(operator, payload):
    expected = payload.copy()

    payload["unexpected"] = "extra-data"

    assert operator._parse_result(
        encode_result(payload)
    ) == expected


def test_successful_execution(
    operator,
    payload,
    simulated_process,
):
    launcher, process = simulated_process

    result = operator.execute({})

    assert result == payload

    launcher.assert_called_once()

    options = launcher.call_args.kwargs

    assert options["shell"] is False
    assert options["start_new_session"] is True

    assert options["cwd"] == operator.project_root

    process.communicate.assert_called_once_with(
        timeout=operator.process_timeout
    )

    assert operator._process is None


def test_failed_process(operator, simulated_process):
    launcher, process = simulated_process

    process.returncode = 1

    with pytest.raises(AirflowException):
        operator.execute({})

    assert operator._process is None


def test_process_launch_failure(operator, monkeypatch):
    launcher = Mock(
        side_effect=OSError("Echec simule")
    )

    monkeypatch.setattr(
        "operators.mlflow_operator.subprocess.Popen",
        launcher,
    )

    with pytest.raises(AirflowException):
        operator.execute({})

    assert operator._process is None


def test_invalid_configuration_prevents_launch(
    operator,
    simulated_process,
):
    launcher, process = simulated_process

    operator.pipeline_run_id = "../invalid"

    with pytest.raises(AirflowException):
        operator.execute({})

    launcher.assert_not_called()


def test_process_timeout(
    operator,
    simulated_process,
    monkeypatch,
):
    launcher, process = simulated_process

    process.communicate.side_effect = (
        subprocess.TimeoutExpired(
            cmd="test",
            timeout=900,
        )
    )

    process.poll.side_effect = [None, 0]

    kill_group = Mock()

    monkeypatch.setattr(
        "operators.mlflow_operator.os.killpg",
        kill_group,
    )

    with pytest.raises(
        AirflowException,
        match="Delai maximal",
    ):
        operator.execute({})

    kill_group.assert_called_once_with(
        process.pid,
        signal.SIGTERM,
    )

    process.wait.assert_called_once_with(
        timeout=10
    )

    assert operator._process is None


def test_process_forced_stop(
    operator,
    monkeypatch,
):
    process = Mock()

    process.pid = 12345

    process.poll.return_value = None

    process.wait.side_effect = [
        subprocess.TimeoutExpired(
            cmd="test",
            timeout=10,
        ),
        0,
    ]

    kill_group = Mock()

    monkeypatch.setattr(
        "operators.mlflow_operator.os.killpg",
        kill_group,
    )

    operator._process = process

    operator._stop_process()

    assert kill_group.call_count == 2

    assert kill_group.call_args_list[0].args == (
        process.pid,
        signal.SIGTERM,
    )

    assert kill_group.call_args_list[1].args == (
        process.pid,
        signal.SIGKILL,
    )


def test_on_kill_active_process(
    operator,
    monkeypatch,
):
    process = Mock()

    process.pid = 12345

    process.poll.return_value = None

    kill_group = Mock()

    monkeypatch.setattr(
        "operators.mlflow_operator.os.killpg",
        kill_group,
    )

    operator._process = process

    operator.on_kill()

    kill_group.assert_called_once_with(
        process.pid,
        signal.SIGTERM,
    )


def test_on_kill_without_process(
    operator,
    monkeypatch,
):
    kill_group = Mock()

    monkeypatch.setattr(
        "operators.mlflow_operator.os.killpg",
        kill_group,
    )

    operator.on_kill()

    kill_group.assert_not_called()


def test_completed_process_not_terminated(
    operator,
    monkeypatch,
):
    process = Mock()

    process.poll.return_value = 0

    kill_group = Mock()

    monkeypatch.setattr(
        "operators.mlflow_operator.os.killpg",
        kill_group,
    )

    operator._process = process

    operator._stop_process()

    kill_group.assert_not_called()


def test_process_already_disappeared(
    operator,
    monkeypatch,
):
    process = Mock()

    process.pid = 12345

    process.poll.return_value = None

    kill_group = Mock(
        side_effect=ProcessLookupError
    )

    monkeypatch.setattr(
        "operators.mlflow_operator.os.killpg",
        kill_group,
    )

    operator._process = process

    operator._stop_process()

    kill_group.assert_called_once()

    process.wait.assert_not_called()
