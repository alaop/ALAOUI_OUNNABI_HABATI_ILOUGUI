"""Tests unitaires de la gestion des experiences MLflow."""

from dataclasses import FrozenInstanceError, replace
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import hashlib
import json

import pytest

from ml import tracking as tr


@pytest.fixture
def spec():
    return tr.TrackingRunSpec(
        experiment_id="EXP06",
        model="random_forest",
        feature_set="baseline",
        class_weight=None,
        random_state=42,
        initial_threshold=0.5,
        optimized_threshold=0.28,
        selected=True,
        model_sha256="a" * 64,
        predictions_sha256="b" * 64,
        training_report_sha256="c" * 64,
        selection_report_sha256="d" * 64,
        git_commit="e" * 40,
    )


@pytest.fixture
def scientific_run(spec):
    return SimpleNamespace(
        info=SimpleNamespace(
            run_id="run-test",
            experiment_id="2",
            lifecycle_stage="active",
            status="RUNNING",
            run_name=spec.run_name,
        ),
        data=SimpleNamespace(
            tags=spec.tags(),
            params={},
            metrics={},
        ),
    )


def test_sha256_file(tmp_path):
    path = tmp_path / "data.txt"
    path.write_bytes(b"DataMLOps")
    assert tr.sha256_file(path) == hashlib.sha256(
        b"DataMLOps"
    ).hexdigest()


def test_sha256_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        tr.sha256_file(tmp_path / "missing")


def test_read_json(tmp_path):
    path = tmp_path / "data.json"
    path.write_text('{"value": 42}', encoding="utf-8")
    assert tr.read_json(path) == {"value": 42}


@pytest.mark.parametrize("value", [[], 1, None, "text"])
def test_read_json_rejects_non_object(tmp_path, value):
    path = tmp_path / "data.json"
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(ValueError):
        tr.read_json(path)


@pytest.mark.parametrize(
    "uri, expected",
    [
        ("http://127.0.0.1:5000", "http://127.0.0.1:5000"),
        ("https://mlflow.example/", "https://mlflow.example"),
        ("http://localhost:8080/", "http://localhost:8080"),
    ],
)
def test_valid_tracking_uri(uri, expected):
    assert tr.validate_tracking_uri(uri) == expected


@pytest.mark.parametrize(
    "uri",
    [
        None,
        "",
        " ",
        " http://localhost",
        "file:///tmp/mlruns",
        "ftp://localhost",
        "http://",
        "http://user:password@localhost",
        "http://localhost/path",
        "http://localhost?x=1",
        "http://localhost#fragment",
        "http://localhost:0",
        "http://localhost:65536",
        "http://localhost:invalid",
    ],
)
def test_invalid_tracking_uri(uri):
    with pytest.raises(ValueError):
        tr.validate_tracking_uri(uri)


@pytest.mark.parametrize(
    "validator, length",
    [
        (tr.validate_sha256, 64),
        (tr.validate_git_commit, 40),
    ],
)
def test_valid_hash(validator, length):
    value = "a" * length
    assert validator(value) == value


@pytest.mark.parametrize(
    "validator, length",
    [
        (tr.validate_sha256, 64),
        (tr.validate_git_commit, 40),
    ],
)
@pytest.mark.parametrize(
    "kind",
    ["short", "long", "uppercase", "invalid", "none"],
)
def test_invalid_hash(validator, length, kind):
    values = {
        "short": "a" * (length - 1),
        "long": "a" * (length + 1),
        "uppercase": "A" * length,
        "invalid": "z" * length,
        "none": None,
    }
    with pytest.raises(ValueError):
        validator(values[kind])


@pytest.mark.parametrize("value", [0, 0.28, 0.5, 1])
def test_valid_threshold(value):
    assert tr.validate_threshold(value) == float(value)


@pytest.mark.parametrize(
    "value",
    [
        True, False, None, "0.5", -0.01, 1.01,
        float("nan"), float("inf"), float("-inf"),
    ],
)
def test_invalid_threshold(value):
    with pytest.raises(ValueError):
        tr.validate_threshold(value)


def test_spec_identity(spec):
    assert spec.run_name == (
        "EXP06 - random_forest - baseline - unweighted"
    )
    assert len(spec.run_key) == 64
    assert spec.run_key == replace(spec).run_key
    assert spec.tags()["datamlops.run_key"] == spec.run_key
    assert spec.tags()["datamlops.selected"] == "true"


def test_spec_immutable(spec):
    with pytest.raises(FrozenInstanceError):
        spec.selected = False


@pytest.mark.parametrize(
    "field, value",
    [
        ("experiment_id", "EXP10"),
        ("model", "unknown"),
        ("feature_set", "unknown"),
        ("class_weight", "unknown"),
        ("random_state", True),
        ("random_state", -1),
        ("random_state", 2**32),
        ("initial_threshold", -1),
        ("optimized_threshold", 2),
        ("selected", 1),
        ("model_sha256", "invalid"),
        ("predictions_sha256", "invalid"),
        ("training_report_sha256", "invalid"),
        ("selection_report_sha256", "invalid"),
        ("git_commit", "invalid"),
    ],
)
def test_invalid_spec(spec, field, value):
    with pytest.raises(ValueError):
        replace(spec, **{field: value})


@pytest.mark.parametrize(
    "field, value",
    [
        ("random_state", 43),
        ("optimized_threshold", 0.29),
        ("selected", False),
        ("feature_set", "enriched"),
        ("model_sha256", "f" * 64),
        ("git_commit", "a" * 40),
    ],
)
def test_run_key_changes(spec, field, value):
    assert replace(
        spec, **{field: value}
    ).run_key != spec.run_key


def test_build_client():
    with patch.object(tr, "MlflowClient") as constructor:
        tr.build_client("http://localhost:5000/")
        constructor.assert_called_once_with(
            tracking_uri="http://localhost:5000"
        )


def test_create_experiment():
    client = MagicMock()
    client.get_experiment_by_name.return_value = None
    client.create_experiment.return_value = "2"

    assert tr.ensure_experiment(client) == "2"

    client.create_experiment.assert_called_once()
    tags = client.create_experiment.call_args.kwargs["tags"]
    assert tags["scientific_experiment"] == "true"
    assert tags["project"] == "DataMLOps"


def test_reuse_experiment():
    client = MagicMock()
    client.get_experiment_by_name.return_value = SimpleNamespace(
        lifecycle_stage="active",
        experiment_id="2",
        tags={
            "scientific_experiment": "true",
            "project": "DataMLOps",
        },
    )

    assert tr.ensure_experiment(client) == "2"
    client.create_experiment.assert_not_called()


@pytest.mark.parametrize(
    "stage, tags",
    [
        ("deleted", {}),
        ("active", {}),
        (
            "active",
            {
                "scientific_experiment": "true",
                "project": "other",
            },
        ),
    ],
)
def test_reject_incompatible_experiment(stage, tags):
    client = MagicMock()
    client.get_experiment_by_name.return_value = SimpleNamespace(
        lifecycle_stage=stage,
        tags=tags,
    )

    with pytest.raises(RuntimeError):
        tr.ensure_experiment(client)

    client.create_experiment.assert_not_called()


def test_find_runs(spec):
    client = MagicMock()
    client.search_runs.return_value = []

    assert tr.find_runs(client, "2", spec.run_key) == []

    arguments = client.search_runs.call_args.kwargs

    assert arguments["experiment_ids"] == ["2"]
    assert spec.run_key in arguments["filter_string"]
    assert arguments["run_view_type"] == tr.ViewType.ALL


def test_verify_run_identity(spec, scientific_run):
    tr.verify_run_identity(scientific_run, spec, "2")


@pytest.mark.parametrize(
    "field, value",
    [
        ("experiment_id", "0"),
        ("lifecycle_stage", "deleted"),
        ("run_name", "incorrect"),
    ],
)
def test_invalid_run_identity(
    spec, scientific_run, field, value
):
    setattr(scientific_run.info, field, value)

    with pytest.raises(RuntimeError):
        tr.verify_run_identity(scientific_run, spec, "2")


def test_invalid_run_tag(spec, scientific_run):
    scientific_run.data.tags["project"] = "other"

    with pytest.raises(RuntimeError):
        tr.verify_run_identity(scientific_run, spec, "2")


def test_create_run(spec, scientific_run):
    client = MagicMock()
    client.search_runs.return_value = []
    client.create_run.return_value = scientific_run

    assert tr.ensure_run(client, "2", spec) == (
        "run-test", True
    )

    client.create_run.assert_called_once()


@pytest.mark.parametrize("status", ["RUNNING", "FINISHED"])
def test_reuse_run(spec, scientific_run, status):
    client = MagicMock()
    scientific_run.info.status = status
    client.search_runs.return_value = [scientific_run]

    assert tr.ensure_run(client, "2", spec) == (
        "run-test", False
    )

    client.create_run.assert_not_called()


def test_reject_duplicate_runs(spec, scientific_run):
    client = MagicMock()
    client.search_runs.return_value = [
        scientific_run, scientific_run
    ]

    with pytest.raises(RuntimeError):
        tr.ensure_run(client, "2", spec)

    client.create_run.assert_not_called()


def test_reject_failed_run(spec, scientific_run):
    client = MagicMock()
    scientific_run.info.status = "FAILED"
    client.search_runs.return_value = [scientific_run]

    with pytest.raises(RuntimeError):
        tr.ensure_run(client, "2", spec)


@pytest.mark.parametrize(
    "value, expected",
    [
        (None, "none"),
        (True, "true"),
        (False, "false"),
        (42, "42"),
        (0.28, "0.28"),
        ("baseline", "baseline"),
    ],
)
def test_normalize_parameter(value, expected):
    assert tr.normalize_parameter(value) == expected


@pytest.mark.parametrize(
    "value",
    ["", " ", [], {}, float("nan"), float("inf")],
)
def test_invalid_parameter(value):
    with pytest.raises(ValueError):
        tr.normalize_parameter(value)


@pytest.mark.parametrize("value", [0, 1, -1, 0.28])
def test_normalize_metric(value):
    assert tr.normalize_metric(value) == float(value)


@pytest.mark.parametrize(
    "value",
    [True, False, None, "1", float("nan"), float("inf")],
)
def test_invalid_metric(value):
    with pytest.raises(ValueError):
        tr.normalize_metric(value)


@pytest.fixture
def metrics():
    return {
        "accuracy": 0.8,
        "precision_anomaly": 0.75,
        "recall_anomaly": 0.6,
        "f1_anomaly": 2 / 3,
        "roc_auc": 0.85,
        "average_precision": 0.7,
        "tn": 13,
        "fp": 1,
        "fn": 3,
        "tp": 3,
    }


@pytest.mark.parametrize(
    "prefix",
    ["val_initial", "val_optimized", "test"],
)
def test_extract_metrics(metrics, prefix):
    result = tr.extract_metrics(metrics, prefix)

    assert len(result) == 10
    assert result[f"{prefix}_tp"] == 3.0
    assert result[f"{prefix}_accuracy"] == 0.8


@pytest.mark.parametrize(
    "field, value",
    [
        ("accuracy", 1.1),
        ("recall_anomaly", -0.1),
        ("tp", 1.5),
        ("fn", -1),
        ("roc_auc", float("nan")),
    ],
)
def test_invalid_extracted_metric(metrics, field, value):
    metrics[field] = value

    with pytest.raises(ValueError):
        tr.extract_metrics(metrics, "test")


def test_missing_metric(metrics):
    del metrics["accuracy"]

    with pytest.raises(ValueError):
        tr.extract_metrics(metrics, "test")


def test_invalid_metric_prefix(metrics):
    with pytest.raises(ValueError):
        tr.extract_metrics(metrics, "unknown")


def test_confusion_counts(metrics):
    tr.validate_confusion_counts(metrics, 20, 6)


@pytest.mark.parametrize(
    "observations, anomalies",
    [(21, 6), (20, 5)],
)
def test_invalid_confusion_counts(
    metrics, observations, anomalies
):
    with pytest.raises(ValueError):
        tr.validate_confusion_counts(
            metrics, observations, anomalies
        )


def test_verify_payload(scientific_run):
    client = MagicMock()
    scientific_run.data.params = {"seed": "42"}
    scientific_run.data.metrics = {"f1": 0.6}
    client.get_run.return_value = scientific_run

    tr.verify_logged_payload(
        client, "run-test", {"seed": 42}, {"f1": 0.6}
    )


@pytest.mark.parametrize(
    "params, metrics",
    [
        ({"seed": "43"}, {"f1": 0.6}),
        ({"seed": "42"}, {"accuracy": 0.6}),
        ({"seed": "42"}, {"f1": 0.7}),
    ],
)
def test_reject_invalid_payload(
    scientific_run, params, metrics
):
    client = MagicMock()
    scientific_run.data.params = params
    scientific_run.data.metrics = metrics
    client.get_run.return_value = scientific_run

    with pytest.raises(RuntimeError):
        tr.verify_logged_payload(
            client, "run-test", {"seed": 42}, {"f1": 0.6}
        )


def test_log_payload(scientific_run):
    client = MagicMock()
    client.get_run.return_value = scientific_run

    def persist(**kwargs):
        scientific_run.data.params = {
            item.key: item.value for item in kwargs["params"]
        }
        scientific_run.data.metrics = {
            item.key: item.value for item in kwargs["metrics"]
        }

    client.log_batch.side_effect = persist

    tr.log_scientific_payload(
        client, "run-test", {"seed": 42}, {"f1": 0.6}
    )

    client.log_batch.assert_called_once()

    metric = client.log_batch.call_args.kwargs["metrics"][0]

    assert metric.step == 0
    assert metric.value == 0.6

    client.set_tag.assert_called_once_with(
        "run-test",
        "datamlops.logging_state",
        "metrics_logged",
    )


@pytest.mark.parametrize(
    "condition",
    ["finished", "non_scientific", "existing", "wrong_state"],
)
def test_reject_payload_logging(scientific_run, condition):
    client = MagicMock()
    client.get_run.return_value = scientific_run

    if condition == "finished":
        scientific_run.info.status = "FINISHED"
    elif condition == "non_scientific":
        scientific_run.data.tags["scientific_experiment"] = "false"
    elif condition == "existing":
        scientific_run.data.params["seed"] = "42"
    else:
        scientific_run.data.tags["datamlops.logging_state"] = "complete"

    with pytest.raises(RuntimeError):
        tr.log_scientific_payload(
            client, "run-test", {"seed": 42}, {"f1": 0.6}
        )

    client.log_batch.assert_not_called()


def test_empty_payload():
    client = MagicMock()

    with pytest.raises(ValueError):
        tr.log_scientific_payload(client, "run-test", {}, {})

    client.log_batch.assert_not_called()


def test_prediction_equivalence():
    result = tr.verify_prediction_equivalence(
        [0.1, 0.28, 0.9],
        [0.1, 0.28, 0.9],
        0.28,
    )

    assert result["probability_checks"] == 3
    assert result["classification_checks"] == 3
    assert result["max_absolute_difference"] == 0.0


@pytest.mark.parametrize(
    "expected, actual",
    [
        ([], []),
        ([0.1], [0.1, 0.2]),
        ([[0.1]], [[0.1]]),
        ([float("nan")], [0.1]),
        ([0.1], [float("inf")]),
        ([-0.1], [0.1]),
        ([0.1], [1.1]),
    ],
)
def test_invalid_probability_vectors(expected, actual):
    with pytest.raises(ValueError):
        tr.verify_prediction_equivalence(
            expected, actual, 0.28
        )


@pytest.mark.parametrize("tolerance", [0, -1, float("nan")])
def test_invalid_tolerance(tolerance):
    with pytest.raises(ValueError):
        tr.verify_prediction_equivalence(
            [0.1], [0.1], 0.28, tolerance
        )


def test_probability_difference():
    with pytest.raises(RuntimeError, match="Probabilites"):
        tr.verify_prediction_equivalence(
            [0.1], [0.2], 0.28
        )


def test_threshold_crossing_within_tolerance():
    with pytest.raises(RuntimeError, match="Decisions"):
        tr.verify_prediction_equivalence(
            [0.28 - 1e-12], [0.28], 0.28
        )


def test_artifact_integrity(tmp_path):
    source = tmp_path / "source.txt"
    source.write_bytes(b"verified")

    downloaded = tmp_path / "downloaded.txt"
    downloaded.write_bytes(b"verified")

    client = MagicMock()
    client.download_artifacts.return_value = str(downloaded)

    result = tr.log_verified_artifact(
        client,
        "run-test",
        source,
        "evaluation",
        tmp_path / "downloads",
    )

    assert result["verified"] is True
    assert result["sha256"] == tr.sha256_file(source)
    assert result["artifact_path"] == "evaluation/source.txt"


def test_corrupted_artifact(tmp_path):
    source = tmp_path / "source.txt"
    source.write_bytes(b"original")

    downloaded = tmp_path / "downloaded.txt"
    downloaded.write_bytes(b"modified")

    client = MagicMock()
    client.download_artifacts.return_value = str(downloaded)

    with pytest.raises(RuntimeError):
        tr.log_verified_artifact(
            client, "run-test", source,
            "evaluation", tmp_path / "downloads"
        )


@pytest.mark.parametrize(
    "destination", ["/absolute", "../escape", "a/../b"]
)
def test_invalid_artifact_path(tmp_path, destination):
    source = tmp_path / "source.txt"
    source.write_text("test", encoding="utf-8")

    client = MagicMock()

    with pytest.raises(ValueError):
        tr.log_verified_artifact(
            client, "run-test", source,
            destination, tmp_path / "downloads"
        )

    client.log_artifact.assert_not_called()


def test_missing_artifact(tmp_path):
    client = MagicMock()

    with pytest.raises(FileNotFoundError):
        tr.log_verified_artifact(
            client, "run-test", tmp_path / "missing",
            "evaluation", tmp_path / "downloads"
        )

    client.log_artifact.assert_not_called()


@pytest.fixture
def native_client(scientific_run):
    client = MagicMock()
    client.get_run.return_value = scientific_run
    client.search_logged_models.return_value = []

    model = SimpleNamespace(
        model_id="model-test",
        experiment_id="2",
        source_run_id="run-test",
    )

    client.create_logged_model.return_value = model
    client.get_logged_model.return_value = model

    return client


def call_native_model():
    return tr.log_native_model(
        pipeline=object(),
        run_id="run-test",
        name="exp06",
        signature=None,
        metadata={"decision_threshold": 0.28},
        trusted_types=["numpy.dtype"],
    )


def test_native_model_explicit_experiment(native_client):
    with patch("mlflow.MlflowClient", return_value=native_client):
        with patch("mlflow.sklearn.log_model") as logger:
            logger.return_value.model_id = "model-test"

            result = call_native_model()

            assert result.model_id == "model-test"

            creation = (
                native_client.create_logged_model.call_args.kwargs
            )

            assert creation["experiment_id"] == "2"
            assert creation["source_run_id"] == "run-test"

            arguments = logger.call_args.kwargs

            assert arguments["model_id"] == "model-test"
            assert arguments["run_id"] == "run-test"
            assert arguments["serialization_format"] == "skops"
            assert arguments["step"] == 1
            assert arguments["skops_trusted_types"] == ["numpy.dtype"]


def test_native_model_duplicate(native_client):
    native_client.search_logged_models.return_value = [
        SimpleNamespace(source_run_id="run-test")
    ]

    with patch("mlflow.MlflowClient", return_value=native_client):
        with patch("mlflow.sklearn.log_model") as logger:
            with pytest.raises(RuntimeError):
                call_native_model()

            logger.assert_not_called()
            native_client.create_logged_model.assert_not_called()


def test_native_model_finished_run(native_client):
    native_client.get_run.return_value.info.status = "FINISHED"

    with patch("mlflow.MlflowClient", return_value=native_client):
        with patch("mlflow.sklearn.log_model") as logger:
            with pytest.raises(ValueError):
                call_native_model()

            logger.assert_not_called()
            native_client.create_logged_model.assert_not_called()


@pytest.mark.parametrize(
    "field, value",
    [
        ("experiment_id", "0"),
        ("source_run_id", "other-run"),
    ],
)
def test_native_model_wrong_identity(
    native_client, field, value
):
    setattr(
        native_client.create_logged_model.return_value,
        field,
        value,
    )

    with patch("mlflow.MlflowClient", return_value=native_client):
        with patch("mlflow.sklearn.log_model") as logger:
            with pytest.raises(RuntimeError):
                call_native_model()

            logger.assert_not_called()


def test_native_model_changed_id(native_client):
    with patch("mlflow.MlflowClient", return_value=native_client):
        with patch("mlflow.sklearn.log_model") as logger:
            logger.return_value.model_id = "wrong-model"

            with pytest.raises(RuntimeError):
                call_native_model()


def test_native_model_wrong_final_experiment(native_client):
    native_client.get_logged_model.return_value = SimpleNamespace(
        experiment_id="0"
    )

    with patch("mlflow.MlflowClient", return_value=native_client):
        with patch("mlflow.sklearn.log_model") as logger:
            logger.return_value.model_id = "model-test"

            with pytest.raises(RuntimeError):
                call_native_model()
