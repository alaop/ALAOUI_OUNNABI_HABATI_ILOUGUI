"""Tests d'integration MLflow dans une base temporaire."""

import hashlib

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
import pytest
import skops.io

from mlflow.entities import LoggedModelStatus
from mlflow.models import infer_signature
from sklearn.dummy import DummyClassifier

from ml import tracking as tr


@pytest.fixture(scope="module")
def isolated_tracking(tmp_path_factory):
    directory = tmp_path_factory.mktemp("tracking-isolated")
    database = directory / "tracking.db"
    artifacts = directory / "artifacts"
    artifacts.mkdir()

    uri = f"sqlite:///{database}"

    previous_uri = mlflow.get_tracking_uri()

    mlflow.set_tracking_uri(uri)

    try:
        client = mlflow.MlflowClient(tracking_uri=uri)

        assert client.tracking_uri == uri
        assert database.parent == directory

        experiment_id = client.create_experiment(
            "datamlops_tracking_integration",
            artifact_location=artifacts.as_uri(),
            tags={
                "project": "DataMLOps",
                "scientific_experiment": "true",
            },
        )

        yield client, experiment_id

    finally:
        mlflow.set_tracking_uri(previous_uri)


@pytest.fixture
def spec_factory():
    def create(number):
        return tr.TrackingRunSpec(
            experiment_id=f"EXP{number:02d}",
            model="dummy",
            feature_set="baseline",
            class_weight=None,
            random_state=42,
            initial_threshold=0.5,
            optimized_threshold=0.28,
            selected=False,
            model_sha256=hashlib.sha256(
                str(number).encode()
            ).hexdigest(),
            predictions_sha256="b" * 64,
            training_report_sha256="c" * 64,
            selection_report_sha256="d" * 64,
            git_commit="e" * 40,
        )

    return create


def test_experiment_reuse(isolated_tracking):
    client, experiment_id = isolated_tracking

    assert tr.ensure_experiment(
        client, "datamlops_tracking_integration"
    ) == experiment_id


def test_run_creation_and_reuse(
    isolated_tracking, spec_factory
):
    client, experiment_id = isolated_tracking
    spec = spec_factory(1)

    run_id, created = tr.ensure_run(
        client, experiment_id, spec
    )

    assert created is True

    assert tr.ensure_run(
        client, experiment_id, spec
    ) == (run_id, False)

    assert len(
        tr.find_runs(client, experiment_id, spec.run_key)
    ) == 1


def test_real_metrics_logging(
    isolated_tracking, spec_factory
):
    client, experiment_id = isolated_tracking

    run_id, _ = tr.ensure_run(
        client, experiment_id, spec_factory(2)
    )

    parameters = {"seed": 42, "selected": False}
    metrics = {"val_f1": 0.6, "val_recall": 0.5}

    tr.log_scientific_payload(
        client, run_id, parameters, metrics
    )

    tr.verify_logged_payload(
        client, run_id, parameters, metrics
    )

    for key, expected in metrics.items():
        history = client.get_metric_history(run_id, key)

        assert len(history) == 1
        assert history[0].step == 0
        assert history[0].value == expected

    with pytest.raises(RuntimeError):
        tr.log_scientific_payload(
            client, run_id, parameters, metrics
        )

    assert len(
        client.get_metric_history(run_id, "val_f1")
    ) == 1


def test_real_artifact_roundtrip(
    isolated_tracking, spec_factory, tmp_path
):
    client, experiment_id = isolated_tracking

    run_id, _ = tr.ensure_run(
        client, experiment_id, spec_factory(3)
    )

    source = tmp_path / "report.json"
    source.write_text(
        '{"status":"verified"}', encoding="utf-8"
    )

    result = tr.log_verified_artifact(
        client,
        run_id,
        source,
        "evaluation",
        tmp_path / "downloads",
    )

    assert result["verified"] is True
    assert result["sha256"] == tr.sha256_file(source)


def test_native_model_roundtrip(
    isolated_tracking, spec_factory
):
    client, experiment_id = isolated_tracking

    run_id, _ = tr.ensure_run(
        client, experiment_id, spec_factory(4)
    )

    parameters = {"seed": 42}
    metrics = {"val_f1": 0.5}

    tr.log_scientific_payload(
        client, run_id, parameters, metrics
    )

    features = pd.DataFrame({
        "pm2_5": [10.0, 20.0, 30.0, 40.0],
        "pm10": [20.0, 30.0, 40.0, 50.0],
    })

    target = np.array([0, 1, 0, 1])

    model = DummyClassifier(
        strategy="prior", random_state=42
    )

    model.fit(features, target)

    trusted_types = sorted(
        skops.io.get_untrusted_types(
            data=skops.io.dumps(model)
        )
    )

    assert set(trusted_types) <= {"numpy.dtype"}

    signature = infer_signature(
        features, model.predict(features)
    )

    metadata = {
        "decision_threshold": 0.28,
        "positive_class": 1,
    }

    info = tr.log_native_model(
        pipeline=model,
        run_id=run_id,
        name="integration-model",
        signature=signature,
        metadata=metadata,
        trusted_types=trusted_types,
    )

    logged = client.get_logged_model(info.model_id)

    assert logged.experiment_id == experiment_id
    assert logged.source_run_id == run_id
    assert logged.status == LoggedModelStatus.READY

    restored = mlflow.sklearn.load_model(info.model_uri)

    result = tr.verify_prediction_equivalence(
        model.predict_proba(features)[:, 1],
        restored.predict_proba(features)[:, 1],
        0.28,
    )

    assert result["probability_checks"] == 4
    assert result["classification_checks"] == 4

    tr.verify_logged_payload(
        client, run_id, parameters, metrics
    )

    history = client.get_metric_history(run_id, "val_f1")

    assert len(history) == 1
    assert history[0].step == 0

    with pytest.raises(RuntimeError):
        tr.log_native_model(
            pipeline=model,
            run_id=run_id,
            name="duplicate",
            signature=signature,
            metadata=metadata,
            trusted_types=trusted_types,
        )

    models = client.search_logged_models(
        experiment_ids=[experiment_id],
        max_results=100,
    )

    assert len([
        item for item in models
        if item.source_run_id == run_id
    ]) == 1

    assert not client.search_logged_models(
        experiment_ids=["0"],
        max_results=100,
    )

    client.set_terminated(run_id, status="FINISHED")

    assert client.get_run(run_id).info.status == "FINISHED"


def test_finished_run_reuse(
    isolated_tracking, spec_factory
):
    client, experiment_id = isolated_tracking
    spec = spec_factory(5)

    run_id, _ = tr.ensure_run(
        client, experiment_id, spec
    )

    client.set_terminated(run_id, status="FINISHED")

    assert tr.ensure_run(
        client, experiment_id, spec
    ) == (run_id, False)


def test_deleted_run_rejected(
    isolated_tracking, spec_factory
):
    client, experiment_id = isolated_tracking
    spec = spec_factory(6)

    run_id, _ = tr.ensure_run(
        client, experiment_id, spec
    )

    client.delete_run(run_id)

    with pytest.raises(RuntimeError):
        tr.ensure_run(client, experiment_id, spec)
