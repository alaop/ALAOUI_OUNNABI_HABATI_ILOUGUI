"""Tests unitaires du pipeline automatise de Machine Learning."""

import json

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

from ml.pipeline import (
    PipelineConfig,
    PipelineError,
    STAGES,
    validate_run_id,
    normalize_datetime,
    initialize_run,
    write_json_atomic,
    write_dataframe_atomic,
    file_sha256,
    verify_stage_artifacts,
    read_stage_manifest,
)


@pytest.fixture
def pipeline_config(tmp_path):
    """Construit une configuration de test isolee."""

    start = datetime(
        2026, 12, 10, 12, 0,
        tzinfo=timezone.utc,
    )

    return PipelineConfig(
        run_id="test-pipeline-001",
        start=start,
        end=start + timedelta(minutes=30),
        output_root=tmp_path / "runs",
    )


@pytest.mark.parametrize(
    "run_id",
    [
        "run001",
        "run-001",
        "run_001",
        "Validation-20261210",
        "a" * 128,
    ],
)
def test_valid_run_id(run_id):
    validate_run_id(run_id)


@pytest.mark.parametrize(
    "run_id",
    [
        "",
        ".",
        "..",
        "../outside",
        "/tmp/outside",
        "run/001",
        "run\\001",
        "run 001",
        "run:001",
        "run+001",
        "_run",
        "-run",
        "a" * 129,
        None,
        123,
    ],
)
def test_invalid_run_id(run_id):
    with pytest.raises((PipelineError, ValueError)):
        validate_run_id(run_id)


def test_normalize_datetime_to_utc():
    source = datetime(
        2026, 12, 10, 13, 0,
        tzinfo=timezone(timedelta(hours=1)),
    )

    expected = datetime(
        2026, 12, 10, 12, 0,
        tzinfo=timezone.utc,
    )

    assert normalize_datetime(source) == expected
    assert normalize_datetime(source).tzinfo == timezone.utc


def test_naive_datetime_rejected():
    with pytest.raises((PipelineError, ValueError)):
        normalize_datetime(datetime(2026, 12, 10))


@pytest.mark.parametrize("duration", [0, -1, -60])
def test_invalid_time_interval(tmp_path, duration):
    start = datetime.now(timezone.utc)

    with pytest.raises((PipelineError, ValueError)):
        PipelineConfig(
            run_id="invalid-interval",
            start=start,
            end=start + timedelta(seconds=duration),
            output_root=tmp_path,
        )


def test_configuration_paths(pipeline_config):
    assert pipeline_config.run_directory == (
        pipeline_config.output_root
        / pipeline_config.run_id
    )

    for stage in STAGES:
        assert pipeline_config.stage_directory(stage) == (
            pipeline_config.run_directory / stage
        )


@pytest.mark.parametrize(
    "stage",
    [
        "unknown",
        "../outside",
        "",
        "/tmp",
    ],
)
def test_invalid_stage_rejected(pipeline_config, stage):
    with pytest.raises((PipelineError, ValueError)):
        pipeline_config.stage_directory(stage)


def test_configuration_scientific_guarantees(pipeline_config):
    payload = pipeline_config.to_dict()

    assert payload["selection_split"] == "validation"
    assert payload["test_used_for_selection"] is False
    assert payload["automatic_promotion"] is False


def test_initialize_run(pipeline_config):
    initialize_run(pipeline_config)

    manifest = (
        pipeline_config.run_directory
        / "configuration.json"
    )

    assert manifest.is_file()

    assert json.loads(
        manifest.read_text(encoding="utf-8")
    ) == pipeline_config.to_dict()

    for stage in STAGES:
        assert pipeline_config.stage_directory(stage).is_dir()


def test_initialize_run_idempotence(pipeline_config):
    initialize_run(pipeline_config)

    manifest = (
        pipeline_config.run_directory
        / "configuration.json"
    )

    initial_hash = file_sha256(manifest)

    marker = (
        pipeline_config.stage_directory("training")
        / "existing.txt"
    )

    marker.write_text("reference", encoding="utf-8")

    initialize_run(pipeline_config)

    assert file_sha256(manifest) == initial_hash

    assert marker.read_text(
        encoding="utf-8"
    ) == "reference"


def test_conflicting_configuration_rejected(pipeline_config):
    initialize_run(pipeline_config)

    conflicting = PipelineConfig(
        run_id=pipeline_config.run_id,
        start=pipeline_config.start,
        end=pipeline_config.end + timedelta(minutes=1),
        output_root=pipeline_config.output_root,
    )

    with pytest.raises(PipelineError):
        initialize_run(conflicting)


def test_nonempty_uninitialized_run_rejected(pipeline_config):
    directory = pipeline_config.run_directory

    directory.mkdir(parents=True)

    marker = directory / "unknown.txt"

    marker.write_text("reference", encoding="utf-8")

    with pytest.raises(PipelineError):
        initialize_run(pipeline_config)

    assert marker.read_text(
        encoding="utf-8"
    ) == "reference"


def test_symbolic_run_directory_rejected(
    pipeline_config,
    tmp_path,
):
    target = tmp_path / "external"
    target.mkdir()

    pipeline_config.output_root.mkdir()

    pipeline_config.run_directory.symlink_to(
        target,
        target_is_directory=True,
    )

    with pytest.raises(PipelineError):
        initialize_run(pipeline_config)

    assert not list(target.iterdir())


def test_atomic_json_write(tmp_path):
    path = tmp_path / "report.json"

    write_json_atomic(path, {"status": "complete"})

    assert json.loads(
        path.read_text(encoding="utf-8")
    ) == {"status": "complete"}

    assert list(tmp_path.iterdir()) == [path]


def test_invalid_json_preserves_existing_file(tmp_path):
    path = tmp_path / "report.json"

    write_json_atomic(path, {"status": "complete"})

    initial = path.read_bytes()

    with pytest.raises(ValueError):
        write_json_atomic(
            path,
            {"invalid": float("nan")},
        )

    assert path.read_bytes() == initial
    assert list(tmp_path.iterdir()) == [path]


def test_atomic_dataframe_write(tmp_path):
    path = tmp_path / "dataset.csv"

    dataframe = pd.DataFrame({
        "sensor_id": ["S01", "S02"],
        "value": [10.5, 20.5],
    })

    write_dataframe_atomic(path, dataframe)

    restored = pd.read_csv(path)

    pd.testing.assert_frame_equal(
        dataframe,
        restored,
    )

    assert list(tmp_path.iterdir()) == [path]


def test_sha256_known_value(tmp_path):
    path = tmp_path / "reference.txt"

    path.write_bytes(b"abc")

    assert file_sha256(path) == (
        "ba7816bf8f01cfea414140de5dae2223"
        "b00361a396177a9cb410ff61f20015ad"
    )


@pytest.fixture
def stage_reference(pipeline_config):
    initialize_run(pipeline_config)

    directory = pipeline_config.stage_directory(
        "extraction"
    )

    artifact = directory / "dataset.csv"

    artifact.write_text(
        "sensor_id,value\nS01,10\n",
        encoding="utf-8",
    )

    manifest = {
        "configuration": pipeline_config.to_dict(),
        "stage": "extraction",
        "status": "complete",
        "artifacts": {
            artifact.name: file_sha256(artifact),
        },
    }

    return directory, artifact, manifest


def test_valid_stage_artifact(stage_reference):
    directory, artifact, manifest = stage_reference

    verify_stage_artifacts(
        directory,
        manifest,
        {artifact.name},
    )


def test_modified_artifact_rejected(stage_reference):
    directory, artifact, manifest = stage_reference

    artifact.write_text(
        "modified",
        encoding="utf-8",
    )

    with pytest.raises(PipelineError):
        verify_stage_artifacts(
            directory,
            manifest,
            {artifact.name},
        )


def test_missing_artifact_rejected(stage_reference):
    directory, artifact, manifest = stage_reference

    artifact.unlink()

    with pytest.raises(PipelineError):
        verify_stage_artifacts(
            directory,
            manifest,
            {artifact.name},
        )


def test_unexpected_artifact_inventory_rejected(
    stage_reference,
):
    directory, artifact, manifest = stage_reference

    with pytest.raises(PipelineError):
        verify_stage_artifacts(
            directory,
            manifest,
            {artifact.name, "unexpected.csv"},
        )


def test_symbolic_artifact_rejected(
    stage_reference,
    tmp_path,
):
    directory, artifact, manifest = stage_reference

    external = tmp_path / "external.csv"

    external.write_bytes(artifact.read_bytes())

    artifact.unlink()

    artifact.symlink_to(external)

    with pytest.raises(PipelineError):
        verify_stage_artifacts(
            directory,
            manifest,
            {artifact.name},
        )


def test_read_valid_stage_manifest(
    pipeline_config,
    stage_reference,
):
    directory, artifact, manifest = stage_reference

    path = directory / "manifest.json"

    write_json_atomic(path, manifest)

    assert read_stage_manifest(
        path,
        pipeline_config,
        "extraction",
        {artifact.name},
    ) == manifest


@pytest.mark.parametrize(
    "field,value",
    [
        ("stage", "training"),
        ("status", "running"),
        ("status", "failed"),
        ("configuration", {}),
    ],
)
def test_invalid_stage_manifest_rejected(
    pipeline_config,
    stage_reference,
    field,
    value,
):
    directory, artifact, manifest = stage_reference

    manifest[field] = value

    path = directory / "manifest.json"

    write_json_atomic(path, manifest)

    with pytest.raises(PipelineError):
        read_stage_manifest(
            path,
            pipeline_config,
            "extraction",
            {artifact.name},
        )


import numpy as np

from ml.extract import DATASET_COLUMNS, FEATURE_COLUMNS

from ml.pipeline import (
    read_dataset_csv,
    build_predictions,
    read_validation_predictions,
    train_models,
    evaluate_models,
    INITIAL_THRESHOLD,
    THRESHOLD_CANDIDATES,
)


@pytest.fixture
def sample_dataset():
    """Construit un jeu de donnees synthetique minimal."""

    dataframe = pd.DataFrame({
        "sensor_id": ["S01", "S02", "S01", "S02"],
        "event_ts": pd.date_range(
            "2026-12-10T12:00:00Z",
            periods=4,
            freq="min",
        ),
        **{
            feature: [10.0, 20.0, 30.0, 40.0]
            for feature in FEATURE_COLUMNS
        },
        "target": np.array(
            [0, 1, 0, 1],
            dtype=np.int8,
        ),
    })

    return dataframe.loc[:, list(DATASET_COLUMNS)]


def test_dataset_csv_roundtrip(tmp_path, sample_dataset):
    path = tmp_path / "dataset.csv"

    write_dataframe_atomic(path, sample_dataset)

    restored = read_dataset_csv(path)

    pd.testing.assert_frame_equal(
        restored,
        sample_dataset,
        check_dtype=False,
    )


def test_dataset_preserves_missing_values(
    tmp_path,
    sample_dataset,
):
    feature = FEATURE_COLUMNS[0]

    sample_dataset.loc[0, feature] = np.nan

    path = tmp_path / "dataset.csv"

    write_dataframe_atomic(path, sample_dataset)

    restored = read_dataset_csv(path)

    assert pd.isna(restored.loc[0, feature])


def test_dataset_missing_column_rejected(
    tmp_path,
    sample_dataset,
):
    path = tmp_path / "dataset.csv"

    sample_dataset.drop(
        columns=[FEATURE_COLUMNS[0]]
    ).to_csv(path, index=False)

    with pytest.raises((PipelineError, ValueError)):
        read_dataset_csv(path)


def test_dataset_extra_column_rejected(
    tmp_path,
    sample_dataset,
):
    path = tmp_path / "dataset.csv"

    sample_dataset["unexpected"] = 1

    sample_dataset.to_csv(path, index=False)

    with pytest.raises((PipelineError, ValueError)):
        read_dataset_csv(path)


def test_dataset_empty_rejected(
    tmp_path,
    sample_dataset,
):
    path = tmp_path / "dataset.csv"

    sample_dataset.iloc[:0].to_csv(
        path,
        index=False,
    )

    with pytest.raises((PipelineError, ValueError)):
        read_dataset_csv(path)


def test_dataset_duplicate_rejected(
    tmp_path,
    sample_dataset,
):
    path = tmp_path / "dataset.csv"

    duplicated = pd.concat(
        [sample_dataset, sample_dataset.iloc[:1]],
        ignore_index=True,
    )

    duplicated.to_csv(path, index=False)

    with pytest.raises((PipelineError, ValueError)):
        read_dataset_csv(path)


@pytest.mark.parametrize(
    "target",
    [-1, 2, 0.5, "invalid"],
)
def test_invalid_target_rejected(
    tmp_path,
    sample_dataset,
    target,
):
    path = tmp_path / "dataset.csv"

    sample_dataset["target"] = [
        target, 1, 0, 1
    ]

    sample_dataset.to_csv(path, index=False)

    with pytest.raises((PipelineError, ValueError)):
        read_dataset_csv(path)


def test_invalid_timestamp_rejected(
    tmp_path,
    sample_dataset,
):
    path = tmp_path / "dataset.csv"

    sample_dataset["event_ts"] = [
        "invalid",
        "2026-12-10T12:01:00Z",
        "2026-12-10T12:02:00Z",
        "2026-12-10T12:03:00Z",
    ]

    sample_dataset.to_csv(path, index=False)

    with pytest.raises((PipelineError, ValueError)):
        read_dataset_csv(path)


def test_prediction_threshold_boundary(sample_dataset):
    probabilities = np.array([
        0.0, 0.49, 0.50, 1.0
    ])

    result = build_predictions(
        sample_dataset,
        probabilities,
        0.50,
    )

    assert result["prediction"].tolist() == [
        0, 0, 1, 1
    ]

    np.testing.assert_array_equal(
        result["probability_anomaly"].to_numpy(),
        probabilities,
    )


def test_prediction_preserves_metadata(sample_dataset):
    result = build_predictions(
        sample_dataset,
        np.array([0.1, 0.2, 0.3, 0.4]),
        0.28,
    )

    columns = [
        "sensor_id",
        "event_ts",
        "target",
    ]

    pd.testing.assert_frame_equal(
        result.loc[:, columns],
        sample_dataset.loc[:, columns],
        check_dtype=False,
    )


@pytest.mark.parametrize(
    "probabilities",
    [
        [0.1, 0.2],
        [0.1, 0.2, 0.3, 0.4, 0.5],
        [-0.1, 0.2, 0.3, 0.4],
        [0.1, 1.1, 0.3, 0.4],
        [0.1, np.nan, 0.3, 0.4],
        [0.1, np.inf, 0.3, 0.4],
        [[0.1], [0.2], [0.3], [0.4]],
    ],
)
def test_invalid_probabilities_rejected(
    sample_dataset,
    probabilities,
):
    with pytest.raises((PipelineError, ValueError)):
        build_predictions(
            sample_dataset,
            np.asarray(probabilities),
            0.50,
        )


@pytest.mark.parametrize(
    "threshold",
    [-0.1, 1.1, np.nan, np.inf],
)
def test_invalid_threshold_rejected(
    sample_dataset,
    threshold,
):
    with pytest.raises((PipelineError, ValueError)):
        build_predictions(
            sample_dataset,
            np.array([0.1, 0.2, 0.3, 0.4]),
            threshold,
        )


def test_threshold_grid_contract():
    assert INITIAL_THRESHOLD == 0.50

    assert len(THRESHOLD_CANDIDATES) == 99

    assert len(set(THRESHOLD_CANDIDATES)) == 99

    assert THRESHOLD_CANDIDATES[0] == 0.01

    assert THRESHOLD_CANDIDATES[-1] == 0.99

    assert list(THRESHOLD_CANDIDATES) == sorted(
        THRESHOLD_CANDIDATES
    )


@pytest.fixture
def validation_predictions(tmp_path, sample_dataset):
    probabilities = np.array([
        0.10, 0.70, 0.20, 0.90
    ])

    predictions = build_predictions(
        sample_dataset,
        probabilities,
        INITIAL_THRESHOLD,
    )

    path = tmp_path / "validation-predictions.csv"

    write_dataframe_atomic(path, predictions)

    return path, probabilities


def test_validation_predictions_roundtrip(
    sample_dataset,
    validation_predictions,
):
    path, expected = validation_predictions

    actual = read_validation_predictions(
        path,
        sample_dataset,
    )

    np.testing.assert_array_equal(
        actual,
        expected,
    )


@pytest.mark.parametrize(
    "column,value",
    [
        ("sensor_id", "UNKNOWN"),
        ("target", 1),
        ("prediction", 1),
        ("probability_anomaly", 1.5),
    ],
)
def test_inconsistent_predictions_rejected(
    sample_dataset,
    validation_predictions,
    column,
    value,
):
    path, _ = validation_predictions

    predictions = pd.read_csv(path)

    predictions.loc[0, column] = value

    predictions.to_csv(path, index=False)

    with pytest.raises(
        (PipelineError, ValueError, AssertionError)
    ):
        read_validation_predictions(
            path,
            sample_dataset,
        )


def test_reordered_predictions_rejected(
    sample_dataset,
    validation_predictions,
):
    path, _ = validation_predictions

    predictions = pd.read_csv(path)

    predictions.iloc[::-1].to_csv(
        path,
        index=False,
    )

    with pytest.raises(
        (PipelineError, ValueError, AssertionError)
    ):
        read_validation_predictions(
            path,
            sample_dataset,
        )


def test_training_requires_preparation(
    pipeline_config,
    monkeypatch,
):
    def forbidden(*args, **kwargs):
        pytest.fail(
            "Entrainement lance sans preparation valide"
        )

    monkeypatch.setattr(
        "ml.pipeline.fit_model",
        forbidden,
    )

    with pytest.raises(
        (PipelineError, FileNotFoundError)
    ):
        train_models(pipeline_config)


def test_evaluation_requires_previous_stages(
    pipeline_config,
    monkeypatch,
):
    def forbidden(*args, **kwargs):
        pytest.fail(
            "Evaluation lancee sans artefacts valides"
        )

    monkeypatch.setattr(
        "ml.pipeline.predict_probabilities",
        forbidden,
    )

    monkeypatch.setattr(
        "ml.pipeline.evaluate_thresholds",
        forbidden,
    )

    with pytest.raises(
        (PipelineError, FileNotFoundError)
    ):
        evaluate_models(pipeline_config)


from types import SimpleNamespace
from unittest.mock import Mock

from ml.pipeline import (
    trusted_skops_types,
    tracking_experiment_name,
    ensure_pipeline_experiment,
    ensure_scientific_payload,
    log_mlflow_experiments,
)


@pytest.fixture
def tracking_source_hash():
    return "a" * 64


@pytest.fixture
def tracking_git_commit():
    return "b" * 40


@pytest.mark.parametrize(
    "model_family",
    ["dummy", "logistic", "random_forest"],
)
def test_tracking_skops_explicit_allowlist(model_family):
    expected = {
        "numpy.dtype",
        "sklearn.compose._column_transformer._RemainderColsList",
    }

    if model_family == "random_forest":
        expected.add("sklearn.tree._tree.Tree")

    trusted = trusted_skops_types(model_family)

    assert set(trusted) == expected
    assert len(trusted) == len(expected)


@pytest.mark.parametrize(
    "model_family",
    ["unknown", "", "xgboost", None],
)
def test_tracking_unknown_model_family_rejected(
    model_family,
):
    with pytest.raises(PipelineError):
        trusted_skops_types(model_family)


def test_tracking_allowlist_independent_calls():
    first = trusted_skops_types("dummy")

    first.append("untrusted.type")

    second = trusted_skops_types("dummy")

    assert "untrusted.type" not in second


def test_tracking_experiment_name_deterministic(
    pipeline_config,
):
    first = tracking_experiment_name(
        pipeline_config
    )

    second = tracking_experiment_name(
        pipeline_config
    )

    assert first == second

    assert first.startswith(
        "datamlops_air_quality_airflow__"
    )

    assert pipeline_config.run_id in first


def test_tracking_experiment_name_source_version(
    pipeline_config,
):
    from ml import pipeline

    expected_hash = file_sha256(
        Path(pipeline.__file__)
    )

    name = tracking_experiment_name(
        pipeline_config
    )

    assert name.endswith(
        f"__{expected_hash}"
    )


def test_tracking_experiment_isolated_from_history(
    pipeline_config,
):
    name = tracking_experiment_name(
        pipeline_config
    )

    assert name != (
        "datamlops_air_quality_anomaly_detection"
    )


def test_tracking_distinct_pipeline_runs(
    pipeline_config,
):
    other = PipelineConfig(
        run_id="test-pipeline-002",
        start=pipeline_config.start,
        end=pipeline_config.end,
        output_root=pipeline_config.output_root,
    )

    assert tracking_experiment_name(
        pipeline_config
    ) != tracking_experiment_name(other)


@pytest.fixture
def tracking_client():
    """Construit un client MLflow simule."""

    return Mock()


@pytest.fixture
def tracking_experiment_tags(
    pipeline_config,
    tracking_source_hash,
    tracking_git_commit,
):
    return {
        "project": "DataMLOps",
        "task": "binary_anomaly_detection",
        "scientific_experiment": "true",
        "purpose": "automated_model_comparison",
        "lot": "11",
        "datamlops.pipeline_run_id":
            pipeline_config.run_id,
        "datamlops.pipeline_sha256":
            tracking_source_hash,
        "datamlops.git_commit":
            tracking_git_commit,
        "datamlops.automatic_promotion": "false",
    }


def test_tracking_experiment_creation(
    tracking_client,
    pipeline_config,
    tracking_source_hash,
    tracking_git_commit,
    tracking_experiment_tags,
):
    tracking_client.get_experiment_by_name.return_value = None

    tracking_client.create_experiment.return_value = "42"

    tracking_client.get_experiment.return_value = (
        SimpleNamespace(
            experiment_id="42",
            lifecycle_stage="active",
            name=tracking_experiment_name(
                pipeline_config
            ),
            tags=tracking_experiment_tags,
        )
    )

    ensure_pipeline_experiment(
        tracking_client,
        pipeline_config,
        tracking_source_hash,
        tracking_git_commit,
    )

    tracking_client.create_experiment.assert_called_once()

    call = tracking_client.create_experiment.call_args

    name = (
        call.args[0]
        if call.args
        else call.kwargs["name"]
    )

    assert name == tracking_experiment_name(
        pipeline_config
    )

    assert call.kwargs["tags"] == (
        tracking_experiment_tags
    )


def test_tracking_experiment_reuse(
    tracking_client,
    pipeline_config,
    tracking_source_hash,
    tracking_git_commit,
    tracking_experiment_tags,
):
    tracking_client.get_experiment_by_name.return_value = (
        SimpleNamespace(
            experiment_id="42",
            lifecycle_stage="active",
            name=tracking_experiment_name(
                pipeline_config
            ),
            tags=tracking_experiment_tags,
        )
    )

    ensure_pipeline_experiment(
        tracking_client,
        pipeline_config,
        tracking_source_hash,
        tracking_git_commit,
    )

    tracking_client.create_experiment.assert_not_called()


@pytest.mark.parametrize(
    "tag,value",
    [
        ("lot", "08"),
        ("datamlops.pipeline_run_id", "another-run"),
        ("datamlops.pipeline_sha256", "c" * 64),
        ("datamlops.git_commit", "d" * 40),
        ("datamlops.automatic_promotion", "true"),
    ],
)
def test_tracking_incompatible_experiment_rejected(
    tracking_client,
    pipeline_config,
    tracking_source_hash,
    tracking_git_commit,
    tracking_experiment_tags,
    tag,
    value,
):
    tracking_experiment_tags[tag] = value

    tracking_client.get_experiment_by_name.return_value = (
        SimpleNamespace(
            experiment_id="42",
            lifecycle_stage="active",
            name=tracking_experiment_name(
                pipeline_config
            ),
            tags=tracking_experiment_tags,
        )
    )

    with pytest.raises(PipelineError):
        ensure_pipeline_experiment(
            tracking_client,
            pipeline_config,
            tracking_source_hash,
            tracking_git_commit,
        )

    tracking_client.create_experiment.assert_not_called()


def test_tracking_deleted_experiment_rejected(
    tracking_client,
    pipeline_config,
    tracking_source_hash,
    tracking_git_commit,
    tracking_experiment_tags,
):
    tracking_client.get_experiment_by_name.return_value = (
        SimpleNamespace(
            experiment_id="42",
            lifecycle_stage="deleted",
            name=tracking_experiment_name(
                pipeline_config
            ),
            tags=tracking_experiment_tags,
        )
    )

    with pytest.raises(PipelineError):
        ensure_pipeline_experiment(
            tracking_client,
            pipeline_config,
            tracking_source_hash,
            tracking_git_commit,
        )

    tracking_client.create_experiment.assert_not_called()


@pytest.fixture
def tracking_payload():
    return (
        {"model": "dummy"},
        {"val_f1_anomaly": 0.5},
    )


def test_tracking_payload_first_registration(
    tracking_client,
    tracking_payload,
    monkeypatch,
):
    parameters, metrics = tracking_payload

    tracking_client.get_run.return_value = (
        SimpleNamespace(
            info=SimpleNamespace(
                status="RUNNING"
            ),
            data=SimpleNamespace(
                params={},
                metrics={},
            ),
        )
    )

    logger = Mock()

    monkeypatch.setattr(
        "ml.pipeline.log_scientific_payload",
        logger,
    )

    tracking_client.get_metric_history.return_value = [
        SimpleNamespace(
            value=0.5,
            step=0,
            timestamp=1000,
        )
    ]

    ensure_scientific_payload(
        tracking_client,
        "test-run",
        parameters,
        metrics,
    )

    logger.assert_called_once()


def test_tracking_payload_reuse_without_logging(
    tracking_client,
    tracking_payload,
    monkeypatch,
):
    parameters, metrics = tracking_payload

    tracking_client.get_run.return_value = (
        SimpleNamespace(
            info=SimpleNamespace(
                status="FINISHED"
            ),
            data=SimpleNamespace(
                params=parameters.copy(),
                metrics=metrics.copy(),
            ),
        )
    )

    verifier = Mock()

    logger = Mock(
        side_effect=AssertionError(
            "Nouvel enregistrement interdit"
        )
    )

    monkeypatch.setattr(
        "ml.pipeline.verify_logged_payload",
        verifier,
    )

    monkeypatch.setattr(
        "ml.pipeline.log_scientific_payload",
        logger,
    )

    tracking_client.get_metric_history.return_value = [
        SimpleNamespace(
            value=0.5,
            step=0,
            timestamp=1000,
        )
    ]

    ensure_scientific_payload(
        tracking_client,
        "test-run",
        parameters,
        metrics,
    )

    verifier.assert_called_once()
    logger.assert_not_called()


@pytest.mark.parametrize(
    "steps",
    [
        [],
        [0, 0],
        [0, 1],
        [1],
    ],
)
def test_tracking_invalid_metric_history_rejected(
    tracking_client,
    tracking_payload,
    monkeypatch,
    steps,
):
    parameters, metrics = tracking_payload

    tracking_client.get_run.return_value = (
        SimpleNamespace(
            info=SimpleNamespace(
                status="FINISHED"
            ),
            data=SimpleNamespace(
                params=parameters.copy(),
                metrics=metrics.copy(),
            ),
        )
    )

    monkeypatch.setattr(
        "ml.pipeline.verify_logged_payload",
        Mock(),
    )

    logger = Mock(
        side_effect=AssertionError(
            "Nouvel enregistrement interdit"
        )
    )

    monkeypatch.setattr(
        "ml.pipeline.log_scientific_payload",
        logger,
    )

    tracking_client.get_metric_history.return_value = [
        SimpleNamespace(
            value=0.5,
            step=step,
            timestamp=1000,
        )
        for step in steps
    ]

    with pytest.raises(PipelineError):
        ensure_scientific_payload(
            tracking_client,
            "test-run",
            parameters,
            metrics,
        )

    logger.assert_not_called()


def test_tracking_requires_scientific_artifacts(
    pipeline_config,
    tracking_git_commit,
    monkeypatch,
):
    forbidden = Mock(
        side_effect=AssertionError(
            "Connexion distante interdite"
        )
    )

    monkeypatch.setattr(
        "ml.pipeline.build_client",
        forbidden,
    )

    with pytest.raises(
        (PipelineError, FileNotFoundError)
    ):
        log_mlflow_experiments(
            pipeline_config,
            "http://127.0.0.1:5000",
            tracking_git_commit,
        )

    forbidden.assert_not_called()
