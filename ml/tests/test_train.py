"""Tests unitaires du module d'entrainement."""

import numpy as np
import pandas as pd
import pytest

from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression

from ml.extract import FEATURE_COLUMNS
from ml.train import (
    ExperimentConfig,
    build_classifier,
    build_training_pipeline,
    default_experiments,
    evaluate_model,
    extract_target,
    fit_model,
    predict_probabilities,
)


@pytest.fixture
def dataset():
    rng = np.random.default_rng(42)

    frame = pd.DataFrame(
        rng.normal(size=(40, len(FEATURE_COLUMNS))),
        columns=FEATURE_COLUMNS,
    )

    frame["target"] = np.array(
        [0] * 30 + [1] * 10,
        dtype=np.int8,
    )

    frame.loc[30:, "pm2_5"] += 8
    frame.loc[0, "humidity"] = np.nan

    return frame


def test_default_experiments():
    configs = default_experiments()

    assert len(configs) == 9

    assert [c.experiment_id for c in configs] == [
        f"EXP{i:02d}" for i in range(1, 10)
    ]

    assert len({
        (c.model, c.feature_set, c.class_weight)
        for c in configs
    }) == 9


@pytest.mark.parametrize(
    "arguments",
    [
        ("", "dummy", "baseline"),
        ("E", "unknown", "baseline"),
        ("E", "logistic", "unknown"),
        ("E", "logistic", "baseline", "invalid"),
        ("E", "dummy", "enriched"),
        ("E", "dummy", "baseline", "balanced"),
        ("E", "logistic", "baseline", None, -1),
        ("E", "logistic", "baseline", None, True),
    ],
)
def test_invalid_configuration(arguments):
    with pytest.raises(ValueError):
        ExperimentConfig(*arguments)


@pytest.mark.parametrize(
    "model,expected_type",
    [
        ("dummy", DummyClassifier),
        ("logistic", LogisticRegression),
        ("random_forest", RandomForestClassifier),
    ],
)
def test_classifier_types(model, expected_type):
    config = ExperimentConfig(
        "E", model, "baseline"
    )

    assert isinstance(
        build_classifier(config),
        expected_type,
    )


@pytest.mark.parametrize(
    "config",
    default_experiments(),
)
def test_pipeline_structure(config):
    pipeline = build_training_pipeline(config)

    assert list(pipeline.named_steps) == [
        "preprocessor",
        "classifier",
    ]

    assert not hasattr(
        pipeline.named_steps["classifier"],
        "classes_",
    )


def test_target_valid(dataset):
    target = extract_target(dataset)

    assert target.dtype == np.int8
    assert target.shape == (40,)
    assert target.sum() == 10


@pytest.mark.parametrize(
    "case",
    [
        "missing_column",
        "missing_value",
        "invalid_value",
        "single_class",
        "empty",
        "duplicate_columns",
    ],
)
def test_invalid_target(dataset, case):
    frame = dataset.copy()

    if case == "missing_column":
        frame = frame.drop(columns="target")

    elif case == "missing_value":
        frame["target"] = frame["target"].astype(float)
        frame.loc[0, "target"] = np.nan

    elif case == "invalid_value":
        frame.loc[0, "target"] = 2

    elif case == "single_class":
        frame["target"] = 0

    elif case == "empty":
        frame = frame.iloc[:0]

    elif case == "duplicate_columns":
        frame = pd.concat(
            [frame, frame[["target"]]],
            axis=1,
        )

    with pytest.raises(ValueError):
        extract_target(frame)


def test_all_missing_feature(dataset):
    dataset["pm2_5"] = np.nan

    config = ExperimentConfig(
        "E", "logistic", "baseline"
    )

    with pytest.raises(ValueError):
        fit_model(dataset, config)


@pytest.mark.parametrize(
    "config",
    default_experiments(),
)
def test_training_and_probabilities(dataset, config):
    original = dataset.copy(deep=True)

    pipeline, elapsed = fit_model(
        dataset,
        config,
    )

    probabilities = predict_probabilities(
        pipeline,
        dataset,
        config,
    )

    assert elapsed >= 0
    assert probabilities.shape == (40,)
    assert np.isfinite(probabilities).all()
    assert (probabilities >= 0).all()
    assert (probabilities <= 1).all()

    pd.testing.assert_frame_equal(
        dataset,
        original,
    )


def test_dummy_metrics(dataset):
    config = ExperimentConfig(
        "E", "dummy", "baseline"
    )

    pipeline, _ = fit_model(dataset, config)

    metrics = evaluate_model(
        pipeline,
        dataset,
        config,
    )

    assert metrics["tn"] == 30
    assert metrics["fp"] == 0
    assert metrics["fn"] == 10
    assert metrics["tp"] == 0

    assert metrics["accuracy"] == 0.75
    assert metrics["f1_anomaly"] == 0
    assert metrics["recall_anomaly"] == 0
    assert metrics["roc_auc"] == 0.5


@pytest.mark.parametrize(
    "threshold",
    [-0.1, 1.1, np.nan, np.inf],
)
def test_invalid_threshold(dataset, threshold):
    config = ExperimentConfig(
        "E", "dummy", "baseline"
    )

    pipeline, _ = fit_model(dataset, config)

    with pytest.raises(ValueError):
        evaluate_model(
            pipeline,
            dataset,
            config,
            threshold=threshold,
        )


def test_missing_indicators(dataset):
    config = ExperimentConfig(
        "E", "logistic", "baseline"
    )

    pipeline, _ = fit_model(dataset, config)

    preprocessor = pipeline.named_steps[
        "preprocessor"
    ]

    names = preprocessor.get_feature_names_out()

    assert len(names) == 12

    assert sum(
        "missingindicator" in name
        for name in names
    ) == 6


def test_metadata_excluded(dataset):
    dataset["sensor_id"] = "CAP_TEST"
    dataset["event_ts"] = "2026-12-10"
    dataset["injected_type"] = "test"

    config = ExperimentConfig(
        "E", "logistic", "baseline"
    )

    pipeline, _ = fit_model(dataset, config)

    names = set(
        pipeline.named_steps[
            "preprocessor"
        ].feature_names_in_
    )

    assert names.isdisjoint({
        "target",
        "sensor_id",
        "event_ts",
        "injected_type",
    })


def test_single_observation(dataset):
    config = ExperimentConfig(
        "E", "logistic", "baseline"
    )

    pipeline, _ = fit_model(dataset, config)

    probabilities = predict_probabilities(
        pipeline,
        dataset.iloc[:1],
        config,
    )

    assert probabilities.shape == (1,)
