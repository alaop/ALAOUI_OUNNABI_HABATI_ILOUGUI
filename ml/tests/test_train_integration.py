"""Validation experimentale des pipelines entraines."""

import hashlib
import json
import os
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import pytest

from ml.preprocess import select_features
from ml.train import (
    default_experiments,
    evaluate_model,
    fit_model,
    predict_probabilities,
)


def sha256(path):
    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


@pytest.fixture(scope="module")
def experimental_data():
    prep_value = os.environ.get(
        "DATAMLOPS_TEST_PREPARATION_DIR"
    )

    training_value = os.environ.get(
        "DATAMLOPS_TEST_TRAINING_DIR"
    )

    if not prep_value or not training_value:
        pytest.skip(
            "Artefacts experimentaux non configures"
        )

    prep = Path(prep_value)
    training = Path(training_value)

    audit = json.loads(
        (training / "training-data-audit.json")
        .read_text(encoding="utf-8")
    )

    results = training / "experiments"

    report = json.loads(
        (results / "training-report.json")
        .read_text(encoding="utf-8")
    )

    for name in ("train", "validation"):
        assert sha256(
            prep / f"{name}.csv"
        ) == audit["datasets"][name]["sha256"]

    assert sha256(
        prep / "test.csv"
    ) == audit["test_sha256"]

    train = pd.read_csv(
        prep / "train.csv",
        float_precision="round_trip",
    )

    validation = pd.read_csv(
        prep / "validation.csv",
        float_precision="round_trip",
    )

    records = {
        record["experiment_id"]: record
        for record in report["results"]
    }

    return train, validation, results, records


@pytest.mark.parametrize(
    "config",
    default_experiments(),
)
def test_saved_pipeline(experimental_data, config):
    train, validation, results, records = experimental_data

    record = records[config.experiment_id]
    directory = results / config.experiment_id

    model_path = directory / "pipeline.joblib"

    assert sha256(model_path) == record["model_sha256"]

    # Artefact local produit par le protocole valide.
    pipeline = joblib.load(model_path)

    metrics = evaluate_model(
        pipeline,
        validation,
        config,
    )

    for key in (
        "accuracy",
        "precision_anomaly",
        "recall_anomaly",
        "f1_anomaly",
        "roc_auc",
        "average_precision",
    ):
        assert metrics[key] == pytest.approx(
            record[key],
            abs=1e-12,
        )

    for key in ("tn", "fp", "fn", "tp"):
        assert metrics[key] == record[key]

    predictions_path = (
        directory / "validation-predictions.csv"
    )

    assert sha256(predictions_path) == (
        record["predictions_sha256"]
    )

    saved = pd.read_csv(
        predictions_path,
        float_precision="round_trip",
    )

    actual = predict_probabilities(
        pipeline,
        validation,
        config,
    )

    np.testing.assert_array_equal(
        actual,
        saved["probability_anomaly"].to_numpy(),
    )

    np.testing.assert_array_equal(
        saved["target"].to_numpy(),
        validation["target"].to_numpy(),
    )

    np.testing.assert_array_equal(
        saved["prediction"].to_numpy(),
        (actual >= 0.5).astype(np.int8),
    )


@pytest.mark.parametrize(
    "config",
    default_experiments(),
)
def test_train_only_statistics(
    experimental_data,
    config,
):
    train, validation, results, records = experimental_data

    path = (
        results
        / config.experiment_id
        / "pipeline.joblib"
    )

    assert sha256(path) == records[
        config.experiment_id
    ]["model_sha256"]

    pipeline = joblib.load(path)

    preprocessor = pipeline.named_steps[
        "preprocessor"
    ]

    numeric = preprocessor.named_transformers_[
        "numeric"
    ]

    imputer = next(
        step for _, step in numeric.steps
        if hasattr(step, "statistics_")
    )

    features = select_features(
        train,
        config.feature_set,
    )

    np.testing.assert_allclose(
        imputer.statistics_,
        features.median().to_numpy(),
        rtol=0,
        atol=1e-10,
    )

    if config.model == "logistic":
        scaler = next(
            step for _, step in numeric.steps
            if hasattr(step, "mean_")
        )

        imputed = imputer.transform(features)

        np.testing.assert_allclose(
            scaler.mean_,
            imputed.mean(axis=0),
            rtol=1e-10,
            atol=1e-10,
        )

        np.testing.assert_allclose(
            scaler.var_,
            imputed.var(axis=0),
            rtol=1e-10,
            atol=1e-10,
        )

    before = imputer.statistics_.copy()

    predict_probabilities(
        pipeline,
        validation,
        config,
    )

    np.testing.assert_array_equal(
        before,
        imputer.statistics_,
    )


@pytest.mark.parametrize(
    "config",
    default_experiments(),
)
def test_retraining_reproducibility(
    experimental_data,
    config,
):
    train, validation, results, records = experimental_data

    directory = results / config.experiment_id

    saved = pd.read_csv(
        directory / "validation-predictions.csv",
        float_precision="round_trip",
    )

    pipeline, _ = fit_model(train, config)

    probabilities = predict_probabilities(
        pipeline,
        validation,
        config,
    )

    np.testing.assert_allclose(
        probabilities,
        saved["probability_anomaly"].to_numpy(),
        rtol=0,
        atol=1e-10,
    )

    np.testing.assert_array_equal(
        (probabilities >= 0.5).astype(np.int8),
        saved["prediction"].to_numpy(),
    )

    metrics = evaluate_model(
        pipeline,
        validation,
        config,
    )

    record = records[config.experiment_id]

    assert metrics["f1_anomaly"] == pytest.approx(
        record["f1_anomaly"],
        abs=1e-12,
    )
