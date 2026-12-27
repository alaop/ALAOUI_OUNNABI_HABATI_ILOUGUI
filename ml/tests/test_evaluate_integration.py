"""Integration avec les resultats experimentaux conserves."""

import hashlib
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from ml.evaluate import (
    anomaly_type_metrics,
    best_per_experiment,
    rank_candidates,
    threshold_metrics,
)


def sha256(path):
    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def read_json(path):
    return json.loads(
        path.read_text(encoding="utf-8")
    )


@pytest.fixture(scope="module")
def evaluation_root():
    value = os.environ.get(
        "DATAMLOPS_TEST_EVALUATION_DIR"
    )

    if not value:
        pytest.skip(
            "Artefacts experimentaux non configures."
        )

    root = Path(value)

    assert root.is_dir()

    return root


@pytest.fixture(scope="module")
def final_report(evaluation_root):
    return read_json(
        evaluation_root
        / "final-evaluation"
        / "final-evaluation-report.json"
    )


@pytest.fixture(scope="module")
def final_predictions(evaluation_root):
    return pd.read_csv(
        evaluation_root
        / "final-evaluation"
        / "test-predictions.csv",
        float_precision="round_trip",
    )


@pytest.fixture(scope="module")
def threshold_grid(evaluation_root):
    return pd.read_csv(
        evaluation_root
        / "validation-results"
        / "threshold-grid.csv",
        float_precision="round_trip",
    )


def test_frozen_configuration(
    evaluation_root,
    final_report,
):
    path = (
        evaluation_root
        / "final-evaluation"
        / "frozen-selection.json"
    )

    frozen = read_json(path)

    assert frozen["experiment_id"] == "EXP06"
    assert frozen["threshold"] == 0.28

    assert frozen["test_evaluated_at_freeze"] is False

    assert sha256(path) == (
        final_report["frozen_selection_sha256"]
    )


def test_final_artifact_integrity(
    evaluation_root,
    final_report,
):
    directory = (
        evaluation_root / "final-evaluation"
    )

    for filename, expected in (
        final_report["artifacts"].items()
    ):
        assert sha256(
            directory / filename
        ) == expected


def test_validation_artifact_integrity(
    evaluation_root,
):
    directory = (
        evaluation_root / "validation-results"
    )

    report = read_json(
        directory / "selection-report.json"
    )

    for filename, expected in report["artifacts"].items():
        assert sha256(
            directory / filename
        ) == expected


def test_complete_threshold_grid(threshold_grid):
    assert len(threshold_grid) == 891

    assert threshold_grid[
        "experiment_id"
    ].nunique() == 9

    assert (
        threshold_grid.groupby(
            "experiment_id"
        ).size() == 99
    ).all()

    assert not threshold_grid.duplicated(
        ["experiment_id", "threshold"]
    ).any()


def test_selected_candidate(threshold_grid):
    winner = rank_candidates(
        threshold_grid
    ).iloc[0]

    assert winner["experiment_id"] == "EXP06"
    assert winner["threshold"] == 0.28

    assert winner["tp"] == 53
    assert winner["fn"] == 68
    assert winner["fp"] == 0


def test_best_per_model(threshold_grid):
    best = best_per_experiment(
        threshold_grid
    )

    assert len(best) == 9

    assert best["experiment_id"].is_unique


def test_final_prediction_inventory(
    final_predictions,
):
    assert len(final_predictions) == 2859

    assert final_predictions["target"].sum() == 201

    assert final_predictions[
        "sensor_id"
    ].nunique() == 6

    assert not final_predictions.duplicated(
        ["sensor_id", "event_ts"]
    ).any()


def test_final_prediction_rule(
    final_predictions,
):
    expected = (
        final_predictions[
            "probability_anomaly"
        ].to_numpy() >= 0.28
    ).astype(np.int8)

    np.testing.assert_array_equal(
        final_predictions["prediction"],
        expected,
    )


def test_final_metrics(
    final_predictions,
    final_report,
):
    metrics = threshold_metrics(
        final_predictions["target"],
        final_predictions["probability_anomaly"],
        0.28,
    )

    for key in (
        "accuracy",
        "precision_anomaly",
        "recall_anomaly",
        "f1_anomaly",
        "specificity",
    ):
        assert metrics[key] == pytest.approx(
            final_report["test_metrics"][key],
            abs=1e-12,
            rel=0,
        )


def test_final_confusion_matrix(
    final_predictions,
):
    metrics = threshold_metrics(
        final_predictions["target"],
        final_predictions["probability_anomaly"],
        0.28,
    )

    assert metrics["tn"] == 2654
    assert metrics["fp"] == 4
    assert metrics["fn"] == 143
    assert metrics["tp"] == 58


def test_final_type_analysis(
    final_predictions,
):
    result = anomaly_type_metrics(
        final_predictions["target"],
        final_predictions["probability_anomaly"],
        final_predictions["injected_type"],
        0.28,
    )

    assert len(result) == 5
    assert result["observations"].sum() == 201
    assert result["detected"].sum() == 58
    assert result["missed"].sum() == 143

    blocked = result.loc[
        result["anomaly_type"] == "capteur_bloque"
    ].iloc[0]

    assert blocked["observations"] == 143
    assert blocked["detected"] == 0


def test_other_anomaly_types(
    final_predictions,
):
    result = anomaly_type_metrics(
        final_predictions["target"],
        final_predictions["probability_anomaly"],
        final_predictions["injected_type"],
        0.28,
    )

    other = result.loc[
        result["anomaly_type"] != "capteur_bloque"
    ]

    assert len(other) == 4
    assert other["observations"].sum() == 58
    assert (other["recall"] == 1).all()


def test_experimental_protocol(final_report):
    assert final_report["selection_frozen"] is True
    assert final_report["model_selected"] is True
    assert final_report["test_evaluated"] is True

    assert final_report["threshold_modified"] is False
    assert final_report["retraining_performed"] is False
    assert final_report["test_used_for_selection"] is False
