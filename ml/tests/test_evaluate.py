"""Tests unitaires du module d'evaluation."""

import numpy as np
import pandas as pd
import pytest

from sklearn.metrics import (
    f1_score,
    precision_score,
    recall_score,
)

from ml.evaluate import (
    anomaly_type_metrics,
    best_per_experiment,
    evaluate_thresholds,
    rank_candidates,
    safe_ratio,
    threshold_metrics,
    validate_predictions,
    validate_threshold,
)


TARGET = [0, 0, 1, 1]
SCORES = [0.1, 0.8, 0.9, 0.3]


def test_valid_predictions():
    target, scores = validate_predictions(
        TARGET, SCORES
    )

    assert target.dtype == np.int8
    assert scores.dtype == np.float64

    np.testing.assert_array_equal(
        target, TARGET
    )

    np.testing.assert_allclose(
        scores, SCORES
    )


@pytest.mark.parametrize(
    "target,scores",
    [
        ([], []),
        ([0, 1], [0.5]),
        ([[0, 1]], [[0.1, 0.9]]),
        ([0, 2], [0.1, 0.9]),
        ([0, 0], [0.1, 0.9]),
        ([1, 1], [0.1, 0.9]),
        ([0, 1], [np.nan, 0.9]),
        ([0, 1], [np.inf, 0.9]),
        ([0, 1], [-0.1, 0.9]),
        ([0, 1], [0.1, 1.1]),
        ([0, 1], ["0.1", "0.9"]),
        ([0, 1], [False, True]),
        ([0, 1], [0.1 + 1j, 0.9]),
    ],
)
def test_invalid_predictions(target, scores):
    with pytest.raises(ValueError):
        validate_predictions(target, scores)


@pytest.mark.parametrize(
    "threshold",
    [0, 0.28, 0.5, 1, np.float64(0.4)],
)
def test_valid_threshold(threshold):
    assert validate_threshold(
        threshold
    ) == float(threshold)


@pytest.mark.parametrize(
    "threshold",
    [
        -0.1,
        1.1,
        np.nan,
        np.inf,
        True,
        np.bool_(False),
        "0.5",
        None,
    ],
)
def test_invalid_threshold(threshold):
    with pytest.raises(ValueError):
        validate_threshold(threshold)


def test_safe_ratio():
    assert safe_ratio(1, 2) == 0.5
    assert safe_ratio(0, 0) == 0.0


def test_confusion_matrix():
    result = threshold_metrics(
        TARGET, SCORES, 0.5
    )

    assert result["tn"] == 1
    assert result["fp"] == 1
    assert result["fn"] == 1
    assert result["tp"] == 1

    assert result["accuracy"] == 0.5
    assert result["f1_anomaly"] == 0.5
    assert result["specificity"] == 0.5


def test_threshold_equality():
    result = threshold_metrics(
        [0, 1], [0.1, 0.28], 0.28
    )

    assert result["tp"] == 1
    assert result["fn"] == 0


def test_no_positive_predictions():
    result = threshold_metrics(
        TARGET, SCORES, 1.0
    )

    assert result["tp"] == 0
    assert result["precision_anomaly"] == 0
    assert result["f1_anomaly"] == 0


def test_all_positive_predictions():
    result = threshold_metrics(
        TARGET, SCORES, 0
    )

    assert result["tp"] == 2
    assert result["fp"] == 2
    assert result["recall_anomaly"] == 1


def test_perfect_predictions():
    result = threshold_metrics(
        [0, 0, 1, 1],
        [0.1, 0.2, 0.8, 0.9],
        0.5,
    )

    assert result["accuracy"] == 1
    assert result["f1_anomaly"] == 1


@pytest.mark.parametrize(
    "threshold",
    [0.01, 0.28, 0.5, 0.99],
)
def test_metrics_against_sklearn(threshold):
    result = threshold_metrics(
        TARGET, SCORES, threshold
    )

    predicted = (
        np.asarray(SCORES) >= threshold
    ).astype(int)

    assert result["f1_anomaly"] == pytest.approx(
        f1_score(
            TARGET, predicted, zero_division=0
        )
    )

    assert result["precision_anomaly"] == pytest.approx(
        precision_score(
            TARGET, predicted, zero_division=0
        )
    )

    assert result["recall_anomaly"] == pytest.approx(
        recall_score(
            TARGET, predicted, zero_division=0
        )
    )


def test_threshold_grid():
    grid = evaluate_thresholds(
        "EXP01",
        TARGET,
        SCORES,
        [0.1, 0.5, 0.9],
    )

    assert len(grid) == 3
    assert grid["roc_auc"].nunique() == 1
    assert grid["average_precision"].nunique() == 1


@pytest.mark.parametrize(
    "thresholds",
    [[], [0.5, 0.5], [-0.1], [np.nan]],
)
def test_invalid_grid(thresholds):
    with pytest.raises(ValueError):
        evaluate_thresholds(
            "EXP01",
            TARGET,
            SCORES,
            thresholds,
        )


@pytest.mark.parametrize(
    "identifier",
    ["", " ", None, 123],
)
def test_invalid_experiment(identifier):
    with pytest.raises(ValueError):
        evaluate_thresholds(
            identifier,
            TARGET,
            SCORES,
            [0.5],
        )


def test_ranking_and_tie_break():
    candidates = pd.DataFrame({
        "experiment_id": ["EXP08", "EXP06", "EXP06"],
        "threshold": [0.4, 0.2, 0.28],
        "f1_anomaly": [0.6, 0.6, 0.6],
        "precision_anomaly": [1.0, 1.0, 1.0],
        "recall_anomaly": [0.4, 0.4, 0.4],
    })

    ranked = rank_candidates(candidates)

    assert ranked.iloc[0]["experiment_id"] == "EXP06"
    assert ranked.iloc[0]["threshold"] == 0.28

    best = best_per_experiment(candidates)

    assert len(best) == 2
    assert best.iloc[0]["experiment_id"] == "EXP06"


def test_precision_tie_break():
    candidates = pd.DataFrame({
        "experiment_id": ["EXP01", "EXP02"],
        "threshold": [0.5, 0.5],
        "f1_anomaly": [0.6, 0.6],
        "precision_anomaly": [0.8, 0.9],
        "recall_anomaly": [0.48, 0.45],
    })

    ranked = rank_candidates(candidates)

    assert ranked.iloc[0]["experiment_id"] == "EXP02"


def test_empty_ranking():
    with pytest.raises(ValueError):
        rank_candidates(pd.DataFrame())


def test_missing_ranking_columns():
    with pytest.raises(ValueError):
        rank_candidates(
            pd.DataFrame({
                "experiment_id": ["EXP01"],
            })
        )


def test_duplicate_candidates():
    grid = evaluate_thresholds(
        "EXP01",
        TARGET,
        SCORES,
        [0.5],
    )

    duplicated = pd.concat([grid, grid])

    with pytest.raises(ValueError):
        rank_candidates(duplicated)


@pytest.mark.parametrize(
    "value",
    [np.nan, np.inf, -0.1, 1.1],
)
def test_invalid_ranking_metric(value):
    grid = evaluate_thresholds(
        "EXP01",
        TARGET,
        SCORES,
        [0.5],
    )

    grid.loc[0, "f1_anomaly"] = value

    with pytest.raises(ValueError):
        rank_candidates(grid)


def test_anomaly_type_analysis():
    result = anomaly_type_metrics(
        TARGET,
        SCORES,
        ["normal", "normal", "A", "B"],
        0.5,
    )

    assert len(result) == 2
    assert result["observations"].sum() == 2
    assert result["detected"].sum() == 1
    assert result["missed"].sum() == 1


@pytest.mark.parametrize(
    "types",
    [
        ["normal"],
        ["normal", "normal", "normal", "B"],
        ["A", "normal", "A", "B"],
        ["normal", "normal", None, "B"],
        ["normal", "normal", "", "B"],
        ["normal", "normal", 123, "B"],
    ],
)
def test_invalid_anomaly_types(types):
    with pytest.raises(ValueError):
        anomaly_type_metrics(
            TARGET,
            SCORES,
            types,
            0.5,
        )


def test_inputs_are_preserved():
    target = np.asarray(TARGET)
    scores = np.asarray(SCORES)

    target_before = target.copy()
    scores_before = scores.copy()

    evaluate_thresholds(
        "EXP01",
        target,
        scores,
        [0.28, 0.5],
    )

    np.testing.assert_array_equal(
        target, target_before
    )

    np.testing.assert_array_equal(
        scores, scores_before
    )
