"""Tests du decoupage chronologique reproductible."""

import json
import os
from pathlib import Path

import pandas as pd
import pytest

from ml.extract import DATASET_COLUMNS, FEATURE_COLUMNS

from ml.split import (
    annotate_dataset,
    choose_boundaries,
    identify_blocked_groups,
    split_dataset,
)


@pytest.fixture
def example():
    n = 100

    frame = pd.DataFrame({
        "sensor_id": ["CAP_001"] * n,
        "event_ts": pd.date_range(
            "2026-01-01",
            periods=n,
            freq="s",
            tz="UTC",
        ),
    })

    for column in FEATURE_COLUMNS:
        frame[column] = 1.0

    frame["target"] = 0

    frame.loc[68:72, "target"] = 1

    frame = frame[
        list(DATASET_COLUMNS)
    ]

    labels = frame[
        ["sensor_id", "event_ts"]
    ].copy()

    labels["injected_type"] = "normal"

    labels.loc[
        68:72,
        "injected_type",
    ] = "capteur_bloque"

    return frame, labels


def test_annotation(example):
    frame, labels = example

    result = annotate_dataset(
        frame,
        labels,
    )

    assert len(result) == 100
    assert result["target"].sum() == 5


def test_duplicate_observations(example):
    frame, labels = example

    duplicate = pd.concat(
        [frame, frame.iloc[[0]]],
        ignore_index=True,
    ).sort_values("event_ts")

    with pytest.raises(ValueError):
        annotate_dataset(
            duplicate,
            labels,
        )


def test_duplicate_labels(example):
    frame, labels = example

    duplicate = pd.concat(
        [labels, labels.iloc[[0]]],
        ignore_index=True,
    )

    with pytest.raises(ValueError):
        annotate_dataset(
            frame,
            duplicate,
        )


def test_missing_labels(example):
    frame, labels = example

    with pytest.raises(ValueError):
        annotate_dataset(
            frame,
            labels.iloc[:-1],
        )


def test_inconsistent_target(example):
    frame, labels = example

    labels.loc[
        0,
        "injected_type",
    ] = "pic_soudain"

    with pytest.raises(ValueError):
        annotate_dataset(
            frame,
            labels,
        )


def test_unknown_label(example):
    frame, labels = example

    labels.loc[
        0,
        "injected_type",
    ] = "unknown"

    with pytest.raises(ValueError):
        annotate_dataset(
            frame,
            labels,
        )


def test_invalid_order(example):
    frame, labels = example

    with pytest.raises(ValueError):
        annotate_dataset(
            frame.iloc[::-1],
            labels,
        )


def test_blocked_groups(example):
    frame, labels = example

    annotated = annotate_dataset(
        frame,
        labels,
    )

    groups = identify_blocked_groups(
        annotated
    )

    assert len(groups) == 1
    assert groups.iloc[0]["observations"] == 5
    assert groups.iloc[0]["duration_s"] == 4.0


def test_boundary_correction(example):
    frame, labels = example

    annotated = annotate_dataset(
        frame,
        labels,
    )

    groups = identify_blocked_groups(
        annotated
    )

    boundaries = choose_boundaries(
        annotated,
        groups,
    )

    assert (
        boundaries.initial_train_validation
        == frame.iloc[70]["event_ts"]
    )

    assert (
        boundaries.train_validation
        == frame.iloc[68]["event_ts"]
    )

    assert (
        boundaries.validation_test
        == frame.iloc[85]["event_ts"]
    )


def test_no_blocked_groups(example):
    frame, labels = example

    frame["target"] = 0
    labels["injected_type"] = "normal"

    annotated = annotate_dataset(
        frame,
        labels,
    )

    groups = identify_blocked_groups(
        annotated
    )

    assert groups.empty

    boundaries = choose_boundaries(
        annotated,
        groups,
    )

    assert (
        boundaries.train_validation
        == frame.iloc[70]["event_ts"]
    )


def test_invalid_ratios(example):
    frame, labels = example

    with pytest.raises(ValueError):
        split_dataset(
            frame,
            labels,
            train_ratio=0.90,
            validation_ratio=0.20,
        )


def test_invalid_tolerance(example):
    frame, labels = example

    with pytest.raises(ValueError):
        split_dataset(
            frame,
            labels,
            tolerance=-0.01,
        )


def test_reconstruction(example):
    frame, labels = example

    splits, boundaries, groups = split_dataset(
        frame,
        labels,
        tolerance=0.03,
    )

    reconstructed = pd.concat(
        list(splits.values()),
        ignore_index=True,
    )

    pd.testing.assert_frame_equal(
        reconstructed,
        frame,
        check_exact=True,
    )


def test_no_fragmentation(example):
    frame, labels = example

    splits, _, _ = split_dataset(
        frame,
        labels,
        tolerance=0.03,
    )

    counts = [
        int(subset["target"].sum())
        for subset in splits.values()
    ]

    assert counts == [0, 5, 0]


def test_original_unchanged(example):
    frame, labels = example

    original = frame.copy(deep=True)
    original_labels = labels.copy(deep=True)

    split_dataset(
        frame,
        labels,
        tolerance=0.03,
    )

    pd.testing.assert_frame_equal(
        frame,
        original,
        check_exact=True,
    )

    pd.testing.assert_frame_equal(
        labels,
        original_labels,
        check_exact=True,
    )


def test_experimental_reproduction():
    directory = os.environ.get(
        "DATAMLOPS_TEST_PREPARATION_DIR"
    )

    source = os.environ.get(
        "DATAMLOPS_TEST_SOURCE_DATASET"
    )

    if not directory or not source:
        pytest.skip(
            "Donnees experimentales non configurees"
        )

    root = Path(directory)

    manifest = json.loads(
        (root / "split-manifest.json")
        .read_text(encoding="utf-8")
    )

    dataset = pd.read_csv(
        source,
        float_precision="round_trip",
    )

    labels = pd.read_csv(
        root / "label-metadata.csv"
    )

    splits, boundaries, groups = split_dataset(
        dataset,
        labels,
    )

    assert len(groups) == 84

    assert groups["observations"].sum() == 912

    assert (
        boundaries.train_validation.isoformat()
        == manifest["final_boundary_1"]
    )

    assert (
        boundaries.validation_test.isoformat()
        == manifest["final_boundary_2"]
    )

    for name, actual in splits.items():
        expected = pd.read_csv(
            root / f"{name}.csv",
            float_precision="round_trip",
        )

        expected["event_ts"] = pd.to_datetime(
            expected["event_ts"],
            format="ISO8601",
            utc=True,
        )

        pd.testing.assert_frame_equal(
            actual,
            expected,
            check_exact=True,
        )
