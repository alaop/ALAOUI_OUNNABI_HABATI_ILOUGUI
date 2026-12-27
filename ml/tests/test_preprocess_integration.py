"""Validation du pretraitement sur le dataset experimental."""

import hashlib
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from ml.preprocess import (
    fit_preprocessor,
    get_feature_columns,
    select_features,
    transform_features,
)


FAMILIES = [
    "logistic",
    "random_forest",
]

FEATURE_SETS = [
    "baseline",
    "enriched",
]


@pytest.fixture(scope="module")
def prepared_data():
    directory = os.environ.get(
        "DATAMLOPS_TEST_PREPARATION_DIR"
    )

    if not directory:
        pytest.skip(
            "Dataset experimental non configure"
        )

    root = Path(directory)

    manifest = json.loads(
        (root / "split-manifest.json").read_text(
            encoding="utf-8"
        )
    )

    data = {}

    for name in (
        "train",
        "validation",
        "test",
    ):
        path = root / f"{name}.csv"

        digest = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()

        assert digest == (
            manifest["artifacts"][path.name]["sha256"]
        )

        data[name] = pd.read_csv(
            path,
            float_precision="round_trip",
        )

    return data


def test_split_dimensions(prepared_data):
    assert prepared_data["train"].shape == (
        13386,
        12,
    )

    assert prepared_data["validation"].shape == (
        2808,
        12,
    )

    assert prepared_data["test"].shape == (
        2859,
        12,
    )


def test_split_targets(prepared_data):
    expected = {
        "train": 970,
        "validation": 121,
        "test": 201,
    }

    for name, count in expected.items():
        assert int(
            prepared_data[name]["target"].sum()
        ) == count


@pytest.mark.parametrize(
    "family",
    FAMILIES,
)
@pytest.mark.parametrize(
    "feature_set",
    FEATURE_SETS,
)
def test_real_preprocessing(
    prepared_data,
    family,
    feature_set,
):
    train = prepared_data["train"]

    processor = fit_preprocessor(
        train,
        family,
        feature_set,
    )

    columns = get_feature_columns(
        feature_set
    )

    count = len(columns)

    for name in prepared_data:
        frame = prepared_data[name]

        transformed = transform_features(
            frame,
            processor,
            feature_set,
        )

        assert transformed.shape == (
            len(frame),
            count * 2,
        )

        assert np.isfinite(
            transformed.to_numpy()
        ).all()

        expected_indicators = frame[
            list(columns)
        ].isna().to_numpy(dtype=float)

        np.testing.assert_array_equal(
            transformed.iloc[:, count:].to_numpy(),
            expected_indicators,
        )


@pytest.mark.parametrize(
    "family",
    FAMILIES,
)
@pytest.mark.parametrize(
    "feature_set",
    FEATURE_SETS,
)
def test_real_train_only_statistics(
    prepared_data,
    family,
    feature_set,
):
    train = prepared_data["train"]

    processor = fit_preprocessor(
        train,
        family,
        feature_set,
    )

    numeric = processor.named_transformers_[
        "numeric"
    ]

    imputer = numeric.named_steps[
        "imputer"
    ]

    train_features = select_features(
        train,
        feature_set,
    )

    expected_medians = (
        train_features.median().to_numpy()
    )

    np.testing.assert_allclose(
        imputer.statistics_,
        expected_medians,
        rtol=0,
        atol=1e-12,
    )

    before = imputer.statistics_.copy()

    if family == "logistic":
        scaler = numeric.named_steps[
            "scaler"
        ]

        imputed_train = imputer.transform(
            train_features
        )

        np.testing.assert_allclose(
            scaler.mean_,
            imputed_train.mean(axis=0),
            atol=1e-10,
        )

        np.testing.assert_allclose(
            scaler.var_,
            imputed_train.var(axis=0),
            atol=1e-10,
        )

        mean_before = scaler.mean_.copy()
        variance_before = scaler.var_.copy()

    for name in (
        "validation",
        "test",
    ):
        transform_features(
            prepared_data[name],
            processor,
            feature_set,
        )

    np.testing.assert_array_equal(
        imputer.statistics_,
        before,
    )

    if family == "logistic":
        np.testing.assert_array_equal(
            scaler.mean_,
            mean_before,
        )

        np.testing.assert_array_equal(
            scaler.var_,
            variance_before,
        )


@pytest.mark.parametrize(
    "feature_set",
    FEATURE_SETS,
)
def test_real_values_preserved(
    prepared_data,
    feature_set,
):
    processor = fit_preprocessor(
        prepared_data["train"],
        "random_forest",
        feature_set,
    )

    for frame in prepared_data.values():

        features = select_features(
            frame,
            feature_set,
        )

        result = transform_features(
            frame,
            processor,
            feature_set,
        )

        values = features.to_numpy()

        observed = ~np.isnan(values)

        numeric = result.iloc[
            :,
            :features.shape[1],
        ].to_numpy()

        np.testing.assert_array_equal(
            numeric[observed],
            values[observed],
        )


@pytest.mark.parametrize(
    "family",
    FAMILIES,
)
def test_real_single_observation(
    prepared_data,
    family,
):
    processor = fit_preprocessor(
        prepared_data["train"],
        family,
        "enriched",
    )

    sample = prepared_data[
        "validation"
    ].iloc[[0]]

    transformed = transform_features(
        sample,
        processor,
        "enriched",
    )

    assert transformed.shape == (1, 18)

    assert np.isfinite(
        transformed.to_numpy()
    ).all()
