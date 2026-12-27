"""Tests unitaires des pipelines de pretraitement."""

import numpy as np
import pandas as pd
import pytest

from ml.extract import BASE_FEATURES, FEATURE_COLUMNS

from ml.preprocess import (
    build_preprocessor,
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


@pytest.fixture
def dataset():
    frame = pd.DataFrame({
        column: [1.0, 2.0, 3.0, 4.0, 5.0]
        for column in FEATURE_COLUMNS
    })

    frame.loc[1, "pm2_5"] = np.nan

    frame["sensor_id"] = "CAP_001"
    frame["target"] = [0, 0, 1, 0, 1]
    frame["injected_type"] = "audit_only"

    return frame


def test_baseline_columns():
    assert get_feature_columns(
        "baseline"
    ) == tuple(BASE_FEATURES)


def test_enriched_columns():
    assert get_feature_columns(
        "enriched"
    ) == tuple(FEATURE_COLUMNS)


def test_invalid_feature_set():
    with pytest.raises(ValueError):
        get_feature_columns("unknown")


def test_invalid_model_family():
    with pytest.raises(ValueError):
        build_preprocessor(
            "unknown",
            "baseline",
        )


@pytest.mark.parametrize(
    "feature_set",
    FEATURE_SETS,
)
def test_feature_selection(
    dataset,
    feature_set,
):
    result = select_features(
        dataset,
        feature_set,
    )

    assert tuple(result.columns) == (
        get_feature_columns(feature_set)
    )

    assert "target" not in result
    assert "sensor_id" not in result
    assert "injected_type" not in result


def test_selection_order(dataset):
    reversed_frame = dataset.loc[
        :,
        dataset.columns[::-1],
    ]

    selected = select_features(
        reversed_frame,
        "baseline",
    )

    assert tuple(selected.columns) == (
        tuple(BASE_FEATURES)
    )


def test_selection_returns_copy(dataset):
    selected = select_features(
        dataset,
        "baseline",
    )

    selected.iloc[0, 0] = 999.0

    assert dataset.iloc[0, 0] == 1.0


def test_missing_column(dataset):
    with pytest.raises(ValueError):
        select_features(
            dataset.drop(columns="pm2_5"),
            "baseline",
        )


def test_duplicate_columns(dataset):
    duplicate = pd.concat(
        [dataset, dataset[["pm2_5"]]],
        axis=1,
    )

    with pytest.raises(ValueError):
        select_features(
            duplicate,
            "baseline",
        )


def test_empty_dataset(dataset):
    with pytest.raises(ValueError):
        select_features(
            dataset.iloc[:0],
            "baseline",
        )


def test_invalid_input_type():
    with pytest.raises(TypeError):
        select_features(
            [],
            "baseline",
        )


@pytest.mark.parametrize(
    "value",
    [
        np.inf,
        -np.inf,
    ],
)
def test_infinite_values(
    dataset,
    value,
):
    dataset.loc[0, "pm2_5"] = value

    with pytest.raises(ValueError):
        select_features(
            dataset,
            "baseline",
        )


@pytest.mark.parametrize(
    "values",
    [
        ["1", "2", "3", "4", "5"],
        [True, False, True, False, True],
        [1j, 2j, 3j, 4j, 5j],
    ],
)
def test_invalid_feature_types(
    dataset,
    values,
):
    dataset["pm2_5"] = values

    with pytest.raises(TypeError):
        select_features(
            dataset,
            "baseline",
        )


@pytest.mark.parametrize(
    "family",
    FAMILIES,
)
@pytest.mark.parametrize(
    "feature_set",
    FEATURE_SETS,
)
def test_output_dimensions(
    dataset,
    family,
    feature_set,
):
    processor = fit_preprocessor(
        dataset,
        family,
        feature_set,
    )

    result = transform_features(
        dataset,
        processor,
        feature_set,
    )

    count = len(
        get_feature_columns(feature_set)
    )

    assert result.shape == (
        len(dataset),
        count * 2,
    )

    assert np.isfinite(
        result.to_numpy()
    ).all()

    assert result.columns.is_unique

    assert result.index.equals(
        dataset.index
    )


@pytest.mark.parametrize(
    "family",
    FAMILIES,
)
def test_training_median(
    dataset,
    family,
):
    processor = fit_preprocessor(
        dataset,
        family,
        "baseline",
    )

    numeric = processor.named_transformers_[
        "numeric"
    ]

    statistics = numeric.named_steps[
        "imputer"
    ].statistics_

    assert statistics[0] == 3.5


def test_random_forest_without_scaling(dataset):
    processor = fit_preprocessor(
        dataset,
        "random_forest",
        "baseline",
    )

    result = transform_features(
        dataset,
        processor,
        "baseline",
    )

    numeric = processor.named_transformers_[
        "numeric"
    ]

    assert "scaler" not in numeric.named_steps

    assert result.iloc[1, 0] == 3.5


def test_logistic_scaling(dataset):
    processor = fit_preprocessor(
        dataset,
        "logistic",
        "baseline",
    )

    result = transform_features(
        dataset,
        processor,
        "baseline",
    )

    count = len(BASE_FEATURES)

    np.testing.assert_allclose(
        result.iloc[:, :count].mean(),
        0.0,
        atol=1e-12,
    )

    np.testing.assert_allclose(
        result.iloc[:, :count].std(ddof=0),
        1.0,
        atol=1e-12,
    )


@pytest.mark.parametrize(
    "family",
    FAMILIES,
)
def test_missing_indicators(
    dataset,
    family,
):
    processor = fit_preprocessor(
        dataset,
        family,
        "baseline",
    )

    result = transform_features(
        dataset,
        processor,
        "baseline",
    )

    count = len(BASE_FEATURES)

    expected = dataset[
        list(BASE_FEATURES)
    ].isna().to_numpy(dtype=float)

    np.testing.assert_array_equal(
        result.iloc[:, count:].to_numpy(),
        expected,
    )


@pytest.mark.parametrize(
    "family",
    FAMILIES,
)
def test_new_missing_value(
    dataset,
    family,
):
    processor = fit_preprocessor(
        dataset,
        family,
        "baseline",
    )

    new = dataset.iloc[[0]].copy()
    new["humidity"] = np.nan

    result = transform_features(
        new,
        processor,
        "baseline",
    )

    count = len(BASE_FEATURES)

    position = tuple(
        BASE_FEATURES
    ).index("humidity")

    assert result.iloc[
        0,
        count + position,
    ] == 1.0


@pytest.mark.parametrize(
    "family",
    FAMILIES,
)
def test_train_only_statistics(
    dataset,
    family,
):
    processor = fit_preprocessor(
        dataset,
        family,
        "baseline",
    )

    numeric = processor.named_transformers_[
        "numeric"
    ]

    imputer = numeric.named_steps[
        "imputer"
    ]

    before = imputer.statistics_.copy()

    if family == "logistic":
        scaler = numeric.named_steps[
            "scaler"
        ]

        mean_before = scaler.mean_.copy()
        scale_before = scaler.scale_.copy()

    future = dataset.copy()

    future.loc[
        :,
        list(BASE_FEATURES),
    ] = 1000000.0

    transform_features(
        future,
        processor,
        "baseline",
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
            scaler.scale_,
            scale_before,
        )


def test_preserve_extreme_values(dataset):
    dataset.loc[0, "pm2_5"] = -100.0
    dataset.loc[2, "humidity"] = 150.0

    processor = fit_preprocessor(
        dataset,
        "random_forest",
        "baseline",
    )

    result = transform_features(
        dataset,
        processor,
        "baseline",
    )

    assert result.iloc[0, 0] == -100.0

    humidity_index = tuple(
        BASE_FEATURES
    ).index("humidity")

    assert result.iloc[
        2,
        humidity_index,
    ] == 150.0


def test_all_missing_training_column(dataset):
    dataset["humidity"] = np.nan

    with pytest.raises(ValueError):
        fit_preprocessor(
            dataset,
            "logistic",
            "baseline",
        )


def test_unfitted_preprocessor(dataset):
    processor = build_preprocessor(
        "logistic",
        "baseline",
    )

    with pytest.raises(ValueError):
        transform_features(
            dataset,
            processor,
            "baseline",
        )


def test_incompatible_feature_set(dataset):
    processor = fit_preprocessor(
        dataset,
        "logistic",
        "baseline",
    )

    with pytest.raises(ValueError):
        transform_features(
            dataset,
            processor,
            "enriched",
        )


def test_original_dataset_unchanged(dataset):
    original = dataset.copy(deep=True)

    processor = fit_preprocessor(
        dataset,
        "logistic",
        "enriched",
    )

    transform_features(
        dataset,
        processor,
        "enriched",
    )

    pd.testing.assert_frame_equal(
        dataset,
        original,
        check_exact=True,
    )
