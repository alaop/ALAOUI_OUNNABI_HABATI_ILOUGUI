"""Validation du modele Production et de son equivalence."""

import hashlib
import os

from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import pytest

from dotenv import dotenv_values

from sklearn.metrics import confusion_matrix

from api.model_loader import (
    ModelSettings,
    load_production_model,
)
from api.schemas import PredictionRequest, PredictionResponse
from ml.extract import BASE_FEATURES
from ml.registry import build_registry_client


VALIDATION_SHA256 = (
    "3142d6a8d1bfb15e449b19b3d2b98b84d867"
    "79697da0a05dff1ad9f579e55fc0"
)

MODEL_SHA256 = (
    "86547c2cf9bb3c2d32368561550af6a383"
    "15050a5133f55d0b347e22b6dbeec9"
)

TOLERANCE = 1e-10


def sha256_file(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture(scope="module")
def settings():
    """Isoler la configuration du serveur MLflow de test."""

    config = dotenv_values(".env")

    tracking_uri = config.get("MLFLOW_TRACKING_URI")
    registry_uri = (
        config.get("MLFLOW_REGISTRY_URI")
        or tracking_uri
    )

    assert tracking_uri, "Adresse MLflow non configuree"
    assert registry_uri, "Adresse Registry non configuree"

    return ModelSettings(
        tracking_uri=tracking_uri,
        registry_uri=registry_uri,
    )


@pytest.fixture(scope="module")
def production(settings):
    return load_production_model(settings)


@pytest.fixture(scope="module")
def validation():
    directory = os.environ.get(
        "DATAMLOPS_TEST_PREPARATION_DIR"
    )

    if not directory:
        pytest.skip("Repertoire de preparation non configure")

    path = Path(directory) / "validation.csv"

    assert path.is_file()
    assert sha256_file(path) == VALIDATION_SHA256

    dataset = pd.read_csv(path)

    assert len(dataset) == 2808

    return dataset


@pytest.fixture(scope="module")
def original_model():
    directory = os.environ.get(
        "DATAMLOPS_TEST_TRAINING_DIR"
    )

    if not directory:
        pytest.skip("Repertoire entrainement non configure")

    path = (
        Path(directory)
        / "experiments"
        / "EXP06"
        / "pipeline.joblib"
    )

    assert path.is_file()
    assert sha256_file(path) == MODEL_SHA256

    return joblib.load(path)


def test_production_identity(production):
    assert production.name == "air_quality_anomaly_detector"
    assert production.version == "1"
    assert production.stage == "Production"
    assert production.experiment_id == "EXP06"
    assert production.threshold == 0.28

    assert production.run_id == (
        "aa061d3b9ea24d84abbfe602d919ad01"
    )

    assert production.model_id == (
        "m-53eba7bb43454d86866ffe4b71eb9839"
    )


def test_production_features(production):
    assert tuple(
        production.pipeline.feature_names_in_
    ) == BASE_FEATURES

    np.testing.assert_array_equal(
        production.pipeline.classes_,
        [0, 1],
    )


def test_scientific_equivalence(
    production,
    validation,
    original_model,
):
    features = validation.loc[
        :, list(BASE_FEATURES)
    ].astype("float64")

    expected = original_model.predict_proba(features)
    actual = production.pipeline.predict_proba(features)

    assert expected.shape == (2808, 2)
    assert actual.shape == (2808, 2)

    np.testing.assert_allclose(
        actual,
        expected,
        atol=TOLERANCE,
        rtol=0,
    )

    expected_labels = (
        expected[:, 1] >= production.threshold
    ).astype(int)

    actual_labels = (
        actual[:, 1] >= production.threshold
    ).astype(int)

    np.testing.assert_array_equal(
        actual_labels,
        expected_labels,
    )

    matrix = confusion_matrix(
        validation["target"],
        actual_labels,
        labels=[0, 1],
    )

    np.testing.assert_array_equal(
        matrix,
        [[2687, 0], [68, 53]],
    )

    maximum_difference = float(
        np.max(np.abs(actual - expected))
    )

    print(
        "\nObservations de validation : "
        f"{len(features)}"
    )

    print(
        "Probabilites comparees : "
        f"{actual.size}"
    )

    print(
        "Ecart absolu maximal : "
        f"{maximum_difference:.16g}"
    )

    print(
        "Predictions identiques : "
        f"{len(actual_labels)}/{len(expected_labels)}"
    )

    print(f"Matrice de confusion : {matrix.tolist()}")


def test_individual_predictions(
    production,
    validation,
    original_model,
):
    features = validation.loc[
        :, list(BASE_FEATURES)
    ].astype("float64")

    normal_indices = validation.index[
        validation["target"] == 0
    ][:10]

    anomaly_indices = validation.index[
        validation["target"] == 1
    ][:10]

    missing_indices = features.index[
        features.isna().any(axis=1)
    ]

    indices = sorted(
        set(normal_indices)
        | set(anomaly_indices)
        | set(missing_indices)
    )

    assert len(normal_indices) == 10
    assert len(anomaly_indices) == 10
    assert len(missing_indices) > 0

    for index in indices:
        row = features.loc[index]

        payload = {
            name: (
                None if pd.isna(value) else float(value)
            )
            for name, value in row.items()
        }

        request = PredictionRequest(**payload)

        result = production.predict(
            request.model_dump()
        )

        expected = float(
            original_model.predict_proba(
                features.loc[[index]]
            )[0, 1]
        )

        assert abs(
            result.probability_anomaly - expected
        ) <= TOLERANCE

        assert result.prediction == int(
            expected >= production.threshold
        )

        response = PredictionResponse(
            prediction=result.prediction,
            label=result.label,
            probability_anomaly=result.probability_anomaly,
            threshold=result.threshold,
            model_version=result.model_version,
        )

        assert response.model_version == "1"

    print(
        "\nPredictions individuelles equivalentes : "
        f"{len(indices)}/{len(indices)}"
    )


@pytest.mark.parametrize(
    "changes",
    [
        {},
        {"pm2_5": None},
        {"humidity": 150.0},
        {"temperature": -50.0},
        dict.fromkeys(BASE_FEATURES, None),
    ],
)
def test_real_inference(production, changes):
    payload = {
        "pm2_5": 22.5,
        "pm10": 40.2,
        "no2": 45.3,
        "o3": 82.0,
        "temperature": 22.8,
        "humidity": 58.6,
    }

    request = PredictionRequest(
        **{**payload, **changes}
    )

    result = production.predict(
        request.model_dump()
    )

    assert result.prediction in (0, 1)
    assert 0 <= result.probability_anomaly <= 1
    assert result.threshold == 0.28


def test_registry_final_state(settings, production):
    client = build_registry_client(
        settings.tracking_uri,
        settings.registry_uri,
    )

    version = client.get_model_version(
        name=production.name,
        version=production.version,
    )

    assert version.status == "READY"
    assert version.current_stage == "Production"

    assert float(
        version.tags["datamlops.threshold"]
    ) == production.threshold

    assert version.run_id == production.run_id
