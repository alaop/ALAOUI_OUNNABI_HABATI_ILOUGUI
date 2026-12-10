"""Tests unitaires du chargement et du contrat de prediction."""

from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pytest

from pydantic import ValidationError
from sklearn.ensemble import RandomForestClassifier
from sklearn.pipeline import Pipeline

import api.model_loader as loader

from api.model_loader import (
    LoadedModel,
    ModelSettings,
    ModelUnavailableError,
    build_prediction_frame,
    load_production_model,
    validate_pipeline,
)
from api.schemas import (
    HealthResponse,
    PredictionRequest,
    PredictionResponse,
)
from ml.extract import BASE_FEATURES
from ml.preprocess import build_preprocessor
from ml.registry import RegistrySpec


@pytest.fixture
def payload():
    return {
        "pm2_5": 22.5,
        "pm10": 40.2,
        "no2": 45.3,
        "o3": 82.0,
        "temperature": 22.8,
        "humidity": 58.6,
    }


@pytest.fixture
def settings():
    return ModelSettings(
        tracking_uri="http://127.0.0.1:5000",
        registry_uri="http://127.0.0.1:5000",
    )


@pytest.fixture
def spec():
    return RegistrySpec(
        experiment_id="EXP06",
        run_id="a" * 32,
        model_id="m-" + "b" * 32,
        threshold=0.28,
        model_sha256="c" * 64,
    )


class Page(list):
    """Page simulee du Registry."""

    def __init__(self, items=(), token=None):
        super().__init__(items)
        self.token = token


def make_version(spec, version="1", stage="Production"):
    return SimpleNamespace(
        name=loader.REGISTERED_MODEL_NAME,
        version=version,
        status="READY",
        current_stage=stage,
        tags=spec.tags(),
    )


@pytest.fixture
def fitted_pipeline(payload):
    """Pipeline synthetique reserve aux tests unitaires."""

    rows = [
        build_prediction_frame(
            {**payload, "pm2_5": value}
        )
        for value in (10.0, 20.0, 150.0, 200.0)
    ]

    import pandas as pd

    features = pd.concat(rows, ignore_index=True)

    pipeline = Pipeline([
        (
            "preprocessor",
            build_preprocessor(
                model_family="random_forest",
                feature_set="baseline",
            ),
        ),
        (
            "classifier",
            RandomForestClassifier(
                n_estimators=3,
                random_state=42,
                n_jobs=1,
            ),
        ),
    ])

    pipeline.fit(features, [0, 0, 1, 1])

    return pipeline


@pytest.fixture
def registry(monkeypatch, spec, fitted_pipeline):
    candidate = make_version(spec)

    client = Mock()

    client.search_model_versions.return_value = Page(
        [candidate]
    )

    verify = Mock(return_value=candidate)
    load = Mock(return_value=fitted_pipeline)

    monkeypatch.setattr(
        loader,
        "build_registry_client",
        Mock(return_value=client),
    )

    monkeypatch.setattr(
        loader,
        "verify_registered_version",
        verify,
    )

    monkeypatch.setattr(
        loader.mlflow,
        "set_tracking_uri",
        Mock(),
    )

    monkeypatch.setattr(
        loader.mlflow,
        "set_registry_uri",
        Mock(),
    )

    monkeypatch.setattr(
        loader.mlflow.sklearn,
        "load_model",
        load,
    )

    return SimpleNamespace(
        client=client,
        candidate=candidate,
        verify=verify,
        load=load,
    )


def test_load_pinned_version(registry, settings):
    result = load_production_model(settings)

    assert result.version == "1"
    assert result.stage == "Production"
    assert result.threshold == 0.28

    registry.load.assert_called_once_with(
        "models:/air_quality_anomaly_detector/1"
    )


def test_dynamic_version_and_threshold(
    registry, settings, spec
):
    registry.candidate.version = "7"
    registry.candidate.tags["datamlops.threshold"] = "0.61"

    result = load_production_model(settings)

    assert result.version == "7"
    assert result.threshold == 0.61

    registry.load.assert_called_once_with(
        "models:/air_quality_anomaly_detector/7"
    )


def test_pagination(registry, settings, spec):
    registry.client.search_model_versions.side_effect = [
        Page(
            [make_version(spec, "2", "Staging")],
            token="next-page",
        ),
        Page([registry.candidate]),
    ]

    result = load_production_model(settings)

    assert result.version == "1"
    assert registry.client.search_model_versions.call_count == 2

    calls = registry.client.search_model_versions.call_args_list

    assert calls[0].kwargs["page_token"] is None
    assert calls[1].kwargs["page_token"] == "next-page"


def test_repeated_pagination_token(registry, settings):
    registry.client.search_model_versions.side_effect = [
        Page([], token="repeated"),
        Page([], token="repeated"),
    ]

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


def test_no_production_version(registry, settings):
    registry.client.search_model_versions.return_value = Page()

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


def test_multiple_production_versions(
    registry, settings, spec
):
    registry.client.search_model_versions.return_value = Page([
        registry.candidate,
        make_version(spec, "2"),
    ])

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


def test_multiple_production_across_pages(
    registry, settings, spec
):
    registry.client.search_model_versions.side_effect = [
        Page([registry.candidate], token="next"),
        Page([make_version(spec, "2")]),
    ]

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


def test_version_not_ready(registry, settings):
    registry.candidate.status = "PENDING_REGISTRATION"

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


@pytest.mark.parametrize("version", ["", "0", "-1", "abc"])
def test_invalid_version(registry, settings, version):
    registry.candidate.version = version

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


@pytest.mark.parametrize(
    "key",
    [
        "datamlops.experiment_id",
        "datamlops.source_run_id",
        "datamlops.source_model_id",
        "datamlops.threshold",
        "datamlops.model_sha256",
    ],
)
def test_missing_metadata(registry, settings, key):
    del registry.candidate.tags[key]

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


@pytest.mark.parametrize(
    "threshold",
    ["nan", "inf", "-0.1", "1.1", "invalid"],
)
def test_invalid_threshold(registry, settings, threshold):
    registry.candidate.tags["datamlops.threshold"] = threshold

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


def test_registry_connection_error(registry, settings):
    registry.client.search_model_versions.side_effect = (
        ConnectionError("Connexion indisponible")
    )

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


def test_verification_error(registry, settings):
    registry.verify.side_effect = RuntimeError(
        "Tracabilite incorrecte"
    )

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


def test_stage_changed(registry, settings, spec):
    registry.verify.return_value = make_version(
        spec, stage="Archived"
    )

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)

    registry.load.assert_not_called()


def test_artifact_loading_error(registry, settings):
    registry.load.side_effect = OSError(
        "Artefact indisponible"
    )

    with pytest.raises(ModelUnavailableError):
        load_production_model(settings)


def test_valid_pipeline(fitted_pipeline):
    validate_pipeline(fitted_pipeline)


def test_invalid_pipeline():
    with pytest.raises(ModelUnavailableError):
        validate_pipeline(object())


def test_invalid_pipeline_structure():
    with pytest.raises(ModelUnavailableError):
        validate_pipeline(Pipeline([
            ("classifier", RandomForestClassifier())
        ]))


def test_unfitted_pipeline():
    pipeline = Pipeline([
        (
            "preprocessor",
            build_preprocessor(
                "random_forest", "baseline"
            ),
        ),
        ("classifier", RandomForestClassifier()),
    ])

    with pytest.raises(ModelUnavailableError):
        validate_pipeline(pipeline)


def test_frame_order(payload):
    frame = build_prediction_frame(
        dict(reversed(list(payload.items())))
    )

    assert tuple(frame.columns) == BASE_FEATURES
    assert frame.shape == (1, 6)
    assert all(dtype == np.float64 for dtype in frame.dtypes)


def test_frame_missing_value(payload):
    frame = build_prediction_frame(
        {**payload, "pm2_5": None}
    )

    assert np.isnan(frame.iloc[0]["pm2_5"])


def test_frame_all_null(payload):
    frame = build_prediction_frame(
        dict.fromkeys(payload, None)
    )

    assert frame.isna().all().all()


@pytest.mark.parametrize("value", [-50.0, 150.0, 10000.0])
def test_frame_extreme_value(payload, value):
    frame = build_prediction_frame(
        {**payload, "humidity": value}
    )

    assert frame.iloc[0]["humidity"] == value


@pytest.mark.parametrize(
    "value",
    [True, False, "22.5", [], {}, np.inf, -np.inf, np.nan],
)
def test_frame_invalid_value(payload, value):
    with pytest.raises(ValueError):
        build_prediction_frame(
            {**payload, "pm2_5": value}
        )


def test_frame_extra_feature(payload):
    with pytest.raises(ValueError):
        build_prediction_frame({**payload, "target": 1})


def test_frame_missing_feature(payload):
    del payload["pm2_5"]

    with pytest.raises(ValueError):
        build_prediction_frame(payload)


def mock_loaded(probabilities):
    pipeline = Mock()

    pipeline.predict_proba.return_value = probabilities

    return LoadedModel(
        name=loader.REGISTERED_MODEL_NAME,
        version="1",
        stage="Production",
        threshold=0.28,
        experiment_id="EXP06",
        run_id="a" * 32,
        model_id="m-" + "b" * 32,
        pipeline=pipeline,
    )


@pytest.mark.parametrize(
    "probability,expected",
    [
        (0.0, 0),
        (0.279999, 0),
        (0.28, 1),
        (0.280001, 1),
        (1.0, 1),
    ],
)
def test_threshold_rule(payload, probability, expected):
    model = mock_loaded(
        [[1 - probability, probability]]
    )

    result = model.predict(payload)

    assert result.prediction == expected
    assert result.probability_anomaly == probability
    assert result.label == (
        "anomaly" if expected else "normal"
    )

    model.pipeline.predict_proba.assert_called_once()
    model.pipeline.predict.assert_not_called()


@pytest.mark.parametrize(
    "probabilities",
    [
        [[0.2]],
        [[0.5, 0.5], [0.5, 0.5]],
        [[np.nan, 0.5]],
        [[np.inf, 0.5]],
        [[-0.1, 1.1]],
        [[0.2, 0.2]],
    ],
)
def test_invalid_probabilities(payload, probabilities):
    model = mock_loaded(probabilities)

    with pytest.raises(RuntimeError):
        model.predict(payload)


@pytest.mark.parametrize(
    "value",
    [True, False, "22", [], {}, np.inf, -np.inf, np.nan],
)
def test_request_invalid_value(payload, value):
    with pytest.raises(ValidationError):
        PredictionRequest(
            **{**payload, "pm2_5": value}
        )


def test_request_missing_field(payload):
    del payload["pm2_5"]

    with pytest.raises(ValidationError):
        PredictionRequest(**payload)


def test_request_extra_field(payload):
    with pytest.raises(ValidationError):
        PredictionRequest(**{**payload, "target": 1})


def test_request_integer(payload):
    result = PredictionRequest(
        **{**payload, "pm2_5": 22}
    )

    assert result.pm2_5 == 22.0


def test_request_null(payload):
    result = PredictionRequest(
        **{**payload, "pm2_5": None}
    )

    assert result.pm2_5 is None


@pytest.mark.parametrize(
    "changes",
    [
        {"prediction": 0},
        {"label": "normal"},
        {"model_version": ""},
        {"model_version": "0"},
        {"threshold": -0.1},
        {"probability_anomaly": 1.1},
    ],
)
def test_response_inconsistency(changes):
    payload = {
        "prediction": 1,
        "label": "anomaly",
        "probability_anomaly": 0.28,
        "threshold": 0.28,
        "model_version": "1",
    }

    with pytest.raises(ValidationError):
        PredictionResponse(**{**payload, **changes})


def test_health_unavailable():
    result = HealthResponse(
        status="unavailable",
        model_loaded=False,
    )

    assert result.model_version is None


def test_health_inconsistent():
    with pytest.raises(ValidationError):
        HealthResponse(
            status="unavailable",
            model_loaded=True,
        )


def test_health_missing_metadata():
    with pytest.raises(ValidationError):
        HealthResponse(
            status="healthy",
            model_loaded=True,
        )


def test_settings_environment_priority(monkeypatch, tmp_path):
    env_file = tmp_path / ".env"

    env_file.write_text(
        "MLFLOW_TRACKING_URI=http://127.0.0.1:5001\n"
        "MLFLOW_REGISTRY_URI=http://127.0.0.1:5001\n",
        encoding="utf-8",
    )

    monkeypatch.setenv(
        "MLFLOW_TRACKING_URI",
        "http://127.0.0.1:5000",
    )

    monkeypatch.setenv(
        "MLFLOW_REGISTRY_URI",
        "http://127.0.0.1:5000",
    )

    result = ModelSettings.from_env(env_file)

    assert result.tracking_uri.endswith(":5000")
    assert result.registry_uri.endswith(":5000")


def test_settings_missing(monkeypatch, tmp_path):
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    monkeypatch.delenv("MLFLOW_REGISTRY_URI", raising=False)

    with pytest.raises(ValueError):
        ModelSettings.from_env(tmp_path / "absent.env")
