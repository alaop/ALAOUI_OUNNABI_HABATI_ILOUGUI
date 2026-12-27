"""Tests fonctionnels du service HTTP de prediction."""

import json

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from fastapi.testclient import TestClient

from api.main import create_app
from api.model_loader import (
    ModelSettings,
    ModelPrediction,
    ModelUnavailableError,
)
from ml.extract import BASE_FEATURES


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
def model():
    return SimpleNamespace(
        name="air_quality_anomaly_detector",
        version="1",
        stage="Production",
        threshold=0.28,
        predict=Mock(
            return_value=ModelPrediction(
                prediction=0,
                probability_anomaly=0.12,
                threshold=0.28,
                model_version="1",
            )
        ),
    )


@pytest.fixture
def loader(model):
    return Mock(return_value=model)


@pytest.fixture
def application(settings, loader):
    return create_app(
        settings=settings,
        model_loader=loader,
    )


@pytest.fixture
def client(application):
    with TestClient(application) as instance:
        yield instance


def test_no_loading_before_startup(application, loader):
    assert application.state.model is None
    loader.assert_not_called()


def test_loading_once(application, loader, settings, payload):
    with TestClient(application) as client:
        loader.assert_called_once_with(settings)

        for _ in range(5):
            assert client.get("/health").status_code == 200

            assert client.post(
                "/predict", json=payload
            ).status_code == 200

        loader.assert_called_once()


def test_model_released_after_shutdown(application, model):
    with TestClient(application):
        assert application.state.model is model

    assert application.state.model is None


def test_reload_on_new_lifecycle(application, loader):
    with TestClient(application):
        assert loader.call_count == 1

    with TestClient(application):
        assert loader.call_count == 2


def test_health_response(client):
    response = client.get("/health")

    assert response.status_code == 200

    assert response.json() == {
        "status": "healthy",
        "model_loaded": True,
        "model_name": "air_quality_anomaly_detector",
        "model_version": "1",
        "model_stage": "Production",
        "threshold": 0.28,
    }


def test_health_does_not_predict(client, model):
    assert client.get("/health").status_code == 200

    model.predict.assert_not_called()


def test_prediction_normal(client, payload, model):
    response = client.post("/predict", json=payload)

    assert response.status_code == 200

    assert response.json() == {
        "prediction": 0,
        "label": "normal",
        "probability_anomaly": 0.12,
        "threshold": 0.28,
        "model_version": "1",
    }

    model.predict.assert_called_once_with(payload)


@pytest.mark.parametrize(
    "probability,prediction,label",
    [
        (0.0, 0, "normal"),
        (0.279999, 0, "normal"),
        (0.28, 1, "anomaly"),
        (0.280001, 1, "anomaly"),
        (0.95, 1, "anomaly"),
        (1.0, 1, "anomaly"),
    ],
)
def test_prediction_threshold(
    client, model, payload, probability, prediction, label
):
    model.predict.return_value = ModelPrediction(
        prediction=prediction,
        probability_anomaly=probability,
        threshold=0.28,
        model_version="1",
    )

    response = client.post("/predict", json=payload)

    assert response.status_code == 200
    assert response.json()["prediction"] == prediction
    assert response.json()["label"] == label

    assert (
        response.json()["probability_anomaly"]
        == probability
    )


def test_dynamic_model_metadata(client, model, payload):
    model.version = "7"
    model.threshold = 0.61

    model.predict.return_value = ModelPrediction(
        prediction=1,
        probability_anomaly=0.75,
        threshold=0.61,
        model_version="7",
    )

    health = client.get("/health").json()
    prediction = client.post(
        "/predict", json=payload
    ).json()

    assert health["model_version"] == "7"
    assert health["threshold"] == 0.61
    assert prediction["model_version"] == "7"
    assert prediction["threshold"] == 0.61


@pytest.mark.parametrize("field", BASE_FEATURES)
def test_missing_field(client, model, payload, field):
    del payload[field]

    response = client.post("/predict", json=payload)

    assert response.status_code == 422

    model.predict.assert_not_called()


@pytest.mark.parametrize(
    "value",
    [True, False, "22.5", "", [], {}, [22.5]],
)
def test_invalid_measurement(client, model, payload, value):
    payload["pm2_5"] = value

    response = client.post("/predict", json=payload)

    assert response.status_code == 422

    model.predict.assert_not_called()


@pytest.mark.parametrize(
    "field",
    ["target", "sensor_id", "event_ts", "is_anomaly"],
)
def test_extra_field(client, model, payload, field):
    payload[field] = 1

    response = client.post("/predict", json=payload)

    assert response.status_code == 422

    model.predict.assert_not_called()


@pytest.mark.parametrize("field", BASE_FEATURES)
def test_nullable_measurement(client, model, payload, field):
    payload[field] = None

    response = client.post("/predict", json=payload)

    assert response.status_code == 200

    model.predict.assert_called_once_with(payload)


def test_all_null(client, model):
    payload = dict.fromkeys(BASE_FEATURES, None)

    response = client.post("/predict", json=payload)

    assert response.status_code == 200

    model.predict.assert_called_once_with(payload)


@pytest.mark.parametrize(
    "field,value",
    [
        ("humidity", 150.0),
        ("humidity", -10.0),
        ("temperature", -50.0),
        ("pm2_5", 5000.0),
        ("no2", -100.0),
    ],
)
def test_extreme_measurement(
    client, model, payload, field, value
):
    payload[field] = value

    response = client.post("/predict", json=payload)

    assert response.status_code == 200

    model.predict.assert_called_once_with(payload)


def test_integer_measurements(client, model, payload):
    integers = {
        field: int(value)
        for field, value in payload.items()
    }

    response = client.post("/predict", json=integers)

    assert response.status_code == 200

    received = model.predict.call_args.args[0]

    assert all(
        isinstance(value, float)
        for value in received.values()
    )


@pytest.mark.parametrize(
    "value",
    [float("nan"), float("inf"), float("-inf")],
)
def test_nonfinite_raw_json(client, model, payload, value):
    payload["pm2_5"] = value

    response = client.post(
        "/predict",
        content=json.dumps(payload, allow_nan=True),
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 422

    errors = response.json()["detail"]

    assert isinstance(errors, list)
    assert len(errors) > 0

    for error in errors:
        assert set(error) == {"loc", "msg", "type"}

    model.predict.assert_not_called()


def test_malformed_json(client, model):
    response = client.post(
        "/predict",
        content='{"pm2_5":',
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 422

    model.predict.assert_not_called()


@pytest.mark.parametrize("body", ["null", "[]", "42", '"text"'])
def test_invalid_json_body(client, model, body):
    response = client.post(
        "/predict",
        content=body,
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 422

    model.predict.assert_not_called()


def test_empty_body(client, model):
    response = client.post("/predict")

    assert response.status_code == 422

    model.predict.assert_not_called()


def test_empty_object(client, model):
    response = client.post("/predict", json={})

    assert response.status_code == 422

    model.predict.assert_not_called()


def test_validation_error_does_not_echo_input(
    client, model, payload
):
    secret = "SECRET_TEST_VALIDATION_123"

    payload["pm2_5"] = secret

    response = client.post("/predict", json=payload)

    assert response.status_code == 422
    assert secret not in response.text

    model.predict.assert_not_called()


def test_prediction_failure(client, model, payload, caplog):
    secret = "SECRET_TEST_INFERENCE_123"

    model.predict.side_effect = RuntimeError(secret)

    response = client.post("/predict", json=payload)

    assert response.status_code == 500

    assert response.json() == {
        "detail": "Erreur interne de prediction"
    }

    assert secret not in response.text
    assert secret not in caplog.text

    assert client.get("/health").status_code == 200


def test_invalid_model_response(client, model, payload):
    model.predict.return_value = ModelPrediction(
        prediction=0,
        probability_anomaly=0.95,
        threshold=0.28,
        model_version="1",
    )

    response = client.post("/predict", json=payload)

    assert response.status_code == 500


@pytest.mark.parametrize(
    "exception_type",
    [ModelUnavailableError, ConnectionError, ValueError],
)
def test_degraded_startup(
    settings, payload, exception_type, caplog
):
    secret = "SECRET_TEST_STARTUP_123"

    loader = Mock(
        side_effect=exception_type(secret)
    )

    application = create_app(
        settings=settings,
        model_loader=loader,
    )

    with TestClient(application) as client:
        health = client.get("/health")

        assert health.status_code == 503

        assert health.json() == {
            "status": "unavailable",
            "model_loaded": False,
            "model_name": None,
            "model_version": None,
            "model_stage": None,
            "threshold": None,
        }

        prediction = client.post(
            "/predict", json=payload
        )

        assert prediction.status_code == 503

        assert prediction.json() == {
            "detail": "Modele de prediction indisponible"
        }

        assert client.get("/docs").status_code == 200

        assert secret not in health.text
        assert secret not in prediction.text

        loader.assert_called_once_with(settings)

    assert secret not in caplog.text
    assert application.state.model is None


def test_invalid_request_in_degraded_mode(settings):
    loader = Mock(
        side_effect=ModelUnavailableError(
            "Modele indisponible"
        )
    )

    application = create_app(
        settings=settings,
        model_loader=loader,
    )

    with TestClient(application) as client:
        response = client.post("/predict", json={})

        assert response.status_code == 422


def test_missing_configuration(monkeypatch, loader):
    def fail_configuration():
        raise ValueError("Configuration absente")

    monkeypatch.setattr(
        ModelSettings,
        "from_env",
        staticmethod(fail_configuration),
    )

    application = create_app(model_loader=loader)

    with TestClient(application) as client:
        assert client.get("/health").status_code == 503

    loader.assert_not_called()


def test_swagger_documentation(client):
    response = client.get("/docs")

    assert response.status_code == 200
    assert "swagger" in response.text.lower()


def test_openapi_contract(client):
    response = client.get("/openapi.json")

    assert response.status_code == 200

    schema = response.json()

    assert "get" in schema["paths"]["/health"]
    assert "post" in schema["paths"]["/predict"]

    health = schema["paths"]["/health"]["get"]
    prediction = schema["paths"]["/predict"]["post"]

    assert {"200", "503"} <= set(health["responses"])

    assert {"200", "422", "500", "503"} <= set(
        prediction["responses"]
    )

    request_schema = schema["components"]["schemas"][
        "PredictionRequest"
    ]

    assert set(request_schema["required"]) == set(
        BASE_FEATURES
    )

    assert request_schema["additionalProperties"] is False


@pytest.mark.parametrize(
    "method,path,status",
    [
        ("GET", "/predict", 405),
        ("POST", "/health", 405),
        ("GET", "/unknown", 404),
    ],
)
def test_invalid_route(client, model, method, path, status):
    response = client.request(method, path)

    assert response.status_code == status

    model.predict.assert_not_called()
