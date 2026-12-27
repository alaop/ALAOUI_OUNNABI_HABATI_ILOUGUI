"""Tests unitaires du registre des modeles."""

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ml.registry import (
    RegistrySpec,
    REGISTERED_MODEL_NAME,
    validate_source,
    verify_registered_version,
    register_selected_model,
    transition_registered_version,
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


@pytest.fixture
def client(spec):
    result = Mock()

    result.get_run.return_value = SimpleNamespace(
        info=SimpleNamespace(
            status="FINISHED",
            lifecycle_stage="active",
            experiment_id="2",
        ),
        data=SimpleNamespace(
            tags={
                "scientific_experiment": "true",
                "project": "DataMLOps",
                "datamlops.experiment_id": spec.experiment_id,
                "datamlops.selected": "true",
                "datamlops.logging_state": "complete",
                "datamlops.model_sha256": spec.model_sha256,
            },
            params={
                "experiment_id": spec.experiment_id,
                "model_sha256": spec.model_sha256,
                "selected_model": "true",
                "selection_frozen": "true",
                "selection_split": "validation",
                "test_used_for_selection": "false",
                "retraining_performed": "false",
                "prediction_rule": "probability_gte_threshold",
                "positive_class": "1",
                "final_threshold": "0.28",
                "optimized_threshold": "0.28",
            },
        ),
    )

    artifact_uri = (
        "mlflow-artifacts:/2/models/"
        f"{spec.model_id}/artifacts"
    )

    result.get_logged_model.return_value = SimpleNamespace(
        model_id=spec.model_id,
        source_run_id=spec.run_id,
        experiment_id="2",
        status="READY",
        artifact_location=artifact_uri,
    )

    result.get_model_version.return_value = SimpleNamespace(
        name=REGISTERED_MODEL_NAME,
        version="1",
        status="READY",
        run_id=spec.run_id,
        model_id=None,
        source=spec.source_uri,
        current_stage="None",
        tags=spec.tags(),
    )

    result.get_model_version_download_uri.return_value = (
        artifact_uri
    )

    result.search_registered_models.return_value = []
    result.search_model_versions.return_value = []

    return result


@pytest.mark.parametrize(
    "field,value",
    [
        ("experiment_id", ""),
        ("experiment_id", "EXP10"),
        ("experiment_id", None),
        ("run_id", ""),
        ("run_id", "g" * 32),
        ("run_id", None),
        ("model_id", "invalid"),
        ("model_id", None),
        ("threshold", -0.01),
        ("threshold", 1.01),
        ("threshold", float("nan")),
        ("threshold", float("inf")),
        ("threshold", True),
        ("threshold", "0.28"),
        ("model_sha256", "invalid"),
        ("model_sha256", None),
    ],
)
def test_invalid_specification(spec, field, value):
    with pytest.raises(ValueError):
        replace(spec, **{field: value})


@pytest.mark.parametrize("threshold", [0.0, 0.28, 1.0])
def test_valid_threshold(spec, threshold):
    assert replace(
        spec,
        threshold=threshold,
    ).threshold == threshold


def test_source_uri(spec):
    assert spec.source_uri == f"models:/{spec.model_id}"


def test_scientific_tags(spec):
    tags = spec.tags()

    assert tags["datamlops.threshold"] == "0.28"
    assert tags["datamlops.source_run_id"] == spec.run_id
    assert tags["datamlops.source_model_id"] == spec.model_id
    assert tags["datamlops.model_sha256"] == spec.model_sha256
    assert tags["datamlops.positive_class"] == "1"
    assert tags["datamlops.test_used_for_selection"] == "false"
    assert tags["datamlops.retrained"] == "false"
    assert tags["datamlops.prediction_rule"] == (
        "probability_gte_threshold"
    )


def test_valid_source(client, spec):
    run, model = validate_source(client, spec)

    assert run.info.status == "FINISHED"
    assert model.source_run_id == spec.run_id


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "FAILED"),
        ("status", "RUNNING"),
        ("lifecycle_stage", "deleted"),
    ],
)
def test_invalid_run(client, spec, field, value):
    setattr(
        client.get_run.return_value.info,
        field,
        value,
    )

    with pytest.raises(RuntimeError):
        validate_source(client, spec)


@pytest.mark.parametrize(
    "key,value",
    [
        ("scientific_experiment", "false"),
        ("project", "other"),
        ("datamlops.experiment_id", "EXP08"),
        ("datamlops.selected", "false"),
        ("datamlops.logging_state", "initialized"),
        ("datamlops.model_sha256", "d" * 64),
    ],
)
def test_invalid_source_tags(client, spec, key, value):
    client.get_run.return_value.data.tags[key] = value

    with pytest.raises(RuntimeError):
        validate_source(client, spec)


@pytest.mark.parametrize(
    "key,value",
    [
        ("selected_model", "false"),
        ("selection_frozen", "false"),
        ("selection_split", "test"),
        ("test_used_for_selection", "true"),
        ("retraining_performed", "true"),
        ("final_threshold", "0.5"),
        ("optimized_threshold", "0.5"),
        ("positive_class", "0"),
        ("prediction_rule", "other"),
    ],
)
def test_invalid_source_params(client, spec, key, value):
    client.get_run.return_value.data.params[key] = value

    with pytest.raises(RuntimeError):
        validate_source(client, spec)


@pytest.mark.parametrize(
    "field,value",
    [
        ("source_run_id", "d" * 32),
        ("experiment_id", "3"),
        ("status", "PENDING"),
    ],
)
def test_invalid_logged_model(client, spec, field, value):
    setattr(
        client.get_logged_model.return_value,
        field,
        value,
    )

    with pytest.raises(RuntimeError):
        validate_source(client, spec)


def test_version_without_direct_model_id(client, spec):
    result = verify_registered_version(
        client,
        spec,
        "1",
    )

    assert result.model_id is None
    assert result.source == spec.source_uri


def test_version_with_direct_model_id(client, spec):
    client.get_model_version.return_value.model_id = (
        spec.model_id
    )

    result = verify_registered_version(
        client,
        spec,
        "1",
    )

    assert result.model_id == spec.model_id


@pytest.mark.parametrize(
    "field,value",
    [
        ("name", "other"),
        ("version", "2"),
        ("status", "PENDING_REGISTRATION"),
        ("run_id", "d" * 32),
        ("model_id", "m-" + "d" * 32),
        ("source", "models:/incorrect"),
    ],
)
def test_invalid_version_identity(
    client,
    spec,
    field,
    value,
):
    setattr(
        client.get_model_version.return_value,
        field,
        value,
    )

    with pytest.raises(RuntimeError):
        verify_registered_version(client, spec, "1")


def test_invalid_artifact_uri(client, spec):
    client.get_model_version_download_uri.return_value = (
        "mlflow-artifacts:/incorrect"
    )

    with pytest.raises(RuntimeError):
        verify_registered_version(client, spec, "1")


def test_missing_artifact_location(client, spec):
    client.get_logged_model.return_value.artifact_location = ""

    with pytest.raises(RuntimeError):
        verify_registered_version(client, spec, "1")


@pytest.mark.parametrize(
    "key",
    [
        "datamlops.threshold",
        "datamlops.source_model_id",
        "datamlops.source_run_id",
        "datamlops.model_sha256",
        "datamlops.positive_class",
        "datamlops.prediction_rule",
    ],
)
def test_missing_version_tag(client, spec, key):
    del client.get_model_version.return_value.tags[key]

    with pytest.raises(RuntimeError):
        verify_registered_version(client, spec, "1")


def test_register_selected_model(client, spec, monkeypatch):
    register = Mock(
        return_value=SimpleNamespace(version="1")
    )

    monkeypatch.setattr(
        "ml.registry.mlflow.register_model",
        register,
    )

    result = register_selected_model(client, spec)

    assert result.version == "1"
    assert result.current_stage == "None"

    register.assert_called_once_with(
        model_uri=spec.source_uri,
        name=REGISTERED_MODEL_NAME,
        await_registration_for=120,
        tags=spec.tags(),
    )

    client.update_registered_model.assert_called_once()
    client.update_model_version.assert_called_once()


@pytest.mark.parametrize(
    "method",
    [
        "search_registered_models",
        "search_model_versions",
    ],
)
def test_registration_rejects_nonempty_registry(
    client,
    spec,
    monkeypatch,
    method,
):
    register = Mock()

    monkeypatch.setattr(
        "ml.registry.mlflow.register_model",
        register,
    )

    getattr(client, method).return_value = [Mock()]

    with pytest.raises(RuntimeError):
        register_selected_model(client, spec)

    register.assert_not_called()


def test_registration_rejects_unexpected_version(
    client,
    spec,
    monkeypatch,
):
    monkeypatch.setattr(
        "ml.registry.mlflow.register_model",
        Mock(return_value=SimpleNamespace(version="2")),
    )

    with pytest.raises(RuntimeError):
        register_selected_model(client, spec)


@pytest.mark.parametrize(
    "initial,target",
    [
        ("None", "Staging"),
        ("Staging", "Production"),
    ],
)
def test_valid_transition(client, spec, initial, target):
    version = client.get_model_version.return_value
    version.current_stage = initial

    def apply_transition(**kwargs):
        version.current_stage = kwargs["stage"]

    client.transition_model_version_stage.side_effect = (
        apply_transition
    )

    result = transition_registered_version(
        client,
        spec,
        "1",
        initial,
        target,
        True,
    )

    assert result.current_stage == target

    client.transition_model_version_stage.assert_called_once_with(
        name=REGISTERED_MODEL_NAME,
        version="1",
        stage=target,
        archive_existing_versions=False,
    )


@pytest.mark.parametrize(
    "validation",
    [False, None, 1, "true"],
)
def test_transition_requires_validation(
    client,
    spec,
    validation,
):
    with pytest.raises(RuntimeError):
        transition_registered_version(
            client,
            spec,
            "1",
            "None",
            "Staging",
            validation,
        )

    client.transition_model_version_stage.assert_not_called()


@pytest.mark.parametrize(
    "initial,target",
    [
        ("None", "Production"),
        ("Production", "Staging"),
        ("Production", "Archived"),
        ("Staging", "None"),
        ("None", "None"),
    ],
)
def test_forbidden_transition(client, spec, initial, target):
    with pytest.raises(ValueError):
        transition_registered_version(
            client,
            spec,
            "1",
            initial,
            target,
            True,
        )

    client.transition_model_version_stage.assert_not_called()


def test_unexpected_initial_stage(client, spec):
    with pytest.raises(RuntimeError):
        transition_registered_version(
            client,
            spec,
            "1",
            "Staging",
            "Production",
            True,
        )

    client.transition_model_version_stage.assert_not_called()


def test_conflicting_target_stage(client, spec):
    client.search_model_versions.return_value = [
        SimpleNamespace(
            version="2",
            current_stage="Staging",
        ),
    ]

    with pytest.raises(RuntimeError):
        transition_registered_version(
            client,
            spec,
            "1",
            "None",
            "Staging",
            True,
        )

    client.transition_model_version_stage.assert_not_called()


def test_unconfirmed_transition(client, spec):
    with pytest.raises(RuntimeError):
        transition_registered_version(
            client,
            spec,
            "1",
            "None",
            "Staging",
            True,
        )
