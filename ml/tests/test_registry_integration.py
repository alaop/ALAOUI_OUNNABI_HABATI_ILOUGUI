"""Verification en lecture seule du registre scientifique."""

import json
import os

from pathlib import Path

import pytest

from dotenv import dotenv_values

from ml.registry import (
    RegistrySpec,
    REGISTERED_MODEL_NAME,
    build_registry_client,
    validate_source,
    verify_registered_version,
)


@pytest.fixture(scope="module")
def evidence():
    directory = os.environ.get(
        "DATAMLOPS_TEST_REGISTRY_DIR"
    )

    if not directory:
        pytest.skip("Repertoire des preuves non configure")

    root = Path(directory)

    registration = json.loads(
        (root / "registration-report.json").read_text(
            encoding="utf-8"
        )
    )

    promotion = json.loads(
        (root / "promotion-report.json").read_text(
            encoding="utf-8"
        )
    )

    return registration, promotion


@pytest.fixture(scope="module")
def registry_client():
    config = dotenv_values(".env")

    tracking_uri = os.environ.get(
        "MLFLOW_TRACKING_URI",
        config.get("MLFLOW_TRACKING_URI"),
    )

    registry_uri = os.environ.get(
        "MLFLOW_REGISTRY_URI",
        config.get("MLFLOW_REGISTRY_URI") or tracking_uri,
    )

    return build_registry_client(
        tracking_uri,
        registry_uri,
    )


@pytest.fixture(scope="module")
def spec(evidence):
    registration, _ = evidence

    return RegistrySpec(
        experiment_id=registration["experiment_id"],
        run_id=registration["run_id"],
        model_id=registration["model_id"],
        threshold=registration["threshold"],
        model_sha256=registration["model_sha256"],
    )


def test_registry_inventory(evidence, registry_client):
    models = registry_client.search_registered_models()
    versions = registry_client.search_model_versions()

    assert len(models) == 1
    assert len(versions) == 1
    assert models[0].name == REGISTERED_MODEL_NAME
    assert str(versions[0].version) == "1"


def test_source_identity(registry_client, spec):
    run, model = validate_source(
        registry_client,
        spec,
    )

    assert model.model_id == spec.model_id
    assert run.info.run_id == spec.run_id


def test_registered_version(registry_client, spec):
    result = verify_registered_version(
        registry_client,
        spec,
        "1",
    )

    assert result.status == "READY"
    assert result.current_stage == "Production"


def test_production_resolution(registry_client, spec):
    versions = registry_client.search_model_versions(
        filter_string=(
            f"name = '{REGISTERED_MODEL_NAME}'"
        ),
    )

    production = [
        version
        for version in versions
        if version.current_stage == "Production"
    ]

    assert len(production) == 1
    assert str(production[0].version) == "1"
    assert production[0].run_id == spec.run_id


def test_threshold_metadata(registry_client, spec):
    version = verify_registered_version(
        registry_client,
        spec,
        "1",
    )

    assert float(
        version.tags["datamlops.threshold"]
    ) == 0.28

    assert version.tags["datamlops.positive_class"] == "1"

    assert version.tags["datamlops.prediction_rule"] == (
        "probability_gte_threshold"
    )


def test_artifact_resolution(registry_client, spec):
    source = registry_client.get_logged_model(
        spec.model_id
    )

    download_uri = (
        registry_client.get_model_version_download_uri(
            name=REGISTERED_MODEL_NAME,
            version="1",
        )
    )

    assert download_uri == source.artifact_location


def test_promotion_evidence(evidence):
    _, promotion = evidence

    assert promotion["initial_stage"] == "None"
    assert promotion["final_stage"] == "Production"

    assert [
        (item["from"], item["to"])
        for item in promotion["transitions"]
    ] == [
        ("None", "Staging"),
        ("Staging", "Production"),
    ]

    assert promotion["retraining_performed"] is False
    assert promotion["test_evaluated_again"] is False
    assert promotion["original_model_unchanged"] is True
    assert promotion["validation_dataset_unchanged"] is True


@pytest.mark.parametrize(
    "label",
    [
        "logged_model",
        "registered_version",
        "staging",
        "production",
    ],
)
def test_equivalence_evidence(evidence, label):
    _, promotion = evidence

    records = [
        item
        for item in promotion["equivalence_checks"]
        if item["label"] == label
    ]

    assert len(records) == 1

    record = records[0]

    assert record["passed"] is True
    assert record["observations"] == 2808
    assert record["identical_predictions"] == 2808
    assert record["max_absolute_difference"] <= 1e-10
    assert record["threshold"] == 0.28
    assert record["probabilities_equivalent"] is True
