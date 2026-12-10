"""Enregistrement et versionnement des modeles scientifiques."""

from __future__ import annotations

import math
import re

from dataclasses import dataclass

import mlflow

from mlflow import MlflowClient

from ml.tracking import validate_tracking_uri


REGISTERED_MODEL_NAME = "air_quality_anomaly_detector"

REGISTRY_SCHEMA_VERSION = "1"

RUN_ID_PATTERN = re.compile(r"^[a-f0-9]{32}$")

MODEL_ID_PATTERN = re.compile(r"^m-[a-f0-9]{32}$")

SHA256_PATTERN = re.compile(r"^[a-f0-9]{64}$")


@dataclass(frozen=True)
class RegistrySpec:
    """Identite du modele scientifique selectionne."""

    experiment_id: str
    run_id: str
    model_id: str
    threshold: float
    model_sha256: str

    def __post_init__(self):
        if not isinstance(self.experiment_id, str):
            raise ValueError("Identifiant experience invalide")

        if not re.fullmatch(
            r"EXP0[1-9]",
            self.experiment_id,
        ):
            raise ValueError("Experience scientifique invalide")

        if not isinstance(self.run_id, str):
            raise ValueError("Run ID invalide")

        if not RUN_ID_PATTERN.fullmatch(self.run_id):
            raise ValueError("Run ID invalide")

        if not isinstance(self.model_id, str):
            raise ValueError("Model ID invalide")

        if not MODEL_ID_PATTERN.fullmatch(self.model_id):
            raise ValueError("Model ID invalide")

        if (
            isinstance(self.threshold, bool)
            or not isinstance(self.threshold, (int, float))
            or not math.isfinite(self.threshold)
            or not 0 <= self.threshold <= 1
        ):
            raise ValueError("Seuil de decision invalide")

        if not isinstance(self.model_sha256, str):
            raise ValueError("Empreinte du modele invalide")

        if not SHA256_PATTERN.fullmatch(self.model_sha256):
            raise ValueError("Empreinte du modele invalide")

    @property
    def source_uri(self) -> str:
        return f"models:/{self.model_id}"

    def tags(self) -> dict[str, str]:
        """Construire les metadonnees de version."""

        return {
            "project": "DataMLOps",
            "task": "binary_anomaly_detection",
            "datamlops.registry_schema_version": (
                REGISTRY_SCHEMA_VERSION
            ),
            "datamlops.experiment_id": self.experiment_id,
            "datamlops.source_run_id": self.run_id,
            "datamlops.source_model_id": self.model_id,
            "datamlops.model_sha256": self.model_sha256,
            "datamlops.threshold": str(self.threshold),
            "datamlops.positive_class": "1",
            "datamlops.prediction_rule": (
                "probability_gte_threshold"
            ),
            "datamlops.selection_split": "validation",
            "datamlops.test_used_for_selection": "false",
            "datamlops.retrained": "false",
        }


def build_registry_client(
    tracking_uri: str,
    registry_uri: str,
) -> MlflowClient:
    """Construire un client avec des adresses explicites."""

    return MlflowClient(
        tracking_uri=validate_tracking_uri(tracking_uri),
        registry_uri=validate_tracking_uri(registry_uri),
    )


def validate_source(
    client: MlflowClient,
    spec: RegistrySpec,
):
    """Verifier le run et le modele source."""

    run = client.get_run(spec.run_id)

    if run.info.status != "FINISHED":
        raise RuntimeError("Run scientifique non termine")

    if run.info.lifecycle_stage != "active":
        raise RuntimeError("Run scientifique inactif")

    tags = run.data.tags
    params = run.data.params

    expected_tags = {
        "scientific_experiment": "true",
        "project": "DataMLOps",
        "datamlops.experiment_id": spec.experiment_id,
        "datamlops.selected": "true",
        "datamlops.logging_state": "complete",
        "datamlops.model_sha256": spec.model_sha256,
    }

    for key, expected in expected_tags.items():
        if tags.get(key) != expected:
            raise RuntimeError(
                f"Tag source non conforme : {key}"
            )

    expected_params = {
        "experiment_id": spec.experiment_id,
        "model_sha256": spec.model_sha256,
        "selected_model": "true",
        "selection_frozen": "true",
        "selection_split": "validation",
        "test_used_for_selection": "false",
        "retraining_performed": "false",
        "prediction_rule": "probability_gte_threshold",
        "positive_class": "1",
    }

    for key, expected in expected_params.items():
        if params.get(key) != expected:
            raise RuntimeError(
                f"Parametre source non conforme : {key}"
            )

    if float(params["final_threshold"]) != spec.threshold:
        raise RuntimeError("Seuil final non conforme")

    if float(params["optimized_threshold"]) != spec.threshold:
        raise RuntimeError("Seuil optimise non conforme")

    model = client.get_logged_model(spec.model_id)

    if model.source_run_id != spec.run_id:
        raise RuntimeError("Run source incorrect")

    if model.experiment_id != run.info.experiment_id:
        raise RuntimeError("Experience MLflow incorrecte")

    status = getattr(
        model.status,
        "name",
        str(model.status),
    )

    if status != "READY":
        raise RuntimeError("Modele source non disponible")

    return run, model


def verify_registered_version(
    client: MlflowClient,
    spec: RegistrySpec,
    version: str,
):
    """Verifier la version et sa tracabilite."""

    result = client.get_model_version(
        name=REGISTERED_MODEL_NAME,
        version=str(version),
    )

    if result.name != REGISTERED_MODEL_NAME:
        raise RuntimeError("Nom du modele incorrect")

    if str(result.version) != str(version):
        raise RuntimeError("Numero de version incorrect")

    if result.status != "READY":
        raise RuntimeError("Version non disponible")

    if result.run_id != spec.run_id:
        raise RuntimeError("Run associe incorrect")

    direct_model_id = getattr(result, "model_id", None)

    if direct_model_id is not None:
        if direct_model_id != spec.model_id:
            raise RuntimeError("Model ID associe incorrect")

    if result.source != spec.source_uri:
        raise RuntimeError("URI du modele source incorrecte")

    _, source_model = validate_source(client, spec)

    download_uri = client.get_model_version_download_uri(
        name=REGISTERED_MODEL_NAME,
        version=str(version),
    )

    if not source_model.artifact_location:
        raise RuntimeError("Artefacts du modele source absents")

    if download_uri != source_model.artifact_location:
        raise RuntimeError("URI des artefacts non conforme")

    for key, expected in spec.tags().items():
        if result.tags.get(key) != expected:
            raise RuntimeError(
                f"Metadonnee de version incorrecte : {key}"
            )

    return result


def register_selected_model(
    client: MlflowClient,
    spec: RegistrySpec,
):
    """Enregistrer le modele dans un Registry initialement vide."""

    validate_source(client, spec)

    existing_models = client.search_registered_models(
        max_results=100,
    )

    existing_versions = client.search_model_versions(
        max_results=100,
    )

    if existing_models or existing_versions:
        raise RuntimeError(
            "Registry non vide : intervention manuelle requise"
        )

    result = mlflow.register_model(
        model_uri=spec.source_uri,
        name=REGISTERED_MODEL_NAME,
        await_registration_for=120,
        tags=spec.tags(),
    )

    if str(result.version) != "1":
        raise RuntimeError("Version initiale inattendue")

    client.update_registered_model(
        name=REGISTERED_MODEL_NAME,
        description=(
            "Detection binaire des anomalies de qualite "
            "de l'air. Modele scientifique selectionne "
            "sur validation. Usage experimental."
        ),
    )

    client.update_model_version(
        name=REGISTERED_MODEL_NAME,
        version=str(result.version),
        description=(
            f"Experience {spec.experiment_id}. "
            f"Seuil de decision : {spec.threshold}. "
            "Pipeline existant sans reentrainement."
        ),
    )

    verified = verify_registered_version(
        client,
        spec,
        str(result.version),
    )

    if verified.current_stage != "None":
        raise RuntimeError("Stage initial inattendu")

    return verified


ALLOWED_TRANSITIONS = {
    ("None", "Staging"),
    ("Staging", "Production"),
}


def transition_registered_version(
    client: MlflowClient,
    spec: RegistrySpec,
    version: str,
    expected_stage: str,
    target_stage: str,
    validation_passed: bool,
):
    """Appliquer une transition controlee de la version."""

    if validation_passed is not True:
        raise RuntimeError("Validation prealable obligatoire")

    if (
        expected_stage,
        target_stage,
    ) not in ALLOWED_TRANSITIONS:
        raise ValueError("Transition non autorisee")

    current = verify_registered_version(
        client,
        spec,
        version,
    )

    if current.current_stage != expected_stage:
        raise RuntimeError(
            "Stage initial different du stage attendu"
        )

    versions = client.search_model_versions(
        filter_string=(
            f"name = '{REGISTERED_MODEL_NAME}'"
        ),
    )

    conflicts = [
        item
        for item in versions
        if str(item.version) != str(version)
        and item.current_stage == target_stage
    ]

    if conflicts:
        raise RuntimeError(
            "Une autre version occupe deja le stage cible"
        )

    client.transition_model_version_stage(
        name=REGISTERED_MODEL_NAME,
        version=str(version),
        stage=target_stage,
        archive_existing_versions=False,
    )

    updated = verify_registered_version(
        client,
        spec,
        version,
    )

    if updated.current_stage != target_stage:
        raise RuntimeError("Transition non confirmee")

    return updated
