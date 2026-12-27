"""Chargement et utilisation du modele approuve dans MLflow."""

from __future__ import annotations

import math
import os

from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd

from dotenv import dotenv_values
from sklearn.pipeline import Pipeline

from ml.extract import BASE_FEATURES
from ml.registry import (
    REGISTERED_MODEL_NAME,
    RegistrySpec,
    build_registry_client,
    verify_registered_version,
)
from ml.tracking import validate_tracking_uri


class ModelUnavailableError(RuntimeError):
    """Modele de production indisponible ou incompatible."""


@dataclass(frozen=True)
class ModelSettings:
    """Configuration de la connexion MLflow."""

    tracking_uri: str
    registry_uri: str

    def __post_init__(self):
        validate_tracking_uri(self.tracking_uri)
        validate_tracking_uri(self.registry_uri)

    @classmethod
    def from_env(
        cls,
        env_file: str | Path = ".env",
    ) -> ModelSettings:
        """Lire la configuration sans modifier l'environnement."""

        path = Path(env_file)

        config = dotenv_values(path) if path.is_file() else {}

        tracking_uri = os.environ.get(
            "MLFLOW_TRACKING_URI",
            config.get("MLFLOW_TRACKING_URI"),
        )

        registry_uri = os.environ.get(
            "MLFLOW_REGISTRY_URI",
            config.get("MLFLOW_REGISTRY_URI") or tracking_uri,
        )

        if not tracking_uri or not registry_uri:
            raise ValueError("Configuration MLflow incomplete")

        return cls(
            tracking_uri=tracking_uri,
            registry_uri=registry_uri,
        )


@dataclass(frozen=True)
class ModelPrediction:
    """Resultat individuel de l'inference."""

    prediction: int
    probability_anomaly: float
    threshold: float
    model_version: str

    @property
    def label(self) -> str:
        return "anomaly" if self.prediction == 1 else "normal"


@dataclass(frozen=True)
class LoadedModel:
    """Modele charge et metadonnees associees."""

    name: str
    version: str
    stage: str
    threshold: float
    experiment_id: str
    run_id: str
    model_id: str
    pipeline: Pipeline = field(repr=False, compare=False)

    def predict(
        self,
        measurements: Mapping[str, float | None],
    ) -> ModelPrediction:
        """Calculer la probabilite et appliquer le seuil valide."""

        features = build_prediction_frame(measurements)

        probabilities = np.asarray(
            self.pipeline.predict_proba(features),
            dtype=np.float64,
        )

        if probabilities.shape != (1, 2):
            raise RuntimeError("Dimensions de prediction invalides")

        if not np.isfinite(probabilities).all():
            raise RuntimeError("Probabilites non finies")

        if ((probabilities < 0) | (probabilities > 1)).any():
            raise RuntimeError("Probabilites hors limites")

        if not np.allclose(
            probabilities.sum(axis=1),
            1.0,
            atol=1e-8,
            rtol=0,
        ):
            raise RuntimeError("Distribution de probabilites invalide")

        probability = float(probabilities[0, 1])

        prediction = int(probability >= self.threshold)

        return ModelPrediction(
            prediction=prediction,
            probability_anomaly=probability,
            threshold=self.threshold,
            model_version=self.version,
        )


def build_prediction_frame(
    measurements: Mapping[str, float | None],
) -> pd.DataFrame:
    """Construire une observation dans l'ordre contractuel."""

    if set(measurements) != set(BASE_FEATURES):
        raise ValueError("Variables explicatives non conformes")

    values = []

    for feature in BASE_FEATURES:
        value = measurements[feature]

        if value is None:
            values.append(np.nan)
            continue

        if isinstance(value, bool):
            raise ValueError(f"Booleen interdit : {feature}")

        if not isinstance(value, (int, float)):
            raise ValueError(f"Valeur non numerique : {feature}")

        try:
            numeric = float(value)
        except (OverflowError, ValueError) as exc:
            raise ValueError(
                f"Valeur numerique invalide : {feature}"
            ) from exc

        if not math.isfinite(numeric):
            raise ValueError(f"Valeur non finie : {feature}")

        values.append(numeric)

    return pd.DataFrame(
        [values],
        columns=list(BASE_FEATURES),
        dtype=np.float64,
    )


def validate_pipeline(pipeline: Pipeline) -> None:
    """Verifier la compatibilite du pipeline avec le contrat API."""

    if not isinstance(pipeline, Pipeline):
        raise ModelUnavailableError("Pipeline Scikit-learn requis")

    if tuple(pipeline.named_steps) != (
        "preprocessor",
        "classifier",
    ):
        raise ModelUnavailableError("Structure du pipeline incompatible")

    features = tuple(
        getattr(pipeline, "feature_names_in_", ())
    )

    if features != tuple(BASE_FEATURES):
        raise ModelUnavailableError("Variables du modele incompatibles")

    classes = np.asarray(
        getattr(pipeline, "classes_", ())
    )

    if not np.array_equal(classes, np.array([0, 1])):
        raise ModelUnavailableError("Classes du modele incompatibles")

    if not callable(getattr(pipeline, "predict_proba", None)):
        raise ModelUnavailableError("Prediction probabiliste indisponible")


def load_production_model(
    settings: ModelSettings,
) -> LoadedModel:
    """Charger une version Production unique et verifiee."""

    try:
        client = build_registry_client(
            settings.tracking_uri,
            settings.registry_uri,
        )

        versions = []
        page_token = None
        seen_tokens = set()

        while True:
            page = client.search_model_versions(
                filter_string=f"name = '{REGISTERED_MODEL_NAME}'",
                max_results=100,
                page_token=page_token,
            )

            versions.extend(page)

            page_token = page.token

            if not page_token:
                break

            if page_token in seen_tokens:
                raise ModelUnavailableError(
                    "Pagination du Registry incoherente"
                )

            seen_tokens.add(page_token)

        production_versions = [
            version
            for version in versions
            if version.current_stage == "Production"
        ]

        if len(production_versions) != 1:
            raise ModelUnavailableError(
                "Une version Production unique est requise"
            )

        candidate = production_versions[0]

        if candidate.status != "READY":
            raise ModelUnavailableError(
                "Version Production non disponible"
            )

        version_number = str(candidate.version)

        if not version_number.isdigit() or int(version_number) < 1:
            raise ModelUnavailableError("Numero de version invalide")

        tags = candidate.tags

        spec = RegistrySpec(
            experiment_id=tags["datamlops.experiment_id"],
            run_id=tags["datamlops.source_run_id"],
            model_id=tags["datamlops.source_model_id"],
            threshold=float(tags["datamlops.threshold"]),
            model_sha256=tags["datamlops.model_sha256"],
        )

        verified = verify_registered_version(
            client,
            spec,
            version_number,
        )

        if verified.current_stage != "Production":
            raise ModelUnavailableError(
                "Stage Production non confirme"
            )

        mlflow.set_tracking_uri(settings.tracking_uri)
        mlflow.set_registry_uri(settings.registry_uri)

        model_uri = (
            f"models:/{REGISTERED_MODEL_NAME}/{version_number}"
        )

        pipeline = mlflow.sklearn.load_model(model_uri)

        validate_pipeline(pipeline)

        return LoadedModel(
            name=REGISTERED_MODEL_NAME,
            version=version_number,
            stage="Production",
            threshold=spec.threshold,
            experiment_id=spec.experiment_id,
            run_id=spec.run_id,
            model_id=spec.model_id,
            pipeline=pipeline,
        )

    except ModelUnavailableError:
        raise

    except Exception as exc:
        raise ModelUnavailableError(
            "Impossible de charger le modele Production"
        ) from exc
