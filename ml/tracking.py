"""Gestion des experiences scientifiques dans MLflow."""

from __future__ import annotations

import hashlib
import json
import math
import re

from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from mlflow import MlflowClient
from mlflow.entities import ViewType


EXPERIMENT_NAME = (
    "datamlops_air_quality_anomaly_detection"
)

EXPERIMENT_IDS = tuple(
    f"EXP{number:02d}"
    for number in range(1, 10)
)

TRACKING_SCHEMA_VERSION = "1"

SHA256_PATTERN = re.compile(r"^[a-f0-9]{64}$")
GIT_PATTERN = re.compile(r"^[a-f0-9]{40}$")


def sha256_file(path: Path) -> str:
    """Calculer l'empreinte SHA256 d'un fichier."""
    digest = hashlib.sha256()

    with Path(path).open("rb") as stream:
        for block in iter(
            lambda: stream.read(1024 * 1024), b""
        ):
            digest.update(block)

    return digest.hexdigest()


def read_json(path: Path) -> dict:
    """Lire un document JSON de type objet."""
    with Path(path).open(encoding="utf-8") as stream:
        result = json.load(stream)

    if not isinstance(result, dict):
        raise ValueError("Objet JSON attendu")

    return result


def validate_tracking_uri(uri: str) -> str:
    """Valider une adresse de serveur HTTP ou HTTPS."""
    if not isinstance(uri, str) or not uri.strip():
        raise ValueError("Adresse MLflow obligatoire")

    if uri != uri.strip():
        raise ValueError("Adresse MLflow invalide")

    parsed = urlsplit(uri)

    if parsed.scheme not in {"http", "https"}:
        raise ValueError("Protocole HTTP ou HTTPS attendu")

    if not parsed.hostname:
        raise ValueError("Hote MLflow obligatoire")

    if parsed.username or parsed.password:
        raise ValueError(
            "Identifiants interdits dans l'adresse"
        )

    if parsed.query or parsed.fragment:
        raise ValueError("Adresse MLflow invalide")

    if parsed.path not in {"", "/"}:
        raise ValueError("Chemin MLflow inattendu")

    if parsed.port is not None:
        if not 1 <= parsed.port <= 65535:
            raise ValueError("Port MLflow invalide")

    return uri.rstrip("/")


def validate_sha256(value: str) -> str:
    """Verifier le format d'une empreinte SHA256."""
    if not isinstance(value, str):
        raise ValueError("Empreinte SHA256 invalide")

    if SHA256_PATTERN.fullmatch(value) is None:
        raise ValueError("Empreinte SHA256 invalide")

    return value


def validate_git_commit(value: str) -> str:
    """Verifier le format d'un commit Git complet."""
    if not isinstance(value, str):
        raise ValueError("Commit Git invalide")

    if GIT_PATTERN.fullmatch(value) is None:
        raise ValueError("Commit Git invalide")

    return value


def validate_threshold(value: float) -> float:
    """Verifier un seuil de classification."""
    if isinstance(value, bool):
        raise ValueError("Seuil invalide")

    if not isinstance(value, (int, float)):
        raise ValueError("Seuil numerique attendu")

    value = float(value)

    if not math.isfinite(value):
        raise ValueError("Seuil non fini")

    if not 0.0 <= value <= 1.0:
        raise ValueError("Seuil hors limites")

    return value


@dataclass(frozen=True, slots=True)
class TrackingRunSpec:
    """Identite immuable d'une experience scientifique."""

    experiment_id: str
    model: str
    feature_set: str
    class_weight: str | None
    random_state: int
    initial_threshold: float
    optimized_threshold: float
    selected: bool
    model_sha256: str
    predictions_sha256: str
    training_report_sha256: str
    selection_report_sha256: str
    git_commit: str

    def __post_init__(self) -> None:
        if self.experiment_id not in EXPERIMENT_IDS:
            raise ValueError("Experience inconnue")

        if self.model not in {
            "dummy",
            "logistic",
            "random_forest",
        }:
            raise ValueError("Modele inconnu")

        if self.feature_set not in {
            "baseline",
            "enriched",
        }:
            raise ValueError("Variables inconnues")

        if self.class_weight not in {
            None,
            "balanced",
        }:
            raise ValueError("Ponderation inconnue")

        if type(self.random_state) is not int:
            raise ValueError("Graine aleatoire invalide")

        if not 0 <= self.random_state <= 2**32 - 1:
            raise ValueError("Graine hors limites")

        validate_threshold(self.initial_threshold)
        validate_threshold(self.optimized_threshold)

        if type(self.selected) is not bool:
            raise ValueError("Selection invalide")

        validate_sha256(self.model_sha256)
        validate_sha256(self.predictions_sha256)
        validate_sha256(self.training_report_sha256)
        validate_sha256(self.selection_report_sha256)

        validate_git_commit(self.git_commit)

    @property
    def run_name(self) -> str:
        """Construire un nom lisible dans MLflow."""
        weight = self.class_weight or "unweighted"

        return (
            f"{self.experiment_id} - "
            f"{self.model} - "
            f"{self.feature_set} - "
            f"{weight}"
        )

    @property
    def run_key(self) -> str:
        """Identifier une execution scientifique importee."""
        identity = {
            "experiment_id": self.experiment_id,
            "model": self.model,
            "feature_set": self.feature_set,
            "class_weight": self.class_weight,
            "random_state": self.random_state,
            "initial_threshold": self.initial_threshold,
            "optimized_threshold": self.optimized_threshold,
            "selected": self.selected,
            "model_sha256": self.model_sha256,
            "predictions_sha256": self.predictions_sha256,
            "training_report_sha256": (
                self.training_report_sha256
            ),
            "selection_report_sha256": (
                self.selection_report_sha256
            ),
            "git_commit": self.git_commit,
            "schema_version": TRACKING_SCHEMA_VERSION,
        }

        payload = json.dumps(
            identity,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")

        return hashlib.sha256(payload).hexdigest()

    def tags(self) -> dict[str, str]:
        """Construire les etiquettes de tracabilite."""
        return {
            "datamlops.run_key": self.run_key,
            "datamlops.experiment_id": self.experiment_id,
            "datamlops.schema_version": (
                TRACKING_SCHEMA_VERSION
            ),
            "datamlops.model": self.model,
            "datamlops.feature_set": self.feature_set,
            "datamlops.selected": (
                str(self.selected).lower()
            ),
            "datamlops.git_commit": self.git_commit,
            "datamlops.model_sha256": self.model_sha256,
            "datamlops.predictions_sha256": (
                self.predictions_sha256
            ),
            "datamlops.training_report_sha256": (
                self.training_report_sha256
            ),
            "datamlops.selection_report_sha256": (
                self.selection_report_sha256
            ),
            "datamlops.import_mode": "existing_results",
            "datamlops.retrained": "false",
            "datamlops.logging_state": "initialized",
            "scientific_experiment": "true",
            "project": "DataMLOps",
            "task": "binary_anomaly_detection",
            "lot": "08",
        }


def build_client(tracking_uri: str) -> MlflowClient:
    """Construire un client MLflow explicite."""
    return MlflowClient(
        tracking_uri=validate_tracking_uri(tracking_uri)
    )


def ensure_experiment(
    client: MlflowClient,
    name: str = EXPERIMENT_NAME,
) -> str:
    """Creer ou retrouver une experience active."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Nom d'experience obligatoire")

    existing = client.get_experiment_by_name(name)

    if existing is not None:
        if existing.lifecycle_stage != "active":
            raise RuntimeError(
                "Experience MLflow inactive"
            )

        if existing.tags.get(
            "scientific_experiment"
        ) != "true":
            raise RuntimeError(
                "Experience scientifique non conforme"
            )

        if existing.tags.get(
            "project"
        ) != "DataMLOps":
            raise RuntimeError(
                "Experience associee a un autre projet"
            )

        return existing.experiment_id

    return client.create_experiment(
        name,
        tags={
            "project": "DataMLOps",
            "task": "binary_anomaly_detection",
            "scientific_experiment": "true",
            "purpose": "model_comparison",
            "lot": "08",
        },
    )


def find_runs(
    client: MlflowClient,
    mlflow_experiment_id: str,
    run_key: str,
) -> list:
    """Rechercher une identite, meme parmi les runs supprimes."""
    validate_sha256(run_key)

    return list(
        client.search_runs(
            experiment_ids=[mlflow_experiment_id],
            filter_string=(
                f"tags.`datamlops.run_key` = '{run_key}'"
            ),
            run_view_type=ViewType.ALL,
            max_results=100,
        )
    )


def verify_run_identity(
    run,
    spec: TrackingRunSpec,
    mlflow_experiment_id: str,
) -> None:
    """Verifier l'identite scientifique d'un run."""
    if run.info.experiment_id != mlflow_experiment_id:
        raise RuntimeError("Experience MLflow inattendue")

    if run.info.lifecycle_stage != "active":
        raise RuntimeError("Run MLflow inactif")

    if run.info.run_name != spec.run_name:
        raise RuntimeError("Nom du run inattendu")

    for key, expected in spec.tags().items():
        if key == "datamlops.logging_state":
            continue

        if run.data.tags.get(key) != expected:
            raise RuntimeError(
                f"Etiquette non conforme : {key}"
            )


def ensure_run(
    client: MlflowClient,
    mlflow_experiment_id: str,
    spec: TrackingRunSpec,
) -> tuple[str, bool]:
    """Creer un run ou retrouver son identite existante.

    La prevention des doublons suppose un seul processus
    d'importation actif a la fois.
    """
    matches = find_runs(
        client,
        mlflow_experiment_id,
        spec.run_key,
    )

    if len(matches) > 1:
        raise RuntimeError(
            "Plusieurs runs possedent la meme identite"
        )

    if matches:
        existing = matches[0]

        verify_run_identity(
            existing,
            spec,
            mlflow_experiment_id,
        )

        if existing.info.status not in {
            "RUNNING",
            "FINISHED",
        }:
            raise RuntimeError(
                "Run existant dans un etat inattendu"
            )

        return existing.info.run_id, False

    run = client.create_run(
        experiment_id=mlflow_experiment_id,
        tags=spec.tags(),
        run_name=spec.run_name,
    )

    verify_run_identity(
        run,
        spec,
        mlflow_experiment_id,
    )

    if run.info.status != "RUNNING":
        raise RuntimeError(
            "Le nouveau run doit etre RUNNING"
        )

    return run.info.run_id, True


METRIC_NAMES = (
    "accuracy",
    "precision_anomaly",
    "recall_anomaly",
    "f1_anomaly",
    "roc_auc",
    "average_precision",
    "tn",
    "fp",
    "fn",
    "tp",
)

COUNT_METRICS = {"tn", "fp", "fn", "tp"}


def normalize_parameter(value) -> str:
    """Normaliser un parametre pour MLflow."""
    if value is None:
        return "none"

    if isinstance(value, bool):
        return str(value).lower()

    if isinstance(value, (int, float)):
        if not math.isfinite(value):
            raise ValueError("Parametre numerique non fini")

        return str(value)

    if isinstance(value, str):
        if not value.strip():
            raise ValueError("Parametre vide")

        return value

    raise ValueError("Type de parametre non pris en charge")


def normalize_metric(value) -> float:
    """Verifier une metrique numerique finie."""
    if isinstance(value, bool):
        raise ValueError("Metrique booleenne interdite")

    if not isinstance(value, (int, float)):
        raise ValueError("Metrique numerique attendue")

    result = float(value)

    if not math.isfinite(result):
        raise ValueError("Metrique non finie")

    return result


def extract_metrics(
    source: dict,
    prefix: str,
) -> dict[str, float]:
    """Extraire les metriques scientifiques autorisees."""
    if prefix not in {
        "val_initial",
        "val_optimized",
        "test",
    }:
        raise ValueError("Prefixe de metrique inconnu")

    result = {}

    for name in METRIC_NAMES:
        if name not in source:
            raise ValueError(
                f"Metrique obligatoire absente : {name}"
            )

        value = normalize_metric(source[name])

        if name in COUNT_METRICS:
            if value < 0 or not value.is_integer():
                raise ValueError(
                    f"Effectif invalide : {name}"
                )
        elif not 0.0 <= value <= 1.0:
            raise ValueError(
                f"Metrique hors limites : {name}"
            )

        result[f"{prefix}_{name}"] = value

    return result


def validate_confusion_counts(
    source: dict,
    observations: int,
    anomalies: int,
) -> None:
    """Verifier la coherence des effectifs."""
    counts = {}

    for name in COUNT_METRICS:
        value = normalize_metric(source[name])

        if value < 0 or not value.is_integer():
            raise ValueError(
                f"Effectif invalide : {name}"
            )

        counts[name] = int(value)

    if sum(counts.values()) != observations:
        raise ValueError(
            "Total de la matrice de confusion invalide"
        )

    if counts["tp"] + counts["fn"] != anomalies:
        raise ValueError(
            "Nombre d'anomalies incoherent"
        )


def verify_logged_payload(
    client: MlflowClient,
    run_id: str,
    parameters: dict,
    metrics: dict,
) -> None:
    """Relire les parametres et metriques enregistres."""
    run = client.get_run(run_id)

    expected_parameters = {
        key: normalize_parameter(value)
        for key, value in parameters.items()
    }

    if run.data.params != expected_parameters:
        raise RuntimeError(
            "Parametres MLflow non conformes"
        )

    if set(run.data.metrics) != set(metrics):
        raise RuntimeError(
            "Inventaire des metriques non conforme"
        )

    for key, expected in metrics.items():
        actual = run.data.metrics[key]

        if not math.isclose(
            actual,
            normalize_metric(expected),
            rel_tol=1e-12,
            abs_tol=1e-12,
        ):
            raise RuntimeError(
                f"Metrique non conforme : {key}"
            )


def log_scientific_payload(
    client: MlflowClient,
    run_id: str,
    parameters: dict,
    metrics: dict,
) -> None:
    """Enregistrer un ensemble de resultats scientifiques."""
    import time

    from mlflow.entities import Metric, Param

    if not parameters or not metrics:
        raise ValueError("Resultats scientifiques vides")

    normalized_parameters = {
        key: normalize_parameter(value)
        for key, value in parameters.items()
    }

    normalized_metrics = {
        key: normalize_metric(value)
        for key, value in metrics.items()
    }

    run = client.get_run(run_id)

    if run.info.status != "RUNNING":
        raise RuntimeError("Run non actif")

    if run.data.tags.get(
        "scientific_experiment"
    ) != "true":
        raise RuntimeError("Run non scientifique")

    if run.data.params or run.data.metrics:
        raise RuntimeError(
            "Resultats deja presents : audit requis"
        )

    if run.data.tags.get(
        "datamlops.logging_state"
    ) != "initialized":
        raise RuntimeError("Etat de logging inattendu")

    timestamp = int(time.time() * 1000)

    client.log_batch(
        run_id=run_id,
        params=[
            Param(key, value)
            for key, value in normalized_parameters.items()
        ],
        metrics=[
            Metric(
                key=key,
                value=value,
                timestamp=timestamp,
                step=0,
            )
            for key, value in normalized_metrics.items()
        ],
    )

    verify_logged_payload(
        client,
        run_id,
        parameters,
        metrics,
    )

    client.set_tag(
        run_id,
        "datamlops.logging_state",
        "metrics_logged",
    )


def verify_prediction_equivalence(
    expected,
    actual,
    threshold: float,
    tolerance: float = 1e-10,
) -> dict:
    """Verifier les probabilites et decisions binaires."""
    import numpy as np

    threshold = validate_threshold(threshold)
    tolerance = normalize_metric(tolerance)

    if tolerance <= 0:
        raise ValueError("Tolerance invalide")

    expected = np.asarray(
        expected,
        dtype=np.float64,
    )

    actual = np.asarray(
        actual,
        dtype=np.float64,
    )

    if expected.ndim != 1 or actual.ndim != 1:
        raise ValueError(
            "Vecteurs unidimensionnels attendus"
        )

    if expected.shape != actual.shape:
        raise ValueError("Dimensions incompatibles")

    if expected.size == 0:
        raise ValueError("Vecteurs vides")

    for values in (expected, actual):
        if not np.isfinite(values).all():
            raise ValueError("Probabilites non finies")

        if ((values < 0) | (values > 1)).any():
            raise ValueError("Probabilites hors limites")

    if not np.allclose(
        expected,
        actual,
        rtol=0,
        atol=tolerance,
    ):
        raise RuntimeError(
            "Probabilites du modele non equivalentes"
        )

    expected_labels = (
        expected >= threshold
    ).astype(np.int8)

    actual_labels = (
        actual >= threshold
    ).astype(np.int8)

    if not np.array_equal(
        expected_labels,
        actual_labels,
    ):
        raise RuntimeError(
            "Decisions de classification differentes"
        )

    return {
        "observations": int(expected.size),
        "probability_checks": int(expected.size),
        "classification_checks": int(expected.size),
        "max_absolute_difference": float(
            np.max(np.abs(expected - actual))
        ),
        "threshold": threshold,
        "tolerance": tolerance,
    }


def log_verified_artifact(
    client: MlflowClient,
    run_id: str,
    source: Path,
    artifact_path: str,
    download_directory: Path,
) -> dict:
    """Enregistrer puis verifier un artefact par SHA256."""
    from pathlib import PurePosixPath

    source = Path(source)

    if not source.is_file():
        raise FileNotFoundError(source)

    remote_directory = PurePosixPath(
        artifact_path
    )

    if (
        remote_directory.is_absolute()
        or ".." in remote_directory.parts
    ):
        raise ValueError("Chemin d'artefact invalide")

    expected_hash = sha256_file(source)

    remote_path = str(
        remote_directory / source.name
    )

    client.log_artifact(
        run_id,
        str(source),
        artifact_path=artifact_path,
    )

    download_directory = Path(
        download_directory
    )

    download_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    downloaded = Path(
        client.download_artifacts(
            run_id,
            remote_path,
            dst_path=str(download_directory),
        )
    )

    actual_hash = sha256_file(downloaded)

    if actual_hash != expected_hash:
        raise RuntimeError(
            f"Artefact non conforme : {remote_path}"
        )

    return {
        "artifact_path": remote_path,
        "sha256": expected_hash,
        "bytes": source.stat().st_size,
        "verified": True,
    }


def log_native_model(
    pipeline,
    run_id,
    name,
    signature,
    metadata,
    trusted_types,
):
    """Enregistre un modele dans l'experience de son run."""
    import mlflow.sklearn

    client = mlflow.MlflowClient(
        tracking_uri=mlflow.get_tracking_uri()
    )

    run = client.get_run(run_id)

    if run.info.status != "RUNNING":
        raise ValueError(
            "Le run scientifique doit etre RUNNING."
        )

    experiment_id = run.info.experiment_id

    existing = client.search_logged_models(
        experiment_ids=[experiment_id],
        max_results=100,
    )

    duplicates = [
        model for model in existing
        if model.source_run_id == run_id
    ]

    if duplicates:
        raise RuntimeError(
            "Un modele existe deja pour ce run."
        )

    model = client.create_logged_model(
        experiment_id=experiment_id,
        name=name,
        source_run_id=run_id,
        params=dict(run.data.params),
    )

    if model.experiment_id != experiment_id:
        raise RuntimeError(
            "Experience du modele incorrecte."
        )

    if model.source_run_id != run_id:
        raise RuntimeError(
            "Run source du modele incorrect."
        )

    info = mlflow.sklearn.log_model(
        sk_model=pipeline,
        name=name,
        model_id=model.model_id,
        run_id=run_id,
        serialization_format="skops",
        skops_trusted_types=trusted_types,
        signature=signature,
        metadata=metadata,
        step=1,
    )

    if info.model_id != model.model_id:
        raise RuntimeError(
            "Identifiant du modele modifie."
        )

    logged = client.get_logged_model(
        info.model_id
    )

    if logged.experiment_id != experiment_id:
        raise RuntimeError(
            "Experience finale incorrecte."
        )

    return info
