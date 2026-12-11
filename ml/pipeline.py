"""Orchestration des traitements du pipeline MLOps."""

from __future__ import annotations

import json
import os
import re
import tempfile

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


class PipelineError(RuntimeError):
    """Erreur d'execution du pipeline ML."""


STAGES = (
    "extraction",
    "preparation",
    "training",
    "evaluation",
    "tracking",
)

RUN_ID_PATTERN = re.compile(
    r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}"
)


def validate_run_id(run_id: str) -> str:
    """Valide un identifiant de repertoire d'execution."""

    if not isinstance(run_id, str):
        raise PipelineError("Identifiant invalide")

    if RUN_ID_PATTERN.fullmatch(run_id) is None:
        raise PipelineError("Format d'identifiant invalide")

    return run_id


def normalize_datetime(value: datetime) -> datetime:
    """Convertit une date avec fuseau horaire en UTC."""

    if not isinstance(value, datetime):
        raise PipelineError("Date invalide")

    if value.tzinfo is None or value.utcoffset() is None:
        raise PipelineError("Fuseau horaire obligatoire")

    return value.astimezone(timezone.utc)


@dataclass(frozen=True)
class PipelineConfig:
    """Configuration immuable d'une execution ML."""

    run_id: str
    start: datetime
    end: datetime
    output_root: Path

    def __post_init__(self) -> None:

        validate_run_id(self.run_id)

        start = normalize_datetime(self.start)
        end = normalize_datetime(self.end)

        if start >= end:
            raise PipelineError("Periode d'extraction invalide")

        root = Path(self.output_root).expanduser()

        if not root.is_absolute():
            raise PipelineError("Chemin absolu obligatoire")

        object.__setattr__(self, "start", start)
        object.__setattr__(self, "end", end)
        object.__setattr__(self, "output_root", root.resolve())

    @property
    def run_directory(self) -> Path:
        """Retourne le repertoire propre a l'execution."""

        return self.output_root / self.run_id

    def stage_directory(self, stage: str) -> Path:
        """Retourne le repertoire d'une etape autorisee."""

        if stage not in STAGES:
            raise PipelineError("Etape inconnue")

        return self.run_directory / stage

    def to_dict(self) -> dict:
        """Construit une configuration serialisable."""

        return {
            "schema_version": 1,
            "run_id": self.run_id,
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "output_root": str(self.output_root),
            "selection_split": "validation",
            "test_used_for_selection": False,
            "automatic_promotion": False,
        }


def write_json_atomic(path: Path, payload: dict) -> None:
    """Ecrit un document JSON par remplacement atomique."""

    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            delete=False,
        ) as stream:

            temporary_path = Path(stream.name)

            json.dump(
                payload,
                stream,
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
                allow_nan=False,
            )

            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())

        os.replace(temporary_path, path)

    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def initialize_run(config: PipelineConfig) -> Path:
    """Prepare une execution ou reprend une configuration identique."""

    directory = config.run_directory

    config.output_root.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    if directory.is_symlink():
        raise PipelineError("Lien symbolique interdit")

    directory.mkdir(exist_ok=True, mode=0o700)

    manifest = directory / "configuration.json"

    if manifest.is_symlink():
        raise PipelineError("Configuration symbolique interdite")

    expected = config.to_dict()

    if manifest.exists():

        try:
            existing = json.loads(
                manifest.read_text(encoding="utf-8")
            )
        except (OSError, ValueError) as error:
            raise PipelineError(
                "Configuration illisible"
            ) from error

        if existing != expected:
            raise PipelineError(
                "Configuration differente pour cette execution"
            )

    else:

        if any(directory.iterdir()):
            raise PipelineError(
                "Repertoire existant sans configuration"
            )

        write_json_atomic(manifest, expected)

    for stage in STAGES:

        stage_path = config.stage_directory(stage)

        if stage_path.is_symlink():
            raise PipelineError("Repertoire symbolique interdit")

        stage_path.mkdir(exist_ok=True, mode=0o700)

    return directory


import hashlib

import pandas as pd
import psycopg2

from contextlib import closing

from ml.config import DatabaseConfig
from ml.extract import (
    DATASET_COLUMNS,
    TARGET_COLUMN,
    _read_dataset,
    _read_label_audit,
)
from ml.split import annotate_dataset, split_dataset


def file_sha256(path: Path) -> str:
    """Calcule l'empreinte SHA-256 d'un fichier."""

    digest = hashlib.sha256()

    with path.open("rb") as stream:
        for block in iter(
            lambda: stream.read(1024 * 1024),
            b"",
        ):
            digest.update(block)

    return digest.hexdigest()


def write_dataframe_atomic(
    path: Path,
    dataframe: pd.DataFrame,
) -> None:
    """Sauvegarde un DataFrame sans fichier final partiel."""

    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            delete=False,
        ) as stream:

            temporary_path = Path(stream.name)

            dataframe.to_csv(
                stream,
                index=False,
            )

            stream.flush()
            os.fsync(stream.fileno())

        os.replace(temporary_path, path)

    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def read_dataset_csv(path: Path) -> pd.DataFrame:
    """Recharge un dataset en conservant le contrat temporel."""

    dataset = pd.read_csv(
        path,
        float_precision="round_trip",
    )

    if tuple(dataset.columns) != tuple(DATASET_COLUMNS):
        raise PipelineError("Colonnes du dataset non conformes")

    dataset["event_ts"] = pd.to_datetime(
        dataset["event_ts"],
        format="ISO8601",
        utc=True,
        errors="raise",
    )

    if dataset.empty:
        raise PipelineError("Dataset vide")

    if dataset.duplicated(
        subset=["sensor_id", "event_ts"]
    ).any():
        raise PipelineError("Mesures dupliquees")

    if not dataset[TARGET_COLUMN].isin([0, 1]).all():
        raise PipelineError("Labels binaires invalides")

    dataset[TARGET_COLUMN] = dataset[
        TARGET_COLUMN
    ].astype("int8")

    return dataset


def verify_stage_artifacts(
    directory: Path,
    manifest: dict,
    expected_files: tuple[str, ...],
) -> None:
    """Verifie les fichiers declares dans un manifeste."""

    artifacts = manifest.get("artifacts")

    if not isinstance(artifacts, dict):
        raise PipelineError("Manifeste invalide")

    if set(artifacts) != set(expected_files):
        raise PipelineError("Inventaire des artefacts invalide")

    for name in expected_files:

        path = directory / name

        if path.is_symlink() or not path.is_file():
            raise PipelineError(f"Artefact indisponible : {name}")

        if file_sha256(path) != artifacts[name]:
            raise PipelineError(f"Artefact altere : {name}")


def read_stage_manifest(
    path: Path,
    config: PipelineConfig,
    stage: str,
    expected_files: tuple[str, ...],
) -> dict:
    """Recharge et controle une etape deja terminee."""

    if path.is_symlink():
        raise PipelineError("Manifeste symbolique interdit")

    payload = json.loads(
        path.read_text(encoding="utf-8")
    )

    if payload.get("configuration") != config.to_dict():
        raise PipelineError("Configuration du manifeste invalide")

    if payload.get("stage") != stage:
        raise PipelineError("Etape du manifeste invalide")

    if payload.get("status") != "complete":
        raise PipelineError("Etape non terminee")

    verify_stage_artifacts(
        path.parent,
        payload,
        expected_files,
    )

    return payload


def verify_data_readiness(
    config: PipelineConfig,
    database: DatabaseConfig,
) -> dict:
    """Controle la disponibilite des mesures et des labels."""

    initialize_run(config)

    with closing(
        psycopg2.connect(**database.connection_kwargs())
    ) as connection:

        connection.set_session(
            readonly=True,
            isolation_level="REPEATABLE READ",
        )

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT COUNT(*), COUNT(DISTINCT sensor_id)
                FROM processed_measurements
                WHERE event_ts >= %s AND event_ts < %s
                """,
                (config.start, config.end),
            )

            observations, sensors = cursor.fetchone()

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM ground_truth_anomalies
                WHERE date_trunc('milliseconds', event_ts) >= %s
                  AND date_trunc('milliseconds', event_ts) < %s
                  AND injected_type <> 'capteur_silencieux'
                """,
                (config.start, config.end),
            )

            labels = cursor.fetchone()[0]

    if observations == 0 or sensors == 0:
        raise PipelineError("Aucune mesure disponible")

    if labels == 0:
        raise PipelineError("Aucun label exploitable disponible")

    return {
        "run_id": config.run_id,
        "observations": int(observations),
        "sensors": int(sensors),
        "ground_truth_labels": int(labels),
        "status": "data_available",
        "dataops_completion_verified": False,
    }



DETAILED_LABELS_SQL = """
SELECT
    p.sensor_id,
    p.event_ts,
    COALESCE(g.injected_type, 'normal') AS injected_type
FROM processed_measurements AS p
LEFT JOIN ground_truth_anomalies AS g
    ON g.sensor_id = p.sensor_id
    AND p.event_ts =
        date_trunc('milliseconds', g.event_ts)
    AND g.injected_type <> 'capteur_silencieux'
WHERE p.event_ts >= %s
  AND p.event_ts < %s
ORDER BY p.event_ts, p.sensor_id
"""


def extract_snapshot(
    database: DatabaseConfig,
    start: datetime,
    end: datetime,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Extrait les mesures et labels depuis un instantane commun."""

    start = normalize_datetime(start)
    end = normalize_datetime(end)

    if start >= end:
        raise PipelineError("Periode invalide")

    with closing(
        psycopg2.connect(**database.connection_kwargs())
    ) as connection:

        connection.set_session(
            readonly=True,
            isolation_level="REPEATABLE READ",
        )

        with connection.cursor() as cursor:

            dataset = _read_dataset(cursor, start, end)

            audit = _read_label_audit(cursor, start, end)

            cursor.execute(
                DETAILED_LABELS_SQL,
                (start, end),
            )

            labels = pd.DataFrame(
                cursor.fetchall(),
                columns=[
                    item[0]
                    for item in cursor.description
                ],
            )

    annotate_dataset(dataset, labels)

    return dataset, audit, labels


def extract_dataset(
    config: PipelineConfig,
    database: DatabaseConfig,
) -> dict:
    """Extrait les donnees dans un repertoire independant."""

    initialize_run(config)

    directory = config.stage_directory("extraction")
    manifest_path = directory / "extraction-report.json"

    expected_files = (
        "dataset.csv",
        "label-audit.csv",
        "label-metadata.csv",
    )

    if manifest_path.exists():
        return read_stage_manifest(
            manifest_path,
            config,
            "extraction",
            expected_files,
        )

    dataset, audit, labels = extract_snapshot(
        database,
        config.start,
        config.end,
    )

    if dataset.empty:
        raise PipelineError("Extraction vide")

    if tuple(dataset.columns) != tuple(DATASET_COLUMNS):
        raise PipelineError("Contrat de donnees invalide")

    if set(dataset[TARGET_COLUMN].unique()) != {0, 1}:
        raise PipelineError("Les deux classes sont requises")

    write_dataframe_atomic(
        directory / "dataset.csv",
        dataset,
    )

    write_dataframe_atomic(
        directory / "label-audit.csv",
        audit,
    )

    write_dataframe_atomic(
        directory / "label-metadata.csv",
        labels,
    )

    payload = {
        "configuration": config.to_dict(),
        "stage": "extraction",
        "status": "complete",
        "observations": len(dataset),
        "sensors": int(dataset["sensor_id"].nunique()),
        "normal": int(dataset[TARGET_COLUMN].eq(0).sum()),
        "anomalies": int(dataset[TARGET_COLUMN].eq(1).sum()),
        "artifacts": {
            name: file_sha256(directory / name)
            for name in expected_files
        },
    }

    write_json_atomic(manifest_path, payload)

    return payload


def prepare_dataset(config: PipelineConfig) -> dict:
    """Prepare les ensembles chronologiques sans reentrainement."""

    initialize_run(config)

    extraction = config.stage_directory("extraction")

    source_manifest = read_stage_manifest(
        extraction / "extraction-report.json",
        config,
        "extraction",
        (
            "dataset.csv",
            "label-audit.csv",
            "label-metadata.csv",
        ),
    )

    directory = config.stage_directory("preparation")

    manifest_path = directory / "split-manifest.json"

    expected_files = (
        "train.csv",
        "validation.csv",
        "test.csv",
        "blocked-episodes.csv",
    )

    if manifest_path.exists():

        existing = read_stage_manifest(
            manifest_path,
            config,
            "preparation",
            expected_files,
        )

        if existing.get("source_artifacts") != source_manifest["artifacts"]:
            raise PipelineError("Source de preparation modifiee")

        return existing

    dataset = read_dataset_csv(
        extraction / "dataset.csv"
    )

    labels = pd.read_csv(
        extraction / "label-metadata.csv"
    )

    if "event_ts" in labels.columns:
        labels["event_ts"] = pd.to_datetime(
            labels["event_ts"],
            format="ISO8601",
            utc=True,
            errors="raise",
        )

    splits, boundaries, episodes = split_dataset(
        dataset,
        labels,
        train_ratio=0.70,
        validation_ratio=0.15,
        tolerance=0.02,
    )

    for name in ("train", "validation", "test"):

        subset = splits[name]

        if set(subset[TARGET_COLUMN].unique()) != {0, 1}:
            raise PipelineError(
                f"Classes insuffisantes : {name}"
            )

    for name in ("train", "validation", "test"):

        write_dataframe_atomic(
            directory / f"{name}.csv",
            splits[name],
        )

    write_dataframe_atomic(
        directory / "blocked-episodes.csv",
        episodes,
    )

    payload = {
        "configuration": config.to_dict(),
        "stage": "preparation",
        "status": "complete",
        "source_artifacts": source_manifest["artifacts"],
        "observations": len(dataset),
        "splits": {
            name: {
                "observations": len(subset),
                "normal": int(
                    subset[TARGET_COLUMN].eq(0).sum()
                ),
                "anomalies": int(
                    subset[TARGET_COLUMN].eq(1).sum()
                ),
            }
            for name, subset in splits.items()
        },
        "boundaries": {
            "train_validation": (
                boundaries.train_validation.isoformat()
            ),
            "validation_test": (
                boundaries.validation_test.isoformat()
            ),
        },
        "blocked_groups": len(episodes),
        "artifacts": {
            name: file_sha256(directory / name)
            for name in expected_files
        },
    }

    write_json_atomic(manifest_path, payload)

    return payload


import joblib
import numpy as np

from dataclasses import asdict
from time import perf_counter

from ml.train import (
    ExperimentConfig,
    default_experiments,
    fit_model,
    predict_probabilities,
)

from ml.evaluate import evaluate_thresholds


INITIAL_THRESHOLD = 0.50

THRESHOLD_CANDIDATES = tuple(
    index / 100 for index in range(1, 100)
)


def write_model_atomic(path: Path, model) -> None:
    """Sauvegarde un modele dans un fichier atomique."""

    temporary_path = None

    try:

        with tempfile.NamedTemporaryFile(
            dir=path.parent,
            prefix=f".{path.name}.",
            delete=False,
        ) as stream:

            temporary_path = Path(stream.name)

        joblib.dump(
            model,
            temporary_path,
            compress=3,
        )

        with temporary_path.open("rb") as stream:
            os.fsync(stream.fileno())

        os.replace(temporary_path, path)

    finally:

        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def build_predictions(
    dataset: pd.DataFrame,
    probabilities: np.ndarray,
    threshold: float,
) -> pd.DataFrame:
    """Construit les predictions avec leurs metadonnees."""

    probabilities = np.asarray(
        probabilities,
        dtype=np.float64,
    )

    if probabilities.shape != (len(dataset),):
        raise PipelineError("Dimensions incompatibles")

    if not np.isfinite(probabilities).all():
        raise PipelineError("Probabilites non finies")

    if (
        (probabilities < 0).any()
        or (probabilities > 1).any()
    ):
        raise PipelineError("Probabilites invalides")

    if not np.isfinite(threshold) or not 0 <= threshold <= 1:
        raise PipelineError("Seuil invalide")

    result = dataset[
        ["sensor_id", "event_ts", TARGET_COLUMN]
    ].copy()

    result["probability_anomaly"] = probabilities

    result["prediction"] = (
        probabilities >= threshold
    ).astype(np.int8)

    return result


def train_experiment(
    config: PipelineConfig,
    experiment: ExperimentConfig,
    train: pd.DataFrame,
    validation: pd.DataFrame,
    source_artifacts: dict,
) -> dict:
    """Entraine ou reutilise une experience verifiee."""

    if experiment not in default_experiments():
        raise PipelineError("Experience non autorisee")

    directory = (
        config.stage_directory("training")
        / experiment.experiment_id
    )

    if directory.is_symlink():
        raise PipelineError("Repertoire symbolique interdit")

    directory.mkdir(
        mode=0o700,
        exist_ok=True,
    )

    manifest_path = directory / "metrics.json"

    expected_files = (
        "pipeline.joblib",
        "validation-predictions.csv",
    )

    if manifest_path.exists() or manifest_path.is_symlink():

        existing = read_stage_manifest(
            manifest_path,
            config,
            "training",
            expected_files,
        )

        if existing.get("experiment") != asdict(experiment):
            raise PipelineError("Experience incompatible")

        if existing.get("source_artifacts") != source_artifacts:
            raise PipelineError("Sources modifiees")

        return existing

    model, fit_seconds = fit_model(
        train,
        experiment,
    )

    started = perf_counter()

    probabilities = predict_probabilities(
        model,
        validation,
        experiment,
    )

    prediction_seconds = perf_counter() - started

    metrics = evaluate_thresholds(
        experiment.experiment_id,
        validation[TARGET_COLUMN],
        probabilities,
        [INITIAL_THRESHOLD],
    ).iloc[0].to_dict()

    metrics.pop("experiment_id")

    model_path = directory / "pipeline.joblib"

    write_model_atomic(
        model_path,
        model,
    )

    restored_model = joblib.load(model_path)

    restored_probabilities = predict_probabilities(
        restored_model,
        validation,
        experiment,
    )

    np.testing.assert_allclose(
        restored_probabilities,
        probabilities,
        atol=1e-10,
        rtol=0,
    )

    np.testing.assert_array_equal(
        restored_probabilities >= INITIAL_THRESHOLD,
        probabilities >= INITIAL_THRESHOLD,
    )

    predictions = build_predictions(
        validation,
        probabilities,
        INITIAL_THRESHOLD,
    )

    predictions_path = (
        directory / "validation-predictions.csv"
    )

    write_dataframe_atomic(
        predictions_path,
        predictions,
    )

    artifacts = {
        name: file_sha256(directory / name)
        for name in expected_files
    }

    result = {
        **asdict(experiment),
        **metrics,
        "prediction_seconds": float(prediction_seconds),
        "fit_seconds": float(fit_seconds),
        "model_bytes": model_path.stat().st_size,
        "model_sha256": artifacts["pipeline.joblib"],
        "predictions_sha256": artifacts[
            "validation-predictions.csv"
        ],
        "serialization_verified": True,
    }

    payload = {
        "configuration": config.to_dict(),
        "stage": "training",
        "status": "complete",
        "experiment": asdict(experiment),
        "source_artifacts": source_artifacts,
        "result": result,
        "artifacts": artifacts,
    }

    write_json_atomic(
        manifest_path,
        payload,
    )

    return payload


def train_models(config: PipelineConfig) -> dict:
    """Orchestre les neuf experiences sur Train et Validation."""

    initialize_run(config)

    preparation = config.stage_directory("preparation")

    source_manifest = read_stage_manifest(
        preparation / "split-manifest.json",
        config,
        "preparation",
        (
            "train.csv",
            "validation.csv",
            "test.csv",
            "blocked-episodes.csv",
        ),
    )

    source_artifacts = {
        name: source_manifest["artifacts"][name]
        for name in ("train.csv", "validation.csv")
    }

    directory = config.stage_directory("training")

    manifest_path = directory / "training-report.json"

    experiments = default_experiments()

    if len(experiments) != 9:
        raise PipelineError("Nombre d'experiences invalide")

    expected_files = tuple(
        f"{experiment.experiment_id}/{name}"
        for experiment in experiments
        for name in (
            "pipeline.joblib",
            "validation-predictions.csv",
            "metrics.json",
        )
    )

    for experiment in experiments:

        if (
            directory / experiment.experiment_id
        ).is_symlink():

            raise PipelineError(
                "Repertoire d'experience symbolique"
            )

    if manifest_path.exists() or manifest_path.is_symlink():

        existing = read_stage_manifest(
            manifest_path,
            config,
            "training",
            expected_files,
        )

        if existing.get("source_artifacts") != source_artifacts:
            raise PipelineError("Sources d'entrainement modifiees")

        return existing

    train = read_dataset_csv(
        preparation / "train.csv"
    )

    validation = read_dataset_csv(
        preparation / "validation.csv"
    )

    if not (
        train["event_ts"].max()
        < validation["event_ts"].min()
    ):
        raise PipelineError("Chevauchement Train Validation")

    results = []

    for experiment in experiments:

        print(
            f"Experience {experiment.experiment_id}",
            flush=True,
        )

        report = train_experiment(
            config,
            experiment,
            train,
            validation,
            source_artifacts,
        )

        results.append(report["result"])

    payload = {
        "configuration": config.to_dict(),
        "stage": "training",
        "status": "complete",
        "source_artifacts": source_artifacts,
        "experiments_planned": 9,
        "experiments_completed": len(results),
        "training_rows": len(train),
        "validation_rows": len(validation),
        "threshold": INITIAL_THRESHOLD,
        "preprocessing_fit_scope": "train_only",
        "serialization_checks_passed": sum(
            result["serialization_verified"]
            for result in results
        ),
        "test_loaded_as_dataframe": False,
        "test_evaluated": False,
        "model_selected": False,
        "automatic_promotion": False,
        "results": results,
        "artifacts": {
            name: file_sha256(directory / name)
            for name in expected_files
        },
    }

    write_json_atomic(
        manifest_path,
        payload,
    )

    return payload


from ml.evaluate import (
    rank_candidates,
    best_per_experiment,
    anomaly_type_metrics,
)


def read_validation_predictions(
    path: Path,
    validation: pd.DataFrame,
) -> np.ndarray:
    """Controle les predictions de validation conservees."""

    frame = pd.read_csv(
        path,
        float_precision="round_trip",
    )

    expected_columns = (
        "sensor_id",
        "event_ts",
        TARGET_COLUMN,
        "probability_anomaly",
        "prediction",
    )

    if tuple(frame.columns) != expected_columns:
        raise PipelineError(
            "Contrat des predictions invalide"
        )

    frame["event_ts"] = pd.to_datetime(
        frame["event_ts"],
        format="ISO8601",
        utc=True,
        errors="raise",
    )

    keys = [
        "sensor_id",
        "event_ts",
        TARGET_COLUMN,
    ]

    pd.testing.assert_frame_equal(
        frame[keys].reset_index(drop=True),
        validation[keys].reset_index(drop=True),
        check_dtype=False,
        check_exact=True,
    )

    probabilities = frame[
        "probability_anomaly"
    ].to_numpy(dtype=np.float64)

    expected = build_predictions(
        validation,
        probabilities,
        INITIAL_THRESHOLD,
    )

    np.testing.assert_array_equal(
        frame["prediction"],
        expected["prediction"],
    )

    return probabilities


def freeze_selection(
    config: PipelineConfig,
    training: dict,
    validation: pd.DataFrame,
    source_artifacts: dict,
) -> dict:
    """Selectionne et fige le candidat sans consulter Test."""

    directory = config.stage_directory("evaluation")

    training_directory = config.stage_directory("training")

    frozen_path = directory / "frozen-selection.json"

    expected_files = (
        "threshold-grid.csv",
        "threshold-ranking.csv",
        "best-thresholds.csv",
        "selection-report.json",
    )

    if frozen_path.exists() or frozen_path.is_symlink():

        frozen = read_stage_manifest(
            frozen_path,
            config,
            "evaluation",
            expected_files,
        )

        if frozen.get("source_artifacts") != source_artifacts:
            raise PipelineError(
                "Sources de selection modifiees"
            )

        return frozen

    grids = []

    experiments = default_experiments()

    for experiment in experiments:

        predictions_path = (
            training_directory
            / experiment.experiment_id
            / "validation-predictions.csv"
        )

        probabilities = read_validation_predictions(
            predictions_path,
            validation,
        )

        grid = evaluate_thresholds(
            experiment.experiment_id,
            validation[TARGET_COLUMN],
            probabilities,
            THRESHOLD_CANDIDATES,
        )

        grids.append(grid)

    candidates = pd.concat(
        grids,
        ignore_index=True,
    )

    if len(candidates) != 891:
        raise PipelineError(
            "Nombre de combinaisons invalide"
        )

    ranking = rank_candidates(candidates)

    best = best_per_experiment(candidates)

    if len(best) != 9:
        raise PipelineError(
            "Nombre de candidats invalide"
        )

    winner = ranking.iloc[0].to_dict()

    experiment = next(
        item for item in experiments
        if item.experiment_id == winner["experiment_id"]
    )

    training_result = next(
        item for item in training["results"]
        if item["experiment_id"] == experiment.experiment_id
    )

    model_path = (
        training_directory
        / experiment.experiment_id
        / "pipeline.joblib"
    )

    model_hash = file_sha256(model_path)

    if model_hash != training_result["model_sha256"]:
        raise PipelineError("Modele altere")

    write_dataframe_atomic(
        directory / "threshold-grid.csv",
        candidates,
    )

    write_dataframe_atomic(
        directory / "threshold-ranking.csv",
        ranking,
    )

    write_dataframe_atomic(
        directory / "best-thresholds.csv",
        best,
    )

    selection_report = {
        "configuration": config.to_dict(),
        "status": "complete",
        "models_evaluated": len(experiments),
        "thresholds_per_model": len(
            THRESHOLD_CANDIDATES
        ),
        "combinations_evaluated": len(candidates),
        "validation_observations": len(validation),
        "validation_anomalies": int(
            validation[TARGET_COLUMN].sum()
        ),
        "selection_split": "validation",
        "selection_metric": "f1_anomaly",
        "selected_candidate": winner,
        "selected_configuration": asdict(experiment),
        "model_sha256": model_hash,
        "test_used_for_selection": False,
        "test_evaluated": False,
        "automatic_promotion": False,
    }

    write_json_atomic(
        directory / "selection-report.json",
        selection_report,
    )

    frozen = {
        "configuration": config.to_dict(),
        "stage": "evaluation",
        "status": "complete",
        "selection_frozen": True,
        "experiment": asdict(experiment),
        "experiment_id": experiment.experiment_id,
        "threshold": float(winner["threshold"]),
        "positive_class": 1,
        "prediction_rule": "probability_gte_threshold",
        "selection_split": "validation",
        "evaluation_split": "test",
        "selection_metric": "f1_anomaly",
        "validation_metrics": winner,
        "model_sha256": model_hash,
        "model_bytes": model_path.stat().st_size,
        "source_artifacts": source_artifacts,
        "retraining_allowed": False,
        "threshold_change_allowed": False,
        "test_used_for_selection": False,
        "test_evaluated_at_freeze": False,
        "automatic_promotion": False,
        "artifacts": {
            name: file_sha256(directory / name)
            for name in expected_files
        },
    }

    write_json_atomic(
        frozen_path,
        frozen,
    )

    return frozen


def evaluate_models(config: PipelineConfig) -> dict:
    """Evalue uniquement le modele selectionne sur Test."""

    initialize_run(config)

    preparation = config.stage_directory("preparation")

    training_directory = config.stage_directory("training")

    extraction = config.stage_directory("extraction")

    directory = config.stage_directory("evaluation")

    preparation_manifest = read_stage_manifest(
        preparation / "split-manifest.json",
        config,
        "preparation",
        (
            "train.csv",
            "validation.csv",
            "test.csv",
            "blocked-episodes.csv",
        ),
    )

    extraction_manifest = read_stage_manifest(
        extraction / "extraction-report.json",
        config,
        "extraction",
        (
            "dataset.csv",
            "label-audit.csv",
            "label-metadata.csv",
        ),
    )

    training_files = tuple(
        f"{experiment.experiment_id}/{name}"
        for experiment in default_experiments()
        for name in (
            "pipeline.joblib",
            "validation-predictions.csv",
            "metrics.json",
        )
    )

    for experiment in default_experiments():

        if (
            training_directory / experiment.experiment_id
        ).is_symlink():

            raise PipelineError(
                "Repertoire symbolique interdit"
            )

    training = read_stage_manifest(
        training_directory / "training-report.json",
        config,
        "training",
        training_files,
    )

    expected_training_sources = {
        name: preparation_manifest["artifacts"][name]
        for name in ("train.csv", "validation.csv")
    }

    if training.get("source_artifacts") != expected_training_sources:
        raise PipelineError(
            "Sources d'entrainement incompatibles"
        )

    source_artifacts = {
        "training-report.json": file_sha256(
            training_directory / "training-report.json"
        ),
        "validation.csv": preparation_manifest[
            "artifacts"
        ]["validation.csv"],
        "test.csv": preparation_manifest[
            "artifacts"
        ]["test.csv"],
        "label-metadata.csv": extraction_manifest[
            "artifacts"
        ]["label-metadata.csv"],
    }

    manifest_path = directory / "final-evaluation-report.json"

    expected_files = (
        "threshold-grid.csv",
        "threshold-ranking.csv",
        "best-thresholds.csv",
        "selection-report.json",
        "frozen-selection.json",
        "test-predictions.csv",
        "test-anomaly-type-results.csv",
        "test-confusion-matrix.csv",
        "validation-test-comparison.csv",
    )

    if manifest_path.exists() or manifest_path.is_symlink():

        existing = read_stage_manifest(
            manifest_path,
            config,
            "evaluation",
            expected_files,
        )

        if existing.get("source_artifacts") != source_artifacts:
            raise PipelineError(
                "Sources d'evaluation modifiees"
            )

        return existing

    validation = read_dataset_csv(
        preparation / "validation.csv"
    )

    frozen = freeze_selection(
        config,
        training,
        validation,
        source_artifacts,
    )

    if frozen.get("selection_frozen") is not True:
        raise PipelineError(
            "Selection non verrouillee"
        )

    experiment = ExperimentConfig(
        **frozen["experiment"]
    )

    if experiment not in default_experiments():
        raise PipelineError(
            "Configuration selectionnee invalide"
        )

    threshold = float(frozen["threshold"])

    if threshold not in THRESHOLD_CANDIDATES:
        raise PipelineError(
            "Seuil selectionne invalide"
        )

    model_path = (
        training_directory
        / experiment.experiment_id
        / "pipeline.joblib"
    )

    if file_sha256(model_path) != frozen["model_sha256"]:
        raise PipelineError("Modele selectionne altere")

    # Test est charge apres le verrouillage de la selection.

    test = read_dataset_csv(
        preparation / "test.csv"
    )

    if not (
        validation["event_ts"].max()
        < test["event_ts"].min()
    ):
        raise PipelineError(
            "Chevauchement Validation Test"
        )

    model = joblib.load(model_path)

    started = perf_counter()

    probabilities = predict_probabilities(
        model,
        test,
        experiment,
    )

    prediction_seconds = perf_counter() - started

    metrics = evaluate_thresholds(
        experiment.experiment_id,
        test[TARGET_COLUMN],
        probabilities,
        [threshold],
    ).iloc[0].to_dict()

    metrics.pop("experiment_id")

    metrics["prediction_seconds"] = float(
        prediction_seconds
    )

    if prediction_seconds > 0:

        metrics["batch_throughput_rows_per_second"] = (
            len(test) / prediction_seconds
        )

        metrics["amortized_prediction_ms_per_row"] = (
            prediction_seconds * 1000 / len(test)
        )

    predictions = build_predictions(
        test,
        probabilities,
        threshold,
    )

    labels = pd.read_csv(
        extraction / "label-metadata.csv"
    )

    labels["event_ts"] = pd.to_datetime(
        labels["event_ts"],
        format="ISO8601",
        utc=True,
        errors="raise",
    )

    test_labels = test[
        ["sensor_id", "event_ts"]
    ].merge(
        labels[
            ["sensor_id", "event_ts", "injected_type"]
        ],
        on=["sensor_id", "event_ts"],
        how="left",
        validate="one_to_one",
        sort=False,
    )

    type_results = anomaly_type_metrics(
        test[TARGET_COLUMN],
        probabilities,
        test_labels["injected_type"],
        threshold,
    )

    confusion = pd.DataFrame(
        [
            {
                "actual_class": 0,
                "predicted_normal": metrics["tn"],
                "predicted_anomaly": metrics["fp"],
            },
            {
                "actual_class": 1,
                "predicted_normal": metrics["fn"],
                "predicted_anomaly": metrics["tp"],
            },
        ]
    )

    comparison = pd.DataFrame(
        [
            {
                "split": "validation",
                **frozen["validation_metrics"],
            },
            {
                "split": "test",
                "experiment_id": experiment.experiment_id,
                **metrics,
            },
        ]
    )

    for name, frame in (
        ("test-predictions.csv", predictions),
        ("test-anomaly-type-results.csv", type_results),
        ("test-confusion-matrix.csv", confusion),
        ("validation-test-comparison.csv", comparison),
    ):

        write_dataframe_atomic(
            directory / name,
            frame,
        )

    payload = {
        "configuration": config.to_dict(),
        "stage": "evaluation",
        "status": "complete",
        **asdict(experiment),
        "threshold": threshold,
        "model_selected": True,
        "selection_frozen": True,
        "selection_split": "validation",
        "evaluation_split": "test",
        "selection_metric": "f1_anomaly",
        "frozen_selection_sha256": file_sha256(
            directory / "frozen-selection.json"
        ),
        "model_sha256": frozen["model_sha256"],
        "test_sha256": source_artifacts["test.csv"],
        "test_evaluated": True,
        "test_observations": len(test),
        "test_anomalies": int(
            test[TARGET_COLUMN].sum()
        ),
        "test_normal": int(
            test[TARGET_COLUMN].eq(0).sum()
        ),
        "test_metrics": metrics,
        "validation_metrics": frozen["validation_metrics"],
        "retraining_performed": False,
        "threshold_modified": False,
        "test_used_for_selection": False,
        "automatic_promotion": False,
        "source_artifacts": source_artifacts,
        "artifacts": {
            name: file_sha256(directory / name)
            for name in expected_files
        },
    }

    write_json_atomic(
        manifest_path,
        payload,
    )

    return payload


from ml.tracking import (
    TrackingRunSpec,
    extract_metrics,
    validate_confusion_counts,
    validate_git_commit,
    normalize_parameter,
    normalize_metric,
)


TRACKING_EXPERIMENT_PREFIX = (
    "datamlops_air_quality_airflow"
)


def tracking_experiment_name(
    config: PipelineConfig,
) -> str:
    """Construit un espace MLflow propre a une execution."""

    source_hash = file_sha256(Path(__file__).resolve())

    return (
        f"{TRACKING_EXPERIMENT_PREFIX}"
        f"__{config.run_id}"
        f"__{source_hash}"
    )


def build_tracking_payloads(
    config: PipelineConfig,
    git_commit: str,
) -> list[dict]:
    """Prepare les resultats sans modifier le serveur MLflow."""

    validate_git_commit(git_commit)

    initialize_run(config)

    training_directory = config.stage_directory(
        "training"
    )

    evaluation_directory = config.stage_directory(
        "evaluation"
    )

    preparation_directory = config.stage_directory(
        "preparation"
    )

    experiments = default_experiments()

    training_files = tuple(
        f"{experiment.experiment_id}/{name}"
        for experiment in experiments
        for name in (
            "pipeline.joblib",
            "validation-predictions.csv",
            "metrics.json",
        )
    )

    for experiment in experiments:

        if (
            training_directory / experiment.experiment_id
        ).is_symlink():

            raise PipelineError(
                "Repertoire d'experience symbolique"
            )

    training_path = (
        training_directory / "training-report.json"
    )

    training = read_stage_manifest(
        training_path,
        config,
        "training",
        training_files,
    )

    evaluation_path = (
        evaluation_directory
        / "final-evaluation-report.json"
    )

    evaluation = read_stage_manifest(
        evaluation_path,
        config,
        "evaluation",
        (
            "threshold-grid.csv",
            "threshold-ranking.csv",
            "best-thresholds.csv",
            "selection-report.json",
            "frozen-selection.json",
            "test-predictions.csv",
            "test-anomaly-type-results.csv",
            "test-confusion-matrix.csv",
            "validation-test-comparison.csv",
        ),
    )

    preparation = read_stage_manifest(
        preparation_directory / "split-manifest.json",
        config,
        "preparation",
        (
            "train.csv",
            "validation.csv",
            "test.csv",
            "blocked-episodes.csv",
        ),
    )

    training_hash = file_sha256(training_path)

    selection_path = (
        evaluation_directory / "selection-report.json"
    )

    selection_hash = file_sha256(selection_path)

    if evaluation["source_artifacts"][
        "training-report.json"
    ] != training_hash:

        raise PipelineError(
            "Rapport entrainement incompatible"
        )

    if evaluation["test_used_for_selection"] is not False:

        raise PipelineError(
            "Protocole scientifique incompatible"
        )

    if evaluation["selection_frozen"] is not True:

        raise PipelineError(
            "Selection non verrouillee"
        )

    if evaluation["automatic_promotion"] is not False:

        raise PipelineError(
            "Promotion automatique interdite"
        )

    expected_sources = {
        name: preparation["artifacts"][name]
        for name in ("train.csv", "validation.csv")
    }

    if training["source_artifacts"] != expected_sources:

        raise PipelineError(
            "Sources entrainement incompatibles"
        )

    for name in ("validation.csv", "test.csv"):

        if evaluation["source_artifacts"][name] != (
            preparation["artifacts"][name]
        ):

            raise PipelineError(
                "Sources evaluation incompatibles"
            )

    best = pd.read_csv(
        evaluation_directory / "best-thresholds.csv",
        float_precision="round_trip",
    )

    expected_ids = {
        experiment.experiment_id
        for experiment in experiments
    }

    if (
        len(best) != 9
        or set(best["experiment_id"]) != expected_ids
        or best["experiment_id"].duplicated().any()
    ):

        raise PipelineError(
            "Inventaire des meilleurs seuils invalide"
        )

    results = training["results"]

    if (
        len(results) != 9
        or {
            result["experiment_id"]
            for result in results
        } != expected_ids
    ):

        raise PipelineError(
            "Inventaire des entrainements invalide"
        )

    selected_id = evaluation["experiment_id"]

    if selected_id not in expected_ids:

        raise PipelineError(
            "Experience selectionnee inconnue"
        )

    validation = read_dataset_csv(
        preparation_directory / "validation.csv"
    )

    validation_anomalies = int(
        validation[TARGET_COLUMN].sum()
    )

    payloads = []

    for experiment in experiments:

        experiment_id = experiment.experiment_id

        initial = next(
            result for result in results
            if result["experiment_id"] == experiment_id
        )

        optimized = best.loc[
            best["experiment_id"].eq(experiment_id)
        ].iloc[0].to_dict()

        selected = experiment_id == selected_id

        optimized_threshold = float(
            optimized["threshold"]
        )

        validate_confusion_counts(
            initial,
            len(validation),
            validation_anomalies,
        )

        validate_confusion_counts(
            optimized,
            len(validation),
            validation_anomalies,
        )

        model_path = (
            training_directory
            / experiment_id
            / "pipeline.joblib"
        )

        predictions_path = (
            training_directory
            / experiment_id
            / "validation-predictions.csv"
        )

        if file_sha256(model_path) != initial["model_sha256"]:

            raise PipelineError("Modele incompatible")

        if file_sha256(predictions_path) != (
            initial["predictions_sha256"]
        ):

            raise PipelineError(
                "Predictions incompatibles"
            )

        spec = TrackingRunSpec(
            experiment_id=experiment_id,
            model=experiment.model,
            feature_set=experiment.feature_set,
            class_weight=experiment.class_weight,
            random_state=experiment.random_state,
            initial_threshold=INITIAL_THRESHOLD,
            optimized_threshold=optimized_threshold,
            selected=selected,
            model_sha256=initial["model_sha256"],
            predictions_sha256=initial[
                "predictions_sha256"
            ],
            training_report_sha256=training_hash,
            selection_report_sha256=selection_hash,
            git_commit=git_commit,
        )

        parameters = {
            "pipeline_run_id": config.run_id,
            "experiment_id": experiment_id,
            "model_family": experiment.model,
            "feature_set": experiment.feature_set,
            "class_weight": experiment.class_weight,
            "random_state": experiment.random_state,
            "initial_threshold": INITIAL_THRESHOLD,
            "optimized_threshold": optimized_threshold,
            "selected_model": selected,
            "training_rows": training["training_rows"],
            "validation_rows": training["validation_rows"],
            "selection_split": "validation",
            "selection_metric": "f1_anomaly",
            "selection_frozen": True,
            "preprocessing_fit_scope": "train_only",
            "test_used_for_selection": False,
            "test_evaluated": selected,
            "positive_class": 1,
            "prediction_rule": "probability_gte_threshold",
            "automatic_promotion": False,
            "model_sha256": spec.model_sha256,
            "git_commit": git_commit,
            "import_mode": "pipeline_results",
        }

        metrics = {
            **extract_metrics(initial, "val_initial"),
            **extract_metrics(optimized, "val_optimized"),
            "training_fit_seconds": float(
                initial["fit_seconds"]
            ),
            "training_model_bytes": float(
                initial["model_bytes"]
            ),
            "val_initial_prediction_seconds": float(
                initial["prediction_seconds"]
            ),
            "val_f1_improvement": float(
                optimized["f1_anomaly"]
                - initial["f1_anomaly"]
            ),
        }

        if selected:

            if optimized_threshold != evaluation["threshold"]:

                raise PipelineError(
                    "Seuil final incompatible"
                )

            if spec.model_sha256 != evaluation["model_sha256"]:

                raise PipelineError(
                    "Modele final incompatible"
                )

            test_metrics = evaluation["test_metrics"]

            validate_confusion_counts(
                test_metrics,
                evaluation["test_observations"],
                evaluation["test_anomalies"],
            )

            parameters["final_threshold"] = (
                evaluation["threshold"]
            )

            parameters["test_rows"] = (
                evaluation["test_observations"]
            )

            metrics.update(
                extract_metrics(test_metrics, "test")
            )

            for name in (
                "prediction_seconds",
                "batch_throughput_rows_per_second",
                "amortized_prediction_ms_per_row",
            ):

                metrics[f"test_{name}"] = float(
                    test_metrics[name]
                )

        for value in parameters.values():
            normalize_parameter(value)

        for value in metrics.values():
            normalize_metric(value)

        payloads.append({
            "spec": asdict(spec),
            "run_key": spec.run_key,
            "parameters": parameters,
            "metrics": metrics,
        })

    if sum(
        payload["spec"]["selected"]
        for payload in payloads
    ) != 1:

        raise PipelineError(
            "Selection scientifique non unique"
        )

    if len({
        payload["run_key"]
        for payload in payloads
    }) != 9:

        raise PipelineError(
            "Identites MLflow non uniques"
        )

    return payloads


from ml.tracking import (
    validate_sha256,
    build_client,
    ensure_run,
    verify_run_identity,
    verify_logged_payload,
    log_scientific_payload,
    log_verified_artifact,
    log_native_model,
    verify_prediction_equivalence,
)


@dataclass(frozen=True, slots=True)
class PipelineTrackingRunSpec(TrackingRunSpec):
    """Identite scientifique propre aux executions orchestrees."""

    pipeline_run_id: str
    pipeline_sha256: str

    def __post_init__(self) -> None:

        TrackingRunSpec.__post_init__(self)

        validate_run_id(self.pipeline_run_id)

        validate_sha256(self.pipeline_sha256)

    @property
    def run_key(self) -> str:
        """Construit une identite stable pour les reprises."""

        identity = {
            "scientific_run_key": (
                TrackingRunSpec.run_key.fget(self)
            ),
            "pipeline_run_id": self.pipeline_run_id,
            "pipeline_sha256": self.pipeline_sha256,
            "tracking_schema_version": "1",
            "lot": "11",
        }

        encoded = json.dumps(
            identity,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")

        return hashlib.sha256(encoded).hexdigest()

    def tags(self) -> dict[str, str]:
        """Construit les etiquettes des executions orchestrees."""

        return {
            **TrackingRunSpec.tags(self),
            "lot": "11",
            "datamlops.import_mode": "pipeline_results",
            "datamlops.pipeline_run_id": self.pipeline_run_id,
            "datamlops.pipeline_sha256": self.pipeline_sha256,
            "datamlops.orchestration": "airflow_pipeline",
            "datamlops.automatic_promotion": "false",
        }


def ensure_pipeline_experiment(
    client,
    config: PipelineConfig,
    pipeline_sha256: str,
    git_commit: str,
) -> str:
    """Cree ou retrouve une experience dediee au pipeline."""

    validate_sha256(pipeline_sha256)

    validate_git_commit(git_commit)

    name = tracking_experiment_name(config)

    expected_tags = {
        "project": "DataMLOps",
        "task": "binary_anomaly_detection",
        "scientific_experiment": "true",
        "purpose": "automated_model_comparison",
        "lot": "11",
        "datamlops.pipeline_run_id": config.run_id,
        "datamlops.pipeline_sha256": pipeline_sha256,
        "datamlops.git_commit": git_commit,
        "datamlops.automatic_promotion": "false",
    }

    experiment = client.get_experiment_by_name(name)

    if experiment is None:

        experiment_id = client.create_experiment(
            name,
            tags=expected_tags,
        )

        experiment = client.get_experiment(experiment_id)

    if experiment.lifecycle_stage != "active":

        raise PipelineError(
            "Experience MLflow inactive"
        )

    if experiment.name != name:

        raise PipelineError(
            "Nom d'experience incompatible"
        )

    for key, value in expected_tags.items():

        if experiment.tags.get(key) != value:

            raise PipelineError(
                f"Etiquette incompatible : {key}"
            )

    return experiment.experiment_id


import mlflow
import mlflow.sklearn

from mlflow.models import infer_signature
from mlflow.entities import ViewType


def ensure_scientific_payload(
    client,
    run_id: str,
    parameters: dict,
    metrics: dict,
) -> None:
    """Enregistre ou controle les resultats scientifiques."""

    run = client.get_run(run_id)

    if not run.data.params and not run.data.metrics:

        log_scientific_payload(
            client,
            run_id,
            parameters,
            metrics,
        )

    else:

        verify_logged_payload(
            client,
            run_id,
            parameters,
            metrics,
        )

    for key in metrics:

        history = client.get_metric_history(
            run_id,
            key,
        )

        if len(history) != 1 or history[0].step != 0:

            raise PipelineError(
                f"Historique de metrique invalide : {key}"
            )


def ensure_pipeline_artifact(
    client,
    run_id: str,
    source: Path,
    artifact_path: str,
) -> dict:
    """Controle un artefact existant ou enregistre son contenu."""

    remote_path = f"{artifact_path}/{source.name}"

    existing = [
        item
        for item in client.list_artifacts(
            run_id,
            artifact_path,
        )
        if item.path == remote_path
    ]

    with tempfile.TemporaryDirectory() as temporary:

        destination = Path(temporary)

        if existing:

            if len(existing) != 1 or existing[0].is_dir:

                raise PipelineError(
                    "Artefact distant incompatible"
                )

            downloaded = Path(
                client.download_artifacts(
                    run_id,
                    remote_path,
                    dst_path=str(destination),
                )
            )

            if file_sha256(downloaded) != file_sha256(source):

                raise PipelineError(
                    f"Artefact distant altere : {remote_path}"
                )

            return {
                "artifact_path": remote_path,
                "sha256": file_sha256(source),
                "bytes": source.stat().st_size,
                "verified": True,
            }

        if client.get_run(run_id).info.status != "RUNNING":

            raise PipelineError(
                "Artefact absent dans un run termine"
            )

        return log_verified_artifact(
            client,
            run_id,
            source,
            artifact_path,
            destination,
        )


def ensure_pipeline_native_model(
    client,
    experiment_id: str,
    run_id: str,
    spec: PipelineTrackingRunSpec,
    model_path: Path,
    validation: pd.DataFrame,
    expected_probabilities: np.ndarray,
) -> dict:
    """Enregistre ou controle le modele natif MLflow."""

    models = [
        model
        for model in client.search_logged_models(
            experiment_ids=[experiment_id],
            max_results=100,
        )
        if model.source_run_id == run_id
    ]

    if len(models) > 1:

        raise PipelineError(
            "Plusieurs modeles pour le meme run"
        )

    if file_sha256(model_path) != spec.model_sha256:

        raise PipelineError("Modele local altere")

    if models:

        model_id = models[0].model_id

    else:

        if client.get_run(run_id).info.status != "RUNNING":

            raise PipelineError(
                "Modele absent dans un run termine"
            )

        pipeline = joblib.load(model_path)

        features = validation.loc[
            :,
            list(pipeline.feature_names_in_),
        ]

        signature = infer_signature(
            features,
            pipeline.predict(features),
        )

        trusted_types = trusted_skops_types(spec.model)

        info = log_native_model(
            pipeline,
            run_id,
            name=spec.experiment_id,
            signature=signature,
            metadata={
                "pipeline_run_id": spec.pipeline_run_id,
                "pipeline_sha256": spec.pipeline_sha256,
                "experiment_id": spec.experiment_id,
                "model_sha256": spec.model_sha256,
                "threshold": spec.optimized_threshold,
                "automatic_promotion": False,
            },
            trusted_types=trusted_types,
        )

        model_id = info.model_id

    logged = client.get_logged_model(model_id)

    if (
        logged.experiment_id != experiment_id
        or logged.source_run_id != run_id
        or getattr(
            logged.status,
            "name",
            str(logged.status),
        ) != "READY"
    ):

        raise PipelineError(
            "Modele natif incomplet ou incompatible"
        )

    restored = mlflow.sklearn.load_model(
        f"models:/{model_id}"
    )

    experiment = ExperimentConfig(
        experiment_id=spec.experiment_id,
        model=spec.model,
        feature_set=spec.feature_set,
        class_weight=spec.class_weight,
        random_state=spec.random_state,
    )

    actual = predict_probabilities(
        restored,
        validation,
        experiment,
    )

    equivalence = verify_prediction_equivalence(
        expected_probabilities,
        actual,
        spec.optimized_threshold,
    )

    return {
        "model_id": model_id,
        "model_uri": f"models:/{model_id}",
        "status": "READY",
        "equivalence": equivalence,
    }


def log_mlflow_experiments(
    config: PipelineConfig,
    tracking_uri: str,
    git_commit: str,
) -> dict:
    """Enregistre les neuf experiences sans promotion automatique."""

    payloads = build_tracking_payloads(
        config,
        git_commit,
    )

    source_hash = file_sha256(
        Path(__file__).resolve()
    )

    client = build_client(tracking_uri)

    previous_tracking_env = os.environ.get(
        "MLFLOW_TRACKING_URI"
    )

    previous_tracking_uri = mlflow.get_tracking_uri()

    mlflow.set_tracking_uri(tracking_uri)

    try:

        experiment_id = ensure_pipeline_experiment(
            client,
            config,
            source_hash,
            git_commit,
        )

        training = config.stage_directory("training")

        evaluation = config.stage_directory("evaluation")

        tracking = config.stage_directory("tracking")

        validation = read_dataset_csv(
            config.stage_directory("preparation")
            / "validation.csv"
        )

        reports = []

        for payload in payloads:

            spec = PipelineTrackingRunSpec(
                **payload["spec"],
                pipeline_run_id=config.run_id,
                pipeline_sha256=source_hash,
            )

            parameters = {
                **payload["parameters"],
                "pipeline_sha256": source_hash,
            }

            metrics = payload["metrics"]

            run_id, created = ensure_run(
                client,
                experiment_id,
                spec,
            )

            print(
                f"Tracking {spec.experiment_id} : "
                f"{'creation' if created else 'reprise'}",
                flush=True,
            )

            ensure_scientific_payload(
                client,
                run_id,
                parameters,
                metrics,
            )

            directory = training / spec.experiment_id

            sources = [
                (
                    directory / "pipeline.joblib",
                    "training",
                ),
                (
                    directory / "metrics.json",
                    "training",
                ),
                (
                    directory / "validation-predictions.csv",
                    "training",
                ),
                (
                    training / "training-report.json",
                    "reports",
                ),
                (
                    evaluation / "selection-report.json",
                    "reports",
                ),
                (
                    evaluation / "best-thresholds.csv",
                    "evaluation",
                ),
            ]

            if spec.selected:

                sources.extend(
                    [
                        (evaluation / name, "evaluation")
                        for name in (
                            "frozen-selection.json",
                            "final-evaluation-report.json",
                            "test-predictions.csv",
                            "test-anomaly-type-results.csv",
                            "test-confusion-matrix.csv",
                            "validation-test-comparison.csv",
                            "threshold-grid.csv",
                            "threshold-ranking.csv",
                        )
                    ]
                )

            artifacts = [
                ensure_pipeline_artifact(
                    client,
                    run_id,
                    source,
                    artifact_path,
                )
                for source, artifact_path in sources
            ]

            probabilities = read_validation_predictions(
                directory / "validation-predictions.csv",
                validation,
            )

            native_model = ensure_pipeline_native_model(
                client,
                experiment_id,
                run_id,
                spec,
                directory / "pipeline.joblib",
                validation,
                probabilities,
            )

            run = client.get_run(run_id)

            if run.info.status == "RUNNING":

                client.set_tag(
                    run_id,
                    "datamlops.logging_state",
                    "complete",
                )

                client.set_terminated(
                    run_id,
                    status="FINISHED",
                )

            run = client.get_run(run_id)

            verify_run_identity(
                run,
                spec,
                experiment_id,
            )

            verify_logged_payload(
                client,
                run_id,
                parameters,
                metrics,
            )

            if (
                run.info.status != "FINISHED"
                or run.data.tags.get(
                    "datamlops.logging_state"
                ) != "complete"
            ):

                raise PipelineError(
                    "Run MLflow non finalise"
                )

            reports.append({
                "experiment_id": spec.experiment_id,
                "run_id": run_id,
                "run_key": spec.run_key,
                "selected": spec.selected,
                "status": "FINISHED",
                "parameters_count": len(parameters),
                "metrics_count": len(metrics),
                "artifacts": artifacts,
                "native_model": native_model,
            })

        runs = client.search_runs(
            experiment_ids=[experiment_id],
            run_view_type=ViewType.ALL,
            max_results=100,
        )

        if (
            len(runs) != 9
            or {run.info.run_id for run in runs}
            != {item["run_id"] for item in reports}
        ):

            raise PipelineError(
                "Inventaire final des runs incompatible"
            )

        models = client.search_logged_models(
            experiment_ids=[experiment_id],
            max_results=100,
        )

        if (
            len(models) != 9
            or {model.model_id for model in models}
            != {
                item["native_model"]["model_id"]
                for item in reports
            }
        ):

            raise PipelineError(
                "Inventaire final des modeles incompatible"
            )

        result = {
            "configuration": config.to_dict(),
            "stage": "tracking",
            "status": "complete",
            "experiment_name": tracking_experiment_name(config),
            "mlflow_experiment_id": experiment_id,
            "git_commit": git_commit,
            "pipeline_sha256": source_hash,
            "runs_completed": len(reports),
            "native_models_verified": len(models),
            "automatic_promotion": False,
            "registry_modified": False,
            "runs": reports,
        }

        write_json_atomic(
            tracking / "tracking-report.json",
            result,
        )

        return result

    finally:

        mlflow.set_tracking_uri(
            previous_tracking_uri
        )

        if previous_tracking_env is None:

            os.environ.pop(
                "MLFLOW_TRACKING_URI",
                None,
            )

        else:

            os.environ["MLFLOW_TRACKING_URI"] = (
                previous_tracking_env
            )



def trusted_skops_types(model_family: str) -> list[str]:
    """Retourne les types explicitement autorises pour Skops."""

    if model_family not in {
        "dummy",
        "logistic",
        "random_forest",
    }:
        raise PipelineError(
            "Famille de modele non autorisee"
        )

    trusted = [
        "numpy.dtype",
        "sklearn.compose._column_transformer._RemainderColsList",
    ]

    if model_family == "random_forest":
        trusted.append("sklearn.tree._tree.Tree")

    return trusted
