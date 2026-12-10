"""Entrainement reproductible des modeles de classification."""

from __future__ import annotations

import warnings
from dataclasses import dataclass
from time import perf_counter

import numpy as np
import pandas as pd

from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.exceptions import ConvergenceWarning
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline

from ml.preprocess import (
    build_preprocessor,
    select_features,
)


@dataclass(frozen=True)
class ExperimentConfig:
    """Configuration d'une experience de classification."""

    experiment_id: str
    model: str
    feature_set: str
    class_weight: str | None = None
    random_state: int = 42

    def __post_init__(self):
        if not self.experiment_id.strip():
            raise ValueError("Identifiant vide")

        if self.model not in {
            "dummy",
            "logistic",
            "random_forest",
        }:
            raise ValueError("Modele non supporte")

        if self.feature_set not in {
            "baseline",
            "enriched",
        }:
            raise ValueError("Variables non supportees")

        if self.class_weight not in {
            None,
            "balanced",
        }:
            raise ValueError("Ponderation non supportee")

        if self.model == "dummy":
            if self.feature_set != "baseline":
                raise ValueError(
                    "Dummy utilise la configuration baseline"
                )

            if self.class_weight is not None:
                raise ValueError(
                    "Ponderation incompatible avec Dummy"
                )

        if (
            type(self.random_state) is not int
            or not 0 <= self.random_state <= 2**32 - 1
        ):
            raise ValueError("Random state invalide")


def default_experiments() -> tuple[ExperimentConfig, ...]:
    """Retourne les neuf configurations experimentales."""

    configurations = [
        ExperimentConfig(
            "EXP01",
            "dummy",
            "baseline",
        )
    ]

    for model in (
        "logistic",
        "random_forest",
    ):
        for feature_set in (
            "baseline",
            "enriched",
        ):
            for weight in (
                None,
                "balanced",
            ):
                configurations.append(
                    ExperimentConfig(
                        experiment_id=(
                            f"EXP{len(configurations)+1:02d}"
                        ),
                        model=model,
                        feature_set=feature_set,
                        class_weight=weight,
                    )
                )

    return tuple(configurations)


def build_classifier(config: ExperimentConfig):
    """Construit un classificateur non ajuste."""

    if config.model == "dummy":
        return DummyClassifier(
            strategy="most_frequent",
            random_state=config.random_state,
        )

    if config.model == "logistic":
        return LogisticRegression(
            solver="lbfgs",
            max_iter=2000,
            C=1.0,
            random_state=config.random_state,
            class_weight=config.class_weight,
        )

    if config.model == "random_forest":
        return RandomForestClassifier(
            n_estimators=100,
            max_depth=None,
            min_samples_leaf=1,
            random_state=config.random_state,
            n_jobs=2,
            class_weight=config.class_weight,
        )

    raise ValueError("Modele non supporte")


def build_training_pipeline(
    config: ExperimentConfig,
) -> Pipeline:
    """Assemble le preprocessing et le classificateur."""

    family = (
        "random_forest"
        if config.model == "dummy"
        else config.model
    )

    preprocessor = build_preprocessor(
        model_family=family,
        feature_set=config.feature_set,
    )

    return Pipeline([
        ("preprocessor", preprocessor),
        ("classifier", build_classifier(config)),
    ])


def extract_target(
    dataset: pd.DataFrame,
) -> np.ndarray:
    """Valide et extrait la cible binaire."""

    if not isinstance(dataset, pd.DataFrame):
        raise TypeError("DataFrame attendu")

    if dataset.empty:
        raise ValueError("Dataset vide")

    if not dataset.columns.is_unique:
        raise ValueError("Colonnes dupliquees")

    if "target" not in dataset.columns:
        raise ValueError("Cible absente")

    target = dataset["target"]

    if target.isna().any():
        raise ValueError("Cible manquante")

    if not target.isin([0, 1]).all():
        raise ValueError("Cible non binaire")

    if set(target.unique()) != {0, 1}:
        raise ValueError(
            "Les deux classes sont necessaires"
        )

    return target.to_numpy(dtype=np.int8)


def fit_model(
    train: pd.DataFrame,
    config: ExperimentConfig,
) -> tuple[Pipeline, float]:
    """Ajuste le pipeline exclusivement sur Train."""

    features = select_features(
        train,
        config.feature_set,
    )

    target = extract_target(train)

    if features.isna().all(axis=0).any():
        raise ValueError(
            "Variable entierement manquante dans Train"
        )

    pipeline = build_training_pipeline(config)

    start = perf_counter()

    with warnings.catch_warnings():
        warnings.simplefilter(
            "error",
            ConvergenceWarning,
        )

        pipeline.fit(features, target)

    elapsed = perf_counter() - start

    if not np.array_equal(
        pipeline.classes_,
        np.array([0, 1]),
    ):
        raise RuntimeError("Classes apprises invalides")

    return pipeline, elapsed


def predict_probabilities(
    pipeline: Pipeline,
    dataset: pd.DataFrame,
    config: ExperimentConfig,
) -> np.ndarray:
    """Retourne les probabilites de la classe anomalie."""

    features = select_features(
        dataset,
        config.feature_set,
    )

    if not np.array_equal(
        pipeline.classes_,
        np.array([0, 1]),
    ):
        raise RuntimeError("Classes incompatibles")

    probabilities = np.asarray(
        pipeline.predict_proba(features),
        dtype=np.float64,
    )

    if probabilities.shape != (len(features), 2):
        raise RuntimeError("Dimensions invalides")

    if not np.isfinite(probabilities).all():
        raise RuntimeError("Probabilites non finies")

    if (
        (probabilities < 0).any()
        or (probabilities > 1).any()
    ):
        raise RuntimeError("Probabilites hors intervalle")

    if not np.allclose(
        probabilities.sum(axis=1),
        1.0,
        atol=1e-8,
        rtol=0,
    ):
        raise RuntimeError("Somme des probabilites invalide")

    return probabilities[:, 1]


def evaluate_model(
    pipeline: Pipeline,
    validation: pd.DataFrame,
    config: ExperimentConfig,
    threshold: float = 0.5,
) -> dict:
    """Calcule les metriques sur un ensemble etiquete."""

    if not np.isfinite(threshold):
        raise ValueError("Seuil non fini")

    if not 0 <= threshold <= 1:
        raise ValueError("Seuil hors intervalle")

    target = extract_target(validation)

    start = perf_counter()

    probabilities = predict_probabilities(
        pipeline,
        validation,
        config,
    )

    elapsed = perf_counter() - start

    predictions = (
        probabilities >= threshold
    ).astype(np.int8)

    tn, fp, fn, tp = confusion_matrix(
        target,
        predictions,
        labels=[0, 1],
    ).ravel()

    return {
        "observations": len(target),
        "threshold": float(threshold),
        "accuracy": float(
            accuracy_score(target, predictions)
        ),
        "precision_anomaly": float(
            precision_score(
                target,
                predictions,
                zero_division=0,
            )
        ),
        "recall_anomaly": float(
            recall_score(
                target,
                predictions,
                zero_division=0,
            )
        ),
        "f1_anomaly": float(
            f1_score(
                target,
                predictions,
                zero_division=0,
            )
        ),
        "roc_auc": float(
            roc_auc_score(target, probabilities)
        ),
        "average_precision": float(
            average_precision_score(
                target,
                probabilities,
            )
        ),
        "tn": int(tn),
        "fp": int(fp),
        "fn": int(fn),
        "tp": int(tp),
        "prediction_seconds": elapsed,
    }
