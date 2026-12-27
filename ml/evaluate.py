"""Evaluation et selection des modeles de classification."""

import numpy as np
import pandas as pd

from sklearn.metrics import (
    average_precision_score,
    roc_auc_score,
)


def validate_predictions(target, probabilities):
    """Controle des etiquettes et probabilites binaires."""

    y_true = np.asarray(target)
    scores = np.asarray(probabilities)

    if y_true.ndim != 1 or scores.ndim != 1:
        raise ValueError(
            "Les tableaux doivent etre unidimensionnels."
        )

    if len(y_true) == 0 or len(y_true) != len(scores):
        raise ValueError(
            "Dimensions incompatibles."
        )

    if not np.isin(y_true, [0, 1]).all():
        raise ValueError(
            "Etiquettes binaires attendues."
        )

    if not np.array_equal(
        np.unique(y_true), [0, 1]
    ):
        raise ValueError(
            "Les deux classes sont requises."
        )

    if scores.dtype.kind not in "iuf":
        raise ValueError(
            "Probabilites numeriques attendues."
        )

    scores = scores.astype(np.float64)

    if not np.isfinite(scores).all():
        raise ValueError(
            "Probabilites non finies."
        )

    if ((scores < 0) | (scores > 1)).any():
        raise ValueError(
            "Probabilites hors intervalle."
        )

    return y_true.astype(np.int8), scores


def validate_threshold(threshold):
    """Controle du seuil de classification."""

    if isinstance(threshold, (bool, np.bool_)):
        raise ValueError("Seuil invalide.")

    if not isinstance(
        threshold,
        (int, float, np.integer, np.floating),
    ):
        raise ValueError("Seuil numerique attendu.")

    value = float(threshold)

    if not np.isfinite(value) or not 0 <= value <= 1:
        raise ValueError(
            "Seuil hors intervalle."
        )

    return value


def safe_ratio(numerator, denominator):
    """Division avec gestion du denominateur nul."""

    return (
        float(numerator / denominator)
        if denominator
        else 0.0
    )


def threshold_metrics(target, probabilities, threshold):
    """Calcul des metriques pour un seuil donne."""

    y_true, scores = validate_predictions(
        target,
        probabilities,
    )

    threshold = validate_threshold(threshold)

    predicted = scores >= threshold

    positive = y_true == 1
    negative = y_true == 0

    tp = int(np.sum(positive & predicted))
    tn = int(np.sum(negative & ~predicted))
    fp = int(np.sum(negative & predicted))
    fn = int(np.sum(positive & ~predicted))

    precision = safe_ratio(tp, tp + fp)
    recall = safe_ratio(tp, tp + fn)

    return {
        "threshold": threshold,
        "observations": len(y_true),
        "accuracy": safe_ratio(
            tp + tn,
            len(y_true),
        ),
        "precision_anomaly": precision,
        "recall_anomaly": recall,
        "f1_anomaly": safe_ratio(
            2 * tp,
            2 * tp + fp + fn,
        ),
        "specificity": safe_ratio(tn, tn + fp),
        "false_positive_rate": safe_ratio(
            fp,
            fp + tn,
        ),
        "false_negative_rate": safe_ratio(
            fn,
            fn + tp,
        ),
        "tn": tn,
        "fp": fp,
        "fn": fn,
        "tp": tp,
    }


def evaluate_thresholds(
    experiment_id,
    target,
    probabilities,
    thresholds,
):
    """Evaluation d'une grille de seuils."""

    if not isinstance(experiment_id, str):
        raise ValueError("Identifiant invalide.")

    if not experiment_id.strip():
        raise ValueError("Identifiant vide.")

    y_true, scores = validate_predictions(
        target,
        probabilities,
    )

    candidates = [
        validate_threshold(value)
        for value in thresholds
    ]

    if not candidates:
        raise ValueError("Grille vide.")

    if len(candidates) != len(set(candidates)):
        raise ValueError("Seuils dupliques.")

    roc_auc = float(
        roc_auc_score(y_true, scores)
    )

    average_precision = float(
        average_precision_score(y_true, scores)
    )

    records = []

    for threshold in candidates:
        metrics = threshold_metrics(
            y_true,
            scores,
            threshold,
        )

        records.append({
            "experiment_id": experiment_id,
            **metrics,
            "roc_auc": roc_auc,
            "average_precision": average_precision,
        })

    return pd.DataFrame.from_records(records)


def rank_candidates(candidates):
    """Classement selon le protocole experimental."""

    required = [
        "experiment_id",
        "threshold",
        "f1_anomaly",
        "precision_anomaly",
        "recall_anomaly",
    ]

    if not isinstance(candidates, pd.DataFrame):
        raise ValueError("DataFrame attendu.")

    if candidates.empty:
        raise ValueError("Aucun candidat.")

    if not candidates.columns.is_unique:
        raise ValueError("Colonnes dupliquees.")

    if not set(required).issubset(candidates.columns):
        raise ValueError("Colonnes manquantes.")

    if candidates[required].isna().any().any():
        raise ValueError("Valeurs manquantes.")

    if candidates.duplicated(
        ["experiment_id", "threshold"]
    ).any():
        raise ValueError("Candidats dupliques.")

    for column in required[1:]:
        values = candidates[column].to_numpy(
            dtype=np.float64
        )

        if not np.isfinite(values).all():
            raise ValueError("Valeurs non finies.")

        if ((values < 0) | (values > 1)).any():
            raise ValueError("Valeurs hors intervalle.")

    return candidates.sort_values(
        by=[
            "f1_anomaly",
            "precision_anomaly",
            "recall_anomaly",
            "experiment_id",
            "threshold",
        ],
        ascending=[
            False,
            False,
            False,
            True,
            False,
        ],
        kind="stable",
    ).reset_index(drop=True)


def best_per_experiment(candidates):
    """Meilleur seuil pour chaque experience."""

    ranked = rank_candidates(candidates)

    return ranked.drop_duplicates(
        subset="experiment_id",
        keep="first",
    ).reset_index(drop=True)


def anomaly_type_metrics(
    target,
    probabilities,
    anomaly_types,
    threshold,
):
    """Analyse des detections par type d'anomalie."""

    y_true, scores = validate_predictions(
        target,
        probabilities,
    )

    threshold = validate_threshold(threshold)

    types = np.asarray(anomaly_types, dtype=object)

    if types.ndim != 1 or len(types) != len(y_true):
        raise ValueError(
            "Dimensions des types incompatibles."
        )

    if pd.isna(types).any():
        raise ValueError("Types manquants.")

    if not all(
        isinstance(value, str) and value.strip()
        for value in types
    ):
        raise ValueError("Types invalides.")

    if not np.array_equal(
        types == "normal",
        y_true == 0,
    ):
        raise ValueError(
            "Incoherence entre types et etiquettes."
        )

    predicted = scores >= threshold

    records = []

    for anomaly_type in sorted(
        set(types[y_true == 1])
    ):
        mask = (
            (y_true == 1)
            & (types == anomaly_type)
        )

        observations = int(mask.sum())

        detected = int(
            np.sum(mask & predicted)
        )

        missed = observations - detected

        records.append({
            "anomaly_type": anomaly_type,
            "observations": observations,
            "detected": detected,
            "missed": missed,
            "recall": safe_ratio(
                detected,
                observations,
            ),
        })

    return pd.DataFrame.from_records(records)
