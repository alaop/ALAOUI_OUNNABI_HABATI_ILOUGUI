"""Decoupage chronologique avec protection des groupes bloques."""

from dataclasses import dataclass

import numpy as np
import pandas as pd

from ml.extract import DATASET_COLUMNS


@dataclass(frozen=True)
class SplitBoundaries:
    """Frontieres chronologiques initiales et retenues."""

    initial_train_validation: pd.Timestamp
    initial_validation_test: pd.Timestamp
    train_validation: pd.Timestamp
    validation_test: pd.Timestamp


def annotate_dataset(
    dataset: pd.DataFrame,
    labels: pd.DataFrame,
) -> pd.DataFrame:
    """Associe les labels detailles aux observations."""

    if tuple(dataset.columns) != tuple(DATASET_COLUMNS):
        raise ValueError("Contrat du dataset non conforme")

    if dataset.empty:
        raise ValueError("Dataset vide")

    frame = dataset.copy()

    required = [
        "sensor_id",
        "event_ts",
        "injected_type",
    ]

    if not set(required).issubset(labels.columns):
        raise ValueError("Colonnes de labels absentes")

    metadata = labels[required].copy()

    frame["event_ts"] = pd.to_datetime(
        frame["event_ts"],
        format="ISO8601",
        utc=True,
        errors="raise",
    )

    metadata["event_ts"] = pd.to_datetime(
        metadata["event_ts"],
        format="ISO8601",
        utc=True,
        errors="raise",
    )

    keys = ["sensor_id", "event_ts"]

    if frame[keys].isna().any().any():
        raise ValueError("Metadonnees du dataset manquantes")

    if metadata[required].isna().any().any():
        raise ValueError("Metadonnees des labels manquantes")

    if not frame["event_ts"].is_monotonic_increasing:
        raise ValueError("Ordre chronologique incorrect")

    if frame.duplicated(keys).any():
        raise ValueError("Observations dupliquees")

    if metadata.duplicated(keys).any():
        raise ValueError("Labels dupliques")

    if frame["target"].isna().any():
        raise ValueError("Cible manquante")

    if not set(frame["target"].unique()).issubset({0, 1}):
        raise ValueError("Cible non binaire")

    allowed_types = {
        "normal",
        "capteur_bloque",
        "incoherence_pm",
        "pic_soudain",
        "valeur_impossible",
        "valeur_manquante",
    }

    if not set(
        metadata["injected_type"].unique()
    ).issubset(allowed_types):
        raise ValueError("Type de label non exploitable")

    annotated = frame.merge(
        metadata,
        on=keys,
        how="left",
        validate="one_to_one",
        sort=False,
    )

    if len(metadata) != len(frame):
        raise ValueError("Couverture des labels incomplete")

    if annotated["injected_type"].isna().any():
        raise ValueError("Correspondance des labels incomplete")

    expected_target = (
        annotated["injected_type"]
        .ne("normal")
        .astype(int)
    )

    if not (
        expected_target == annotated["target"]
    ).all():
        raise ValueError("Incoherence entre cible et labels")

    return annotated


def identify_blocked_groups(
    annotated: pd.DataFrame,
) -> pd.DataFrame:
    """Regroupe les labels bloques consecutifs par capteur."""

    records = []

    for sensor, group in annotated.groupby(
        "sensor_id",
        sort=True,
    ):
        group = group.sort_values(
            "event_ts"
        ).reset_index(drop=True)

        blocked = group[
            "injected_type"
        ].eq("capteur_bloque")

        starts = blocked & ~blocked.shift(
            1,
            fill_value=False,
        )

        numbers = starts.cumsum()

        rows = group.loc[
            blocked,
            ["event_ts"],
        ].copy()

        rows["episode_number"] = (
            numbers.loc[blocked].to_numpy()
        )

        for number, episode in rows.groupby(
            "episode_number"
        ):
            start = episode["event_ts"].min()
            end = episode["event_ts"].max()

            records.append({
                "episode_id": (
                    f"{sensor}-B{int(number):04d}"
                ),
                "sensor_id": sensor,
                "start": start,
                "end": end,
                "observations": len(episode),
                "duration_s": (
                    end - start
                ).total_seconds(),
            })

    return pd.DataFrame(
        records,
        columns=[
            "episode_id",
            "sensor_id",
            "start",
            "end",
            "observations",
            "duration_s",
        ],
    )


def choose_boundaries(
    annotated: pd.DataFrame,
    episodes: pd.DataFrame,
    train_ratio: float = 0.70,
    validation_ratio: float = 0.15,
) -> SplitBoundaries:
    """Choisit les dates sures les plus proches."""

    if not (
        0 < train_ratio < 1
        and 0 < validation_ratio < 1
        and train_ratio + validation_ratio < 1
    ):
        raise ValueError("Proportions invalides")

    n = len(annotated)

    if n < 3:
        raise ValueError("Dataset trop petit")

    initial_1 = annotated.iloc[
        int(n * train_ratio)
    ]["event_ts"]

    initial_2 = annotated.iloc[
        int(n * (train_ratio + validation_ratio))
    ]["event_ts"]

    timestamps = pd.DatetimeIndex(
        annotated["event_ts"]
        .drop_duplicates()
        .sort_values()
    )

    safe = np.ones(
        len(timestamps),
        dtype=bool,
    )

    for episode in episodes.itertuples(index=False):
        safe &= ~(
            (timestamps > episode.start)
            & (timestamps <= episode.end)
        )

    candidates = timestamps[
        safe & (timestamps > timestamps.min())
    ]

    if len(candidates) < 2:
        raise ValueError(
            "Frontieres sures insuffisantes"
        )

    def nearest(initial):
        return min(
            candidates,
            key=lambda candidate: (
                abs(candidate - initial),
                candidate,
            ),
        )

    boundary_1 = nearest(initial_1)
    boundary_2 = nearest(initial_2)

    if boundary_1 >= boundary_2:
        raise ValueError(
            "Frontieres chronologiques incompatibles"
        )

    return SplitBoundaries(
        initial_train_validation=initial_1,
        initial_validation_test=initial_2,
        train_validation=boundary_1,
        validation_test=boundary_2,
    )


def split_dataset(
    dataset: pd.DataFrame,
    labels: pd.DataFrame,
    train_ratio: float = 0.70,
    validation_ratio: float = 0.15,
    tolerance: float = 0.02,
):
    """Construit trois ensembles sans fragmenter les groupes."""

    if not 0 <= tolerance < 1:
        raise ValueError("Tolerance invalide")

    annotated = annotate_dataset(
        dataset,
        labels,
    )

    episodes = identify_blocked_groups(
        annotated
    )

    boundaries = choose_boundaries(
        annotated,
        episodes,
        train_ratio,
        validation_ratio,
    )

    annotated["split"] = np.select(
        [
            annotated["event_ts"]
            < boundaries.train_validation,

            annotated["event_ts"]
            < boundaries.validation_test,
        ],
        [
            "train",
            "validation",
        ],
        default="test",
    )

    splits = {}

    ratios = {
        "train": train_ratio,
        "validation": validation_ratio,
        "test": (
            1 - train_ratio - validation_ratio
        ),
    }

    for name, expected in ratios.items():
        subset = annotated.loc[
            annotated["split"].eq(name),
            list(DATASET_COLUMNS),
        ].reset_index(drop=True)

        if subset.empty:
            raise ValueError(
                f"Ensemble vide : {name}"
            )

        if abs(
            len(subset) / len(annotated) - expected
        ) > tolerance:
            raise ValueError(
                f"Proportion hors tolerance : {name}"
            )

        splits[name] = subset

    for episode in episodes.itertuples(index=False):
        subset = annotated[
            annotated["sensor_id"].eq(
                episode.sensor_id
            )
            & annotated["event_ts"].between(
                episode.start,
                episode.end,
            )
            & annotated["injected_type"].eq(
                "capteur_bloque"
            )
        ]

        if subset["split"].nunique() != 1:
            raise RuntimeError(
                "Groupe bloque fragmente"
            )

    if not (
        splits["train"]["event_ts"].max()
        < splits["validation"]["event_ts"].min()
        and splits["validation"]["event_ts"].max()
        < splits["test"]["event_ts"].min()
    ):
        raise RuntimeError(
            "Chevauchement chronologique"
        )

    reconstructed = pd.concat(
        list(splits.values()),
        ignore_index=True,
    )

    pd.testing.assert_frame_equal(
        reconstructed,
        annotated[list(DATASET_COLUMNS)]
        .reset_index(drop=True),
        check_exact=True,
    )

    return splits, boundaries, episodes
