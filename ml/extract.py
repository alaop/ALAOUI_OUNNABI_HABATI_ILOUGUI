"""Extraction des mesures et construction de la cible ML."""

import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path

import pandas as pd
import psycopg2

from ml.config import DatabaseConfig


METADATA_COLUMNS = (
    "sensor_id",
    "event_ts",
)

BASE_FEATURES = (
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
)

ROLLING_FEATURES = (
    "pm2_5_avg_1h",
    "pm10_avg_1h",
    "no2_avg_1h",
)

FEATURE_COLUMNS = BASE_FEATURES + ROLLING_FEATURES

TARGET_COLUMN = "target"

DATASET_COLUMNS = (
    METADATA_COLUMNS
    + FEATURE_COLUMNS
    + (TARGET_COLUMN,)
)


class ExtractionError(ValueError):
    """Erreur de validation ou d'extraction des donnees."""


EXTRACTION_SQL = """
SELECT
    p.sensor_id,
    p.event_ts,
    p.pm2_5,
    p.pm10,
    p.no2,
    p.o3,
    p.temperature,
    p.humidity,
    p.pm2_5_avg_1h,
    p.pm10_avg_1h,
    p.no2_avg_1h,
    CASE WHEN EXISTS (
        SELECT 1
        FROM ground_truth_anomalies AS g
        WHERE g.sensor_id = p.sensor_id
          AND p.event_ts =
              date_trunc('milliseconds', g.event_ts)
          AND g.injected_type <> 'capteur_silencieux'
    ) THEN 1 ELSE 0 END AS target
FROM processed_measurements AS p
WHERE p.event_ts >= %s
  AND p.event_ts < %s
ORDER BY p.event_ts, p.sensor_id
"""


LABEL_AUDIT_SQL = """
SELECT
    g.injected_type,
    COUNT(*) AS total,
    COUNT(p.sensor_id) AS matched,
    COUNT(*) - COUNT(p.sensor_id) AS unmatched
FROM ground_truth_anomalies AS g
LEFT JOIN processed_measurements AS p
    ON p.sensor_id = g.sensor_id
    AND p.event_ts =
        date_trunc('milliseconds', g.event_ts)
WHERE date_trunc('milliseconds', g.event_ts) >= %s
  AND date_trunc('milliseconds', g.event_ts) < %s
GROUP BY g.injected_type
ORDER BY g.injected_type
"""


def validate_period(
    start: datetime,
    end: datetime,
) -> tuple[datetime, datetime]:
    """Valide et normalise les bornes temporelles en UTC."""

    for value in (start, end):
        if not isinstance(value, datetime):
            raise ExtractionError("Date invalide")

        if value.tzinfo is None or value.utcoffset() is None:
            raise ExtractionError(
                "Le fuseau horaire est obligatoire"
            )

    start = start.astimezone(timezone.utc)
    end = end.astimezone(timezone.utc)

    if start >= end:
        raise ExtractionError(
            "La date de debut doit preceder la date de fin"
        )

    return start, end


def validate_dataset(dataset: pd.DataFrame) -> None:
    """Controle la structure et l'integrite du dataset."""

    if tuple(dataset.columns) != DATASET_COLUMNS:
        raise ExtractionError("Colonnes du dataset non conformes")

    if dataset.empty:
        raise ExtractionError("Dataset vide")

    if dataset[list(METADATA_COLUMNS)].isna().any().any():
        raise ExtractionError("Metadonnees manquantes")

    if dataset["sensor_id"].astype(str).str.strip().eq("").any():
        raise ExtractionError("Identifiant capteur vide")

    if dataset.duplicated(
        subset=list(METADATA_COLUMNS)
    ).any():
        raise ExtractionError("Observations dupliquees")

    if not isinstance(
        dataset["event_ts"].dtype, pd.DatetimeTZDtype
    ):
        raise ExtractionError("Horodatage sans fuseau horaire")

    if not dataset["event_ts"].is_monotonic_increasing:
        raise ExtractionError("Ordre chronologique invalide")

    for column in FEATURE_COLUMNS:
        if not pd.api.types.is_numeric_dtype(dataset[column]):
            raise ExtractionError(
                f"Variable non numerique : {column}"
            )

    target = dataset[TARGET_COLUMN]

    if target.isna().any():
        raise ExtractionError("Cible manquante")

    if not target.isin((0, 1)).all():
        raise ExtractionError("Cible non binaire")


def _read_dataset(cursor, start, end) -> pd.DataFrame:
    """Execute la requete d'extraction parametree."""

    cursor.execute(EXTRACTION_SQL, (start, end))

    columns = [item[0] for item in cursor.description]

    dataset = pd.DataFrame(
        cursor.fetchall(),
        columns=columns,
    )

    dataset["event_ts"] = pd.to_datetime(
        dataset["event_ts"],
        utc=True,
        errors="raise",
    )

    for column in FEATURE_COLUMNS:
        dataset[column] = pd.to_numeric(
            dataset[column],
            errors="raise",
        )

    validate_dataset(dataset)

    dataset[TARGET_COLUMN] = (
        dataset[TARGET_COLUMN].astype("int8")
    )

    return dataset


def _read_label_audit(cursor, start, end) -> pd.DataFrame:
    """Controle les correspondances des anomalies injectees."""

    cursor.execute(LABEL_AUDIT_SQL, (start, end))

    return pd.DataFrame(
        cursor.fetchall(),
        columns=[item[0] for item in cursor.description],
    )


def extract_dataset(
    config: DatabaseConfig,
    start: datetime,
    end: datetime,
) -> pd.DataFrame:
    """Extrait les observations dans une transaction en lecture seule."""

    start, end = validate_period(start, end)

    with closing(
        psycopg2.connect(**config.connection_kwargs())
    ) as conn:
        conn.set_session(
            readonly=True,
            isolation_level="REPEATABLE READ",
        )

        with conn.cursor() as cursor:
            return _read_dataset(cursor, start, end)


def audit_labels(
    config: DatabaseConfig,
    start: datetime,
    end: datetime,
) -> pd.DataFrame:
    """Retourne le bilan d'appariement par type d'anomalie."""

    start, end = validate_period(start, end)

    with closing(
        psycopg2.connect(**config.connection_kwargs())
    ) as conn:
        conn.set_session(
            readonly=True,
            isolation_level="REPEATABLE READ",
        )

        with conn.cursor() as cursor:
            return _read_label_audit(cursor, start, end)


def extract_with_audit(
    config: DatabaseConfig,
    start: datetime,
    end: datetime,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Extrait les mesures et les labels depuis le meme instantane."""

    start, end = validate_period(start, end)

    with closing(
        psycopg2.connect(**config.connection_kwargs())
    ) as conn:
        conn.set_session(
            readonly=True,
            isolation_level="REPEATABLE READ",
        )

        with conn.cursor() as cursor:
            dataset = _read_dataset(cursor, start, end)
            audit = _read_label_audit(cursor, start, end)

    return dataset, audit


def summarize_dataset(dataset: pd.DataFrame) -> dict:
    """Produit les statistiques descriptives du dataset."""

    validate_dataset(dataset)

    total = len(dataset)
    anomalies = int(dataset[TARGET_COLUMN].sum())

    return {
        "observations": total,
        "features": len(FEATURE_COLUMNS),
        "sensors": int(dataset["sensor_id"].nunique()),
        "normal": total - anomalies,
        "anomalies": anomalies,
        "anomaly_rate": anomalies / total,
        "start": dataset["event_ts"].min().isoformat(),
        "end": dataset["event_ts"].max().isoformat(),
        "missing_values": {
            column: int(dataset[column].isna().sum())
            for column in FEATURE_COLUMNS
        },
        "observations_per_sensor": {
            str(sensor): int(count)
            for sensor, count in
            dataset["sensor_id"].value_counts().sort_index().items()
        },
    }


def export_dataset(
    dataset: pd.DataFrame,
    output: str | Path,
) -> Path:
    """Exporte le dataset sans ecraser un fichier existant."""

    validate_dataset(dataset)

    path = Path(output)

    if path.suffix.lower() != ".csv":
        raise ExtractionError("Extension CSV obligatoire")

    path.parent.mkdir(parents=True, exist_ok=True)

    dataset.to_csv(
        path,
        index=False,
        encoding="utf-8",
        mode="x",
    )

    return path


def main() -> None:
    """Interface en ligne de commande pour l'extraction."""

    parser = argparse.ArgumentParser(
        description="Extraction PostgreSQL pour le machine learning"
    )

    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--output", type=Path, required=True)

    args = parser.parse_args()

    config = DatabaseConfig.from_env(args.env_file)

    start = datetime.fromisoformat(args.start)
    end = datetime.fromisoformat(args.end)

    dataset, audit = extract_with_audit(config, start, end)

    unexpected = audit[
        (audit["injected_type"] != "capteur_silencieux")
        & (audit["unmatched"] > 0)
    ]

    if not unexpected.empty:
        raise ExtractionError(
            "Des anomalies exploitables ne sont pas appariees"
        )

    path = export_dataset(dataset, args.output)

    print(json.dumps(
        summarize_dataset(dataset),
        indent=2,
        ensure_ascii=False,
    ))

    print("\n--- Audit des labels ---")
    print(audit.to_string(index=False))
    print(f"\nDataset exporte : {path}")


if __name__ == "__main__":
    main()
