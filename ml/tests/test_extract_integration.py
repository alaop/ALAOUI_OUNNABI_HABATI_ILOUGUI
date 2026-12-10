"""Tests d'integration sur la campagne pilote."""

from contextlib import closing
from datetime import datetime
import os
from pathlib import Path

import pandas as pd
import psycopg2
import pytest

from ml.config import DatabaseConfig
from ml.extract import (
    DATASET_COLUMNS,
    FEATURE_COLUMNS,
    audit_labels,
    extract_dataset,
    extract_with_audit,
    summarize_dataset,
)


@pytest.fixture(scope="module")
def pilot_context():
    env_file = os.getenv("DATAMLOPS_TEST_ENV_FILE")
    pilot_dir = os.getenv("DATAMLOPS_TEST_PILOT_DIR")

    if not env_file or not pilot_dir:
        pytest.skip("Configuration integration non fournie")

    config = DatabaseConfig.from_env(env_file)

    assert config.host == "127.0.0.1"
    assert config.port == 5433
    assert config.database == "air_quality_ml"

    directory = Path(pilot_dir)

    start = datetime.fromisoformat(
        (directory / "start.txt").read_text().strip()
    )

    end = datetime.fromisoformat(
        (directory / "end.txt").read_text().strip()
    )

    return config, start, end, directory


@pytest.fixture(scope="module")
def pilot_data(pilot_context):
    config, start, end, _ = pilot_context

    return extract_with_audit(config, start, end)


def test_real_readonly_transaction(pilot_context):
    config, _, _, _ = pilot_context

    with closing(
        psycopg2.connect(**config.connection_kwargs())
    ) as connection:

        connection.set_session(
            readonly=True,
            isolation_level="REPEATABLE READ",
        )

        with connection.cursor() as cursor:
            cursor.execute("SHOW transaction_read_only")
            assert cursor.fetchone()[0] == "on"

            cursor.execute("SHOW transaction_isolation")
            assert cursor.fetchone()[0] == "repeatable read"


def test_pilot_dimensions(pilot_data):
    dataset, _ = pilot_data

    assert dataset.shape == (634, 12)
    assert tuple(dataset.columns) == DATASET_COLUMNS


def test_pilot_target_distribution(pilot_data):
    dataset, _ = pilot_data

    assert dataset["target"].value_counts().to_dict() == {
        0: 485,
        1: 149,
    }


def test_pilot_sensor_distribution(pilot_data):
    dataset, _ = pilot_data

    assert dataset["sensor_id"].value_counts().to_dict() == {
        "CAP_001": 104,
        "CAP_002": 83,
        "CAP_003": 90,
        "CAP_004": 119,
        "CAP_005": 119,
        "CAP_006": 119,
    }


def test_pilot_missing_values(pilot_data):
    dataset, _ = pilot_data

    expected = {
        "pm2_5": 4,
        "pm10": 1,
        "no2": 2,
        "o3": 3,
        "temperature": 3,
        "humidity": 4,
        "pm2_5_avg_1h": 0,
        "pm10_avg_1h": 0,
        "no2_avg_1h": 0,
    }

    assert dataset[list(FEATURE_COLUMNS)].isna().sum().to_dict() == expected


def test_pilot_period(pilot_context, pilot_data):
    _, start, end, _ = pilot_context
    dataset, _ = pilot_data

    assert (dataset["event_ts"] >= start).all()
    assert (dataset["event_ts"] < end).all()


def test_pilot_unique_observations(pilot_data):
    dataset, _ = pilot_data

    assert not dataset.duplicated(
        ["sensor_id", "event_ts"]
    ).any()


def test_pilot_chronological_order(pilot_data):
    dataset, _ = pilot_data

    assert dataset["event_ts"].is_monotonic_increasing


def test_pilot_label_audit(pilot_data):
    _, audit = pilot_data

    expected = {
        "capteur_bloque": (104, 104, 0),
        "capteur_silencieux": (5, 0, 5),
        "incoherence_pm": (7, 7, 0),
        "pic_soudain": (10, 10, 0),
        "valeur_impossible": (11, 11, 0),
        "valeur_manquante": (17, 17, 0),
    }

    actual = {
        row.injected_type: (
            row.total,
            row.matched,
            row.unmatched,
        )
        for row in audit.itertuples(index=False)
    }

    assert actual == expected


def test_pilot_summary(pilot_data):
    dataset, _ = pilot_data

    summary = summarize_dataset(dataset)

    assert summary["observations"] == 634
    assert summary["anomalies"] == 149
    assert summary["anomaly_rate"] == pytest.approx(149 / 634)


def test_pilot_csv_full_content(
    pilot_context, pilot_data
):
    _, _, _, directory = pilot_context
    dataset, _ = pilot_data

    actual = pd.read_csv(
        directory / "dataset-pilot.csv",
        float_precision="round_trip",
    )

    actual["event_ts"] = pd.to_datetime(
        actual["event_ts"], utc=True
    )

    pd.testing.assert_frame_equal(
        actual,
        dataset,
        check_dtype=False,
        check_exact=True,
    )


def test_repeated_extraction(pilot_context, pilot_data):
    config, start, end, _ = pilot_context
    expected, _ = pilot_data

    actual = extract_dataset(config, start, end)

    pd.testing.assert_frame_equal(actual, expected)


def test_independent_label_audit(
    pilot_context, pilot_data
):
    config, start, end, _ = pilot_context
    _, expected = pilot_data

    actual = audit_labels(config, start, end)

    pd.testing.assert_frame_equal(actual, expected)


def test_missing_anomalies_row_by_row(
    pilot_context, pilot_data
):
    config, start, end, _ = pilot_context
    dataset, _ = pilot_data

    with closing(
        psycopg2.connect(**config.connection_kwargs())
    ) as connection:

        connection.set_session(readonly=True)

        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    sensor_id,
                    date_trunc('milliseconds', event_ts),
                    metric
                FROM ground_truth_anomalies
                WHERE injected_type = 'valeur_manquante'
                  AND date_trunc(
                      'milliseconds', event_ts
                  ) >= %s
                  AND date_trunc(
                      'milliseconds', event_ts
                  ) < %s
            """, (start, end))

            labels = cursor.fetchall()

    assert len(labels) == 17

    indexed = dataset.set_index(
        ["sensor_id", "event_ts"]
    )

    for sensor_id, event_ts, metric in labels:
        assert metric in FEATURE_COLUMNS

        row = indexed.loc[(sensor_id, event_ts)]

        assert pd.isna(row[metric])
        assert row["target"] == 1
