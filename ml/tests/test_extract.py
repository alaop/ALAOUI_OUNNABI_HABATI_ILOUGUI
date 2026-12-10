"""Tests unitaires du module d'extraction."""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest

from ml.config import DatabaseConfig
from ml.extract import (
    DATASET_COLUMNS,
    FEATURE_COLUMNS,
    EXTRACTION_SQL,
    ExtractionError,
    extract_dataset,
    export_dataset,
    summarize_dataset,
    validate_dataset,
    validate_period,
)


START = datetime(2026, 12, 10, tzinfo=timezone.utc)
END = START + timedelta(minutes=10)


@pytest.fixture
def dataset():
    frame = pd.DataFrame({
        "sensor_id": ["CAP_001", "CAP_002", "CAP_001"],
        "event_ts": pd.to_datetime(
            [
                "2026-12-10T00:00:01Z",
                "2026-12-10T00:00:02Z",
                "2026-12-10T00:00:03Z",
            ],
            utc=True,
        ),
    })

    for column in FEATURE_COLUMNS:
        frame[column] = [10.0, 20.0, 30.0]

    frame["target"] = [0, 1, 0]

    return frame[list(DATASET_COLUMNS)]


def test_valid_period():
    assert validate_period(START, END) == (START, END)


def test_timezone_conversion():
    offset = timezone(timedelta(hours=1))

    start = START.astimezone(offset)
    end = END.astimezone(offset)

    assert validate_period(start, end) == (START, END)


@pytest.mark.parametrize(
    "start,end",
    [
        (START, START),
        (END, START),
        (START.replace(tzinfo=None), END),
        (START, END.replace(tzinfo=None)),
        ("2026-12-10", END),
        (START, None),
    ],
)
def test_invalid_period(start, end):
    with pytest.raises(ExtractionError):
        validate_period(start, end)


def test_valid_dataset(dataset):
    validate_dataset(dataset)


def test_empty_dataset(dataset):
    with pytest.raises(ExtractionError):
        validate_dataset(dataset.iloc[:0])


def test_missing_column(dataset):
    with pytest.raises(ExtractionError):
        validate_dataset(dataset.drop(columns=["pm2_5"]))


def test_extra_column(dataset):
    dataset["is_anomaly"] = False

    with pytest.raises(ExtractionError):
        validate_dataset(dataset)


def test_column_order(dataset):
    with pytest.raises(ExtractionError):
        validate_dataset(dataset[dataset.columns[::-1]])


@pytest.mark.parametrize(
    "column", ["sensor_id", "event_ts"]
)
def test_missing_metadata(dataset, column):
    dataset.loc[0, column] = None

    with pytest.raises(ExtractionError):
        validate_dataset(dataset)


@pytest.mark.parametrize("value", ["", "   "])
def test_empty_sensor_id(dataset, value):
    dataset.loc[0, "sensor_id"] = value

    with pytest.raises(ExtractionError):
        validate_dataset(dataset)


def test_duplicate_observation(dataset):
    duplicate = pd.concat(
        [dataset, dataset.iloc[[0]]],
        ignore_index=True,
    )

    with pytest.raises(ExtractionError):
        validate_dataset(duplicate)


def test_naive_timestamp(dataset):
    dataset["event_ts"] = (
        dataset["event_ts"].dt.tz_localize(None)
    )

    with pytest.raises(ExtractionError):
        validate_dataset(dataset)


def test_invalid_chronological_order(dataset):
    with pytest.raises(ExtractionError):
        validate_dataset(dataset.iloc[::-1])


@pytest.mark.parametrize(
    "column", FEATURE_COLUMNS
)
def test_non_numeric_feature(dataset, column):
    dataset[column] = ["a", "b", "c"]

    with pytest.raises(ExtractionError):
        validate_dataset(dataset)


@pytest.mark.parametrize("target", [-1, 2, 0.5, None])
def test_invalid_target(dataset, target):
    dataset["target"] = [0, target, 1]

    with pytest.raises(ExtractionError):
        validate_dataset(dataset)


@pytest.mark.parametrize(
    "column", FEATURE_COLUMNS
)
def test_missing_feature_is_preserved(dataset, column):
    dataset.loc[0, column] = float("nan")

    validate_dataset(dataset)

    assert pd.isna(dataset.loc[0, column])


@pytest.mark.parametrize(
    "value", [float("inf"), float("-inf")]
)
def test_infinite_feature_is_preserved(dataset, value):
    dataset.loc[0, "pm2_5"] = value

    validate_dataset(dataset)

    assert dataset.loc[0, "pm2_5"] == value


def test_invalid_physical_value_is_preserved(dataset):
    dataset.loc[0, "pm2_5"] = -10.0

    validate_dataset(dataset)

    assert dataset.loc[0, "pm2_5"] == -10.0


def test_summary(dataset):
    dataset.loc[0, "pm2_5"] = float("nan")

    summary = summarize_dataset(dataset)

    assert summary["observations"] == 3
    assert summary["features"] == 9
    assert summary["sensors"] == 2
    assert summary["normal"] == 2
    assert summary["anomalies"] == 1
    assert summary["anomaly_rate"] == pytest.approx(1 / 3)
    assert summary["missing_values"]["pm2_5"] == 1


def test_export_roundtrip(dataset, tmp_path):
    dataset.loc[0, "humidity"] = float("nan")

    output = export_dataset(
        dataset, tmp_path / "dataset.csv"
    )

    actual = pd.read_csv(output)

    actual["event_ts"] = pd.to_datetime(
        actual["event_ts"], utc=True
    )

    pd.testing.assert_frame_equal(
        actual,
        dataset,
        check_dtype=False,
    )


def test_export_creates_parent_directory(
    dataset, tmp_path
):
    path = tmp_path / "nested" / "dataset.csv"

    assert export_dataset(dataset, path) == path
    assert path.is_file()


def test_export_invalid_extension(dataset, tmp_path):
    with pytest.raises(ExtractionError):
        export_dataset(dataset, tmp_path / "dataset.txt")


def test_export_does_not_overwrite(dataset, tmp_path):
    path = tmp_path / "dataset.csv"

    export_dataset(dataset, path)
    original = path.read_bytes()

    with pytest.raises(FileExistsError):
        export_dataset(dataset, path)

    assert path.read_bytes() == original


def test_feature_contract():
    assert len(FEATURE_COLUMNS) == 9
    assert len(DATASET_COLUMNS) == 12

    forbidden = {
        "target",
        "is_anomaly",
        "is_valid",
        "injected_type",
        "validation_errors",
        "metric",
    }

    assert forbidden.isdisjoint(FEATURE_COLUMNS)


def test_readonly_parameterized_connection(
    dataset, monkeypatch
):
    config = DatabaseConfig(
        host="127.0.0.1",
        port=5433,
        database="test_database",
        user="test_user",
        password="test_password",
    )

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.description = [
        (column,) for column in DATASET_COLUMNS
    ]

    cursor.fetchall.return_value = list(
        dataset.itertuples(index=False, name=None)
    )

    connect = MagicMock(return_value=connection)

    monkeypatch.setattr(
        "ml.extract.psycopg2.connect", connect
    )

    actual = extract_dataset(config, START, END)

    connect.assert_called_once_with(
        **config.connection_kwargs()
    )

    connection.set_session.assert_called_once_with(
        readonly=True,
        isolation_level="REPEATABLE READ",
    )

    cursor.execute.assert_called_once_with(
        EXTRACTION_SQL, (START, END)
    )

    connection.close.assert_called_once()

    pd.testing.assert_frame_equal(
        actual, dataset, check_dtype=False
    )
