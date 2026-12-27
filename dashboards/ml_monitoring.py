"""Read-only model evaluation and input drift for the AirQuality dashboard."""
from __future__ import annotations

import csv
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
import io
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import Any

from dotenv import load_dotenv
from fastapi import APIRouter, HTTPException, Query

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")
router = APIRouter()

MLFLOW_URI = os.getenv("AIRQUALITY_MLFLOW_URI", "http://127.0.0.1:15001")
MODEL_NAME = os.getenv("AIRQUALITY_REGISTERED_MODEL", "air_quality_anomaly_detector")
REFERENCE_PATH = Path(os.getenv(
    "AIRQUALITY_REFERENCE_DATASET",
    str(ROOT.parent / "delivery" / "DataMLOps-Phase3-Delivery" / "datasets" / "dataset-main.csv"),
)).expanduser()
REFERENCE_SHA256 = "d96c1b471be300751861cd057fed4873dfaaa34e40f8808e0fec91c818c6f0b9"
REFERENCE_MODEL_SHA256 = "86547c2cf9bb3c2d32368561550af6a38315050a5133f55d0b347e22b6dbeec9"
TRAIN_END = datetime.fromisoformat("2026-12-10T12:26:59.174+00:00")
FEATURES = ("pm2_5", "pm10", "no2", "o3", "temperature", "humidity")
UNITS = {**dict.fromkeys(FEATURES[:4], "µg/m³"), "temperature": "°C", "humidity": "%"}
MIN_SAMPLE = 200
MAX_SAMPLE = 20000
METRIC_NAMES = (
    "accuracy", "precision_anomaly", "recall_anomaly", "f1_anomaly",
    "roc_auc", "average_precision", "tn", "fp", "fn", "tp",
)
ARTIFACTS = {
    "model_comparison": "evaluation/validation/best-thresholds.csv",
    "threshold_grid": "evaluation/validation/threshold-grid.csv",
    "anomaly_types": "evaluation/test/test-anomaly-type-results.csv",
    "split_comparison": "evaluation/test/validation-test-comparison.csv",
}


def _number(value: Any) -> float | None:
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _split_metrics(metrics: dict, prefix: str) -> dict:
    return {name: _number(metrics.get(prefix + name)) for name in METRIC_NAMES}


def _csv_artifact(client, run_id: str, artifact: str) -> dict:
    """Read a small evaluation table from the selected model's own run."""
    try:
        with TemporaryDirectory(prefix="airquality-evaluation-") as tmp:
            local = Path(client.download_artifacts(run_id, artifact, dst_path=tmp))
            if local.stat().st_size > 5_000_000:
                return {"available": False, "columns": [], "rows": []}
            with local.open(encoding="utf-8-sig", newline="") as handle:
                reader = csv.DictReader(handle)
                rows = []
                for row in reader:
                    if len(rows) >= 4000:
                        return {"available": False, "columns": [], "rows": []}
                    rows.append(row)
                return {"available": True, "columns": reader.fieldnames or [], "rows": rows}
    except Exception:
        # Individual missing artifacts do not suppress the registry and run metrics.
        return {"available": False, "columns": [], "rows": []}


@lru_cache(maxsize=1)
def _mlflow_snapshot(_cache_slot: int) -> dict:
    # Import only when the ML endpoint is requested; no model is downloaded.
    from mlflow import MlflowClient

    client = MlflowClient(tracking_uri=MLFLOW_URI, registry_uri=MLFLOW_URI)
    versions = client.search_model_versions(filter_string=f"name = '{MODEL_NAME}'")
    production = [
        v for v in versions
        if str(v.current_stage).lower() == "production" and str(v.status).upper() == "READY"
    ]
    if not production:
        raise HTTPException(503, "Aucune version READY en Production dans le registre MLflow.")
    version = max(production, key=lambda v: int(v.version))
    run = client.get_run(version.run_id)
    params, metrics, tags = run.data.params, run.data.metrics, version.tags
    if not isinstance(metrics, dict):
        raise HTTPException(503, "Métriques du run MLflow indisponibles.")
    model_sha = tags.get("datamlops.model_sha256") or params.get("model_sha256")

    return {
        "checked_at": datetime.now(timezone.utc),
        "source": "MLflow · résultats de la campagne expérimentale",
        "model": {
            "name": version.name,
            "version": str(version.version),
            "stage": version.current_stage,
            "status": str(version.status),
            "run_id": version.run_id,
            "experiment_id": tags.get("datamlops.experiment_id") or params.get("experiment_id"),
            "algorithm": params.get("model_family"),
            "feature_set": params.get("feature_set"),
            "feature_count": _number(params.get("feature_count")),
            "tree_count": _number(params.get("classifier_n_estimators")),
            "threshold": _number(tags.get("datamlops.threshold") or params.get("final_threshold")),
            "training_rows": _number(params.get("training_rows")),
            "validation_rows": _number(params.get("validation_rows")),
            "test_rows": _number(params.get("test_rows")),
            "selection_split": tags.get("datamlops.selection_split") or params.get("selection_split"),
            "retrained": tags.get("datamlops.retrained") or params.get("retraining_performed"),
            "reference_matches_model": model_sha == REFERENCE_MODEL_SHA256,
            "link": f"{MLFLOW_URI.rstrip('/')}/#/models/{version.name}/versions/{version.version}",
        },
        "evaluation": {
            "validation_initial": _split_metrics(metrics, "val_initial_"),
            "validation": _split_metrics(metrics, "val_optimized_"),
            "test": _split_metrics(metrics, "test_"),
            "batch_prediction_seconds": _number(metrics.get("test_prediction_seconds")),
            "batch_throughput_rows_per_second": _number(metrics.get("test_batch_throughput_rows_per_second")),
            "batch_amortized_ms_per_row": _number(metrics.get("test_amortized_prediction_ms_per_row")),
            "training_fit_seconds": _number(metrics.get("training_fit_seconds")),
            "model_bytes": _number(metrics.get("training_model_bytes")),
        },
        "tables": {key: _csv_artifact(client, version.run_id, path) for key, path in ARTIFACTS.items()},
        "live_performance": {
            "available": False,
            "reason": "Les métriques enregistrées proviennent de Validation et Test. "
                      "Le suivi de performance en ligne nécessite des prédictions ML et des labels "
                      "appariés sur les nouvelles mesures.",
        },
    }


@router.get("/api/ml-monitoring")
def model_monitoring():
    try:
        # Avoid repeated requests for unchanged historical metrics.
        return _mlflow_snapshot(int(monotonic() // 60))
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(503, "MLflow indisponible ou lecture du registre impossible.") from exc


@lru_cache(maxsize=1)
def _training_reference(_mtime_ns: int) -> tuple[dict, ...]:
    raw = REFERENCE_PATH.read_bytes()
    if hashlib.sha256(raw).hexdigest() != REFERENCE_SHA256:
        raise ValueError("Empreinte SHA-256 différente de la référence documentée.")
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    required = {"sensor_id", "event_ts", *FEATURES}
    if not required.issubset(reader.fieldnames or []):
        raise ValueError("Colonnes de référence manquantes.")
    rows = []
    for row in reader:
        timestamp = datetime.fromisoformat(row["event_ts"])
        # The source timestamps and split boundary are documented as UTC.
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        if timestamp < TRAIN_END:
            rows.append({"sensor_id": row["sensor_id"], **{f: _number(row[f]) for f in FEATURES}})
    if len(rows) != 13386:
        raise ValueError("Le nombre de lignes de Train diffère du protocole.")
    return tuple(rows)


def _current_measurements(minutes: int, sensor_id: str | None) -> tuple:
    import psycopg2
    from psycopg2.extras import RealDictCursor

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname="air_quality",
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        connect_timeout=5,
        options="-c statement_timeout=7000",
        cursor_factory=RealDictCursor,
    )
    try:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn.cursor() as cur:
            cur.execute("SELECT NOW() AS server_time")
            now = cur.fetchone()["server_time"]
            # Include invalid/missing measurements: they are relevant model inputs.
            # Match the same sensor selection on the reference side if requested.
            cur.execute("""
                SELECT sensor_id, event_ts, pm2_5, pm10, no2, o3, temperature, humidity
                FROM processed_measurements
                WHERE event_ts BETWEEN NOW() - %s * INTERVAL '1 minute' AND NOW()
                  AND (%s::text IS NULL OR sensor_id = %s::text)
                ORDER BY event_ts DESC, sensor_id
                LIMIT %s
            """, (minutes, sensor_id, sensor_id, MAX_SAMPLE + 1))
            rows = cur.fetchall()
        truncated = len(rows) > MAX_SAMPLE
        return now, rows[:MAX_SAMPLE], truncated
    finally:
        conn.close()


def _quantile(sorted_values: list[float], fraction: float) -> float | None:
    if not sorted_values:
        return None
    pos = (len(sorted_values) - 1) * fraction
    low = int(pos)
    high = min(low + 1, len(sorted_values) - 1)
    return sorted_values[low] + (sorted_values[high] - sorted_values[low]) * (pos - low)


def _ks_distance(a: list[float], b: list[float]) -> float:
    """Maximum absolute difference between empirical CDFs; handles tied values."""
    i = j = 0
    distance = 0.0
    while i < len(a) or j < len(b):
        x = min(a[i] if i < len(a) else math.inf,
                b[j] if j < len(b) else math.inf)
        while i < len(a) and a[i] <= x:
            i += 1
        while j < len(b) and b[j] <= x:
            j += 1
        distance = max(distance, abs(i / len(a) - j / len(b)))
    return distance


def _histogram(a: list[float], b: list[float]) -> list[dict]:
    """Reference deciles, with explicit tail bins; fractions of finite values."""
    from bisect import bisect_right

    if not a or not b:
        return []
    edges = sorted({_quantile(a, i / 10) for i in range(1, 10)})
    counts_a, counts_b = [0] * (len(edges) + 1), [0] * (len(edges) + 1)
    for value in a:
        counts_a[bisect_right(edges, value)] += 1
    for value in b:
        counts_b[bisect_right(edges, value)] += 1
    return [
        {
            "lower": edges[i - 1] if i else None,
            "upper": edges[i] if i < len(edges) else None,
            "reference_ratio": ca / len(a),
            "current_ratio": cb / len(b),
        }
        for i, (ca, cb) in enumerate(zip(counts_a, counts_b))
    ]


def _feature_drift(feature: str, reference: list | tuple, current: list) -> dict:
    a = sorted(v for row in reference if (v := _number(row.get(feature))) is not None)
    b = sorted(v for row in current if (v := _number(row.get(feature))) is not None)
    missing_a = (len(reference) - len(a)) / len(reference) if reference else None
    missing_b = (len(current) - len(b)) / len(current) if current else None
    delta = abs(missing_b - missing_a) if missing_a is not None and missing_b is not None else None
    distance = _ks_distance(a, b) if min(len(a), len(b)) >= MIN_SAMPLE else None
    # Missingness has its own denominator and can signal a change even if
    # too few finite observations remain to calculate distribution drift.
    missing_status = (
        "insufficient" if min(len(reference), len(current)) < MIN_SAMPLE
        else "high" if delta >= 0.05 else "watch" if delta >= 0.02 else "stable"
    )
    distribution_status = (
        "insufficient" if distance is None
        else "high" if distance >= 0.20 else "watch" if distance >= 0.10 else "stable"
    )
    return {
        "metric": feature, "unit": UNITS[feature],
        "reference_count": len(a), "current_count": len(b),
        "ks_distance": distance, "status": distribution_status,
        "reference_missing_ratio": missing_a, "current_missing_ratio": missing_b,
        "missing_delta": delta, "missing_status": missing_status,
        "reference_median": _quantile(a, 0.5), "current_median": _quantile(b, 0.5),
        "histogram": _histogram(a, b) if distance is not None else [],
    }


@router.get("/api/ml-monitoring/drift")
def model_data_drift(
    minutes: int = Query(15, ge=1, le=1440),
    sensor_id: str | None = Query(None, max_length=80),
):
    try:
        ref = _training_reference(REFERENCE_PATH.stat().st_mtime_ns)
    except (OSError, ValueError) as exc:
        raise HTTPException(503, f"Référence Train indisponible ou non conforme : {str(exc) if isinstance(exc, ValueError) else 'fichier inaccessible'}") from exc
    try:
        server_time, current, truncated = _current_measurements(minutes, sensor_id)
    except Exception as exc:
        raise HTTPException(503, "Source PostgreSQL de monitoring indisponible.") from exc

    reference = [row for row in ref if sensor_id is None or row["sensor_id"] == sensor_id]
    metrics = [_feature_drift(f, reference, current) for f in FEATURES]
    return {
        "server_time": server_time,
        "window_minutes": minutes,
        "sensor_id": sensor_id,
        "sensors": sorted({row["sensor_id"] for row in ref}),
        "reference": {
            "name": "Train · EXP06", "dataset_sha256": REFERENCE_SHA256,
            "model_sha256": REFERENCE_MODEL_SHA256,
            "end_exclusive": TRAIN_END, "rows": len(reference),
        },
        "current": {
            "source": "air_quality.processed_measurements",
            "rows": len(current), "truncated": truncated,
            "max_rows": MAX_SAMPLE,
            "latest_event": current[0]["event_ts"] if current else None,
        },
        "method": {
            "name": "Distance KS empirique",
            "minimum_sample": MIN_SAMPLE,
            "ks_watch": 0.10, "ks_high": 0.20,
            "missing_watch": 0.02, "missing_high": 0.05,
            "note": "Seuils heuristiques de surveillance, non tests de significativité. "
                    "Valeurs finies comparées sans filtrer les anomalies ; manquants analysés séparément. "
                    "La population reçue peut différer du dataset préparé. "
                    "Un changement de distribution ne prouve pas une baisse de précision.",
        },
        "metrics": metrics,
    }
