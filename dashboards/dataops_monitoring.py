"""Read-only monitoring of recorded DataOps metrics and consumer activity."""
from __future__ import annotations

from datetime import datetime, timedelta
import os
from pathlib import Path
from typing import Literal

from dotenv import load_dotenv
from fastapi import APIRouter, HTTPException, Query

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")
router = APIRouter()

DATABASES = {"live": "air_quality", "historical": "air_quality_phase4"}
HEARTBEAT_PERIOD_SECONDS = 15
HEARTBEAT_RECENT_SECONDS = 45
HEARTBEAT_STALE_SECONDS = 120
STREAM_LIMIT = 180
BATCH_LIMIT = 100
LOG_LIMIT = 100

# Scope is based on the time the metric was recorded, not the batch's data day.
_SCOPE = """
    recorded_at <= %(anchor)s
    AND (%(start)s::timestamptz IS NULL OR recorded_at >= %(start)s::timestamptz)
"""
_COLUMNS = """
    id::text AS id, pipeline, window_start, window_end, nb_messages,
    nb_invalid, nb_anomalies, avg_latency_ms, p95_latency_ms,
    duration_ms, status, recorded_at
"""
_SUMMARY = """
SELECT pipeline,
       COUNT(*) AS recorded_count,
       COUNT(*) FILTER (WHERE status = 'success') AS success_count,
       COUNT(*) FILTER (WHERE status = 'failed') AS failed_count,
       COUNT(*) FILTER (WHERE status NOT IN ('success', 'failed')) AS other_count,
       SUM(nb_messages) AS recorded_message_sum,
       SUM(nb_invalid) AS recorded_invalid_sum,
       SUM(nb_anomalies) AS recorded_anomaly_sum,
       COUNT(nb_messages) AS message_windows,
       COUNT(nb_anomalies) AS anomaly_windows,
       COUNT(*) FILTER (
           WHERE nb_messages >= 0 AND nb_invalid >= 0 AND nb_invalid <= nb_messages
       ) AS quality_windows,
       SUM(nb_messages) FILTER (
           WHERE nb_messages >= 0 AND nb_invalid >= 0 AND nb_invalid <= nb_messages
       ) AS quality_message_sum,
       SUM(nb_invalid) FILTER (
           WHERE nb_messages >= 0 AND nb_invalid >= 0 AND nb_invalid <= nb_messages
       ) AS quality_invalid_sum,
       AVG(avg_latency_ms) FILTER (WHERE avg_latency_ms >= 0) AS mean_window_latency_ms,
       COUNT(*) FILTER (WHERE avg_latency_ms >= 0) AS average_latency_windows,
       MAX(p95_latency_ms) FILTER (WHERE p95_latency_ms >= 0) AS max_window_p95_ms,
       COUNT(*) FILTER (WHERE p95_latency_ms >= 0) AS p95_windows,
       AVG(duration_ms) FILTER (
           WHERE status = 'success' AND duration_ms >= 0
       ) AS mean_success_duration_ms,
       MAX(duration_ms) FILTER (
           WHERE status = 'success' AND duration_ms >= 0
       ) AS max_success_duration_ms,
       COUNT(*) FILTER (
           WHERE status = 'success' AND duration_ms >= 0
       ) AS measured_success_durations,
       COUNT(DISTINCT (window_start, window_end)) FILTER (
           WHERE window_start IS NOT NULL AND window_end IS NOT NULL
       ) AS distinct_data_windows,
       MAX(recorded_at) AS latest_recorded_at
FROM pipeline_metrics
WHERE """ + _SCOPE + """
GROUP BY pipeline
ORDER BY pipeline
"""


def _ratio(numerator, denominator):
    if numerator is None or denominator is None or denominator <= 0:
        return None
    return float(numerator) / float(denominator)


def _metric_record(row):
    row = dict(row)
    start, end = row.get("window_start"), row.get("window_end")
    row["window_span_seconds"] = (
        (end - start).total_seconds() if start is not None and end is not None else None
    )
    span = row["window_span_seconds"]
    nb = row.get("nb_messages")
    # Actual recorded window length, not an assumed 60-second denominator.
    row["window_messages_per_second"] = (
        _ratio(nb, span)
        if row.get("pipeline") == "streaming_consumer"
        and span is not None and span > 0 and nb is not None and nb >= 0
        else None
    )
    row["invalid_ratio"] = (
        _ratio(row.get("nb_invalid"), nb)
        if nb is not None and row.get("nb_invalid") is not None
        and 0 <= row["nb_invalid"] <= nb
        else None
    )
    return row


def _summary(row):
    row = dict(row)
    row["recorded_invalid_ratio"] = _ratio(
        row["quality_invalid_sum"], row["quality_message_sum"]
    )
    # A streaming metric row is emitted only for a nonempty observed window
    # and is always labelled 'success' by the current producer of metrics.
    # A streaming success rate would therefore be scientifically misleading.
    row["recorded_batch_success_ratio"] = (
        _ratio(row["success_count"], row["success_count"] + row["failed_count"])
        if row["pipeline"] == "daily_batch" else None
    )
    return row


def _age(now: datetime, event: datetime | None):
    return (now - event).total_seconds() if event is not None else None


def _consumer_state(row, now: datetime, source: str):
    row = dict(row)
    if source == "historical":
        row.update(
            heartbeat_age_seconds=None, event_age_seconds=None,
            heartbeat_state="historical",
        )
        return row
    age = _age(now, row.get("last_heartbeat"))
    if age is None:
        status = "unknown"
    elif age < 0:
        status = "clock_skew"
    elif age <= HEARTBEAT_RECENT_SECONDS:
        status = "recent"
    elif age <= HEARTBEAT_STALE_SECONDS:
        status = "delayed"
    else:
        status = "stale"
    row.update(
        heartbeat_age_seconds=age,
        event_age_seconds=_age(now, row.get("last_event_ts")),
        heartbeat_state=status,
    )
    return row


def _snapshot(source: str, minutes: int):
    import psycopg2
    from psycopg2.extras import RealDictCursor

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=DATABASES[source],
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        connect_timeout=5,
        options="-c statement_timeout=8000",
        cursor_factory=RealDictCursor,
    )
    try:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn.cursor() as cur:
            cur.execute("SELECT NOW() AS server_time, MAX(recorded_at) AS latest_metric FROM pipeline_metrics")
            clocks = cur.fetchone()
            now = clocks["server_time"]
            # Historical windows are relative to the restored snapshot, not today.
            anchor = (clocks["latest_metric"] or now) if source == "historical" else now
            start = anchor - timedelta(minutes=minutes) if minutes else None
            params = {"anchor": anchor, "start": start}
            cur.execute(_SUMMARY, params)
            summaries = [_summary(row) for row in cur.fetchall()]

            def records(extra="", limit=100, pipeline=None):
                query_params = {**params, "limit": limit, "pipeline": pipeline}
                cur.execute(
                    "SELECT " + _COLUMNS + " FROM pipeline_metrics WHERE "
                    + _SCOPE + extra
                    + " ORDER BY recorded_at DESC, pipeline_metrics.id DESC LIMIT %(limit)s",
                    query_params,
                )
                return [_metric_record(row) for row in cur.fetchall()]

            stream_desc = records(" AND pipeline = %(pipeline)s", STREAM_LIMIT, "streaming_consumer")
            batch_desc = records(" AND pipeline = %(pipeline)s", BATCH_LIMIT, "daily_batch")
            logs = records(limit=LOG_LIMIT)
            latest_success = records(
                " AND pipeline = %(pipeline)s AND status = 'success'", 1, "daily_batch"
            )
            cur.execute("""
                SELECT consumer_name, last_event_ts, last_heartbeat, messages_processed
                FROM stream_progress ORDER BY consumer_name
            """)
            consumers = [_consumer_state(row, now, source) for row in cur.fetchall()]
        return {
            "server_time": now,
            "source": {
                "key": source,
                "database": DATABASES[source],
                "historical": source == "historical",
                "scope_minutes": minutes,
                "scope_start": start,
                "scope_end": anchor,
                "latest_recorded_at": clocks["latest_metric"],
            },
            "summaries": summaries,
            "streaming": {
                "records": list(reversed(stream_desc)),
                "record_limit": STREAM_LIMIT,
                "latest": stream_desc[0] if stream_desc else None,
            },
            "batch": {
                "records": list(reversed(batch_desc)),
                "record_limit": BATCH_LIMIT,
                "latest": batch_desc[0] if batch_desc else None,
                "latest_success": latest_success[0] if latest_success else None,
            },
            "consumers": consumers,
            "logs": logs,
            "log_limit": LOG_LIMIT,
            "policy": {
                "metric_window_expected_seconds": 60,
                "heartbeat_expected_seconds": HEARTBEAT_PERIOD_SECONDS,
                "heartbeat_recent_seconds": HEARTBEAT_RECENT_SECONDS,
                "heartbeat_stale_seconds": HEARTBEAT_STALE_SECONDS,
                "notes": {
                    "streaming": (
                        "Fenêtres non vides enregistrées avec le statut success ; "
                        "les fenêtres sans messages et les échecs ne sont pas exhaustivement "
                        "journalisés. Aucun taux de succès global du streaming n'est calculé."
                    ),
                    "batch": (
                        "Tentatives d'agrégation journalière enregistrées. "
                        "Le taux porte sur les statuts success/failed connus. "
                        "Plusieurs tentatives peuvent traiter la même journée."
                    ),
                    "latency": (
                        "Moyenne non pondérée des latences moyennes par fenêtre ; "
                        "maximum des P95 par fenêtre, pas un P95 global. "
                        "Les statistiques de latence ne sont disponibles que sur les fenêtres renseignées."
                    ),
                    "progress": (
                        "Le heartbeat montre une activité récemment enregistrée, pas un test "
                        "direct de disponibilité. Le dernier événement et le compteur cumulatif "
                        "sont distincts du heartbeat et du filtre temporel."
                    ),
                    "airflow": (
                        "Les lignes de pipeline_metrics ne sont pas des DagRuns Airflow. "
                        "L'état du scheduler et des tâches Airflow n'est pas interrogé par cette API."
                    ),
                },
            },
        }
    finally:
        conn.close()


@router.get("/api/dataops-monitoring")
def dataops_monitoring(
    source: Literal["live", "historical"] = Query("live"),
    minutes: int = Query(1440, ge=0, le=10080),
):
    """Recorded streaming windows, daily aggregation attempts and consumer heartbeat.

    minutes=0 selects all recorded history; historical filtered periods end at
    the last recorded metric in the restored database.
    """
    try:
        return _snapshot(source, minutes)
    except Exception as exc:
        raise HTTPException(
            503, "Source PostgreSQL DataOps indisponible ou lecture des métriques impossible."
        ) from exc
