"""Read-only live monitoring details. Register router in dashboards/server.py."""
from pathlib import Path
import os

import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv
from fastapi import APIRouter, HTTPException, Query

from streaming.anomaly_rules import (
    POLLUTION_THRESHOLDS, SPIKE_METRICS, SPIKE_FACTOR, SPIKE_MIN_SAMPLES,
    STUCK_REPEAT, SILENCE_MIN_SECONDS, SILENCE_FACTOR,
)

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

router = APIRouter()

# Unités des mesures environnementales
METRIC_UNITS: dict[str, str] = {
    "pm2_5": "µg/m³",
    "pm10": "µg/m³",
    "no2": "µg/m³",
    "o3": "µg/m³",
    "temperature": "°C",
    "humidity": "%",
}


# Dashboard incident policy (not the detector's own pollution thresholds).
# No write or migration is required; incident state is reconstructed from SQL.
INCIDENT_QUIET_SECONDS = 120
INCIDENT_REMINDER_SECONDS = 900
INCIDENT_MEDIUM_CONFIRMATION = 2
INCIDENT_SQL = """
-- Group repeated events into incidents by station and category.
-- A gap separates two incidents only when a valid, non-anomalous
-- measurement was received at least QUIET_SECONDS after the prior anomaly.
WITH ordered AS (
    SELECT a.id, a.sensor_id, a.category, a.event_ts, a.anomaly_type,
           a.metric, a.severity,
           LAG(a.event_ts) OVER (
               PARTITION BY a.sensor_id, a.category
               ORDER BY a.event_ts, a.id
           ) AS previous_event
    FROM anomalies a
    WHERE a.event_ts <= NOW()
),
boundaries AS (
    SELECT o.*,
           CASE
               WHEN previous_event IS NULL THEN 1
               WHEN event_ts > previous_event + %(quiet)s * INTERVAL '1 second'
                    AND EXISTS (
                        SELECT 1 FROM processed_measurements p
                        WHERE p.sensor_id = o.sensor_id
                          AND p.event_ts >= previous_event + %(quiet)s * INTERVAL '1 second'
                          AND p.event_ts < o.event_ts
                          AND p.is_valid IS TRUE AND p.is_anomaly IS FALSE
                    ) THEN 1
               ELSE 0
           END AS starts_incident
    FROM ordered o
),
numbered AS (
    SELECT b.*,
           SUM(starts_incident) OVER (
               PARTITION BY sensor_id, category
               ORDER BY event_ts, id ROWS UNBOUNDED PRECEDING
           ) AS incident_number
    FROM boundaries b
),
grouped AS (
    SELECT sensor_id, category, incident_number,
           MIN(id)::text AS incident_id,
           MIN(event_ts) AS opened_at,
           MAX(event_ts) AS last_event,
           COUNT(*) AS event_count,
           COUNT(DISTINCT event_ts) FILTER (WHERE severity = 'moyenne') AS medium_samples,
           ARRAY_AGG(DISTINCT anomaly_type) AS anomaly_types,
           ARRAY_REMOVE(ARRAY_AGG(DISTINCT metric), NULL) AS metrics,
           MAX(CASE severity
               WHEN 'elevee' THEN 3
               WHEN 'moyenne' THEN 2
               WHEN 'faible' THEN 1
               ELSE 0
           END) AS severity_rank
    FROM numbered
    GROUP BY sensor_id, category, incident_number
),
next_groups AS (
    SELECT g.*,
           LEAD(opened_at) OVER (
               PARTITION BY sensor_id, category
               ORDER BY incident_number
           ) AS next_opened_at
    FROM grouped g
),
candidates AS (
    -- Only a historical group that could have resolved in the last 24h
    -- or the last group for each key can be useful on the dashboard.
    SELECT *
    FROM next_groups
    WHERE next_opened_at IS NULL OR next_opened_at >= NOW() - INTERVAL '24 hours'
),
resolved AS (
    SELECT c.*,
           recovery.event_ts AS resolved_at
    FROM candidates c
    LEFT JOIN LATERAL (
        SELECT p.event_ts FROM processed_measurements p
        WHERE p.sensor_id = c.sensor_id
          AND p.event_ts >= c.last_event + %(quiet)s * INTERVAL '1 second'
          AND p.event_ts <= NOW()
          AND (c.next_opened_at IS NULL OR p.event_ts < c.next_opened_at)
          AND p.is_valid IS TRUE AND p.is_anomaly IS FALSE
        ORDER BY p.event_ts
        LIMIT 1
    ) recovery ON TRUE
)
SELECT incident_id, sensor_id, category, opened_at, last_event, event_count, medium_samples,
       anomaly_types, metrics,
       CASE severity_rank WHEN 3 THEN 'elevee' WHEN 2 THEN 'moyenne'
            WHEN 1 THEN 'faible' ELSE 'inconnue' END AS severity,
       resolved_at,
       CASE WHEN resolved_at IS NOT NULL THEN 'resolved'
            WHEN NOW() >= last_event + %(quiet)s * INTERVAL '1 second'
                THEN 'awaiting_confirmation'
            ELSE 'open' END AS status
FROM resolved
WHERE resolved_at IS NULL OR resolved_at >= NOW() - INTERVAL '24 hours'
ORDER BY (resolved_at IS NULL) DESC, severity_rank DESC,
         COALESCE(resolved_at, last_event) DESC
"""


def _connect():
    """Use the live database, not the restored historical dataset."""
    return psycopg2.connect(
        host="localhost",
        port=5432,
        dbname="air_quality",
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        connect_timeout=5,
        options="-c statement_timeout=7000",
        cursor_factory=RealDictCursor,
    )


@router.get("/api/monitoring/details")
def monitoring_details(
    sensor_id: str | None = None,
    minutes: int = Query(15, ge=1, le=1440),
):
    """Latest individual measurements, station activity and detection events."""
    conn = None
    try:
        conn = _connect()
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn.cursor() as cur:
            cur.execute("SELECT NOW() AS server_time")
            server_time = cur.fetchone()["server_time"]

            # Station freshness is global: never restricted by the time filter.
            cur.execute("""
                SELECT s.sensor_id, s.name, s.zone_type, s.lat, s.lon,
                       m.event_ts AS latest_event,
                       m.processed_at AS latest_processed_at
                FROM sensors s
                LEFT JOIN LATERAL (
                    SELECT event_ts, processed_at
                    FROM processed_measurements p
                    WHERE p.sensor_id = s.sensor_id
                    ORDER BY event_ts DESC, processed_at DESC
                    LIMIT 1
                ) m ON TRUE
                ORDER BY s.sensor_id
            """)
            sensor_latest = cur.fetchall()

            params = (minutes, sensor_id, sensor_id)
            cur.execute("""
                SELECT sensor_id, event_ts, pm2_5, pm10, no2, o3,
                       temperature, humidity, is_valid, status, is_anomaly
                FROM processed_measurements
                WHERE event_ts BETWEEN NOW() - %s * INTERVAL '1 minute'
                                   AND NOW()
                    AND (%s::text IS NULL OR sensor_id = %s::text)
                ORDER BY event_ts DESC, sensor_id
                LIMIT 40
            """, params)
            latest_measurements = cur.fetchall()

            cur.execute("""
                SELECT COUNT(*) AS total
                FROM anomalies
                WHERE event_ts BETWEEN NOW() - %s * INTERVAL '1 minute'
                                   AND NOW()
                    AND (%s::text IS NULL OR sensor_id = %s::text)
            """, params)
            anomaly_count = cur.fetchone()["total"]

            cur.execute("""
                SELECT id::text AS id, sensor_id, event_ts, category,
                       anomaly_type, metric, value, threshold, severity,
                       detected_at
                FROM anomalies
                WHERE event_ts BETWEEN NOW() - %s * INTERVAL '1 minute'
                                   AND NOW()
                    AND (%s::text IS NULL OR sensor_id = %s::text)
                ORDER BY event_ts DESC, anomalies.id DESC
                LIMIT 50
            """, params)
            anomalies = cur.fetchall()

            # A separate global feed: changing a sensor/period filter cannot
            # turn historical filtered rows into newly detected notifications.
            cur.execute("""
                SELECT id::text AS id, sensor_id, event_ts, category,
                       anomaly_type, metric, value, threshold, severity,
                       detected_at
                FROM anomalies
                ORDER BY detected_at DESC, anomalies.id DESC
                LIMIT 100
            """)
            recent_alerts = cur.fetchall()

            # Latest ongoing and recently resolved incidents, independent of
            # period/capteur filters. Never infer recovery from a silent sensor.
            cur.execute(INCIDENT_SQL, {"quiet": INCIDENT_QUIET_SECONDS})
            incident_rows = cur.fetchall()
            active_incidents = [r for r in incident_rows if r["resolved_at"] is None]
            resolved_incidents = [
                r for r in incident_rows
                if r["resolved_at"] is not None and r["severity"] in ("moyenne", "elevee")
            ]
            resolved_incidents.sort(key=lambda r: r["resolved_at"], reverse=True)
            incidents = active_incidents + resolved_incidents[:20]

        return {
            "server_time": server_time,
            "sensor_latest": sensor_latest,
            "latest_measurements": latest_measurements,
            "anomaly_count": anomaly_count,
            "anomalies": anomalies,
            "recent_alerts": recent_alerts,
            "incidents": incidents,
            "incident_stats": {"resolved_significant_24h": len(resolved_incidents)},
            "incident_policy": {
                "quiet_seconds": INCIDENT_QUIET_SECONDS,
                "reminder_seconds": INCIDENT_REMINDER_SECONDS,
                "medium_confirmation": INCIDENT_MEDIUM_CONFIRMATION,
            },
            "units": METRIC_UNITS,
            "rules": {
                "pollution_thresholds": POLLUTION_THRESHOLDS,
                "spike_metrics": SPIKE_METRICS,
                "spike_factor": SPIKE_FACTOR,
                "spike_min_samples": SPIKE_MIN_SAMPLES,
                "stuck_repeat": STUCK_REPEAT,
                "silence_min_seconds": SILENCE_MIN_SECONDS,
                "silence_factor": SILENCE_FACTOR,
            },
        }
    except (psycopg2.Error, ValueError) as exc:
        raise HTTPException(
            status_code=503, detail="Détails de surveillance indisponibles."
        ) from exc
    finally:
        if conn is not None:
            conn.close()
