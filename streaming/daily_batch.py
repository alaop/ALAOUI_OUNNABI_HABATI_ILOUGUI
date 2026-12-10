"""
Batch quotidien (Phase 1 - KAN-15).

Agrège les mesures valides de `processed_measurements` pour une journée (UTC)
dans `daily_aggregates` : moyenne, min, max et nombre de mesures par capteur et par métrique,
plus le nombre d'anomalies détectées (table `anomalies`).

- Idempotent : relancer la même journée remplace les valeurs (ON CONFLICT DO UPDATE),
  donc le DAG de backfill (M2) peut le réexécuter sans créer de doublons.
- Chaque exécution est tracée dans `pipeline_metrics` (pipeline = 'daily_batch').

Usage :
    python streaming/daily_batch.py                          # hier (UTC)
    python streaming/daily_batch.py --date 2026-12-10        # une journée
    python streaming/daily_batch.py --start 2026-12-01 --end 2026-12-10   # plusieurs jours (backfill)

Depuis Airflow (M2) :
    from daily_batch import run_daily_aggregation
    run_daily_aggregation("{{ ds }}")
"""
import argparse
import logging
import os
import time
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

PG_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "air_quality"),
    "user": os.getenv("POSTGRES_USER", "aq_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "aq_password"),
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("daily_batch")

# Ajoute la colonne si la base a été créée avant KAN-15
MIGRATION = "ALTER TABLE pipeline_metrics ADD COLUMN IF NOT EXISTS duration_ms REAL"

AGGREGATE_SQL = """
    WITH mesures AS (
        SELECT p.sensor_id, v.metric, v.value
        FROM processed_measurements p
        CROSS JOIN LATERAL (VALUES
            ('pm2_5', p.pm2_5), ('pm10', p.pm10), ('no2', p.no2),
            ('o3', p.o3), ('temperature', p.temperature), ('humidity', p.humidity)
        ) AS v(metric, value)
        WHERE p.is_valid
          AND p.event_ts >= %(start)s AND p.event_ts < %(end)s
          AND v.value IS NOT NULL
    ),
    nb_anom AS (
        SELECT sensor_id, metric, COUNT(*) AS n
        FROM anomalies
        WHERE event_ts >= %(start)s AND event_ts < %(end)s
        GROUP BY sensor_id, metric
    )
    INSERT INTO daily_aggregates
        (day, sensor_id, metric, avg_value, min_value, max_value, nb_mesures, nb_anomalies, computed_at)
    SELECT %(day)s, m.sensor_id, m.metric,
           ROUND(AVG(m.value)::numeric, 2), MIN(m.value), MAX(m.value), COUNT(*),
           COALESCE(MAX(a.n), 0), NOW()
    FROM mesures m
    LEFT JOIN nb_anom a ON a.sensor_id = m.sensor_id AND a.metric = m.metric
    GROUP BY m.sensor_id, m.metric
    ON CONFLICT (day, sensor_id, metric) DO UPDATE SET
        avg_value    = EXCLUDED.avg_value,
        min_value    = EXCLUDED.min_value,
        max_value    = EXCLUDED.max_value,
        nb_mesures   = EXCLUDED.nb_mesures,
        nb_anomalies = EXCLUDED.nb_anomalies,
        computed_at  = EXCLUDED.computed_at
"""

COUNT_SQL = """
    SELECT COUNT(*) FILTER (WHERE is_valid), COUNT(*) FILTER (WHERE NOT is_valid)
    FROM processed_measurements
    WHERE event_ts >= %(start)s AND event_ts < %(end)s
"""

INSERT_METRICS = """
    INSERT INTO pipeline_metrics
        (pipeline, window_start, window_end, nb_messages, nb_invalid, duration_ms, status)
    VALUES ('daily_batch', %s, %s, %s, %s, %s, %s)
"""


def run_daily_aggregation(day, conn=None) -> dict:
    """Agrège une journée (date ou 'YYYY-MM-DD'). Retourne un résumé (utilisable comme XCom Airflow)."""
    if isinstance(day, str):
        day = date.fromisoformat(day)
    start = datetime.combine(day, dtime.min, tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    params = {"day": day, "start": start, "end": end}

    own_conn = conn is None
    conn = conn or psycopg2.connect(**PG_CONFIG)
    t0 = time.perf_counter()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(MIGRATION)
                cur.execute(COUNT_SQL, params)
                nb_valid, nb_invalid = cur.fetchone()
                cur.execute(AGGREGATE_SQL, params)
                rows = cur.rowcount
                duration_ms = round((time.perf_counter() - t0) * 1000, 1)
                cur.execute(INSERT_METRICS, (start, end, nb_valid + nb_invalid, nb_invalid, duration_ms, "success"))
    except Exception:
        duration_ms = round((time.perf_counter() - t0) * 1000, 1)
        with conn:
            with conn.cursor() as cur:
                cur.execute(MIGRATION)
                cur.execute(INSERT_METRICS, (start, end, None, None, duration_ms, "failed"))
        log.exception("Échec du batch pour %s", day)
        raise
    finally:
        if own_conn:
            conn.close()

    summary = {"day": day.isoformat(), "mesures_valides": nb_valid, "mesures_invalides": nb_invalid,
               "lignes_agregees": rows, "duration_ms": duration_ms}
    log.info("Batch %s : %d mesures valides, %d invalides -> %d lignes dans daily_aggregates (%.0f ms)",
             day, nb_valid, nb_invalid, rows, duration_ms)
    return summary


def main():
    parser = argparse.ArgumentParser(description="Batch quotidien : processed_measurements -> daily_aggregates")
    parser.add_argument("--date", help="journée à traiter (YYYY-MM-DD), défaut : hier UTC")
    parser.add_argument("--start", help="première journée d'une plage (backfill)")
    parser.add_argument("--end", help="dernière journée d'une plage, incluse")
    args = parser.parse_args()

    if args.start:
        first = date.fromisoformat(args.start)
        last = date.fromisoformat(args.end) if args.end else first
        days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    else:
        days = [date.fromisoformat(args.date) if args.date
                else datetime.now(timezone.utc).date() - timedelta(days=1)]

    conn = psycopg2.connect(**PG_CONFIG)
    try:
        for d in days:
            run_daily_aggregation(d, conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
