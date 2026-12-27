import os
import psycopg2
from pathlib import Path
from dotenv import load_dotenv
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import FileResponse

root = Path(__file__).resolve().parent.parent
load_dotenv(root / ".env")

app = FastAPI(title="AirQuality Monitoring")


# Portail Phase 4 (KAN-53)
@app.get("/")
def home():
    return FileResponse(root / "dashboards/portal.html")


@app.get("/air-quality")
def air_quality_page():
    return FileResponse(root / "dashboards/index.html")


@app.get("/catalog/")
def catalog_page():
    return FileResponse(root / "catalog/index.html")


@app.get("/catalog/{filename}")
def catalog_data(filename: str):
    # Exposer uniquement les fichiers JSON publics nécessaires au catalogue.
    if filename not in {"metadata.json", "lineage.json", "quality.json"}:
        raise HTTPException(status_code=404, detail="Fichier non disponible")
    path = root / "catalog" / filename
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Fichier du catalogue non généré")
    return FileResponse(
        path,
        media_type="application/json",
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/monitoring")
def monitoring(
    sensor_id: str | None = None,
    minutes: int = Query(15, ge=1, le=1440)
):
    conn = None

    try:
        conn = psycopg2.connect(
            host="localhost",
            port=5432,
            database="air_quality",
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD")
        )

        conn.set_session(readonly=True)
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        cursor.execute("SELECT NOW() AS server_time")
        server_time = cursor.fetchone()["server_time"]

        # Liste des capteurs
        cursor.execute("""
            SELECT sensor_id, name, zone_type, lat, lon
            FROM sensors
            ORDER BY sensor_id
        """)
        sensors = cursor.fetchall()

        # Filtre par période et par capteur
        condition = """
            event_ts BETWEEN NOW() - %s * INTERVAL '1 minute'
                         AND NOW()
            AND (%s::text IS NULL OR sensor_id = %s::text)
        """

        params = (minutes, sensor_id, sensor_id)

        # Indicateurs de surveillance
        cursor.execute(f"""
            SELECT COUNT(*) AS total_rows,
                   COUNT(*) FILTER (WHERE is_valid) AS valid_rows,
                   MAX(event_ts) AS latest_event,
                   AVG(pm2_5) FILTER (WHERE is_valid) AS pm2_5,
                   AVG(pm10) FILTER (WHERE is_valid) AS pm10,
                   AVG(no2) FILTER (WHERE is_valid) AS no2,
                   AVG(o3) FILTER (WHERE is_valid) AS o3,
                   AVG(temperature) FILTER (WHERE is_valid) AS temperature,
                   AVG(humidity) FILTER (WHERE is_valid) AS humidity
            FROM processed_measurements
            WHERE {condition}
        """, params)

        summary = cursor.fetchone()

        # Historique pour les graphiques
        bucket_seconds = max(5, minutes * 60 // 180)

        cursor.execute(f"""
            SELECT date_bin(
                       %s * INTERVAL '1 second',
                       event_ts,
                       TIMESTAMPTZ '2000-01-01 00:00:00+00'
                   ) AS timestamp,
                   AVG(pm2_5) AS pm2_5,
                   AVG(pm10) AS pm10,
                   AVG(no2) AS no2,
                   AVG(o3) AS o3,
                   AVG(temperature) AS temperature,
                   AVG(humidity) AS humidity
            FROM processed_measurements
            WHERE {condition} AND is_valid
            GROUP BY timestamp
            ORDER BY timestamp
        """, (bucket_seconds, *params))

        series = cursor.fetchall()

        # Anomalies détectées
        cursor.execute(f"""
            SELECT COUNT(*) AS total
            FROM anomalies
            WHERE {condition}
        """, params)

        anomaly_count = cursor.fetchone()["total"]

        cursor.execute(f"""
            SELECT sensor_id, event_ts, category,
                   anomaly_type, metric, value, severity
            FROM anomalies
            WHERE {condition}
            ORDER BY event_ts DESC
            LIMIT 50
        """, params)

        anomalies = cursor.fetchall()

        cursor.close()

        return {
            "server_time": server_time,
            "sensors": sensors,
            "summary": summary,
            "series": series,
            "anomaly_count": anomaly_count,
            "anomalies": anomalies,
            "window_minutes": minutes,
            "bucket_seconds": bucket_seconds
        }

    except psycopg2.Error:
        raise HTTPException(
            status_code=503,
            detail="Erreur de connexion ou de lecture PostgreSQL"
        )

    finally:
        if conn:
            conn.close()

from .monitoring_extra import router as monitoring_router

app.include_router(monitoring_router)

from .ml_monitoring import router as ml_monitoring_router

app.include_router(ml_monitoring_router)

@app.get("/ml-monitoring")
def ml_monitoring_page():
    return FileResponse(
        root / "dashboards/ml_monitoring.html"
    )

from .dataops_monitoring import router as dataops_router

app.include_router(dataops_router)

@app.get("/dataops")
def dataops_page():
    return FileResponse(root / "dashboards/dataops_monitoring.html")