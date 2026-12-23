import os
import json
import psycopg2
from pathlib import Path
from dotenv import load_dotenv

root = Path(__file__).resolve().parent.parent
load_dotenv(root / ".env")

conn = psycopg2.connect(
    host="localhost",
    port=5432,
    database="air_quality_phase4",
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD")
)

cursor = conn.cursor()

cursor.execute("""
    SELECT COUNT(*),
           COUNT(pm2_5),
           COUNT(pm10),
           COUNT(no2),
           COUNT(o3),
           COUNT(temperature),
           COUNT(humidity),
           MAX(event_ts),
           NOW()
    FROM processed_measurements
""")

row = cursor.fetchone()

total = row[0]
metrics = ["pm2_5", "pm10", "no2", "o3",
           "temperature", "humidity"]

completeness = {}

for metric, present in zip(metrics, row[1:7]):
    completeness[metric] = {
        "present": present,
        "missing": total - present,
        "percent": round(100 * present / total, 2)
                   if total else None
    }

latest = row[7]
now = row[8]

quality = {
    "table": "processed_measurements",
    "total_rows": total,
    "completeness": completeness,
    "freshness": {
        "latest_event": latest.isoformat() if latest else None,
        "checked_at": now.isoformat(),
        "age_seconds": (now - latest).total_seconds()
                       if latest else None
    }
}

cursor.close()
conn.close()

with open(root / "catalog/quality.json", "w", encoding="utf-8") as file:
    json.dump(quality, file, indent=4)

print("Data Quality générée avec succès")