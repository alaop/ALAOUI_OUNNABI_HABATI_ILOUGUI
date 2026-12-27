import os
import json
import psycopg2
from dotenv import load_dotenv

load_dotenv()

# Connexion à PostgreSQL
conn = psycopg2.connect(
    host="localhost",
    port=5432,
    database="air_quality_phase4",
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD")
)

cursor = conn.cursor()

# Collecte des métadonnées
cursor.execute("""
    SELECT table_name, column_name, data_type, is_nullable
    FROM information_schema.columns
    WHERE table_schema = 'public'
    ORDER BY table_name, ordinal_position
""")

catalog = {}

for table, column, data_type, nullable in cursor.fetchall():

    if table not in catalog:
        catalog[table] = []

    catalog[table].append({
        "column": column,
        "type": data_type,
        "nullable": nullable
    })

# Collecte des métadonnées des capteurs
cursor.execute("""
    SELECT sensor_id, name, zone_type, lat, lon, installed_at
    FROM public.sensors
    ORDER BY sensor_id
""")

columns = [col[0] for col in cursor.description]

sensors = [
    dict(zip(columns, row))
    for row in cursor.fetchall()
]

cursor.close()
conn.close()

metadata = {
    "source": {
        "type": "PostgreSQL",
        "database": "air_quality_phase4",
        "schema": "public"
    },
    "tables": catalog,
    "sensors": sensors
}

# Export des métadonnées
with open("catalog/metadata.json", "w", encoding="utf-8") as file:
    json.dump(metadata, file, indent=4,
              ensure_ascii=False, default=str)

print(f"Tables : {len(catalog)}")
print(f"Capteurs : {len(sensors)}")