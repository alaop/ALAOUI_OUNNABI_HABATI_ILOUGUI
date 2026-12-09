
import random
import json
import time
from datetime import datetime, timezone

# Configuration des capteurs
SENSORS = ["CAP_001", "CAP_002", "CAP_003"]

def generate_sensor_data(sensor_id):

    # Génération des mesures normales
    pm2_5 = round(random.uniform(5, 50), 2)
    pm10 = round(random.uniform(10, 80), 2)
    no2 = round(random.uniform(5, 60), 2)
    o3 = round(random.uniform(10, 100), 2)

    temperature = round(random.uniform(15, 35), 2)
    humidity = round(random.uniform(30, 85), 2)

    # Simulation occasionnelle d'une anomalie
    if random.random() < 0.10:
        pm2_5 = round(random.uniform(120, 200), 2)

    data = {
        "sensor_id": sensor_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "measurements": {
            "pm2_5": pm2_5,
            "pm10": pm10,
            "no2": no2,
            "o3": o3,
            "temperature": temperature,
            "humidity": humidity
        },
        "status": "active"
    }

    return data


def run_simulator():

    print("===================================")
    print("   AIR QUALITY IOT SIMULATOR")
    print("===================================")

    try:
        while True:

            for sensor in SENSORS:

                data = generate_sensor_data(sensor)

                print(json.dumps(data, indent=2))

                print("-" * 50)

            time.sleep(2)

    except KeyboardInterrupt:
        print("\nSimulator stopped successfully!")


if __name__ == "__main__":
    run_simulator()
