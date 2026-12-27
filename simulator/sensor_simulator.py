"""Simulation complementaire des capteurs de qualite de l'air."""

from datetime import datetime, timezone
import random


SENSOR_IDS = tuple(
    f"CAP_{index:03d}"
    for index in range(1, 7)
)


class SensorSimulator:
    """Produit des mesures synthetiques sans etiquettes ML."""

    def __init__(self, seed=None):
        self.random = random.Random(seed)

    def generate(self, sensor_id):
        if sensor_id not in SENSOR_IDS:
            raise ValueError("Capteur inconnu.")

        pm2_5 = round(
            self.random.uniform(5, 60),
            2,
        )

        pm10 = round(
            pm2_5 + self.random.uniform(5, 40),
            2,
        )

        return {
            "sensor_id": sensor_id,
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat(),
            "measurements": {
                "pm2_5": pm2_5,
                "pm10": pm10,
                "no2": round(
                self.random.uniform(5, 80), 2
            ),
                "o3": round(
                self.random.uniform(10, 100), 2
            ),
                "temperature": round(
                self.random.uniform(12, 38), 2
            ),
                "humidity": round(
                self.random.uniform(20, 90), 2
            ),
            },
            "status": "active",
        }
