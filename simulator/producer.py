"""
Simulateur de capteurs IoT de qualité de l'air (Phase 1 - KAN-10, KAN-11).

- Lit la liste des capteurs dans la table PostgreSQL `sensors`
- Envoie une mesure par capteur toutes les --interval secondes dans le topic Kafka `raw_data`
- Injecte des anomalies et les enregistre dans `ground_truth_anomalies` (labels pour le ML)

Usage :
    python simulator/producer.py --interval 2 --rate 0.03          # temps réel
    python simulator/producer.py --backfill-days 30 --step-minutes 5  # 30 jours d'historique
"""
import argparse
import json
import logging
import math
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
from confluent_kafka import Producer
from dotenv import load_dotenv

# ---------- Configuration ----------
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "raw_data"
PG_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "air_quality"),
    "user": os.getenv("POSTGRES_USER", "aq_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "aq_password"),
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("simulator")

# Niveaux moyens (µg/m³) par type de zone
PROFILES = {
    "industrielle":  {"pm2_5": 30, "pm10": 55, "no2": 45, "o3": 60},
    "trafic":        {"pm2_5": 22, "pm10": 40, "no2": 60, "o3": 50},
    "residentielle": {"pm2_5": 12, "pm10": 25, "no2": 20, "o3": 70},
}

ANOMALY_TYPES = [
    "pic_soudain",         # pollution : valeur multipliée par 4 à 8
    "valeur_impossible",   # panne : valeur négative ou humidité > 100 %
    "capteur_bloque",      # panne : mêmes valeurs répétées pendant plusieurs cycles
    "valeur_manquante",    # panne : une mesure à null
    "incoherence_pm",      # panne : PM2.5 > PM10 (physiquement impossible)
    "capteur_silencieux",  # panne : le capteur n'envoie plus rien pendant un moment
]


# ---------- Génération des mesures ----------
def traffic_factor(hour: float) -> float:
    """Pics de trafic vers 8h et 19h."""
    return 1 + 0.6 * math.exp(-((hour - 8) ** 2) / 4) + 0.6 * math.exp(-((hour - 19) ** 2) / 4)


def sun_factor(hour: float) -> float:
    """0 la nuit (3h), 1 l'après-midi (15h)."""
    return 0.5 + 0.5 * math.cos(2 * math.pi * (hour - 15) / 24)


def normal_measurement(zone_type: str, ts: datetime) -> dict:
    hour = ts.hour + ts.minute / 60
    p = PROFILES[zone_type]
    tf, sf = traffic_factor(hour), sun_factor(hour)

    pm2_5 = p["pm2_5"] * tf * random.gauss(1, 0.1)
    pm10 = max(pm2_5 * 1.3, p["pm10"] * tf * random.gauss(1, 0.1))
    no2 = p["no2"] * tf * random.gauss(1, 0.1)
    o3 = p["o3"] * (0.5 + sf) * random.gauss(1, 0.1)
    temperature = 14 + 10 * sf + random.gauss(0, 0.5)
    humidity = min(100, max(20, 85 - 30 * sf + random.gauss(0, 3)))

    return {
        "pm2_5": round(pm2_5, 1),
        "pm10": round(pm10, 1),
        "no2": round(no2, 1),
        "o3": round(o3, 1),
        "temperature": round(temperature, 1),
        "humidity": round(humidity, 1),
    }


def apply_anomaly(kind: str, m: dict, state: dict):
    """Modifie la mesure selon le type d'anomalie. Retourne (mesure ou None, métrique touchée)."""
    metric = None
    if kind == "pic_soudain":
        metric = random.choice(["pm2_5", "no2"])
        factor = random.uniform(4, 8)
        m[metric] = round(m[metric] * factor, 1)
        if metric == "pm2_5":
            m["pm10"] = round(m["pm10"] * factor, 1)
    elif kind == "valeur_impossible":
        metric = random.choice(["pm2_5", "humidity"])
        m[metric] = round(-random.uniform(1, 20), 1) if metric == "pm2_5" else round(random.uniform(110, 150), 1)
    elif kind == "capteur_bloque":
        state["stuck"] = random.randint(5, 15)
        state["stuck_values"] = dict(m)
    elif kind == "valeur_manquante":
        metric = random.choice(list(m))
        m[metric] = None
    elif kind == "incoherence_pm":
        metric = "pm2_5"
        m["pm2_5"] = round(m["pm10"] * random.uniform(1.2, 1.8), 1)
    elif kind == "capteur_silencieux":
        state["silent"] = random.randint(10, 30)
        return None, metric
    return m, metric


# ---------- PostgreSQL ----------
def connect_pg():
    conn = psycopg2.connect(**PG_CONFIG)
    conn.autocommit = True
    return conn


def load_sensors(conn) -> list:
    with conn.cursor() as cur:
        cur.execute("SELECT sensor_id, zone_type, lat, lon FROM sensors ORDER BY sensor_id")
        return [{"sensor_id": r[0], "zone_type": r[1], "lat": r[2], "lon": r[3]} for r in cur.fetchall()]


def save_ground_truth(conn, sensor_id: str, ts: datetime, kind: str, metric):
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO ground_truth_anomalies (sensor_id, event_ts, injected_type, metric) "
            "VALUES (%s, %s, %s, %s)",
            (sensor_id, ts, kind, metric),
        )


# ---------- Kafka ----------
def delivery_report(err, msg):
    if err is not None:
        log.error("Échec de livraison vers Kafka : %s", err)


# ---------- Un cycle de mesures ----------
def send(producer, sid, message):
    try:
        producer.produce(TOPIC, key=sid, value=json.dumps(message), callback=delivery_report)
    except BufferError:                  # file d'envoi pleine (backfill) : on vide puis on réessaie
        producer.poll(1)
        producer.produce(TOPIC, key=sid, value=json.dumps(message), callback=delivery_report)


def simulate_cycle(sensors, state, ts, rate, conn, producer):
    """Génère une mesure par capteur pour l'instant ts. Retourne (nb messages envoyés, anomalies injectées)."""
    sent, events = 0, []
    for s in sensors:
        sid, st = s["sensor_id"], state[s["sensor_id"]]

        if st["silent"] > 0:          # capteur en panne silencieuse
            st["silent"] -= 1
            continue

        m = normal_measurement(s["zone_type"], ts)
        kind = metric = None

        if st["stuck"] > 0:           # capteur bloqué : on répète les mêmes valeurs
            m = dict(st["stuck_values"])
            st["stuck"] -= 1
            kind = "capteur_bloque"
        elif random.random() < rate:
            kind = random.choice(ANOMALY_TYPES)
            m, metric = apply_anomaly(kind, m, st)

        if kind:
            save_ground_truth(conn, sid, ts, kind, metric)
            events.append(f"{kind}({sid})")

        if m is None:                 # début de silence : rien à envoyer
            continue

        send(producer, sid, {
            "sensor_id": sid,
            "timestamp": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "location": {"lat": s["lat"], "lon": s["lon"]},
            "measurements": m,
            "status": "active",
        })
        sent += 1
    return sent, events


def now_ms() -> datetime:
    """Heure UTC arrondie à la milliseconde (même valeur dans le message et dans la vérité terrain)."""
    now = datetime.now(timezone.utc)
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


# ---------- Boucle principale ----------
def main():
    parser = argparse.ArgumentParser(description="Simulateur de capteurs IoT")
    parser.add_argument("--interval", type=float, default=2.0, help="secondes entre deux cycles")
    parser.add_argument("--rate", type=float, default=0.03, help="probabilité d'anomalie par mesure")
    parser.add_argument("--duration", type=int, default=0, help="durée en secondes (0 = infini)")
    parser.add_argument("--backfill-days", type=int, default=0,
                        help="génère N jours d'historique (timestamps passés) puis s'arrête")
    parser.add_argument("--step-minutes", type=float, default=5.0,
                        help="pas entre deux mesures en mode backfill")
    args = parser.parse_args()

    conn = connect_pg()
    sensors = load_sensors(conn)
    if not sensors:
        raise SystemExit("Aucun capteur dans la table sensors.")

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "client.id": "iot-simulator",
                         "linger.ms": 50, "queue.buffering.max.messages": 200000})
    state = {s["sensor_id"]: {"stuck": 0, "stuck_values": None, "silent": 0} for s in sensors}
    total = 0

    try:
        if args.backfill_days > 0:
            # ----- Mode historique (KAN-11) -----
            end = now_ms()
            step = timedelta(minutes=args.step_minutes)
            ts = end - timedelta(days=args.backfill_days)
            nb_cycles = int((end - ts) / step)
            log.info("Backfill : %d jours, une mesure toutes les %.0f min (%d cycles x %d capteurs)",
                     args.backfill_days, args.step_minutes, nb_cycles, len(sensors))
            cycle, nb_anomalies, current_day = 0, 0, None
            while ts < end:
                sent, events = simulate_cycle(sensors, state, ts, args.rate, conn, producer)
                total += sent
                nb_anomalies += len(events)
                cycle += 1
                producer.poll(0)
                if ts.date() != current_day:
                    current_day = ts.date()
                    log.info("Backfill %s : %d messages envoyés, %d anomalies injectées", current_day, total, nb_anomalies)
                ts += step
            log.info("Backfill terminé : %d messages, %d anomalies injectées", total, nb_anomalies)
        else:
            # ----- Mode temps réel -----
            log.info("Simulateur démarré : %d capteurs, intervalle %.1fs, taux d'anomalie %.0f%%",
                     len(sensors), args.interval, args.rate * 100)
            start, cycle = time.time(), 0
            while args.duration == 0 or time.time() - start < args.duration:
                cycle += 1
                sent, events = simulate_cycle(sensors, state, now_ms(), args.rate, conn, producer)
                total += sent
                producer.poll(0)
                log.info("Cycle %d : %d messages envoyés%s", cycle, total,
                         f" | anomalies : {', '.join(events)}" if events else "")
                time.sleep(args.interval)

    except KeyboardInterrupt:
        log.info("Arrêt demandé (Ctrl+C)")
    finally:
        producer.flush(30)
        conn.close()
        log.info("Simulateur arrêté. Total : %d messages.", total)


if __name__ == "__main__":
    main()
