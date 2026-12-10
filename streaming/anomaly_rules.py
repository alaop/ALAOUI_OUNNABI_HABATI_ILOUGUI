"""
Règles métier de détection d'anomalies (Phase 1 - KAN-13).

Deux catégories (colonne `category` de la table `anomalies`) :
- pollution     : seuil_depasse, pic_soudain
- panne_capteur : valeur_impossible, valeur_manquante, incoherence_pm, capteur_bloque, capteur_silencieux

Les seuils de pollution s'inspirent des seuils horaires européens (NO2 : 200 µg/m³,
O3 : 180 µg/m³ seuil d'information) ; PM2.5 et PM10 n'ont pas de seuil horaire officiel,
on utilise 75 et 150 µg/m³ (3 fois les seuils journaliers européens / OMS).
"""
METRICS = ["pm2_5", "pm10", "no2", "o3", "temperature", "humidity"]

POLLUTION_THRESHOLDS = {"pm2_5": 75.0, "pm10": 150.0, "no2": 200.0, "o3": 180.0}
SPIKE_METRICS = ["pm2_5", "pm10", "no2"]
SPIKE_FACTOR = 3.0          # valeur > 3 x moyenne glissante 1h
SPIKE_MIN_SAMPLES = 5       # moyenne calculée sur au moins 5 mesures
STUCK_REPEAT = 3            # mêmes 6 valeurs reçues 3 fois de suite
SILENCE_MIN_SECONDS = 20    # silence minimal
SILENCE_FACTOR = 5          # ... et > 5 x l'intervalle habituel du capteur


class AnomalyDetector:
    """Garde un petit état par capteur (dernière mesure, intervalle habituel)."""

    def __init__(self):
        self.last = {}   # sensor_id -> (timestamp, valeurs, nb de répétitions)
        self.gap = {}    # sensor_id -> intervalle habituel entre deux mesures (s)

    def detect(self, sid, ts, values, errors, prev_means, n_window):
        """Retourne la liste des anomalies (dict) pour une mesure.

        prev_means / n_window : moyennes glissantes 1h et nombre de mesures AVANT la mesure courante.
        """
        found = []

        def add(category, anomaly_type, metric=None, value=None, threshold=None, severity="moyenne"):
            found.append({"sensor_id": sid, "event_ts": ts, "category": category,
                          "anomaly_type": anomaly_type, "metric": metric, "value": value,
                          "threshold": threshold, "severity": severity})

        # 1) Pannes signalées par la validation
        for err in errors:
            kind, _, metric = err.partition(":")
            if kind in ("hors_plage", "type_invalide"):
                add("panne_capteur", "valeur_impossible", metric, values.get(metric), None, "elevee")
            elif kind == "valeur_manquante":
                add("panne_capteur", "valeur_manquante", metric, None, None, "faible")
            elif kind == "incoherence_pm":
                add("panne_capteur", "incoherence_pm", "pm2_5", values.get("pm2_5"), values.get("pm10"))

        # 2) Capteur silencieux : trou anormal depuis la mesure précédente
        prev = self.last.get(sid)
        if prev:
            gap = (ts - prev[0]).total_seconds()
            usual = self.gap.get(sid)
            limit = max(SILENCE_MIN_SECONDS, SILENCE_FACTOR * usual) if usual else None
            if limit and gap > limit:
                add("panne_capteur", "capteur_silencieux", None, round(gap, 1), round(limit, 1))
            elif gap > 0:
                self.gap[sid] = gap if usual is None else 0.8 * usual + 0.2 * gap

        # 3) Capteur bloqué : exactement les mêmes valeurs plusieurs fois de suite
        key = tuple(values.get(k) for k in METRICS)
        repeat = prev[2] + 1 if prev and prev[1] == key else 1
        self.last[sid] = (ts, key, repeat)
        if repeat >= STUCK_REPEAT and all(v is not None for v in key):
            add("panne_capteur", "capteur_bloque", None, repeat, STUCK_REPEAT)

        # 4) Pollution (seulement si les valeurs sont physiquement possibles)
        if not any(e.startswith(("hors_plage", "type_invalide")) for e in errors):
            for metric, thr in POLLUTION_THRESHOLDS.items():
                v = values.get(metric)
                if v is not None and v > thr:
                    add("pollution", "seuil_depasse", metric, v, thr, "elevee" if v > 2 * thr else "moyenne")
            for metric in SPIKE_METRICS:
                v, avg = values.get(metric), prev_means.get(metric)
                if v is not None and avg and n_window >= SPIKE_MIN_SAMPLES and v > SPIKE_FACTOR * avg:
                    add("pollution", "pic_soudain", metric, v, round(SPIKE_FACTOR * avg, 2))

        return found
