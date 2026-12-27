"""
Évaluation de la Phase 1 (KAN-16) : qualité des données, détection d'anomalies, latence, débit, batch.

Compare les anomalies détectées par les règles (processed_measurements.is_anomaly, table anomalies)
avec les anomalies injectées par le simulateur (ground_truth_anomalies).

Usage :
    python streaming/evaluate_phase1.py              # affiche et écrit docs/resultats-phase1.md
"""
import os
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")
PG_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "air_quality"),
    "user": os.getenv("POSTGRES_USER", "aq_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "aq_password"),
}

LABELS = """
    WITH gt AS (
        SELECT DISTINCT ON (sensor_id, event_ts) sensor_id, event_ts, injected_type
        FROM ground_truth_anomalies WHERE injected_type <> 'capteur_silencieux'
    )
    SELECT p.is_anomaly, g.injected_type
    FROM processed_measurements p LEFT JOIN gt g USING (sensor_id, event_ts)
"""


def q(cur, sql, params=None):
    cur.execute(sql, params)
    return cur.fetchall()


def pct(a, b):
    return f"{100 * a / b:.1f} %" if b else "n/a"


def main():
    conn = psycopg2.connect(**PG_CONFIG)
    cur = conn.cursor()
    lines = [f"# Résultats de la Phase 1", "",
             f"Généré le {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC par `streaming/evaluate_phase1.py`.", ""]

    # --- Volume et qualité ---
    (raw,), = q(cur, "SELECT COUNT(*) FROM raw_measurements")
    (valid, invalid, first, last), = q(cur, """SELECT COUNT(*) FILTER (WHERE is_valid), COUNT(*) FILTER (WHERE NOT is_valid),
                                               MIN(event_ts), MAX(event_ts) FROM processed_measurements""")
    total = valid + invalid
    lines += ["## Volume et qualité des données", "",
              "| Indicateur | Valeur |", "|---|---|",
              f"| Messages reçus (`raw_measurements`) | {raw} |",
              f"| Mesures traitées | {total} |",
              f"| Mesures valides | {valid} ({pct(valid, total)}) |",
              f"| Mesures invalides | {invalid} ({pct(invalid, total)}) |",
              f"| Période couverte | {first:%Y-%m-%d %H:%M} → {last:%Y-%m-%d %H:%M} UTC |" if first else "| Période couverte | n/a |",
              ""]

    # --- Détection : niveau message ---
    rows = q(cur, LABELS)
    tp = sum(1 for a, t in rows if a and t)
    fp = sum(1 for a, t in rows if a and not t)
    fn = sum(1 for a, t in rows if not a and t)
    tn = sum(1 for a, t in rows if not a and not t)
    precision = tp / (tp + fp) if tp + fp else 0
    recall = tp / (tp + fn) if tp + fn else 0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0
    lines += ["## Détection d'anomalies (règles métier vs vérité terrain)", "",
              "Évaluation par message : un message est positif si le simulateur y a injecté une anomalie.", "",
              "| Indicateur | Valeur |", "|---|---|",
              f"| Vrais positifs | {tp} |", f"| Faux positifs | {fp} |",
              f"| Faux négatifs | {fn} |", f"| Vrais négatifs | {tn} |",
              f"| **Précision** | **{precision:.3f}** |", f"| **Rappel** | **{recall:.3f}** |",
              f"| **F1** | **{f1:.3f}** |", ""]

    # --- Rappel par type injecté ---
    by_type = {}
    for a, t in rows:
        if t:
            d = by_type.setdefault(t, [0, 0])
            d[0] += 1
            d[1] += 1 if a else 0
    (sil_inj,), = q(cur, "SELECT COUNT(*) FROM ground_truth_anomalies WHERE injected_type = 'capteur_silencieux'")
    (sil_det,), = q(cur, """
        SELECT COUNT(*) FROM ground_truth_anomalies g
        WHERE g.injected_type = 'capteur_silencieux' AND EXISTS (
            SELECT 1 FROM anomalies a WHERE a.sensor_id = g.sensor_id AND a.anomaly_type = 'capteur_silencieux'
              AND a.event_ts > g.event_ts AND a.event_ts <= g.event_ts + INTERVAL '4 hours')""")
    lines += ["### Rappel par type d'anomalie injectée", "",
              "| Type injecté | Injectées | Détectées | Rappel |", "|---|---|---|---|"]
    for t, (n, d) in sorted(by_type.items()):
        lines.append(f"| {t} | {n} | {d} | {pct(d, n)} |")
    lines += [f"| capteur_silencieux (épisodes) | {sil_inj} | {sil_det} | {pct(sil_det, sil_inj)} |", ""]

    # --- Anomalies détectées ---
    lines += ["### Anomalies détectées (table `anomalies`)", "",
              "| Catégorie | Type | Nombre |", "|---|---|---|"]
    for c, t, n in q(cur, "SELECT category, anomaly_type, COUNT(*) FROM anomalies GROUP BY 1, 2 ORDER BY 1, 3 DESC"):
        lines.append(f"| {c} | {t} | {n} |")
    lines.append("")

    # --- Latence et débit (consumer) ---
    (lat_avg, lat_p95, nwin), = q(cur, """
        SELECT SUM(avg_latency_ms * nb_messages) / NULLIF(SUM(nb_messages), 0), MAX(p95_latency_ms), COUNT(*)
        FROM pipeline_metrics WHERE pipeline = 'streaming_consumer' AND avg_latency_ms IS NOT NULL
          AND avg_latency_ms < 5000   -- fenêtres temps réel uniquement (hors rattrapage de l'historique)""")
    (thr,), = q(cur, """
        SELECT MAX(nb_messages / NULLIF(EXTRACT(EPOCH FROM (window_end - window_start)), 0))
        FROM pipeline_metrics WHERE pipeline = 'streaming_consumer'""")
    lines += ["## Performance du streaming", "",
              "| Indicateur | Valeur |", "|---|---|",
              f"| Latence moyenne capteur → PostgreSQL (temps réel) | {lat_avg:.0f} ms |" if lat_avg else "| Latence moyenne | n/a |",
              f"| Latence p95 (pire fenêtre d'une minute) | {lat_p95:.0f} ms |" if lat_p95 else "| Latence p95 | n/a |",
              f"| Débit maximal du consumer (rattrapage du backfill) | {thr:.0f} messages/s |" if thr else "| Débit maximal | n/a |",
              f"| Fenêtres temps réel utilisées pour la latence | {nwin} |", ""]

    # --- Batch quotidien ---
    (days, agg_rows, dur_avg, fails), = q(cur, """
        SELECT (SELECT COUNT(DISTINCT day) FROM daily_aggregates), (SELECT COUNT(*) FROM daily_aggregates),
               AVG(duration_ms), COUNT(*) FILTER (WHERE status <> 'success')
        FROM pipeline_metrics WHERE pipeline = 'daily_batch'""")
    lines += ["## Batch quotidien", "",
              "| Indicateur | Valeur |", "|---|---|",
              f"| Jours agrégés | {days} |", f"| Lignes dans `daily_aggregates` | {agg_rows} |",
              f"| Durée moyenne d'une exécution | {dur_avg:.1f} ms |" if dur_avg else "| Durée moyenne | n/a |",
              f"| Exécutions en échec | {fails} |", ""]

    report = "\n".join(lines)
    print(report)
    out = ROOT / "docs" / "resultats-phase1.md"
    out.write_text(report + "\n", encoding="utf-8")
    print(f"\n-> écrit dans {out}")
    conn.close()


if __name__ == "__main__":
    main()
