# Phase 1 — Ingestion et ETL streaming

Responsable : El Mehdi Ounnabi · Tickets Jira : KAN-5 (KAN-7 à KAN-16)

## Architecture

```
simulator/producer.py ──► Kafka [raw_data] ──► streaming/consumer.py ──► Kafka [processed_data]
        │                                          │       │         └──► Kafka [anomalies]
        ▼                                          │       └─ anomaly_rules.py (règles métier)
ground_truth_anomalies                             ▼
                                   PostgreSQL : raw_measurements, processed_measurements,
                                                anomalies, stream_progress, pipeline_metrics
                                                           │
                                   streaming/daily_batch.py ▼
                                                daily_aggregates
```

| Composant | Rôle |
|---|---|
| `docker-compose.yml` | Kafka 3.9 (mode KRaft, sans Zookeeper), Kafka UI, PostgreSQL 16 |
| `sql/01_schema.sql`, `sql/02_seed_sensors.sql` | 8 tables + 6 capteurs (région d'Agadir), créés au premier démarrage |
| `simulator/producer.py` | Capteurs IoT simulés : temps réel ou historique (`--backfill-days`), injection d'anomalies |
| `streaming/consumer.py` | Validation, moyennes glissantes 1h, détection d'anomalies, écriture PostgreSQL, publication Kafka |
| `streaming/anomaly_rules.py` | Règles métier de détection |
| `streaming/daily_batch.py` | Agrégation journalière idempotente |
| `streaming/evaluate_phase1.py` | Évaluation : qualité, précision/rappel, latence, débit |
| `docs/contrat-donnees.md` | Contrat avec les autres phases (topics, tables, requêtes Airflow) |

## Installation

Prérequis : Docker Desktop (WSL2, 4 Go de RAM minimum alloués), Python 3.10+, Git.

```powershell
git clone https://github.com/alaop/ALAOUI_OUNNABI_HABATI_ILOUGUI.git
cd ALAOUI_OUNNABI_HABATI_ILOUGUI
Copy-Item .env.example .env
docker compose up -d                      # Kafka, Kafka UI (http://localhost:8085), PostgreSQL
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r streaming\requirements.txt
```

> La base est initialisée par les scripts de `sql/` **uniquement au premier démarrage** du volume.
> Pour repartir de zéro : `docker compose down -v` puis `docker compose up -d`.

## Utilisation

| Action | Commande |
|---|---|
| Consumer (à laisser tourner) | `.\.venv\Scripts\python.exe streaming\consumer.py` |
| Simulateur temps réel | `.\.venv\Scripts\python.exe simulator\producer.py --interval 2 --rate 0.05` |
| Historique de 30 jours | `.\.venv\Scripts\python.exe simulator\producer.py --backfill-days 30 --step-minutes 5` |
| Batch d'une journée | `.\.venv\Scripts\python.exe streaming\daily_batch.py --date 2026-12-10` |
| Batch sur une période | `.\.venv\Scripts\python.exe streaming\daily_batch.py --start 2026-11-10 --end 2026-12-10` |
| Évaluation | `.\.venv\Scripts\python.exe streaming\evaluate_phase1.py` |
| Test rapide (2 min) | `powershell -ExecutionPolicy Bypass -File scripts\test_phase1.ps1` |
| Exécution complète + évaluation | `powershell -ExecutionPolicy Bypass -File scripts\run_phase1_complet.ps1 -Reset` |

Kafka : `localhost:9092` depuis le PC, `kafka:29092` depuis un conteneur.

## Choix techniques

- **Kafka en mode KRaft, un seul broker** : suffisant en local, sans Zookeeper, heap limitée à 512 Mo (PC de 8 Go).
  3 partitions par topic, clé = `sensor_id` pour garder l'ordre des mesures de chaque capteur.
- **Consumer Python (`confluent-kafka`) plutôt que Spark** : Spark Structured Streaming demande 2 à 4 Go de RAM
  supplémentaires ; le volume (quelques messages/s par capteur) ne le justifie pas.
- **Garantie « at-least-once »** : l'offset Kafka est validé seulement après la transaction PostgreSQL.
  En cas de relecture, la clé primaire `(sensor_id, event_ts)` évite les doublons dans `processed_measurements`.
- **Traitement par lots** (jusqu'à 500 messages, une transaction par lot) : bon compromis latence/débit.
- **Mesures invalides conservées** (`is_valid = false` + liste des erreurs) pour les métriques de qualité.
- **Vérité terrain séparée** : le simulateur enregistre les anomalies injectées dans `ground_truth_anomalies`
  (jamais dans le message Kafka), ce qui permet d'évaluer les règles et sert de labels pour le ML (Phase 3).
- **Batch idempotent** (`ON CONFLICT DO UPDATE`) : réexécutable par le DAG de backfill Airflow.

## Validation des messages

Champs obligatoires et types, capteur connu, timestamp valide et non futur, plages physiques
(PM, NO2, O3 : 0–1000 µg/m³ ; température : −40–60 °C ; humidité : 0–100 %), cohérence PM2.5 ≤ PM10.

## Règles d'anomalies

| Catégorie | Type | Règle |
|---|---|---|
| pollution | `seuil_depasse` | PM2.5 > 75, PM10 > 150, NO2 > 200, O3 > 180 µg/m³ (sévérité élevée au-delà de 2× le seuil) |
| pollution | `pic_soudain` | PM2.5, PM10 ou NO2 > 3 × moyenne glissante 1h (au moins 5 mesures) |
| panne_capteur | `valeur_impossible` | valeur hors plage physique ou de type invalide |
| panne_capteur | `valeur_manquante` | mesure absente (`null`) |
| panne_capteur | `incoherence_pm` | PM2.5 > PM10 |
| panne_capteur | `capteur_bloque` | les 6 mêmes valeurs reçues 3 fois de suite |
| panne_capteur | `capteur_silencieux` | intervalle depuis la mesure précédente > max(20 s, 5 × intervalle habituel) |

Seuils inspirés des seuils horaires européens (NO2 200 µg/m³, information O3 180 µg/m³) ;
pas de seuil horaire officiel pour les particules, on prend 3 × les seuils journaliers.

## Résultats

Voir [`resultats-phase1.md`](resultats-phase1.md), généré par `streaming/evaluate_phase1.py`.

## Limites et améliorations possibles

- Un seul broker Kafka (pas de réplication) : en production, 3 brokers et `replication.factor = 3`.
- Kafka sans volume persistant dans `docker-compose.yml` : les messages non consommés sont perdus après `docker compose down`.
- État du détecteur (dernière mesure, intervalle habituel) en mémoire : perdu au redémarrage du consumer.
- Seuils fixes : un modèle ML (Phase 3) peut détecter des anomalies plus subtiles (dérive lente d'un capteur).
- Passage à Spark Structured Streaming si le nombre de capteurs augmente fortement (fenêtres et watermarks natifs).
