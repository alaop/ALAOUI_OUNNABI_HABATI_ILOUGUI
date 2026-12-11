# ALAOUI_OUNNABI_HABATI_ILOUGUI
Project de détection de qualité de l'air

## Documentation

| Phase | Document |
|---|---|
| Contrat de données (topics Kafka, tables, requêtes Airflow) | [docs/contrat-donnees.md](docs/contrat-donnees.md) |
| Phase 1 — Ingestion et ETL streaming | [docs/phase1-ingestion.md](docs/phase1-ingestion.md) |

### Démarrage rapide (Phase 1)

```powershell
Copy-Item .env.example .env
docker compose up -d
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r streaming\requirements.txt
.\.venv\Scripts\python.exe streaming\consumer.py          # terminal 1
.\.venv\Scripts\python.exe simulator\producer.py           # terminal 2
```


## Intégration DataOps–MLOps

Voir [la documentation technique](docs/integration-dataops-mlops.md) pour les interfaces de la phase 4, les résultats et les limites. Deux DagRuns, onze tâches, neuf runs MLflow et quinze prédictions HTTP ont été validés. Le modèle Production V1 utilise le seuil 0.28.

La validation a utilisé une VM de 8 Gio et MLflow avec une limite de 2 Gio presque saturée. Le scénario combine Scheduler et CLI Airflow en réseau hôte ; le démarrage complet via Compose reste à vérifier. Le déclenchement MLOps reste désactivé par défaut. Ne pas versionner les secrets ni les artefacts volumineux.
