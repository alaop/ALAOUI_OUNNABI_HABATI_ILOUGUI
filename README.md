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

