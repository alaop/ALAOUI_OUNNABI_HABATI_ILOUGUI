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

## Phase 2 —



## Phase 3 —


## Phase 4 — Catalogue et Monitoring

La phase 4 propose un portail web centralisé pour
la consultation, la visualisation et la surveillance
des données et des modèles de Machine Learning.

### Modules disponibles

| Module | Fonctionnalités |
|---|---|
| Data Catalog | Métadonnées, Data Lineage et Data Quality |
| Air Quality Monitoring | Mesures en temps réel, capteurs et anomalies |
| ML Model Monitoring | Performances, Model Registry et Data Drift |
| DataOps Monitoring | Métriques Streaming, Batch et activité des consumers |

### Accès à la plateforme

Une fois les services nécessaires démarrés :

- Portail : http://127.0.0.1:8502/
- Data Catalog : http://127.0.0.1:8502/catalog/
- Air Quality : http://127.0.0.1:8502/air-quality
- ML Monitoring : http://127.0.0.1:8502/ml-monitoring
- DataOps : http://127.0.0.1:8502/dataops
- API Swagger : http://127.0.0.1:8502/docs

### Documentation technique

- [Configuration de l'environnement](docs/phase4-environnement.md)
- [Restauration des ressources](docs/phase4-restauration-ressources.md)
- [Data Catalog](docs/phase4-data-catalog.md)
- [Data Lineage et Data Quality](docs/phase4-lineage-quality.md)
- [Air Quality Monitoring](docs/phase4-air-quality-monitoring.md)
- [ML Model Monitoring](docs/phase4-ml-model-monitoring.md)
- [DataOps Monitoring](docs/phase4-dataops-monitoring.md)
- [Tests et intégration](docs/phase4-tests-integration.md)
- [Guide d'installation et d'utilisation de la Phase 4](docs/phase4-guide-utilisation.md)

- [Architecture globale de la plateforme](docs/phase4-architecture-globale.md)

### Bilan final de la Phase 4

| Indicateur | Résultat |
|---|---:|
| Modules intégrés | 4 |
| Capteurs référencés | 6 |
| Mesures historiques restaurées | 19 687 |
| Complétude globale des six mesures | 99,90 % |
| Runs MLflow restaurés | 38 |
| Variables surveillées pour le Data Drift | 6 |
| Tentatives Batch historiques réussies | 3/3 |
| Tests d'intégration réussis | 15/15 |

La phase 4 fournit un portail centralisé permettant
de consulter le catalogue de données, de surveiller
la qualité de l'air, les performances des modèles ML
et les métriques DataOps.

Les données historiques et les modèles existants
sont réutilisés sans réentraînement.

La validation porte sur l'intégration locale des
interfaces et des API. Les mesures simulées et les
résultats expérimentaux ne constituent pas une
validation en conditions réelles de production.

