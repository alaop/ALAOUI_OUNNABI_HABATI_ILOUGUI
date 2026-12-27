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

## Phase 2 — Orchestration DataOps avec Apache Airflow
**Responsable : M'HAMMED ALAOUI**
La phase 2 coordonne le traitement quotidien des mesures et la validation des résultats. Les contributions initiales comprennent les capteurs Kafka, le traitement par lots et la configuration Airflow.

La version intégrée conserve le consumer Phase 1 comme référence et utilise PostgreSQL pour vérifier la correspondance des mesures brutes et traitées avant agrégation. Le DAG quotidien est planifié à 02:00 UTC, sans rattrapage automatique. Un DAG distinct permet le backfill explicite. Le déclenchement MLOps reste désactivé par défaut et les alertes Slack sont optionnelles.

- [Livraison historique de la Phase 2](docs/PHASE2_DELIVERY.md)
- [Planification, backfill et alertes](docs/planification-backfill-alertes.md)
- [Intégration DataOps–MLOps](docs/integration-dataops-mlops.md)

Le document historique décrit la configuration initiale, non la configuration intégrée de référence. La livraison réelle des alertes Slack et le démarrage simultané via Compose restent à vérifier.



## Phase 3 — Machine Learning et MLOps

**Responsable : Mohamed HABATI**

Cette phase détecte les anomalies de la qualité de l'air à partir des mesures traitées par DataOps.

### Fonctionnalités réalisées

| Composant | Fonctionnalité |
|---|---|
| Extraction | Récupération des données PostgreSQL |
| Préparation | Nettoyage, sélection des variables et séparation des jeux de données |
| Entraînement | Comparaison de neuf configurations expérimentales |
| Évaluation | Analyse des performances et optimisation du seuil |
| MLflow Tracking | Traçabilité des expériences et artefacts |
| Model Registry | Versionnement du modèle Production |
| FastAPI | API de prédiction |
| Apache Airflow | Orchestration et intégration contrôlée DataOps–MLOps |

### Architecture fonctionnelle

```text
PostgreSQL → Extraction et préparation
           → Entraînement et évaluation
           → MLflow Tracking / Model Registry
           → Production V1 → FastAPI → Monitoring (Phase 4)
```

### Modèle retenu

| Indicateur | Résultat |
|---|---:|
| Algorithme | Random Forest |
| Variables d'entrée | 6 |
| Version | Production V1 |
| Seuil de décision | 0.28 |
| Mesures du dataset principal | 19 053 |
| Mesures historiques disponibles | 19 687 |
| Accuracy — Test | 94,86 % |
| Precision — Test | 93,55 % |
| Recall — Test | 28,86 % |
| F1-score — Test | 44,11 % |
| ROC-AUC — Test | 66,20 % |

Les variables sont PM2.5, PM10, NO2, O3, la température et l'humidité.
La précision élevée indique une faible proportion de fausses alertes parmi les prédictions positives. Le rappel limité indique que le modèle ne détecte qu'une partie des anomalies réelles du jeu de test.

### Validation technique

| Contrôle | Résultat |
|---|---:|
| Tests distincts cumulés ML/MLOps et intégration | 1 128 |
| Tâches du pipeline ML | 6/6 |
| Tâches de l'intégration DataOps–MLOps | 11/11 |
| Runs MLflow expérimentaux validés | 9/9 |
| Prédictions HTTP valides | 15/15 |
| Requêtes invalides rejetées | 4/4 |
| Équivalence des décisions au seuil optimisé | 15/15 |

Les 1 128 tests constituent un bilan cumulé, et non une exécution unique après fusion finale.

### Documentation technique

- [Architecture ML et MLOps](docs/architecture-mlops.md)
- [Contrat de données ML](docs/contrat-donnees-ml.md)
- [Extraction PostgreSQL](docs/extraction-postgresql-ml.md)
- [Préparation du dataset](docs/preparation-dataset-ml.md)
- [Entraînement des modèles](docs/entrainement-modeles-ml.md)
- [Évaluation des modèles](docs/evaluation-modeles-ml.md)
- [MLflow Tracking](docs/mlflow-tracking.md)
- [MLflow Model Registry](docs/mlflow-registry.md)
- [Déploiement FastAPI](docs/fastapi-deployment.md)
- [Orchestration MLOps](docs/orchestration-mlops.md)
- [Intégration DataOps–MLOps](docs/integration-dataops-mlops.md)

### Livraison et limites

La livraison `v0.3.0-mlops` fournit les ressources de restauration des données historiques et du modèle existant. La restauration PostgreSQL et MLflow et le chargement de Production V1 ont été vérifiés sans réentraînement.

Les données sont simulées et le rappel reste limité. Aucun entraînement ni promotion automatique en production. Le démarrage simultané de tous les services via Docker Compose reste à valider. Les résultats ne constituent pas une validation en conditions réelles de production.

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

