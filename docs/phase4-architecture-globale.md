# Phase 4 — Architecture globale de la plateforme AirQuality

**LOT 09 — KAN-54**

## 1. Vue d'ensemble

Cette architecture synthétise les quatre phases du projet DataMLOps et les interfaces intégrées lors de la Phase 4. Elle complète l'[architecture MLOps initiale](architecture-mlops.md) et la [documentation de l'intégration DataOps–MLOps](integration-dataops-mlops.md), sans les remplacer.

![Architecture globale : ingestion Kafka, traitements DataOps, pipeline ML et portail Phase 4](figures/architecture-globale.png)

*Figure 1 — Architecture fonctionnelle globale. Les flèches continues représentent les flux de données ou les accès aux services ; les flèches en tirets représentent l'orchestration ; la flèche pointillée représente la livraison figée de la Phase 3.*

## 2. Responsabilités des quatre phases

| Phase | Composants | Rôle |
|---|---|---|
| 1 — Ingestion et ETL streaming | Simulateur IoT, Kafka, consumer, PostgreSQL | Produire les mesures synthétiques, les valider, détecter les anomalies selon les règles du pipeline et enregistrer les données et métriques. |
| 2 — DataOps | Airflow, agrégation quotidienne, PostgreSQL | Orchestrer les traitements, vérifier la disponibilité des données et enregistrer les agrégats et métriques Batch. |
| 3 — MLOps | Extraction, préparation, Scikit-learn, Airflow, MLflow, FastAPI | Entraîner et évaluer les modèles sur une campagne étiquetée, suivre les expériences, enregistrer le modèle retenu et exposer le service de prédiction. |
| 4 — Catalogue et Monitoring | Collecteurs Python, JSON, FastAPI, portail et dashboards | Documenter les ressources, consulter les données et métriques existantes et surveiller leur évolution. |

Le déclenchement du DAG MLOps par le DAG DataOps est conditionné par le contrat de déclenchement ; il est désactivé par défaut. La promotion d'un modèle dans le registre reste contrôlée.

## 3. Sources réellement utilisées en Phase 4

| Source | Nature | Modules consommateurs |
|---|---|---|
| PostgreSQL `air_quality` | Base opérationnelle alimentée par le streaming | Air Quality, ML Monitoring (mesures récentes), DataOps (source opérationnelle). |
| PostgreSQL `air_quality_phase4` | Copie historique restaurée de la livraison Phase 3 | Data Catalog (collecte), DataOps (source historique). |
| MLflow restauré, port 15001 | Runs historiques, métriques d'évaluation, artefacts et registre | ML Monitoring (version enregistrée et résultats de validation/test). |
| `dataset-main.csv` | Dataset de la livraison ; sous-ensemble Train de 13 386 lignes utilisé pour la référence de dérive | ML Monitoring (comparaison des distributions sur les six variables). |
| `metadata.json`, `lineage.json`, `quality.json` | Instantanés générés par les collecteurs | Data Catalog. |

Les ressources historiques sont conservées hors du dépôt Git. Les lectures du portail ne modifient ni les bases, ni les modèles enregistrés. Les collecteurs génèrent uniquement les instantanés JSON locaux.

## 4. Deux services FastAPI distincts

| Service | Responsabilité |
|---|---|
| API de prédiction de Phase 3 | Chargement du modèle approuvé et prédictions via `/predict` ; état du service via `/health`. |
| API du portail de Phase 4 | Service web sur le port 8502, pages des quatre modules, consultation des données, métriques historiques, calcul de dérive et documentation OpenAPI. |

Le portail de Phase 4 ne déclenche pas d'inférence via l'API de prédiction. Il exploite les résultats d'évaluation enregistrés dans MLflow et les mesures disponibles dans PostgreSQL. La supervision DataOps repose sur les métriques et heartbeats enregistrés ; elle ne consulte pas directement les DagRuns Airflow.

## 5. Intégration finale

Le portail centralisé donne accès aux modules Data Catalog, Air Quality Monitoring, ML Model Monitoring et DataOps Monitoring. Chaque module est indépendant et dispose d'un lien de retour vers le portail.

La configuration locale validée utilise PostgreSQL 16 et Kafka 3.9.1, MLflow 3.18.0 sur le port 15001 et le serveur du portail sur le port 8502. Le test d'intégration du 26/12/2026 a validé 15/15 tests sur ces interfaces. Le schéma représente l'ensemble fonctionnel du projet ; il ne signifie pas que tous les services Airflow et de prédiction ont été exécutés simultanément dans cette validation.

Voir le [guide d'installation et d'utilisation](phase4-guide-utilisation.md) et le [rapport des tests d'intégration](phase4-tests-integration.md).
