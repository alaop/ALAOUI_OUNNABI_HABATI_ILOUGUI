# Intégration DataOps–MLOps

## Architecture et objectif

```mermaid
flowchart TD
 A[Kafka] --> B[PostgreSQL]
 B --> C[DAG DataOps]
 C --> D[DAG MLOps]
 D --> E[MLflow Tracking]
 E -. Promotion contrôlée .-> F[Model Registry]
 F --> G[FastAPI]
 G --> H[Phase 4]
 B --> H
```

Le DAG `air_quality_daily_pipeline` vérifie la complétude, agrège les mesures, valide les résultats, autorise puis déclenche le DAG `air_quality_ml_pipeline`. Ce dernier vérifie les données, extrait le jeu de données, le prépare, entraîne et évalue les modèles puis enregistre les expériences. Le mode intégré testé est `historical_replay`. La promotion reste manuelle.

## Contrat de déclenchement

Le module `airflow/dags/dataops_mlops_contract.py` vérifie les intervalles, la configuration PostgreSQL et la cohérence des offsets Kafka. L'empreinte de configuration exclut le mot de passe et ne prouve pas l'identité physique de la base. Le retard Kafka nul est une observation ponctuelle, non une garantie contre de nouveaux messages. Le déclenchement est désactivé par défaut.

## Résultats expérimentaux du 11 décembre 2026

| Indicateur | Résultat |
|---|---:|
| Mesures brutes et traitées | 19 687 chacune |
| Anomalies injectées de référence | 1 539 |
| Capteurs | 6 |
| Partitions Kafka | 3 |
| Retard Kafka observé | 0 |
| Agrégats quotidiens | 36 |
| Tâches DataOps | 5/5 |
| Tâches MLOps | 6/6 |
| DagRuns réussis | 2/2 |
| Runs MLflow FINISHED | 9/9 |
| Logged Models READY | 9/9 |
| Fichiers de modèles accessibles | 45 |
| Prédictions HTTP valides | 15/15 |
| Entrées invalides rejetées | 4/4 |
| Équivalence des probabilités et décisions | 15/15 |
| Erreur absolue maximale | 0 |

Les 19 687 mesures constituent l'historique disponible, non nécessairement le jeu d'entraînement sélectionné.

## Modèle sélectionné

Random Forest à six variables, `air_quality_anomaly_detector`, version 1, stage Production, seuil optimisé 0.28. La promotion automatique est désactivée.

| Métrique initiale | Validation | Test |
|---|---:|---:|
| F1-score | 0,6092 | 0,4411 |
| Précision | 1,0000 | 0,9355 |
| Rappel | 0,4380 | 0,2886 |
| Accuracy | 0,9758 | 0,9486 |
| ROC-AUC | 0,6630 | 0,6620 |

Le rappel faible limite la détection. Le stage Production désigne un modèle expérimental, non une certification de production réelle.

## API REST

`GET /health` : état du service, modèle chargé, version et seuil.

`POST /predict` : exemple de requête observée :

```json
{
  "pm2_5": 15.0,
  "pm10": 30.0,
  "no2": 20.0,
  "o3": 40.0,
  "temperature": 24.0,
  "humidity": 45.0
}
```

Réponse observée :

```json
{
  "prediction": 0,
  "label": "normal",
  "probability_anomaly": 0.03,
  "threshold": 0.28,
  "model_version": "1"
}
```

Les entrées invalides testées donnent HTTP 422. Le schéma est disponible via `/openapi.json`. L'API applique le seuil optimisé à `predict_proba`. Pour une probabilité de 0.34, la décision native 0 devient 1 avec ce seuil. Les quinze probabilités et décisions optimisées correspondent exactement aux réponses HTTP (tolérance 1e-10). Ce résultat ne mesure pas la généralisation.

## Environnement et limites

Python 3.12, Airflow 2.10.5, PostgreSQL 16, Kafka 3.9.1 et MLflow 3.18.0. La RAM de la VM a été portée de 6 à 8 Gio. MLflow a nécessité une limite de 2 Gio et a consommé près de 96 % de cette limite. Surveiller les ressources ; ces valeurs ne garantissent pas un dimensionnement universel.

Le scénario validé combine Scheduler et CLI Airflow, avec des conteneurs en réseau hôte. La configuration Compose complémentaire (`docker-compose.dataops.yml`, `Dockerfile.dataops`, `.env.example`) a été vérifiée statiquement, mais le démarrage simultané complet via Compose reste à démontrer. Le stockage MLflow doit contenir le modèle et ses artefacts avant le démarrage de l'API. La restauration du service MLflow historique hors Docker n'a pas été vérifiée. La planification quotidienne, le backfill et les notifications externes sont hors du périmètre de cette validation.

## Transmission à la phase 4

PostgreSQL : `raw_measurements`, `processed_measurements`, `daily_aggregates`, `ground_truth_anomalies`, `pipeline_metrics`, `sensors`. MLflow Tracking fournit les expériences ; le registre identifie le modèle retenu. FastAPI expose `/health`, `/predict` et `/openapi.json`. Les anomalies injectées sont distinctes des prédictions ; l'API ne garantit pas leur persistance automatique. Le catalogue et les tableaux de bord relèvent de la phase 4.

## Traçabilité

Les preuves expérimentales (journaux Airflow, contrôles Kafka/PostgreSQL, rapports MLflow, API et équivalence) restent hors Git avec les données volumineuses et les secrets. Le commit de base de l'essai ne représente pas à lui seul les modifications non encore commitées du worktree.
