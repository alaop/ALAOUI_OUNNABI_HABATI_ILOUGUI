# DataMLOps – Phase 2 Delivery
## Livraison : Orchestration avec Apache Airflow

**Projet :** Détection des anomalies de la qualité de l'air  
**Phase :** 2 – Orchestration  
**Outil principal :** Apache Airflow 2.10.5

## 1. Objectif
Mettre en place l'orchestration du pipeline DataOps afin de coordonner la disponibilité de Kafka, la réception des données, leur traitement par lots, la validation des résultats et la génération d'un rapport.

## 2. Réalisations
- Configuration d'Apache Airflow avec Docker et Docker Compose.
- Préparation de l'image Airflow et installation des dépendances/providers nécessaires.
- Vérification des connexions vers Kafka et PostgreSQL depuis l'environnement Airflow.
- Développement du DAG `air_quality_daily_pipeline`.
- Ajout de capteurs personnalisés pour contrôler la disponibilité de Kafka et la fin du flux de données.
- Définition des dépendances entre les tâches et d'une planification quotidienne à 02:00 (`0 2 * * *`), avec `catchup=False`.

## 3. Structure du DAG
1. `kafka_availability_sensor` – attend que Kafka soit disponible.
2. `kafka_stream_completion_sensor` – surveille l'arrivée des données et détecte une période d'inactivité.
3. `process_batch` – lance le traitement d'un lot de mesures.
4. `validate_batch_results` – vérifie les résultats du traitement.
5. `report_results` – produit le rapport d'exécution.

## 4. Fichiers principaux
- `airflow/dags/air_quality_daily_pipeline.py`
- `airflow/dags/sensors/kafka_availability_sensor.py`
- `airflow/dags/sensors/kafka_stream_completion_sensor.py`
- `docker-compose.yml`
- `Dockerfile`

## 5. Technologies
- Apache Airflow 2.10.5
- Apache Kafka 4.1.0
- PostgreSQL
- Docker / Docker Compose
- Python

## 6. Vérifications effectuées
- Chargement et import du DAG dans Airflow.
- Vérification de la disponibilité des topics Kafka.
- Test de connexion PostgreSQL depuis le conteneur Airflow.
- Vérification des imports des composants Kafka/PostgreSQL.
- Une exécution manuelle antérieure du DAG a terminé avec succès.

## 7. Points restant à valider / améliorer
- Exécuter un test end-to-end avec la version finale du Batch Consumer et confirmer les insertions dans PostgreSQL ainsi que les publications Kafka.
- Finaliser et tester le Backfill.
- Compléter le monitoring, les retries et les alertes.
- Terminer les tests d'intégration et la revue de Pull Request.

## 8. Conclusion
La structure d'orchestration Airflow et ses principales tâches ont été mises en place. La livraison documente les éléments réalisés ainsi que les validations complémentaires encore nécessaires avant de considérer l'intégration complète comme finalisée.
