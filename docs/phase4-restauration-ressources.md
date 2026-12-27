# Phase 4 — LOT 02 : Restauration et validation des ressources

**Ticket Jira :** KAN-47  
**Date :** 22/12/2026  
**Branche :** feature/KAN-47-phase4-restore-resources

## 1. Objectif

Réutiliser les ressources fournies à la fin de la Phase 3 sans réentraîner les modèles ni modifier les données originales.

## 2. Récupération des ressources

- Téléchargement de la release v0.3.0-mlops.
- Vérification de l'intégrité avec SHA256SUMS.txt.
- Extraction de l'archive.
- Validation des fichiers internes avec MANIFEST.sha256.
- Conservation des ressources en dehors du dépôt Git.

## 3. Restauration PostgreSQL

Création d'une base de données indépendante : air_quality_phase4.

Restauration du fichier air_quality.dump avec pg_restore.

### Résultats de validation

| Table | Nombre de lignes |
|---|---:|
| raw_measurements | 19687 |
| processed_measurements | 19687 |
| ground_truth_anomalies | 1539 |
| daily_aggregates | 36 |
| sensors | 6 |
| pipeline_metrics | 3 |

Les résultats correspondent aux données fournies dans la livraison de la Phase 3.

## 4. Restauration MLflow

- Installation des dépendances depuis requirements-lock-hashed.txt.
- Utilisation d'une copie locale de mlflow.db et des artefacts.
- Démarrage de MLflow 3.18.0 sur le port 15001.
- Vérification de la disponibilité des expériences.

### Résultats de validation

- Nombre total de runs : 38.
- Runs terminés : 37.
- Run historique non terminé : 1.
- Modèle enregistré : air_quality_anomaly_detector.
- Version : 1.
- Algorithme sélectionné : Random Forest.
- Chargement du modèle via MLflow : réussi.

## 5. Respect des contraintes

- Aucun réentraînement des modèles.
- Aucune modification des données originales.
- Aucun fichier de données, artefact MLflow ou identifiant confidentiel ajouté à Git.
- Ressources restaurées et validées pour les prochains lots.