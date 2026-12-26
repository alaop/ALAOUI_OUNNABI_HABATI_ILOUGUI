# Phase 4 — LOT 08 : Tests et intégration

**Ticket Jira :** KAN-53
**Date :** 26/12/2026

## 1. Objectif

Intégrer les quatre modules de la plateforme AirQuality
dans un portail centralisé et vérifier leur fonctionnement.

## 2. Intégration des modules

| Module | Route |
|---|---|
| Portail principal | / |
| Data Catalog | /catalog/ |
| Air Quality Monitoring | /air-quality |
| ML Model Monitoring | /ml-monitoring |
| DataOps Monitoring | /dataops |

Chaque module dispose d'une interface indépendante
et d'un accès au portail principal.

## 3. Tests d'intégration

Les tests sont exécutés sur l'environnement local
avec PostgreSQL, MLflow et FastAPI.

| Composant | Tests réussis |
|---|---:|
| Portail et navigation | 2/2 |
| Data Catalog | 4/4 |
| Air Quality Monitoring | 3/3 |
| ML Model Monitoring | 2/2 |
| DataOps Monitoring | 2/2 |
| Validation API et OpenAPI | 2/2 |
| Total | 15/15 |

## 4. Résultats

- Tests exécutés : 15
- Tests réussis : 15
- Échecs : 0
- Erreurs : 0
- Taux de réussite : 100 %
- Temps d'exécution observé : 2,014 secondes

## 5. Limites

Les tests valident les pages, les API et leurs contrats
de données. Ils ne constituent pas des tests de charge
ni une validation complète de l'orchestration Airflow.

Aucun réentraînement du modèle ni changement
des pipelines existants n'est réalisé.

## 6. Conclusion

L'intégration des quatre modules est validée
par les 15 tests d'intégration exécutés.