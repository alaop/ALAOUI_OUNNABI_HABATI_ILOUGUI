# Machine Learning et MLOps

## 1. Présentation

Ce composant s'inscrit dans le projet intégrateur DataMLOps
consacré à la surveillance de la qualité de l'air et à la
détection d'anomalies.

Il couvre la préparation des données, l'expérimentation
de modèles Machine Learning, le suivi des expériences,
le versionnement des modèles et leur exposition via
une API de prédiction.

L'intégration avec Apache Airflow sera réalisée au cours
des prochaines étapes.

## 2. Prérequis techniques

Environnement de référence validé :

- Ubuntu 24.04 LTS, architecture x86_64.
- Python 3.12.3.
- Git.
- Docker et Docker Compose.
- PostgreSQL 16.

Apache Airflow disposera d'un environnement dédié
afin de limiter les conflits de dépendances.

## 3. Organisation des dépendances

| Fichier | Description |
|---|---|
| requirements.txt | 13 dépendances directes |
| requirements-lock.txt | 98 dépendances avec versions exactes |
| requirements-lock-hashed.txt | 98 dépendances avec empreintes SHA256 |

Le fichier avec empreintes SHA256 constitue la référence
pour reproduire l'environnement validé.

Les empreintes correspondent aux distributions sélectionnées
pour Linux x86_64 et Python 3.12.

Une autre plateforme peut nécessiter une nouvelle résolution
et une nouvelle validation des dépendances.

## 4. Installation

Depuis la racine du dépôt Git, dans un environnement neuf :

    python3.12 -m venv .venv
    source .venv/bin/activate
    python -m pip install --only-binary=:all: --require-hashes -r ml/requirements-lock-hashed.txt
    python -m pip check

Si le module venv est absent sous Ubuntu :

    sudo apt install python3.12-venv

## 5. Principales technologies

| Technologie | Version |
|---|---|
| Python | 3.12.3 |
| NumPy | 2.5.5 |
| Pandas | 2.2.3 |
| Scikit-learn | 1.6.1 |
| MLflow | 3.18.0 |
| FastAPI | 0.165.2 |
| Uvicorn | 0.34.2 |
| Pydantic | 2.11.4 |
| SQLAlchemy | 2.0.40 |
| Psycopg2-binary | 2.9.10 |
| PyArrow | 26.0.1 |
| Skops | 0.16.0 |
| Matplotlib | 3.10.1 |
| Pytest | 9.2.0 |
| HTTPX | 0.28.1 |
| Python-dotenv | 1.2.4 |

## 6. Configuration locale

Le fichier .env.example partagé définit les variables
PostgreSQL communes au projet.

Si le fichier .env local n'existe pas :

    umask 077
    cp -n .env.example .env
    chmod 600 .env

Configurer ensuite les variables suivantes :

| Variable | Valeur locale indicative |
|---|---|
| POSTGRES_USER | Selon la configuration commune |
| POSTGRES_PASSWORD | Secret local |
| POSTGRES_DB | Selon la configuration commune |
| POSTGRES_HOST | 127.0.0.1 |
| POSTGRES_PORT | 5432 |
| MLFLOW_TRACKING_URI | http://127.0.0.1:5000 |
| MLFLOW_REGISTRY_URI | http://127.0.0.1:5000 |
| API_HOST | 127.0.0.1 |
| API_PORT | 8000 |

Remplacer tout mot de passe d'exemple par un secret local
approprié avant l'initialisation de PostgreSQL.

Les identifiants doivent correspondre à ceux utilisés
lors de l'initialisation de la base de données.

Les adresses indiquées concernent une exécution depuis
la machine hôte. Une exécution dans Docker nécessitera
des adresses adaptées au réseau des conteneurs.

Le fichier .env ne doit jamais être versionné.

## 7. Vérification de l'environnement

    source .venv/bin/activate
    python --version
    python -m pip check
    docker compose --env-file .env config --quiet

Ces commandes vérifient les dépendances et la configuration
Docker Compose, mais pas la disponibilité effective
des services PostgreSQL et MLflow.

## 8. Bilan de validation technique

Date de validation : 7 décembre 2026.

| Domaine | Contrôles réussis |
|---|---:|
| Imports et compatibilité | 30/30 |
| Machine Learning | 11/11 |
| MLflow Tracking | 7/7 |
| MLflow Model Registry | 6/6 |
| FastAPI | 14/14 |
| Total | 68/68 |

L'environnement définitif a été recréé à partir
du fichier verrouillé avec empreintes SHA256.

Les 98 versions installées correspondent à celles
de l'environnement candidat validé.

Les contrôles ont été réalisés avec des scripts
techniques temporaires et des données synthétiques.

Ils ne représentent pas encore les tests métier
du système de surveillance de la qualité de l'air.

## 9. Audit de sécurité

Outil utilisé : pip-audit 2.10.1.

| Indicateur | Initial | Après remédiation |
|---|---:|---:|
| Dépendances auditées | 80 | 98 |
| Paquets vulnérables détectés | 5 | 0 |
| Couples paquet-identifiant distincts | 39 | 0 |
| Dépendances ignorées | 0 | 0 |

Aucune vulnérabilité connue n'a été détectée lors
du dernier audit de l'environnement candidat.

Ce résultat dépend des bases de vulnérabilités
consultées et de la date de réalisation de l'audit.

Il ne constitue pas une garantie absolue de sécurité.

La sérialisation Skops a été validée sur des modèles
entraînés localement. Les types explicitement approuvés
doivent rester limités aux modèles contrôlés.

## 10. Stratégie Machine Learning

Classification binaire envisagée :

- Mesure normale.
- Anomalie.

Modèles à comparer :

- Dummy Classifier : modèle de référence.
- Régression logistique.
- Random Forest.

Métriques envisagées :

- Accuracy.
- Precision.
- Recall.
- F1-score.
- ROC-AUC.
- Average Precision.
- Matrice de confusion.

Le F1-score constitue un indicateur principal proposé,
complété par le rappel et la précision.

La sélection définitive dépendra des résultats obtenus
sur les données métier du projet.

Une séparation chronologique des données sera privilégiée
afin de limiter les risques de fuite de données temporelles.

## 11. Limites et points de vigilance

- Les données des tests techniques ne sont pas les données
  métier du simulateur de qualité de l'air.
- Le modèle final n'est pas encore entraîné.
- Les connexions PostgreSQL et MLflow restent à valider.
- Les transitions Staging et Production de MLflow ont été
  testées, mais ces mécanismes sont dépréciés.
- Un avertissement de dépréciation relatif à HTTPX et
  Starlette a été observé.
- Les latences FastAPI mesurées avec TestClient ne
  constituent pas des tests de charge réseau.
- Les scripts et rapports temporaires de validation
  ne sont pas inclus dans ce premier livrable Git.

## 12. Prochaines étapes

1. Analyse détaillée du contrat de données.
2. Architecture ML et MLOps.
3. Extraction des données PostgreSQL.
4. Préparation du dataset métier.
5. Entraînement des modèles.
6. Évaluation et comparaison.
7. Intégration MLflow Tracking.
8. Intégration Model Registry.
9. Développement FastAPI.
10. Intégration Airflow avec un opérateur personnalisé.
11. Tests d'intégration et documentation finale.

## 13. Bonnes pratiques Git

- Travailler sur une branche dédiée.
- Effectuer des commits ciblés.
- Soumettre les modifications par Pull Request.
- Préserver les composants des autres membres.
- Ne jamais versionner les secrets, environnements virtuels
  ou fichiers temporaires d'expérimentation.

## 14. État du livrable

LOT 01 : Audit et préparation de l'environnement.

Issue GitHub : #8.

L'environnement technique est validé et prêt pour
les prochaines étapes de développement.

La livraison reste soumise à la validation Git
et à la revue de la Pull Request.
