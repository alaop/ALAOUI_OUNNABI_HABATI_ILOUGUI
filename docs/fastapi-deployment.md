# Déploiement du modèle de détection des anomalies avec FastAPI

## 1. Objectifs du service

Cette étape du projet DataMLOps consiste à rendre accessible
le modèle de détection des anomalies de qualité de l'air
à travers une API REST.

Le service permet de :

- charger le modèle approuvé dans MLflow Model Registry ;
- recevoir les mesures individuelles des capteurs ;
- calculer la probabilité d'anomalie ;
- appliquer le seuil retenu pendant la validation ;
- retourner une prédiction structurée ;
- exposer l'état de disponibilité du modèle ;
- documenter automatiquement les interfaces HTTP.

Le déploiement ne réalise aucun nouvel entraînement.
Il réutilise le modèle sélectionné lors des expérimentations
scientifiques précédentes.

## 2. Architecture technique

Le service repose sur FastAPI, Pydantic, Uvicorn et MLflow.

Le flux de traitement est organisé de la manière suivante :

    Client HTTP
        |
        v
    FastAPI
        |
        v
    Validation Pydantic
        |
        v
    Model Loader
        |
        v
    Pipeline Scikit-learn
        |
        v
    Probabilité d'anomalie
        |
        v
    Application du seuil 0,28
        |
        v
    Réponse JSON

MLflow Model Registry fournit le modèle approuvé au démarrage
du service. Le pipeline chargé est ensuite conservé en mémoire
pour traiter les requêtes de prédiction.

Le chargement du modèle n'est donc pas effectué pour chaque
requête HTTP.

## 3. Organisation des fichiers

    api/
    ├── __init__.py
    ├── main.py
    ├── model_loader.py
    ├── schemas.py
    └── tests/
        ├── test_api.py
        ├── test_api_integration.py
        └── test_model_loader.py

| Fichier | Responsabilité |
| --- | --- |
| `api/__init__.py` | Initialisation du package API |
| `api/main.py` | Application FastAPI et endpoints REST |
| `api/model_loader.py` | Chargement et utilisation du modèle |
| `api/schemas.py` | Validation des requêtes et réponses |
| `api/tests/test_model_loader.py` | Tests unitaires du chargement |
| `api/tests/test_api_integration.py` | Validation avec le modèle réel |
| `api/tests/test_api.py` | Tests fonctionnels des endpoints |

Les modules scientifiques existants sont réutilisés sans
modification dans le cadre de ce déploiement.

## 4. Environnement et configuration

### 4.1. Environnement expérimental

Les validations ont été réalisées dans une machine virtuelle
Ubuntu 24.04 LTS avec Python 3.12.

| Composant | Version |
| --- | --- |
| FastAPI | 0.165.2 |
| Uvicorn | 0.34.2 |
| Pydantic | 2.11.4 |
| MLflow | 3.18.0 |
| Scikit-learn | 1.6.1 |
| NumPy | 2.5.5 |
| Pandas | 2.2.3 |
| HTTPX | 0.28.1 |
| Pytest | 9.2.0 |

L'installation des dépendances est décrite dans
`ml/README.md`.

Le fichier `ml/requirements-lock-hashed.txt` permet
de reproduire l'environnement validé sur la plateforme
compatible.

### 4.2. Configuration MLflow

Les paramètres nécessaires sont définis dans le fichier
local `.env` ou dans les variables d'environnement.

    MLFLOW_TRACKING_URI=http://127.0.0.1:5000
    MLFLOW_REGISTRY_URI=http://127.0.0.1:5000

Les variables d'environnement sont prioritaires sur les
valeurs du fichier `.env` pour le service applicatif.

En l'absence d'une adresse Registry explicite, l'adresse
Tracking peut être utilisée comme valeur de remplacement.

Seules les adresses HTTP et HTTPS sont acceptées par
la configuration du chargeur de modèle.

Le fichier `.env` ne doit pas être publié dans le dépôt.

### 4.3. Configuration réseau

Le déploiement expérimental utilise les adresses suivantes :

| Service | Adresse |
| --- | --- |
| MLflow | `http://127.0.0.1:5000` |
| FastAPI | `http://127.0.0.1:8000` |

Le service API est lancé avec un seul worker Uvicorn.

Les paramètres réseau sont transmis explicitement à Uvicorn
lors du démarrage.

## 5. Chargement du modèle Production

### 5.1. Identification du modèle

| Propriété | Valeur |
| --- | --- |
| Modèle enregistré | air_quality_anomaly_detector |
| Version | 1 |
| Stage MLflow | Production |
| Expérimentation | EXP06 |
| Algorithme | Random Forest |
| Nombre d'arbres | 100 |
| Random state | 42 |
| Pondération des classes | Aucune |
| Variables d'entrée | 6 |
| Classe positive | 1 |
| Seuil de décision | 0,28 |

Identifiant du run source :

    aa061d3b9ea24d84abbfe602d919ad01

Identifiant du modèle MLflow source :

    m-53eba7bb43454d86866ffe4b71eb9839

Le modèle a été sélectionné à partir des résultats obtenus
sur le jeu de validation, avant son évaluation finale
sur le jeu de test.

### 5.2. Procédure de chargement

Le chargeur de modèle effectue les opérations suivantes :

1. Validation des adresses MLflow.
2. Recherche des versions du modèle enregistré.
3. Identification d'une version Production unique.
4. Vérification de son état READY.
5. Vérification des métadonnées et du modèle source.
6. Chargement de la version identifiée.
7. Vérification de la structure du pipeline.
8. Vérification des variables d'entrée et des classes.
9. Conservation du pipeline et de ses métadonnées en mémoire.

La version est chargée à partir d'une référence explicite :

    models:/air_quality_anomaly_detector/1

Le service sélectionne la version Production au démarrage,
puis utilise son numéro de version pour le chargement.

### 5.3. Cycle de vie

FastAPI utilise un gestionnaire de cycle de vie pour
initialiser et libérer le modèle.

En cas d'échec du chargement, le service reste accessible
pour permettre la consultation de son état et de sa
documentation.

Les prédictions sont alors indisponibles et retournent
un statut HTTP 503.

Un redémarrage du service est nécessaire pour tenter
un nouveau chargement ou récupérer une nouvelle version.

## 6. Contrat des données

### 6.1. Variables d'entrée

| Variable | Description | Unité |
| --- | --- | --- |
| pm2_5 | Concentration de particules fines PM2.5 | µg/m³ |
| pm10 | Concentration de particules PM10 | µg/m³ |
| no2 | Concentration de dioxyde d'azote | µg/m³ |
| o3 | Concentration d'ozone | µg/m³ |
| temperature | Température | °C |
| humidity | Humidité relative | % |

Les six champs sont obligatoires dans la requête.

Chaque champ accepte une valeur numérique finie ou une
valeur JSON `null`.

Une valeur manquante explicite est traitée par le pipeline
de prétraitement du modèle.

Les champs supplémentaires, les chaînes de caractères,
les booléens et les valeurs non finies sont rejetés.

Les mesures extrêmes finies ne sont pas systématiquement
rejetées, car elles peuvent correspondre à des anomalies
que le modèle doit analyser.

### 6.2. Prétraitement

Le pipeline sélectionné utilise une imputation médiane
et des indicateurs de valeurs manquantes.

Les statistiques d'imputation ont été calculées sur
le jeu d'entraînement.

Le service réutilise directement le pipeline enregistré,
sans recalculer les paramètres du prétraitement.

### 6.3. Règle de décision

La probabilité de la classe positive est obtenue avec
la méthode `predict_proba`.

La règle de classification est :

    prediction = 1 si probability_anomaly >= 0.28
    prediction = 0 sinon

Les labels retournés sont :

- `normal` pour la classe 0 ;
- `anomaly` pour la classe 1.

Le seuil de décision est issu des métadonnées du modèle
approuvé dans MLflow.

## 7. Endpoints REST

| Méthode | Endpoint | Fonction |
| --- | --- | --- |
| GET | `/health` | État de disponibilité du modèle |
| POST | `/predict` | Prédiction individuelle |
| GET | `/docs` | Documentation Swagger UI |
| GET | `/openapi.json` | Description OpenAPI |

### 7.1. GET /health

Lorsque le modèle est chargé, le service retourne
une réponse HTTP 200 contenant son état et ses métadonnées.

Exemple :

    {
      "status": "healthy",
      "model_loaded": true,
      "model_name": "air_quality_anomaly_detector",
      "model_version": "1",
      "model_stage": "Production",
      "threshold": 0.28
    }

Si le modèle est indisponible, le service retourne
une réponse HTTP 503 avec `model_loaded` à `false`
et les métadonnées du modèle à `null`.

Cet endpoint indique principalement la disponibilité
du modèle chargé en mémoire. Il ne réalise pas une
nouvelle interrogation du Registry à chaque appel.

### 7.2. POST /predict

Exemple de corps de requête :

    {
      "pm2_5": 22.0,
      "pm10": 40.0,
      "no2": 45.0,
      "o3": 82.0,
      "temperature": 23.0,
      "humidity": 58.0
    }

La réponse contient les champs suivants :

| Champ | Type | Description |
| --- | --- | --- |
| prediction | entier | Classe 0 ou 1 |
| label | chaîne | normal ou anomaly |
| probability_anomaly | nombre | Probabilité entre 0 et 1 |
| threshold | nombre | Seuil de décision |
| model_version | chaîne | Version du modèle utilisé |

La probabilité retournée dépend des mesures reçues.
Aucune valeur de prédiction n'est présupposée pour
l'exemple de requête ci-dessus.

## 8. Gestion des erreurs HTTP

| Code HTTP | Signification |
| --- | --- |
| 200 | Requête traitée avec succès |
| 422 | Données de requête invalides |
| 404 | Route inconnue |
| 405 | Méthode HTTP non autorisée |
| 500 | Erreur interne de prédiction |
| 503 | Modèle indisponible |

Les erreurs de validation retournent les informations
nécessaires à l'identification du problème.

Les valeurs d'entrée brutes et les détails internes des
exceptions ne sont pas directement inclus dans les réponses
d'erreur personnalisées.

Les chemins de validation peuvent toutefois contenir
les noms des champs fournis par le client.

Le service ne doit donc pas être considéré comme offrant
une garantie générale de confidentialité des erreurs.

## 9. Démarrage et utilisation

### 9.1. Prérequis

Avant le démarrage, il est nécessaire de disposer :

- de l'environnement Python validé ;
- d'un serveur MLflow accessible ;
- du modèle enregistré et promu en Production ;
- d'une configuration MLflow valide ;
- d'un port HTTP disponible.

### 9.2. Démarrage du service

Depuis la racine du dépôt :

    .venv/bin/python -m uvicorn api.main:app \
        --host 127.0.0.1 \
        --port 8000 \
        --workers 1

### 9.3. Vérification de disponibilité

    curl -i http://127.0.0.1:8000/health

Une réponse HTTP 200 avec `model_loaded` à `true`
indique que le modèle est disponible.

### 9.4. Exemple de prédiction

    curl -X POST http://127.0.0.1:8000/predict \
        -H "Content-Type: application/json" \
        -d '{
          "pm2_5": 22.0,
          "pm10": 40.0,
          "no2": 45.0,
          "o3": 82.0,
          "temperature": 23.0,
          "humidity": 58.0
        }'

### 9.5. Documentation interactive

La documentation Swagger UI est accessible à l'adresse :

    http://127.0.0.1:8000/docs

Le schéma OpenAPI est accessible à l'adresse :

    http://127.0.0.1:8000/openapi.json

### 9.6. Arrêt du service

Lorsque le serveur est exécuté au premier plan,
l'arrêt peut être demandé avec `Ctrl+C`.

Le gestionnaire de cycle de vie libère la référence
au modèle lors de l'arrêt de l'application.

## 10. Validation scientifique

### 10.1. Équivalence avec le modèle original

Le modèle chargé depuis MLflow a été comparé au pipeline
original de l'expérimentation EXP06.

| Contrôle | Résultat |
| --- | --- |
| Observations de validation | 2 808 |
| Probabilités comparées | 5 616 |
| Prédictions identiques | 2 808 / 2 808 |
| Écart absolu maximal | 0,0 |
| Prédictions individuelles équivalentes | 33 / 33 |
| Prédictions HTTP équivalentes | 31 / 31 |
| Tolérance numérique | 1e-10 |

Les 31 cas HTTP correspondent à un ensemble de mesures
normales, de mesures prédites comme anomalies et de
mesures contenant des valeurs manquantes.

### 10.2. Résultats du modèle sélectionné

Les performances scientifiques suivantes sont celles
du modèle EXP06 avec le seuil 0,28.

| Métrique | Validation | Test |
| --- | ---: | ---: |
| Observations | 2 808 | 2 859 |
| Accuracy | 97,58 % | 94,86 % |
| Précision anomalie | 100,00 % | 93,55 % |
| Rappel anomalie | 43,80 % | 28,86 % |
| F1-score anomalie | 60,92 % | 44,11 % |
| ROC-AUC | 0,6630 | 0,6620 |

Matrice de confusion sur le jeu de validation :

| Classe réelle | Prédit normal | Prédit anomalie |
| --- | ---: | ---: |
| Normal | 2 687 | 0 |
| Anomalie | 68 | 53 |

Matrice de confusion sur le jeu de test :

| Classe réelle | Prédit normal | Prédit anomalie |
| --- | ---: | ---: |
| Normal | 2 654 | 4 |
| Anomalie | 143 | 58 |

Ces résultats montrent une précision élevée pour les
anomalies détectées, mais également un rappel limité.

Le déploiement conserve les performances du modèle
sélectionné. Il ne constitue pas une amélioration
automatique de sa qualité prédictive.

## 11. Benchmark HTTP

### 11.1. Protocole expérimental

Le benchmark a été réalisé le 10 décembre 2026 avec
un serveur Uvicorn réel dans la machine virtuelle.

Conditions de mesure :

- un seul worker Uvicorn ;
- communication HTTP locale sur l'interface loopback ;
- client HTTPX avec connexion persistante ;
- 20 requêtes de préchauffage ;
- 200 requêtes de prédiction séquentielles ;
- vérification des réponses et des probabilités ;
- contrôle de disponibilité avant et après la mesure.

La latence individuelle correspond au temps de l'appel
HTTP, incluant la réception du corps de la réponse,
avant son décodage JSON et sa validation côté client.

Le débit est calculé sur la durée totale de la boucle
de benchmark, incluant les vérifications effectuées
par le client.

### 11.2. Résultats

| Indicateur | Valeur |
| --- | ---: |
| Requêtes de préchauffage | 20 / 20 |
| Requêtes mesurées | 200 |
| Requêtes réussies | 200 |
| Requêtes échouées | 0 |
| Taux de réussite | 100 % |
| Latence minimale | 61,97 ms |
| Latence moyenne | 202,78 ms |
| Latence médiane | 166,67 ms |
| Latence P95 | 434,48 ms |
| Latence P99 | 664,56 ms |
| Latence maximale | 796,97 ms |
| Écart-type | 113,91 ms |
| Durée totale | 40,58 s |
| Débit moyen | 4,93 requêtes/s |
| Attente de disponibilité observée | 4,55 s |

L'attente de disponibilité est mesurée pendant la phase
de vérification du service. Elle ne représente pas
nécessairement la durée complète de démarrage du processus.

### 11.3. Interprétation

Toutes les requêtes mesurées ont été traitées avec succès.

La latence moyenne est proche de 203 ms et la latence
P95 est inférieure à 435 ms.

La différence entre la médiane et les percentiles élevés
montre une variabilité du temps de réponse.

Les résultats caractérisent le fonctionnement local
du prototype dans les conditions expérimentales retenues.

Ils ne permettent pas de déterminer la capacité maximale
du service sous charge concurrente.

## 12. Tests automatisés

### 12.1. Tests spécifiques au service

| Catégorie | Nombre de tests réussis |
| --- | ---: |
| Tests unitaires Model Loader | 80 |
| Tests d'intégration API | 10 |
| Tests fonctionnels FastAPI | 67 |
| Total | 157 |

Les tests couvrent notamment la configuration MLflow,
le chargement du modèle, les schémas, les prédictions,
le cycle de vie et les erreurs HTTP.

### 12.2. Validation globale

La validation définitive du 10 décembre 2026 a regroupé
les tests des modules ML et du service API.

| Indicateur | Résultat |
| --- | ---: |
| Tests ML et MLOps | 577 |
| Tests API | 157 |
| Total | 734 |
| Tests réussis | 734 |
| Échecs | 0 |
| Erreurs | 0 |
| Tests ignorés | 0 |
| Avertissements | 12 |
| Durée Pytest | 113,72 s |
| Code de sortie | 0 |

### 12.3. Isolation des tests

La première exécution globale a révélé dix erreurs
d'initialisation des tests d'intégration API.

La restauration d'une adresse MLflow par les tests
Tracking pouvait introduire une adresse SQLite dans
les variables d'environnement du processus Pytest.

Cette adresse était ensuite rejetée par la configuration
HTTP du chargeur de modèle.

Le comportement a été reproduit expérimentalement.

La fixture des tests d'intégration API a été corrigée
pour construire une configuration explicite à partir
du fichier `.env` local.

La validation ciblée a ensuite obtenu 17 tests réussis,
puis la validation globale a obtenu 734 tests réussis.

Cette correction ne modifie pas le comportement du
service applicatif et ne corrige pas de manière générale
la modification des variables d'environnement par les
anciens tests Tracking.

### 12.4. Exécution des tests

Tests unitaires et fonctionnels :

    .venv/bin/python -m pytest \
        api/tests/test_model_loader.py \
        api/tests/test_api.py -q

Les tests d'intégration API nécessitent également
le serveur MLflow et les artefacts scientifiques
originaux.

Variables nécessaires :

    DATAMLOPS_TEST_PREPARATION_DIR
    DATAMLOPS_TEST_TRAINING_DIR

Ces variables doivent pointer vers les répertoires
contenant respectivement `validation.csv` et
`experiments/EXP06/pipeline.joblib`.

Exécution :

    .venv/bin/python -m pytest \
        api/tests/test_api_integration.py -q

La suite globale nécessite en complément les artefacts
et la configuration des étapes ML précédentes.

    DATAMLOPS_TEST_ENV_FILE
    DATAMLOPS_TEST_PILOT_DIR
    DATAMLOPS_TEST_SOURCE_DATASET
    DATAMLOPS_TEST_EVALUATION_DIR
    DATAMLOPS_TEST_REGISTRY_DIR

Après configuration de ces répertoires :

    .venv/bin/python -m pytest \
        ml/tests api/tests \
        -q -ra --strict-markers -p no:cacheprovider

Les résultats doivent être examinés pour vérifier
l'absence de tests ignorés.

## 13. Limites et perspectives

### 13.1. Limites scientifiques

Le rappel du modèle sur le jeu de test reste limité.

Sur 201 anomalies réelles, 143 ne sont pas détectées
par le modèle sélectionné.

Les anomalies temporelles, notamment les capteurs bloqués,
nécessitent des informations complémentaires sur
l'évolution des mesures.

Les variables temporelles causales constituent une
perspective d'amélioration du modèle.

### 13.2. Limites opérationnelles

Le service expérimental ne comprend pas encore :

- une authentification des clients ;
- une limitation du débit des requêtes ;
- une terminaison TLS intégrée ;
- une surveillance continue de la dérive du modèle ;
- un rechargement automatique du modèle ;
- une validation de capacité sous charge concurrente.

Le statut Production dans MLflow désigne ici une
promotion expérimentale contrôlée.

Il ne garantit pas une aptitude immédiate à un
déploiement industriel.

### 13.3. Limites de journalisation

Le chargement unique du modèle est couvert par les
tests fonctionnels du cycle de vie.

Les messages INFO du logger applicatif ne figurent
pas dans le journal Uvicorn de la mesure réelle.

Le nombre de chargements ne peut donc pas être vérifié
indépendamment à partir de ce journal.

Le démarrage et l'arrêt normal du serveur ont toutefois
été confirmés par les messages Uvicorn et la libération
du port HTTP.

### 13.4. Compatibilité des dépendances

La suite globale présente douze avertissements connus :

- un avertissement de dépréciation Starlette concernant
  l'utilisation de HTTPX avec TestClient ;
- onze avertissements liés aux options du solveur
  L-BFGS-B utilisées par Scikit-learn et SciPy.

Les stages MLflow sont également dépréciés dans les
versions récentes de MLflow.

Leur utilisation est conservée pour respecter le
workflow Staging vers Production retenu dans le projet.

Une migration future vers les alias de modèles pourra
être étudiée séparément.

## 14. Traçabilité expérimentale

Les preuves de validation sont conservées en dehors
du dépôt Git afin de ne pas publier les artefacts
volumineux et les journaux locaux.

Les preuves du benchmark comprennent :

- `uvicorn.log` ;
- `benchmark.log` ;
- `health-before.json` ;
- `health-after.json` ;
- `openapi.json` ;
- `example-prediction.json` ;
- `http-equivalence.csv` ;
- `http-latencies.csv` ;
- `http-benchmark-report.json`.

Les preuves de validation globale comprennent :

- `global-tests.xml` ;
- `global-tests.log` ;
- `global-validation-report.json`.

Des manifestes SHA-256 permettent de vérifier
l'intégrité des fichiers de preuve.

Les empreintes du dataset principal, du jeu de validation
et du pipeline EXP06 ont été vérifiées avant et après
la validation globale.

Aucune modification de ces trois artefacts scientifiques
n'a été constatée.

## 15. Conclusion

Le service FastAPI permet d'exploiter le modèle approuvé
dans MLflow à travers une interface REST documentée.

Les validations scientifiques ont confirmé l'équivalence
des prédictions avec le pipeline original.

Le benchmark HTTP a obtenu un taux de réussite de 100 %
sur 200 requêtes séquentielles, avec une latence moyenne
de 202,78 ms.

La suite globale de 734 tests a été exécutée avec succès.

Cette étape fournit une base fonctionnelle pour
l'intégration du modèle dans l'architecture DataMLOps,
tout en conservant les limites scientifiques et
opérationnelles identifiées pendant les expérimentations.
