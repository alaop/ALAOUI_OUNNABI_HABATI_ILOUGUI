# Architecture ML et MLOps

## 1. Objectif et perimetre

La Phase 3 du projet Air Quality DataMLOps vise a
developper un systeme de classification des anomalies
a partir des mesures simulees de qualite de l'air.

Elle couvre l'extraction des donnees, leur preparation,
l'entrainement, l'evaluation, le suivi des experiences,
le registre des modeles, le service de prediction et
l'orchestration avec Airflow.

Cette architecture constitue une proposition technique
validee au niveau de la conception. Les composants
restent a implementer et a tester.

## 2. References techniques

Les references Git utilisees pour cette conception sont :

| Reference | Commit |
|---|---|
| develop | f80c9eb |
| Environnement MLOps | 8203da8 |
| Contrat de donnees ML | 913cd76 |
| Pipeline DataOps du groupe | 6f284d1 |

Les contributions MLOps et DataOps analysees ne sont
pas encore integrees dans develop au moment de cet audit.

Le contrat de donnees ML est documente dans
docs/contrat-donnees-ml.md, sur sa branche dediee.

## 3. Architecture fonctionnelle

    Simulateur IoT
          |
          v
        Kafka
          |
          v
    Streaming / ETL
          |
          v
      PostgreSQL
          |
          v
    Extraction des donnees
          |
          v
    Preparation du dataset
          |
          v
    Entrainement des modeles
          |
          v
    Evaluation comparative
          |
          v
    Selection du modele
          |
          v
    MLflow Model Registry
          |
          v
    Promotion controlee
          |
          v
       FastAPI

MLflow Tracking accompagne les experiences
d'entrainement et d'evaluation.

Airflow orchestre les traitements ML apres validation
de la disponibilite des donnees.

## 4. Architecture technique

| Composant | Technologie | Responsabilite |
|---|---|---|
| Source | PostgreSQL | Stockage des mesures |
| Extraction | SQLAlchemy, Psycopg2 | Lecture des donnees |
| Preparation | Pandas, NumPy | Construction du dataset |
| Machine Learning | Scikit-learn | Entrainement et prediction |
| Tracking | MLflow | Suivi des experiences |
| Registry | MLflow Model Registry | Gestion des versions |
| API | FastAPI, Uvicorn | Service de prediction |
| Orchestration | Apache Airflow | Execution des traitements |
| Tests | Pytest | Validation technique |
| Versionnement | Git, GitHub | Collaboration |
| Rapport | LaTeX | Documentation finale |

Les dependances ML sont maintenues independamment
de celles d'Airflow afin de limiter les conflits.

## 5. Extraction et preparation des donnees

La source principale est processed_measurements.

La variable cible est construite a partir de
ground_truth_anomalies selon le contrat de donnees ML.

Les correspondances temporelles sont controlees
avant la construction du dataset.

Le simulateur original avec injection documentee
des anomalies est privilegie pour l'entrainement,
sous reserve de validation de sa compatibilite
avec le pipeline retenu par le groupe.

Les donnees issues de campagnes non etiquetees
ne doivent pas etre assimilees automatiquement
a des observations normales.

Les six variables de reference sont :

- pm2_5
- pm10
- no2
- o3
- temperature
- humidity

La configuration enrichie ajoute :

- pm2_5_avg_1h
- pm10_avg_1h
- no2_avg_1h

Les moyennes glissantes doivent respecter
l'ordre temporel des observations.

Les anomalies de silence sont exclues de la
classification des mesures individuelles.

## 6. Entrainement et evaluation

Trois modeles sont retenus :

- DummyClassifier : modele de reference.
- LogisticRegression : modele interpretable.
- RandomForestClassifier : modele non lineaire.

Le pretraitement est integre dans un Pipeline
Scikit-learn afin de garantir sa reutilisation
lors de l'inference.

La separation des donnees est chronologique,
avec des ensembles d'entrainement, de validation
et de test distincts.

Les proportions indicatives sont 70 %, 15 % et 15 %.
Elles pourront etre adaptees selon le volume et
la distribution des anomalies.

Les transformations sont ajustees exclusivement
sur les donnees d'entrainement.

La selection des modeles et des seuils utilise
l'ensemble de validation.

L'ensemble de test est reserve a l'evaluation finale.

Le F1-score de la classe anomalie constitue
la metrique principale.

Les metriques complementaires sont :

- Accuracy.
- Precision.
- Recall.
- ROC-AUC.
- Average Precision.
- Matrice de confusion.

Aucun resultat experimental n'est revendique
avant execution sur les donnees du projet.

## 7. MLflow Tracking et Model Registry

Chaque experience doit enregistrer :

- Les parametres du modele.
- Les variables explicatives.
- La reference du dataset.
- Les limites temporelles des ensembles.
- Les metriques de validation.
- Les artefacts et graphiques.
- Le pipeline de prediction.
- Les versions des dependances.

Le modele selectionne est enregistre dans
MLflow Model Registry avec une version identifiable.

La transition Staging vers Production est
soumise a une validation explicite.

Les stages MLflow etant deprecies, les alias
pourront completer cette gestion apres validation
de leur compatibilite avec les exigences du projet.

Un modele insuffisant ne doit pas remplacer
automatiquement le modele de production.

Les seuils d'acceptation seront definis avant
la selection finale des modeles.

## 8. Service de prediction FastAPI

Le service charge une version approuvee
du modele depuis MLflow Model Registry.

Les interfaces proposees sont :

| Methode | Route | Fonction |
|---|---|---|
| GET | /health | Etat du service |
| POST | /predict | Prediction individuelle |

Le schema de prediction depend de la configuration
du modele retenu : six ou neuf variables.

La reponse doit fournir la classe predite,
la probabilite d'anomalie et la version du modele.

Les entrees sont validees avant inference.
Les valeurs non finies sont refusees.

Les valeurs manquantes sont gerees selon le
contrat du pipeline de pretraitement.

Le service doit signaler explicitement
l'indisponibilite du modele.

La latence sera mesuree sur le service execute,
et non estimee a partir des tests unitaires.

## 9. Orchestration avec Airflow

Un DAG ML independant est propose afin de
preserver le DAG DataOps existant.

Le flux cible est :

    verification_des_donnees
              |
              v
          extraction
              |
              v
          preparation
              |
              v
          entrainement
              |
              v
           evaluation
              |
              v
      enregistrement_mlflow

Un Custom Operator assure l'integration MLflow.

La promotion en production reste controlee
et distincte de l'entrainement automatique.

Le DAG ML doit verifier la fin du traitement
DataOps et la disponibilite des donnees.

Le mecanisme exact de synchronisation sera
valide lors de l'integration Airflow.

Les traitements doivent etre reproductibles
et tolerer les nouvelles tentatives sans
produire de promotions non controlees.

## 10. Organisation des modules

    ml/
        README.md
        requirements.txt
        requirements-lock.txt
        requirements-lock-hashed.txt
        config.py
        extract.py
        preprocess.py
        train.py
        evaluate.py
        tracking.py
        registry.py
        pipeline.py
        tests/

    api/
        main.py
        schemas.py
        model_loader.py
        tests/

    airflow/
        dags/
            air_quality_daily_pipeline.py
            air_quality_ml_pipeline.py
        plugins/
            operators/
                mlflow_operator.py

    docs/
        contrat-donnees-ml.md
        architecture-mlops.md
        rapport/

    docker-compose.mlops.yml

Cette organisation represente la structure cible.
Elle ne signifie pas que tous les fichiers existent.

## 11. Deploiement et configuration

Un fichier Docker Compose complementaire
est propose pour les services MLOps.

Le fichier Compose principal reste sous
la responsabilite du groupe.

Les adresses et ports proposes sur la machine
hote sont :

| Service | Port |
|---|---|
| PostgreSQL | 5432 |
| MLflow | 5000 |
| FastAPI | 8000 |
| Airflow | 8080 |
| Kafka UI | 8085 |

Les ports et noms de services seront verifies
avant le deploiement.

Les connexions internes Docker utilisent
les noms des services et non localhost.

Les identifiants et mots de passe sont fournis
par des variables d'environnement.

Les fichiers contenant des secrets ne doivent
pas etre versionnes.

Le stockage des metadonnees MLflow et des
artefacts doit etre persistant.

Le backend MLflow, le stockage des artefacts
et leur accessibilite depuis les services
seront valides lors de leur implementation.

## 12. Compatibilite avec le pipeline DataOps

L'audit de la branche feature/air-quality-pipeline
met en evidence les evolutions suivantes :

| Composant | develop | Branche DataOps |
|---|---|---|
| Kafka | 3.9.1 | 4.1.0 |
| PostgreSQL | 16 | 13 |
| Kafka externe | 9092 | 29092 |
| Kafka interne | 29092 | 9092 |
| Partitions | 3 | 2 |
| Airflow | Non configure | 2.10.5 |

Le pipeline DataOps ajoute un traitement batch,
un DAG quotidien et des capteurs Kafka personnalises.

Le nouveau simulateur utilise trois capteurs
et ne renseigne pas ground_truth_anomalies.

Le traitement batch exclut certaines mesures
invalides de processed_measurements.

Le champ is_anomaly represente une regle
de detection fondee sur PM2.5 > 100.

Ce champ ne doit pas remplacer la variable
cible construite depuis les anomalies injectees.

Les traitements streaming et batch presentent
des differences de validation et de calcul
des moyennes glissantes.

Ces observations resultent d'une analyse statique.
Elles doivent etre confirmees par des tests
d'integration avant toute conclusion operationnelle.

## 13. Risques et mesures de maitrise

| ID | Risque | Mesure proposee |
|---|---|---|
| R01 | Absence de labels | Campagne de simulation etiquetee |
| R02 | Perte de mesures invalides | Controle de couverture des anomalies |
| R03 | Confusion entre regle et cible | Exclusion de is_anomaly du target |
| R04 | Fuite de donnees | Separation chronologique |
| R05 | Moyennes incompatibles | Verification des calculs temporels |
| R06 | Double consommation | Coordination streaming et batch |
| R07 | Versions PostgreSQL differentes | Validation avec le groupe |
| R08 | Conflits de dependances | Environnements isoles |
| R09 | Initialisation Airflow incomplete | Test de demarrage et des migrations |
| R10 | Promotion non controlee | Validation avant production |
| R11 | Modele indisponible | Controle de disponibilite API |
| R12 | Ressources VM limitees | Execution progressive des services |

La version PostgreSQL et les composants partages
ne seront pas modifies unilateralement.

## 14. Strategie de collaboration Git

La documentation d'architecture est publiee
sur feature/mlops-architecture.

Les contributions des autres membres sont
preservees.

Les modifications partagees doivent faire
l'objet d'une coordination prealable.

Les integrations sont realisees par Pull Request
vers develop, apres validation.

Aucune fusion directe vers main ou develop
n'est prevue dans ce lot.

## 15. Criteres de validation

- Architecture fonctionnelle documentee.
- Architecture technique documentee.
- Flux de donnees identifies.
- Responsabilites des composants definies.
- Organisation des modules definie.
- Strategie MLflow documentee.
- Strategie FastAPI documentee.
- Integration Airflow documentee.
- Risques d'integration identifies.
- Perimetre Git respecte.
- Documentation technique validee.
- Publication et Pull Request verifiees.

Les tests fonctionnels et les mesures de
performance seront realises dans les lots suivants.
