# Gestion du cycle de vie des modeles avec MLflow Registry

## 1. Objectif

Cette etape correspond au LOT 09 de la phase MLOps du
projet de detection des anomalies de qualite de l'air.

Elle assure l'enregistrement, le versionnement et la
promotion controlee du modele scientifique selectionne
lors des etapes precedentes.

Le modele est reutilise sans nouvel entrainement.

## 2. Environnement technique

| Composant | Configuration |
|---|---|
| Python | 3.12 |
| MLflow | 3.18.0 |
| Scikit-learn | 1.6.1 |
| Tracking URI | http://127.0.0.1:5000 |
| Registry URI | http://127.0.0.1:5000 |
| Experience MLflow | datamlops_air_quality_anomaly_detection |
| Identifiant de l'experience | 2 |

Les adresses du serveur sont configurees par les variables
MLFLOW_TRACKING_URI et MLFLOW_REGISTRY_URI.

Aucune modification des dependances n'a ete necessaire.

## 3. Identification du modele selectionne

| Parametre | Valeur |
|---|---|
| Experience scientifique | EXP06 |
| Algorithme | Random Forest |
| Ensemble de variables | Baseline |
| Nombre de variables | 6 |
| Nombre d'arbres | 100 |
| Random state | 42 |
| Class weight | None |
| Seuil initial | 0.50 |
| Seuil optimise | 0.28 |
| Critere de selection | F1-score de la classe anomalie |
| Ensemble de selection | Validation |

Le modele a ete selectionne sur les donnees de validation.
Le jeu de test n'a pas ete utilise pour la selection du
modele ni pour l'optimisation du seuil.

## 4. Variables explicatives

Les six variables utilisees sont :

- pm2_5
- pm10
- no2
- o3
- temperature
- humidity

Le pipeline contient une imputation par la mediane et
des indicateurs de valeurs manquantes.

Le pretraitement a ete ajuste exclusivement sur les
donnees d'entrainement.

## 5. Tracabilite du modele

| Identifiant | Valeur |
|---|---|
| Run ID | aa061d3b9ea24d84abbfe602d919ad01 |
| Logged Model ID | m-53eba7bb43454d86866ffe4b71eb9839 |
| Registered Model | air_quality_anomaly_detector |
| Version | 1 |
| Statut | READY |
| Stage final | Production |

URI du modele source :

    models:/m-53eba7bb43454d86866ffe4b71eb9839

URI de la version enregistree :

    models:/air_quality_anomaly_detector/1

URI du modele en Production :

    models:/air_quality_anomaly_detector/Production

L'empreinte SHA-256 du modele Joblib original est :

    86547c2cf9bb3c2d32368561550af6a38315050a5133f55d0b347e22b6dbeec9

Cette empreinte identifie le fichier original.
Elle ne represente pas l'empreinte binaire du format
de serialisation natif de MLflow.

## 6. Architecture du cycle de vie

    MLflow Tracking
          |
          v
    Logged Model EXP06
          |
          v
    Model Registry - Version 1
          |
          v
         None
          |
          v
        Staging
          |
          v
    Validation Gate
          |
          v
       Production
          |
          v
    API FastAPI (LOT 10)

La promotion est explicite et controlee.
Aucune promotion automatique n'est declenchee par
l'entrainement.

## 7. Module Registry

Le module ml/registry.py fournit les composants suivants :

| Composant | Responsabilite |
|---|---|
| RegistrySpec | Validation de l'identite scientifique |
| build_registry_client | Configuration du client MLflow |
| validate_source | Verification du run et du modele source |
| verify_registered_version | Verification de la version |
| register_selected_model | Enregistrement initial |
| transition_registered_version | Transition controlee |

Les transitions autorisees sont :

- None vers Staging.
- Staging vers Production.

Les transitions directes de None vers Production sont
refusees.

La fonction de transition exige une validation positive
fournie par son appelant. Elle ne constitue pas, a elle
seule, un moteur autonome de validation scientifique.

## 8. Verification de l'identite du modele

Lors de l'enregistrement, MLflow 3.18.0 a retourne une
version valide dont l'attribut direct model_id etait nul.

L'identite est donc verifiee par plusieurs elements :

- Identifiant du run source.
- URI du modele source.
- Identifiant du Logged Model.
- URI de telechargement des artefacts.
- Metadonnees scientifiques de la version.
- Attribut model_id direct lorsqu'il est disponible.

L'URI de telechargement doit correspondre exactement
a l'emplacement des artefacts du modele source.

La correction a ete appliquee sans recreer la version.

## 9. Metadonnees scientifiques

La version enregistree conserve notamment :

| Metadonnee | Valeur |
|---|---|
| datamlops.experiment_id | EXP06 |
| datamlops.threshold | 0.28 |
| datamlops.positive_class | 1 |
| datamlops.prediction_rule | probability_gte_threshold |
| datamlops.selection_split | validation |
| datamlops.test_used_for_selection | false |
| datamlops.retrained | false |

Les identifiants et l'empreinte du modele original
sont egalement conserves.

## 10. Regle de decision

La probabilite de la classe positive est obtenue par
predict_proba.

La decision est definie par :

    prediction = probability_anomaly >= 0.28

Le seuil est conserve dans les tags de la version.

MLflow n'applique pas automatiquement ce seuil lors
d'un appel standard a predict.

Le service FastAPI devra lire le seuil de la version
deployee et appliquer explicitement cette regle.

## 11. Validation de l'equivalence

Les comparaisons ont ete realisees sur les 2808
observations du jeu de validation.

Le modele Joblib original constitue la reference.

| Modele charge | Observations | Decisions identiques | Ecart maximal |
|---|---:|---:|---:|
| Logged Model | 2808 | 2808 | 0.0 |
| Version 1 | 2808 | 2808 | 0.0 |
| Staging | 2808 | 2808 | 0.0 |
| Production | 2808 | 2808 | 0.0 |
| Total | 11232 | 11232 | 0.0 |

La tolerance absolue autorisee etait de 1e-10,
avec une tolerance relative nulle.

Les quatre comparaisons ont obtenu un ecart maximal
observe de zero.

Ces resultats confirment l'equivalence sur les
observations utilisees. Ils ne constituent pas une
preuve universelle pour toutes les entrees possibles.

## 12. Resultats scientifiques

Les performances proviennent de l'evaluation du LOT 07.

| Metrique | Validation optimisee | Test final |
|---|---:|---:|
| Accuracy | 0.975783 | 0.948583 |
| Precision anomalie | 1.000000 | 0.935484 |
| Recall anomalie | 0.438017 | 0.288557 |
| F1-score anomalie | 0.609195 | 0.441065 |
| ROC-AUC | 0.662975 | 0.662037 |
| Average Precision | 0.464581 | 0.404227 |

Matrice de confusion sur le jeu de test :

| Classe reelle | Normal predit | Anomalie predite |
|---|---:|---:|
| Normal | 2654 | 4 |
| Anomalie | 143 | 58 |

Le modele presente une precision elevee, mais un
rappel insuffisant pour une utilisation critique.

La promotion ne modifie pas ces performances.

## 13. Validation technique

| Categorie | Tests reussis | Duree |
|---|---:|---:|
| Tests unitaires Registry | 77 | 3.86 s |
| Tests d'integration Registry | 11 | 3.13 s |
| Tests specifiques Registry | 88 | 6.99 s |
| Tests globaux | 577 | 74.09 s |

Aucun echec, aucune erreur et aucun test ignore
n'ont ete observes.

Les tests unitaires utilisent des objets simules
pour verifier les operations de mutation.

Les tests d'integration Registry interrogent le
serveur reel en lecture seule et verifient les
preuves de promotion deja produites.

Les 11 avertissements des tests globaux proviennent
des tests d'entrainement existants et concernent
la deprecation des options du solveur L-BFGS-B.

## 14. Reproduction des tests

Depuis la racine du projet, avec l'environnement
Python configure :

    python -m pytest ml/tests/test_registry.py -q

Pour les tests d'integration, le serveur MLflow
et les rapports de validation doivent etre disponibles.

Configurer DATAMLOPS_TEST_REGISTRY_DIR avec le
repertoire contenant registration-report.json et
promotion-report.json.

    python -m pytest ml/tests/test_registry_integration.py -q

Les tests d'integration sont ignores si le repertoire
des preuves n'est pas configure.

Les tests globaux necessitent egalement les donnees
et les preuves des LOT precedents.

## 15. Limites et precautions

Le stage Production correspond a un deploiement
experimental dans le cadre du projet universitaire.

Il ne constitue pas une certification de disponibilite,
de robustesse ou de securite en conditions reelles.

Les Stages MLflow sont deprecies depuis la version 2.9.
Deux FutureWarning ont ete observes pendant les
transitions.

Ils sont conserves pour satisfaire le cycle de vie
Staging vers Production demande dans le projet.

Une evolution future pourra utiliser les Model Aliases.

Le module d'enregistrement initial exige un registre
vide. Il ne constitue pas un systeme complet de gestion
concurrente ou de mise a jour continue des versions.

Les transitions ne sont pas transactionnelles avec
les controles effectues apres leur execution.

Une interruption necessite une verification de l'etat
reel avant toute reprise.

Les artefacts locaux utilises pour les validations
doivent provenir d'une source de confiance.

## 16. Preuves experimentales

Les preuves conservees localement comprennent :

- registration-report.json
- promotion-report.json
- promotion-journal.jsonl
- technical-validation/technical-validation.json
- technical-validation/unit-tests.txt
- technical-validation/integration-tests.txt
- technical-validation/global-tests.txt

Ces fichiers ne sont pas ajoutes au depot Git.

## 17. Conclusion

Le LOT 09 assure l'enregistrement du modele EXP06
dans MLflow Model Registry et sa promotion controlee
de Staging vers Production.

La version 1 conserve la tracabilite scientifique,
le pipeline original et le seuil optimise de 0.28.

Les controles d'equivalence et les tests techniques
permettent de preparer l'integration du modele dans
le service FastAPI du LOT 10.
