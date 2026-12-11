# Orchestration du pipeline Machine Learning avec Apache Airflow

## 1. Objectifs

Cette composante du projet DataMLOps automatise les étapes
du pipeline de détection des anomalies dans les mesures
de qualité de l'air.

L'objectif est de disposer d'un processus reproductible permettant
de vérifier la disponibilité des données, de constituer un dataset,
d'entraîner plusieurs modèles, de sélectionner une configuration
sur les données de validation et de tracer les résultats dans MLflow.

L'orchestration ne réalise aucune promotion automatique dans
le Model Registry. Le déploiement d'un nouveau modèle reste
une opération distincte et contrôlée.

## 2. Architecture technique

Le pipeline repose sur les composants suivants :

- PostgreSQL pour les mesures traitées et les annotations.
- Pandas et NumPy pour la manipulation des données.
- Scikit-learn pour la préparation et la modélisation.
- Apache Airflow pour l'orchestration des tâches.
- MLflow Tracking pour la traçabilité des expérimentations.
- MLflow Model Registry pour la gestion des versions.
- FastAPI pour l'exploitation du modèle enregistré en Production.

```mermaid
flowchart TD
    A[PostgreSQL] --> B[Verification des donnees]
    B --> C[Extraction]
    C --> D[Preparation chronologique]
    D --> E[Entrainement des neuf experiences]
    E --> F[Selection et evaluation]
    F --> G[MLflowTrackingOperator]
    G --> H[MLflow Tracking]
    H -. Promotion controlee et distincte .-> I[Model Registry]
    I --> J[FastAPI]
    C --> K[Artefacts persistants]
    D --> K
    E --> K
    F --> K
```

Le DAG utilise une interface en ligne de commande pour exécuter
les traitements Machine Learning dans un environnement Python
distinct de celui d'Airflow.

Cette séparation réduit les conflits de dépendances et facilite
la maintenance des composants.

## 3. Environnement d'exécution

La validation expérimentale a été réalisée sous Ubuntu 24.04,
avec Python 3.12 et Apache Airflow 2.10.5.

| Composant | Configuration validée |
|---|---|
| Python | 3.12 |
| Apache Airflow | 2.10.5 |
| Executor | SequentialExecutor |
| Métadonnées Airflow | SQLite |
| MLflow | 3.18.0 |
| Scikit-learn | 1.6.1 |
| PostgreSQL | Service de données du laboratoire |

Deux environnements Python sont utilisés :

- Un environnement Machine Learning contenant également FastAPI.
- Un environnement Airflow dédié à l'orchestration.

L'installation Airflow repose sur les contraintes officielles
correspondant à Airflow 2.10.5 et Python 3.12.

Les dépendances spécifiques à l'orchestration sont destinées
à être déclarées dans `airflow/requirements-mlops.txt`.

La configuration SQLite et SequentialExecutor correspond
à l'environnement expérimental local. Elle ne constitue pas
une architecture de production distribuée.

## 4. Description du DAG

Le DAG est défini dans :

`airflow/dags/air_quality_ml_pipeline.py`

Son identifiant est `air_quality_ml_pipeline`.

### 4.1. Configuration

| Paramètre | Valeur |
|---|---|
| Planification | Déclenchement manuel |
| Catchup | False |
| Max active runs | 1 |
| Max active tasks | 1 |
| Retries | 1 |
| Retry delay | 2 minutes |
| Fuseau horaire | UTC |
| Timeout des traitements externes | 900 secondes |

### 4.2. Organisation des tâches

```mermaid
flowchart LR
    A[verify_data_readiness] --> B[extract_dataset]
    B --> C[prepare_dataset]
    C --> D[train_models]
    D --> E[evaluate_models]
    E --> F[log_mlflow_experiments]
```

| Tâche | Responsabilité |
|---|---|
| verify_data_readiness | Vérifier la disponibilité des observations |
| extract_dataset | Extraire et conserver un snapshot des données |
| prepare_dataset | Construire les partitions chronologiques |
| train_models | Entraîner les neuf configurations expérimentales |
| evaluate_models | Sélectionner le modèle et évaluer le candidat final |
| log_mlflow_experiments | Enregistrer et vérifier les résultats MLflow |

Les cinq premières tâches utilisent des PythonOperator.
La dernière utilise un opérateur personnalisé.

Chaque exécution possède un identifiant scientifique déterministe,
calculé à partir de l'identifiant du DAG et du DagRun.

Les bornes temporelles sont normalisées en UTC et doivent
définir un intervalle valide.

## 5. Opérateur personnalisé MLflow

L'opérateur `MLflowTrackingOperator` est implémenté dans :

`airflow/plugins/operators/mlflow_operator.py`

Il hérite de `BaseOperator` et encapsule l'exécution du traitement
de traçabilité scientifique dans MLflow.

Ses principales responsabilités sont :

- Valider les paramètres de configuration.
- Construire la commande sans interprétation par un shell.
- Utiliser l'environnement Python Machine Learning.
- Exécuter le traitement dans un processus externe.
- Appliquer une limite de temps.
- Vérifier le code de retour.
- Valider le contrat JSON retourné.
- Retourner un résumé léger compatible avec XCom.

L'opérateur expose des champs compatibles avec le mécanisme
de templating d'Airflow.

En cas d'interruption, il dispose d'un mécanisme d'arrêt
du groupe de processus sous Linux.

La réussite du traitement exige notamment neuf runs complets,
neuf modèles natifs vérifiés et l'absence de promotion automatique.

## 6. Configuration et exécution

### 6.1. Paramètres externes

| Variable | Utilisation |
|---|---|
| DATAMLOPS_PROJECT_ROOT | Répertoire du projet |
| DATAMLOPS_ML_PYTHON | Interpréteur Python Machine Learning |
| DATAMLOPS_PIPELINE_OUTPUT_ROOT | Répertoire des artefacts scientifiques |
| DATAMLOPS_PIPELINE_ENV_FILE | Fichier de configuration PostgreSQL |
| DATAMLOPS_TRACKING_URI | Adresse du serveur MLflow |

Les paramètres de connexion à PostgreSQL sont fournis
par un fichier d'environnement externe au dépôt Git.

Les identifiants de connexion ne doivent pas être ajoutés
au code source ou aux documents versionnés.

### 6.2. Préparation de l'environnement local

Depuis la racine du dépôt, définir les chemins adaptés
à l'installation locale.

```bash
export PROJECT_ROOT="$PWD"
export AIRFLOW_VENV="/chemin/vers/venv-airflow"

export DATAMLOPS_PROJECT_ROOT="$PROJECT_ROOT"
export DATAMLOPS_ML_PYTHON="$PROJECT_ROOT/.venv/bin/python"

export DATAMLOPS_PIPELINE_OUTPUT_ROOT="$HOME/datamlops-runtime/pipeline-runs"
export DATAMLOPS_PIPELINE_ENV_FILE="/chemin/vers/configuration/.env"
export DATAMLOPS_TRACKING_URI="http://127.0.0.1:5000"

export AIRFLOW_HOME="$HOME/datamlops-runtime/airflow"
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_ROOT/airflow/dags"
export AIRFLOW__CORE__PLUGINS_FOLDER="$PROJECT_ROOT/airflow/plugins"

export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"

export PYTHONPATH="$PROJECT_ROOT/airflow/plugins:$PROJECT_ROOT/airflow/dags"

mkdir -p "$AIRFLOW_HOME"
mkdir -p "$DATAMLOPS_PIPELINE_OUTPUT_ROOT"
```

Les chemins indiqués sont des exemples à adapter.
Les services PostgreSQL et MLflow doivent être disponibles
avant le lancement du pipeline.

Pour une nouvelle installation locale uniquement :

```bash
"$AIRFLOW_VENV/bin/airflow" db migrate
"$AIRFLOW_VENV/bin/airflow" db check
```

Une base Airflow existante ne doit pas être réinitialisée
pour relancer le pipeline.

### 6.3. Vérification du DAG

```bash
"$AIRFLOW_VENV/bin/airflow" dags list-import-errors \
    --subdir "$PROJECT_ROOT/airflow/dags/air_quality_ml_pipeline.py"

"$AIRFLOW_VENV/bin/airflow" tasks list \
    air_quality_ml_pipeline \
    --subdir "$PROJECT_ROOT/airflow/dags/air_quality_ml_pipeline.py"
```

### 6.4. Exécution expérimentale

Le DAG reçoit deux paramètres obligatoires :

- `start` : début inclus de l'intervalle scientifique.
- `end` : fin exclue de l'intervalle scientifique.

Exemple correspondant à la fenêtre expérimentale validée :

```bash
CONF='{"start":"2026-12-10T12:05:41.695000+00:00","end":"2026-12-10T12:35:41.561000+00:00"}'

LOGICAL_DATE="$(date -u +%Y-%m-%dT%H:%M:%S.%6N+00:00)"

"$AIRFLOW_VENV/bin/airflow" dags test \
    air_quality_ml_pipeline \
    "$LOGICAL_DATE" \
    --conf "$CONF" \
    --subdir "$PROJECT_ROOT/airflow/dags/air_quality_ml_pipeline.py"
```

Cette commande réalise une exécution locale de test.
Elle ne nécessite pas le démarrage d'un Scheduler.

Une nouvelle date logique peut créer un nouveau DagRun,
un nouveau run scientifique et une nouvelle expérimentation MLflow.

La reproduction des résultats présentés dans ce document
nécessite les données expérimentales correspondantes.

## 7. Gestion des artefacts et des XCom

Les données volumineuses ne transitent pas par XCom.

Les datasets, modèles et rapports sont conservés dans
un répertoire persistant propre à chaque run scientifique.

```text
pipeline-runs/
└── airflow-<identifiant>/
    ├── configuration.json
    ├── extraction/
    ├── preparation/
    ├── training/
    ├── evaluation/
    └── tracking/
```

Les manifestes associent les artefacts à leurs empreintes SHA-256.
Les traitements vérifient ces empreintes avant de réutiliser
des résultats déjà produits.

Les XCom contiennent uniquement des résumés JSON légers.

| Tâche | Taille du XCom |
|---|---:|
| verify_data_readiness | 177 octets |
| extract_dataset | 188 octets |
| prepare_dataset | 189 octets |
| train_models | 213 octets |
| evaluate_models | 218 octets |
| log_mlflow_experiments | 302 octets |
| Total | 1 287 octets |

Les six XCom ont été retrouvés dans la base de métadonnées
Airflow après l'exécution réelle.

## 8. Méthodologie scientifique

Le dataset expérimental contient 19 053 observations issues
de six capteurs, dont 1 292 observations annotées comme anomalies.

Les observations sans anomalie injectée correspondante sont
considérées comme normales au sens du protocole expérimental.

La préparation repose sur une séparation chronologique.

| Partition | Observations | Anomalies |
|---|---:|---:|
| Train | 13 386 | 970 |
| Validation | 2 808 | 121 |
| Test | 2 859 | 201 |
| Total | 19 053 | 1 292 |

Les partitions ne présentent aucun chevauchement.

Les transformations statistiques sont ajustées sur Train.
Les modèles et les seuils sont comparés sur Validation.

Neuf configurations sont étudiées, à partir de modèles
Dummy, Logistic Regression et Random Forest.

Les variantes utilisent notamment des ensembles de variables
de base ou enrichis et différentes stratégies de pondération.

La recherche du seuil examine 99 valeurs pour chacune
des neuf configurations, soit 891 combinaisons.

La sélection finale repose sur le F1-score de la classe anomalie.

Le modèle et le seuil sont figés avant l'évaluation finale
sur Test. Le Test ne sert pas au choix du candidat final.

## 9. Résultats expérimentaux

### 9.1. Modèle sélectionné

| Paramètre | Valeur |
|---|---|
| Expérience | EXP06 |
| Algorithme | Random Forest |
| Variables | Baseline |
| Nombre d'arbres | 100 |
| Random state | 42 |
| Pondération des classes | Aucune |
| Seuil de décision | 0,28 |

### 9.2. Métriques finales

| Métrique | Validation | Test |
|---|---:|---:|
| Accuracy | 97,5783 % | 94,8583 % |
| Precision anomalie | 100 % | 93,5484 % |
| Recall anomalie | 43,8017 % | 28,8557 % |
| F1-score anomalie | 60,9195 % | 44,1065 % |
| ROC-AUC | 66,2975 % | 66,2037 % |
| Average Precision | 46,4581 % | 40,4227 % |

### 9.3. Matrice de confusion sur Test

| Classe réelle | Prédit normal | Prédit anomalie |
|---|---:|---:|
| Normal | 2 654 | 4 |
| Anomalie | 143 | 58 |

La précision élevée traduit un faible nombre de fausses alertes.
En revanche, le rappel reste limité : 143 anomalies sur 201
ne sont pas détectées.

Cette limite doit être prise en compte avant toute utilisation
opérationnelle du modèle.

### 9.4. Reproductibilité

L'exécution orchestrée a reproduit les résultats scientifiques
du run de référence.

Les vérifications ont porté sur :

- L'identité du dataset et des partitions.
- Les neuf configurations expérimentales.
- Les 891 combinaisons de seuils.
- 25 272 probabilités historiques.
- 25 272 probabilités des modèles natifs MLflow.
- 25 272 décisions des modèles natifs.
- Les 2 859 prédictions finales sur Test.

L'écart maximal observé lors des comparaisons de probabilités
est nul, pour une tolérance numérique fixée à 10^-10.

Les neuf runs MLflow de l'exécution orchestrée sont FINISHED
et les neuf modèles natifs sont READY.

L'expérience MLflow correspondante porte l'identifiant 5
dans l'environnement expérimental utilisé.

Cet identifiant est propre à cette instance MLflow et ne doit
pas être considéré comme une constante de déploiement.

## 10. Performances de l'orchestration

L'exécution réelle des six tâches a réussi dès la première
tentative.

| Tâche | Durée observée |
|---|---:|
| verify_data_readiness | 4,231 s |
| extract_dataset | 12,654 s |
| prepare_dataset | 7,411 s |
| train_models | 18,872 s |
| evaluate_models | 3,890 s |
| log_mlflow_experiments | 111,871 s |
| Durée cumulée | 158,929 s |
| Durée globale CLI | 164 s |

Les durées des tâches ont été extraites des journaux d'exécution.

La traçabilité MLflow représente environ 68,21 % de la durée
globale de la commande. Elle constitue le principal poste
de temps dans cette exécution expérimentale.

Ces mesures correspondent à une exécution locale unique
et ne constituent pas une garantie de performance.

## 11. Idempotence et reprise

Le pipeline utilise des identifiants stables, des manifestes
et des contrôles d'intégrité afin de réutiliser les résultats
d'un run scientifique déjà terminé.

Une validation spécifique a rejoué les six commandes avec
le même identifiant scientifique et des protections interdisant
les principales opérations de réentraînement et d'écriture MLflow.

| Indicateur | Avant | Après |
|---|---:|---:|
| Expériences MLflow | 6 | 6 |
| Runs MLflow | 29 | 29 |
| Modèles natifs | 28 | 28 |
| Entrées historiques de métriques | 712 | 712 |
| Artefacts scientifiques locaux | 109 | 109 |
| Version Production | 1 | 1 |
| DagRun historique | 1 | 1 |
| TaskInstances SUCCESS | 6 | 6 |
| XCom | 6 | 6 |

La reprise a conservé les inventaires et les contenus
scientifiques contrôlés.

Les six commandes ont réussi sans nouvel entraînement
ni duplication des runs MLflow.

La durée cumulée des commandes rejouées était de 33,916 secondes.
La validation complète de reprise a duré 68,091 secondes.

Cette validation démontre l'idempotence séquentielle
d'un run terminé dans les conditions testées.

Elle ne démontre pas la sûreté d'une exécution concurrente
ni le comportement d'un retry déclenché par un Scheduler réel.

Les conditions d'exécution initiale et de reprise étant différentes,
les durées ne constituent pas un benchmark comparatif strict.

## 12. Validation technique

### 12.1. Tests automatisés

Les tests sont répartis entre les environnements
Machine Learning et Airflow.

| Suite | Tests réussis |
|---|---:|
| Machine Learning et FastAPI | 844 |
| Airflow | 270 |
| Total | 1 114 |

La validation consolidée a obtenu :

- Aucun échec.
- Aucune erreur.
- Aucun test ignoré.
- Deux contrôles de dépendances réussis.
- Huit composants sources préservés.

Les tests propres au développement du pipeline et du DAG
représentent 380 tests automatisés.

La validation finale consolidée a duré 228 secondes.

### 12.2. Contrôles expérimentaux

| Validation | Contrôles réussis |
|---|---:|
| Préparation de l'exécution réelle | 16 |
| Correction du chargement du plugin | 8 |
| TaskInstances et XCom | 134 |
| Reproductibilité scientifique | 477 |
| Idempotence et préservation | 145 |
| Consolidation des preuves | 21 |

Ces contrôles complètent les suites Pytest.
Ils ne sont pas comptabilisés comme des tests Pytest supplémentaires.

### 12.3. Exécution des tests

Les tests unitaires du pipeline peuvent être lancés depuis
la racine du dépôt :

```bash
.venv/bin/python -m pytest \
    ml/tests/test_pipeline.py \
    -q -ra --strict-markers
```

Après configuration de l'environnement Airflow :

```bash
"$AIRFLOW_VENV/bin/python" -m pytest \
    airflow/tests/test_mlflow_operator.py \
    airflow/tests/test_ml_pipeline_dag.py \
    -q -ra --strict-markers
```

La reproduction de la validation globale nécessite également
les fixtures, les services et les artefacts d'intégration
des lots précédents.

## 13. Sécurité et intégrité

Les principales mesures mises en place sont :

- Externalisation des paramètres de connexion.
- Validation des identifiants et des intervalles temporels.
- Construction des commandes sans shell.
- Limitation du temps d'exécution des traitements.
- Vérification des codes de retour.
- Validation des résultats JSON.
- Contrôle SHA-256 des artefacts.
- Séparation des environnements Python.
- Absence de promotion automatique dans le Model Registry.

Le chargement des modèles sérialisés doit être limité
aux artefacts de confiance.

Ces mesures réduisent certains risques techniques, mais
ne constituent pas un audit de sécurité exhaustif.

La version Production 1 du modèle
`air_quality_anomaly_detector` a été conservée pendant
les validations scientifiques et de reprise.

La validation finale des tests n'a pas effectué une nouvelle
comparaison exhaustive de l'état distant de MLflow.

## 14. Limites et perspectives

### 14.1. Limites scientifiques

Le rappel du modèle sur Test reste insuffisant pour
une détection exhaustive des anomalies.

Les anomalies temporelles, notamment les valeurs bloquées,
pourraient bénéficier de variables décrivant les répétitions,
les variations successives et la durée des épisodes.

Les résultats reposent sur une fenêtre expérimentale limitée
et ne démontrent pas une généralisation à d'autres périodes
ou conditions de fonctionnement.

Les annotations et la connaissance de certains épisodes
ont participé à la construction des partitions chronologiques.
Le protocole ne correspond donc pas à une étude prospective
entièrement aveugle.

### 14.2. Limites techniques

- L'exécution réelle a été réalisée avec `airflow dags test`.
- Le retry automatique par Scheduler n'a pas été validé.
- L'idempotence concurrente n'a pas été démontrée.
- Les dates de début et durées des six TaskInstances étaient
  absentes de certaines métadonnées persistées.
- Les durées ont été reconstruites à partir des journaux.
- La cause exacte des métadonnées temporelles manquantes
  n'a pas été établie.
- L'intégrité exhaustive des fichiers distants MLflow
  n'a pas été contrôlée par empreintes.
- L'arrêt des processus des PythonOperator ne bénéficie pas
  du même mécanisme de groupe de processus que le Custom Operator.
- La récupération de tous les états partiellement écrits
  après une interruption n'est pas garantie.
- Douze avertissements de dépréciation ont été observés
  dans les tests Machine Learning et FastAPI.
- La référence Git utilisée lors de l'exécution expérimentale
  correspondait au commit de base, avant intégration des
  nouveaux fichiers. L'empreinte du pipeline complète
  cette information de traçabilité.

### 14.3. Perspectives

Les améliorations envisageables concernent notamment :

- L'enrichissement des variables temporelles.
- La collecte de données sur des périodes plus longues.
- L'évaluation sur de nouvelles conditions expérimentales.
- La validation des retries en environnement Scheduler.
- La gestion des exécutions concurrentes.
- L'optimisation des opérations de traçabilité MLflow.
- La surveillance de la dérive des données et du modèle.
- L'actualisation contrôlée des dépendances.

## 15. Intégration avec DataOps

Le DAG Machine Learning est indépendant du DAG DataOps.

La tâche `verify_data_readiness` contrôle la disponibilité
des données nécessaires aux traitements scientifiques.
Elle ne garantit pas à elle seule l'achèvement du pipeline DataOps.

L'intégration globale doit notamment vérifier :

- La disponibilité des données produites par les traitements DataOps.
- La compatibilité des configurations PostgreSQL.
- L'accessibilité du serveur MLflow depuis les services concernés.
- Les volumes persistants et les chemins des artefacts.
- Les dépendances nécessaires aux conteneurs Airflow.
- Le mécanisme de coordination entre les deux DAG.
- La cohérence du déploiement avec Docker Compose.

Ces opérations relèvent du lot d'intégration finale.

La promotion d'un nouveau modèle dans le Model Registry
doit rester indépendante du déclenchement automatique
des expérimentations.
