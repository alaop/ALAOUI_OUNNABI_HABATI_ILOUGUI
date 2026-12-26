# Phase 4 — Guide d'installation et d'utilisation

**LOT 09 — KAN-54**

Ce guide rassemble les étapes nécessaires pour reproduire le démarrage local du portail AirQuality. Il complète les documents des LOT 01 à 08 et réutilise les ressources de la Phase 3 sans réentraîner le modèle.

## 1. Prérequis

- Ubuntu 24.04 LTS, Python 3.12 et Git.
- Docker et Docker Compose.
- Accès au dépôt GitHub et à la [release v0.3.0-mlops](https://github.com/alaop/ALAOUI_OUNNABI_HABATI_ILOUGUI/releases/tag/v0.3.0-mlops).
- Archive de livraison de la Phase 3 : dump PostgreSQL, dataset et stockage MLflow.
- Ports locaux disponibles : 5432 (PostgreSQL), 9092 (Kafka), 15001 (MLflow) et 8502 (portail).

L'environnement validé est celui de la VM Ubuntu du projet. Les chemins présentés ci-dessous correspondent à cette organisation ; ils sont à adapter sur un autre poste. Le démarrage intégral depuis une machine vierge n'a pas fait l'objet des 15 tests d'intégration.

## 2. Préparation du dépôt et de Python

Si le dépôt n'est pas déjà présent :

```bash
mkdir -p "$HOME/DataMLOps-Phase4"
cd "$HOME/DataMLOps-Phase4"
git clone --branch develop https://github.com/alaop/ALAOUI_OUNNABI_HABATI_ILOUGUI.git
cd ALAOUI_OUNNABI_HABATI_ILOUGUI
```

Depuis la racine du dépôt, créer le fichier de configuration uniquement s'il n'existe pas :

```bash
test -f .env || cp .env.example .env
```

Renseigner les paramètres PostgreSQL dans `.env`, notamment `POSTGRES_USER` et `POSTGRES_PASSWORD`. Le service web est exécuté sur l'hôte, avec PostgreSQL accessible localement. Ne pas conserver de secret dans Git.

Pour un nouvel environnement Python, utiliser le verrou de dépendances correspondant à la livraison Phase 3 (le fichier versionné est `ml/requirements-lock-hashed.txt`) puis les dépendances streaming et simulation :

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --require-hashes -r ml/requirements-lock-hashed.txt
python -m pip install -r streaming/requirements.txt -r simulator/requirements.txt
python -m pip check
python -c "import fastapi, uvicorn, mlflow, psycopg2, dotenv, confluent_kafka; print('Imports OK')"
mlflow --version
```

MLflow 3.18.0 a été utilisé dans l'environnement validé. Si une dépendance web manque, installer une version compatible avec le verrou et refaire `pip check`. Ne pas remplacer un environnement déjà fonctionnel ni mettre à niveau ses dépendances sans nécessité. Voir [LOT 01](phase4-environnement.md).

## 3. Ressources de la Phase 3

Conserver la livraison hors du dépôt, par exemple :

```text
~/DataMLOps-Phase4/
├── ALAOUI_OUNNABI_HABATI_ILOUGUI/
├── delivery/
│   └── DataMLOps-Phase3-Delivery/
│       ├── datasets/
│       │   └── dataset-main.csv
│       └── ... (dump, stockage MLflow et manifestes)
└── mlflow-phase4/
    ├── mlflow.db
    └── artifacts/
```

Télécharger les ressources depuis la release de Phase 3. Vérifier l'archive avec `sha256sum -c SHA256SUMS.txt` dans le répertoire des fichiers téléchargés, puis vérifier les fichiers extraits avec `sha256sum -c MANIFEST.sha256` depuis la racine du manifeste interne. Ne pas poursuivre en cas d'écart d'intégrité.

Le [LOT 02](phase4-restauration-ressources.md) documente les ressources et les contrôles déjà réalisés.

### 3.1. Infrastructure et bases PostgreSQL

Depuis la racine du dépôt :

```bash
docker compose up -d postgres kafka kafka-init
docker compose ps -a
```

Attendre que PostgreSQL et Kafka soient sains. La fin normale du service d'initialisation Kafka doit être distinguée d'un échec.

| Base | Rôle |
|---|---|
| `air_quality` | Base opérationnelle alimentée par le streaming : monitoring en temps réel, dérive et métriques DataOps opérationnelles. |
| `air_quality_phase4` | Copie historique restaurée de Phase 3 : catalogue, qualité et métriques Batch historiques. |

Le schéma opérationnel doit être initialisé par les procédures existantes du projet (voir [Phase 1](phase1-ingestion.md)). Ne jamais importer le dump historique dans la base opérationnelle.

Pour vérifier les bases existantes :

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d postgres -c "\l"'
```

Si la base historique est déjà restaurée, passer directement aux contrôles. Pour une première restauration uniquement, identifier le fichier `air_quality.dump` dans la livraison, puis adapter son chemin :

```bash
find "$HOME/DataMLOps-Phase4/delivery" -name air_quality.dump -type f
```

```bash
# Remplacer ce chemin par celui réellement obtenu.
DUMP_FILE="/chemin/vers/air_quality.dump"
test -f "$DUMP_FILE" && \
  docker compose exec -T postgres sh -c 'createdb -U "$POSTGRES_USER" air_quality_phase4' && \
  docker compose exec -T postgres sh -c 'pg_restore --exit-on-error --no-owner --no-privileges -U "$POSTGRES_USER" -d air_quality_phase4' < "$DUMP_FILE"
```

Ne pas supprimer une base existante pour rejouer cette commande. En cas d'échec, diagnostiquer la restauration avant toute nouvelle tentative.

Contrôler notamment :

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d air_quality_phase4 -c "SELECT COUNT(*) FROM processed_measurements;"'
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d air_quality_phase4 -c "SELECT COUNT(*) FROM sensors;"'
```

Les résultats attendus pour la livraison validée sont 19 687 mesures traitées et 6 capteurs. Les autres contrôles figurent dans le LOT 02.

### 3.2. Stockage MLflow et référence de dérive

Utiliser une copie locale du stockage livré, contenant `mlflow.db` et les artefacts associés, dans `$HOME/DataMLOps-Phase4/mlflow-phase4/`. Ne pas écraser une copie déjà restaurée et validée. Conserver les artefacts à l'emplacement accessible aux URI de la livraison ; consulter le LOT 02 si leur chargement échoue.

Si la copie locale n'existe pas encore, identifier le dossier correspondant dans la livraison :

```bash
find "$HOME/DataMLOps-Phase4/delivery" -name mlflow.db -type f
```

Dans la structure où le fichier SQLite et le dossier `artifacts/` sont voisins, effectuer la copie suivante après avoir adapté le chemin source. Sinon, suivre l'organisation de la livraison.

```bash
MLFLOW_SOURCE="/chemin/vers/le/dossier/mlflow"
MLFLOW_DIR="$HOME/DataMLOps-Phase4/mlflow-phase4"
if [ ! -e "$MLFLOW_DIR" ] && [ -f "$MLFLOW_SOURCE/mlflow.db" ] && [ -d "$MLFLOW_SOURCE/artifacts" ]; then
  cp -a "$MLFLOW_SOURCE" "$MLFLOW_DIR"
fi
```

Vérifier les fichiers :

```bash
ls -ld "$HOME/DataMLOps-Phase4/mlflow-phase4/"{mlflow.db,artifacts}
ls -l "$HOME/DataMLOps-Phase4/delivery/DataMLOps-Phase3-Delivery/datasets/dataset-main.csv"
```

Le dataset de référence doit correspondre à celui de la livraison. Vérifier son empreinte :

```bash
sha256sum "$HOME/DataMLOps-Phase4/delivery/DataMLOps-Phase3-Delivery/datasets/dataset-main.csv"
```

Empreinte attendue : `d96c1b471be300751861cd057fed4873dfaaa34e40f8808e0fec91c818c6f0b9`. L'API extrait uniquement le sous-ensemble Train (13 386 observations) pour calculer la dérive.

## 4. Génération du Data Catalog

Depuis la racine du dépôt, avec la base historique disponible et l'environnement Python actif :

```bash
source .venv/bin/activate
python catalog/collect_metadata.py
python catalog/collect_lineage.py
python catalog/collect_quality.py
ls -lh catalog/*.json
```

Les trois fichiers JSON sont des instantanés de métadonnées, de lineage et de qualité. Le catalogue documente la base historique ; une fraîcheur ancienne des événements historiques n'indique pas une panne du streaming en direct.

Ces fichiers sont régénérables et restent hors Git. Depuis l'intégration du LOT 08, le catalogue est servi par le portail FastAPI ; le serveur HTTP séparé sur le port 8501 décrit dans les premiers LOTs n'est plus nécessaire.

## 5. Démarrage de la plateforme

Ouvrir des terminaux séparés dans la racine du dépôt. Ne pas lancer de doublons si les services sont déjà actifs.

### Terminal 1 — MLflow

```bash
source .venv/bin/activate
mlflow server \
  --backend-store-uri "sqlite:///$HOME/DataMLOps-Phase4/mlflow-phase4/mlflow.db" \
  --artifacts-destination "$HOME/DataMLOps-Phase4/mlflow-phase4/artifacts" \
  --host 127.0.0.1 --port 15001 --workers 1
```

Vérifier [MLflow](http://127.0.0.1:15001) : modèle `air_quality_anomaly_detector`, version 1, état READY, stage Production dans l'environnement historique validé. Le stage Production est un statut du registre expérimental, pas une certification de fiabilité.

### Terminal 2 — Portail FastAPI

```bash
source .venv/bin/activate
export AIRQUALITY_MLFLOW_URI=http://127.0.0.1:15001
export AIRQUALITY_REFERENCE_DATASET="$HOME/DataMLOps-Phase4/delivery/DataMLOps-Phase3-Delivery/datasets/dataset-main.csv"
python -m uvicorn dashboards.server:app --host 127.0.0.1 --port 8502
```

Adapter le chemin du dataset si la livraison est extraite ailleurs. La configuration du portail ne modifie pas les sources historiques ni le registre.

### Terminal 3 — Consumer streaming (pour les données en direct)

```bash
source .venv/bin/activate
POSTGRES_DB=air_quality python streaming/consumer.py --batch 6
```

### Terminal 4 — Simulateur de capteurs (pour la démonstration)

```bash
source .venv/bin/activate
POSTGRES_DB=air_quality python simulator/producer.py --interval 2 --duration 180
```

Le scénario de trois minutes produit des mesures synthétiques. Vérifier l'arrivée de nouvelles mesures dans la vue Air Quality ; attendre au moins 200 valeurs finies dans la sélection pour obtenir une distance KS sur les variables concernées. Une fenêtre vide ou un échantillon insuffisant est un état attendu, pas une valeur de dérive nulle.

Le consumer et le simulateur ne sont pas nécessaires à la consultation des ressources historiques. Le portail utilise des métriques Batch déjà enregistrées ; il ne nécessite pas de lancer un nouveau DAG Airflow ni de réentraîner un modèle.

## 6. Parcours de démonstration

| Accès | Vérification |
|---|---|
| [Portail](http://127.0.0.1:8502/) | Accès aux quatre modules et retour au portail depuis chacun. |
| [Data Catalog](http://127.0.0.1:8502/catalog/) | Tables, colonnes, lineage, complétude et fraîcheur du dernier instantané. |
| [Air Quality Monitoring](http://127.0.0.1:8502/air-quality) | Filtrage par capteur, mesures récentes, graphiques, carte, anomalies et incidents. |
| [ML Model Monitoring](http://127.0.0.1:8502/ml-monitoring) | Registre, métriques Validation/Test, comparaison de modèles et dérive sur les observations récentes. |
| [DataOps Monitoring](http://127.0.0.1:8502/dataops) | Métriques streaming en source opérationnelle, Batch en source historique, heartbeat et journal. |
| [Swagger](http://127.0.0.1:8502/docs) | Contrats et réponses des API de monitoring. |

## 7. Vérification de l'intégration

Avec PostgreSQL, les deux bases, le catalogue généré, MLflow et le portail disponibles, lancer depuis un autre terminal :

```bash
source .venv/bin/activate
AIRQUALITY_INTEGRATION_URL=http://127.0.0.1:8502 python -m unittest discover -s dashboards/tests -p "test_phase4_integration.py" -v
```

Résultat constaté le 26/12/2026 : **15 tests sur 15 réussis en 2,014 secondes, sans erreur ni échec**. La durée dépend de l'environnement. Les tests couvrent le portail, les fichiers du catalogue, les API de monitoring et leurs contrats, y compris les états sans données et les paramètres invalides.

## 8. Arrêt et dépannage

- Utiliser `Ctrl+C` dans les terminaux du simulateur, du consumer, d'Uvicorn et de MLflow pour les arrêter.
- Utiliser `docker compose stop` si l'infrastructure ne doit plus fonctionner. Ne pas supprimer les volumes PostgreSQL.
- En cas d'erreur PostgreSQL 503, contrôler l'état du conteneur, les paramètres locaux et les deux bases.
- Si le catalogue ne s'affiche pas, vérifier la génération des trois JSON, puis recharger la page.
- Si le ML Monitoring ne s'affiche pas, vérifier MLflow sur le port 15001, le modèle enregistré et l'accès à ses artefacts.
- Si la dérive n'est pas calculée, vérifier le dataset de référence, la fraîcheur des mesures et la taille de l'échantillon.
- En l'absence de Batch opérationnel récent, choisir la source historique dans DataOps et la période adaptée. Une absence d'écriture n'est pas un échec de traitement.

## 9. Périmètre et limites

Les dashboards fournissent des consultations en lecture seule des sources existantes. Les statistiques de dérive signalent un changement de distribution, pas une baisse démontrée des performances du modèle. Les succès Batch sont calculés à partir des tentatives consignées ; les métriques streaming ne recensent pas exhaustivement les échecs, et le portail n'interroge pas directement les DagRuns Airflow. Les tests d'intégration ne constituent ni un test de charge ni une validation de bout en bout de toute l'orchestration Airflow. Les mesures de démonstration sont simulées.

Pour approfondir : [Data Catalog](phase4-data-catalog.md), [Lineage et Quality](phase4-lineage-quality.md), [Air Quality](phase4-air-quality-monitoring.md), [ML Monitoring](phase4-ml-model-monitoring.md), [DataOps](phase4-dataops-monitoring.md) et [Tests](phase4-tests-integration.md).
