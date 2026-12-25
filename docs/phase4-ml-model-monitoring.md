# Surveillance des modèles ML

**LOT 06 — KAN-51**

## 1. Objectif

Présenter les performances du modèle de détection d'anomalies enregistré dans MLflow et surveiller les changements de distribution des nouvelles mesures. Le dashboard constitue un espace indépendant de Data Catalog et d'Air Quality Monitoring.

Le modèle et les résultats scientifiques de la Phase 3 sont réutilisés sans réentraînement ni modification du seuil de décision.

## 2. Architecture

```mermaid
flowchart LR
    M["MLflow Tracking / Registry"] --> A["API FastAPI de monitoring ML"]
    T["Dataset Phase 3 : Train"] --> A
    K["Kafka / Consumer"] --> P[("PostgreSQL : air_quality")]
    P --> A
    A --> D["ML Model Monitoring"]
```

| Fichier | Responsabilité |
|---|---|
| `dashboards/ml_monitoring.html` | Dashboard indépendant : performances, comparaison, Data Drift et registre |
| `dashboards/ml_monitoring.py` | Lecture de MLflow et calcul de dérive des données |
| `dashboards/server.py` | Intégration du routeur et service de la page web |

L'API utilise la copie locale restaurée de MLflow sur le port 15001. Le calcul de dérive utilise le fichier historique livré et la base opérationnelle `air_quality`. Les lectures PostgreSQL sont en mode lecture seule. Aucune prédiction ni écriture dans le registre n'est effectuée par ce dashboard.

## 3. Démarrage en local

Depuis la racine du dépôt, avec l'environnement virtuel et les ressources du LOT 02 disponibles :

Terminal MLflow :

```bash
source .venv/bin/activate
mlflow server \
  --backend-store-uri "sqlite:///$HOME/DataMLOps-Phase4/mlflow-phase4/mlflow.db" \
  --artifacts-destination "$HOME/DataMLOps-Phase4/mlflow-phase4/artifacts" \
  --host 127.0.0.1 --port 15001 --workers 1
```

Infrastructure de données :

```bash
docker compose up -d postgres kafka kafka-init
```

FastAPI :

```bash
source .venv/bin/activate
python -m uvicorn dashboards.server:app --host 127.0.0.1 --port 8502
```

Pour obtenir de nouvelles mesures, exécuter dans deux terminaux distincts :

```bash
source .venv/bin/activate
POSTGRES_DB=air_quality python streaming/consumer.py --batch 6
```

```bash
source .venv/bin/activate
POSTGRES_DB=air_quality python simulator/producer.py --interval 2 --duration 180
```

Le dashboard est disponible à l'adresse [http://127.0.0.1:8502/ml-monitoring](http://127.0.0.1:8502/ml-monitoring). La simulation fournit des mesures synthétiques ; elle ne représente pas une station environnementale réelle. MLflow et le dashboard peuvent être consultés sans démarrer le simulateur, mais la dérive nécessite suffisamment de mesures dans la période choisie.

## 4. Informations du modèle

Le registre fournit dynamiquement la version READY en Production de `air_quality_anomaly_detector` (la version la plus élevée si plusieurs existent). Les métriques sont lues depuis le run associé. La collecte est mise en cache par intervalles d'une minute.

Configuration constatée lors de la validation :

| Paramètre | Valeur |
|---|---|
| Modèle | air_quality_anomaly_detector |
| Version | 1 |
| Stage | Production |
| Expérience | EXP06 |
| Algorithme | Random Forest |
| Variables | 6 (Baseline) |
| Arbres | 100 |
| Seuil | 0,28 |
| Run ID | aa061d3b9ea24d84abbfe602d919ad01 |

## 5. Performances scientifiques

Les indicateurs proviennent de l'évaluation historique de la Phase 3, et non de nouvelles prédictions produites par le dashboard.

| Métrique | Validation optimisée | Test |
|---|---:|---:|
| Accuracy | 97,58 % | 94,86 % |
| Precision anomalie | 100,00 % | 93,55 % |
| Recall anomalie | 43,80 % | 28,86 % |
| F1-score anomalie | 60,92 % | 44,11 % |
| ROC-AUC | 66,30 % | 66,20 % |
| Average Precision | 46,46 % | 40,42 % |

Matrice de confusion sur Test (2 859 observations) :

| Classe réelle | Normal prédit | Anomalie prédite |
|---|---:|---:|
| Normal | 2 654 | 4 |
| Anomalie | 143 | 58 |

Une précision élevée ne compense pas le rappel faible. Les 143 anomalies manquées sur Test correspondent aux cas de capteur bloqué de cette campagne. Les capteurs silencieux sans observation reçue sont hors du périmètre du classificateur.

Les artefacts MLflow fournissent la comparaison des neuf configurations, l'exploration des 99 seuils, les résultats par type d'anomalie et la comparaison Validation/Test. L'exploration interactive ne change pas le seuil déployé. Les mesures de coût de calcul sont des résultats de batch local, pas des mesures de latence HTTP.

## 6. Data Drift

### Référence historique

Le fichier `dataset-main.csv` livré contient 19 053 observations. La référence correspond uniquement à Train (13 386 observations), sélectionnées par la frontière chronologique exclusive du 10 décembre 2026 à 12:26:59.174 UTC.

L'empreinte SHA-256 du fichier est vérifiée avant son utilisation :

```text
d96c1b471be300751861cd057fed4873dfaaa34e40f8808e0fec91c818c6f0b9
```

Le modèle d'origine est identifié par son empreinte ; l'interface indique si la référence EXP06 correspond au modèle actuellement enregistré. La référence n'est pas recalculée à partir des nouvelles mesures.

### Échantillon à surveiller

Les dernières mesures reçues sont lues depuis `air_quality.processed_measurements`. L'utilisateur peut choisir un capteur ou tous les capteurs, et une fenêtre de 15 minutes, 1 heure, 6 heures ou 24 heures. La sélection par capteur s'applique aux deux échantillons. Le calcul traite au maximum les 20 000 lignes récentes de la fenêtre et indique si cette limite est atteinte.

Les six variables observées sont PM2.5, PM10, NO₂, O₃, température et humidité. Les valeurs finies sont comparées sans supprimer les anomalies. Les valeurs manquantes/non finies sont analysées séparément ; la population des mesures reçues peut différer de celle du dataset préparé.

### Méthode

La distance de Kolmogorov-Smirnov empirique (KS) est le maximum de l'écart absolu entre les fonctions de répartition empiriques des deux échantillons :

```text
D = max_x |F_train(x) - F_recent(x)|
```

La distance varie entre 0 et 1. Une distance est calculée si chaque échantillon contient au moins 200 valeurs finies pour la variable concernée. L'interface montre les distributions sur les intervalles définis par les déciles de Train, les médianes et les taux de valeurs manquantes.

| Distance KS | État |
|---|---|
| D < 0,10 | Stable selon le seuil de surveillance |
| 0,10 ≤ D < 0,20 | À surveiller |
| D ≥ 0,20 | Dérive élevée |
| Échantillon insuffisant | Distance non calculée |

Les écarts absolus de taux de valeurs manquantes sont surveillés séparément à partir de 2 points de pourcentage et considérés élevés à partir de 5 points. Ces seuils et le minimum d'échantillonnage sont des choix heuristiques de monitoring, non des tests de significativité ni des seuils sanitaires.

Le Data Drift est actualisé toutes les 30 secondes dans les vues concernées, avec possibilité de pause et actualisation manuelle. En l'absence de mesures récentes, la dérive est indiquée comme non calculable. Les indicateurs historiques restent distincts.

## 7. Interface et API

L'interface web est organisée en cinq vues : vue d'ensemble, performance du modèle, comparaison des modèles, Data Drift et Model Registry. Elle propose matrices de confusion, graphiques, exploration des seuils, filtres et exports CSV. Les animations sont destinées à faciliter la lecture et ne modifient pas la source des données.

| Méthode | Route | Description |
|---|---|---|
| GET | `/ml-monitoring` | Dashboard indépendant |
| GET | `/api/ml-monitoring` | Version, métriques historiques et artefacts de MLflow |
| GET | `/api/ml-monitoring/drift` | Échantillons, distances KS, distributions et manquants |

L'API de drift accepte `minutes` (1 à 1440, 15 par défaut) et `sensor_id` (facultatif). Une erreur de lecture est signalée par une réponse HTTP 503 plutôt que des valeurs artificielles.

Les paramètres optionnels `AIRQUALITY_MLFLOW_URI`, `AIRQUALITY_REGISTERED_MODEL` et `AIRQUALITY_REFERENCE_DATASET` permettent de configurer les sources locales. Les identifiants de connexion PostgreSQL restent dans l'environnement du projet et hors Git.

La documentation interactive de FastAPI est disponible à `http://127.0.0.1:8502/docs`.

## 8. Validation locale

- Découpage chronologique vérifié : 13 386 lignes Train, 2 808 Validation et 2 859 Test.
- Lecture du registre et des métriques de la version 1 réussie.
- Quatre tables d'artefacts d'évaluation récupérées avec succès.
- API Data Drift validée sans mesures récentes, puis avec des mesures issues du pipeline Kafka/PostgreSQL.
- Vérification du tableau de bord sur Ubuntu : métriques, distributions et états de dérive affichés.
- Comparaison du calcul KS du dashboard et de `scipy.stats.ks_2samp` sur une fenêtre récente de 60 minutes :

| Variable | Train (min / médiane / max) | Récent (min / médiane / max) | KS dashboard | KS SciPy |
|---|---|---|---:|---:|
| Température | 20,9 / 22,8 / 24,8 | 17,4 / 19,0 / 20,5 | 1,000000 | 1,000000 |
| Humidité | 46,3 / 58,6 / 149,2 | 61,7 / 69,9 / 77,0 | 0,952726 | 0,952726 |

Les distances calculées coïncident. L'absence de recouvrement des valeurs de température explique une distance KS égale à 1. Les valeurs atypiques du dataset expérimental sont conservées par la méthode ; par exemple, l'humidité de référence atteint 149,2 %, ce qui n'est pas une valeur physique normale. Ces résultats sont propres aux données simulées de la fenêtre contrôlée et ne sont pas des mesures environnementales réelles.

Des tests avec données de substitution ont également vérifié les valeurs à égalité, l'absence d'échantillons, les taux de valeurs manquantes et la génération des réponses API. Aucune validation exhaustive sur des volumes de production n'a été réalisée.

## 9. Limites et perspectives

- Les métriques Precision, Recall et F1-score proviennent du jeu historique ; la performance en ligne exige des prédictions ML appariées avec une vérité terrain, ce que ce dashboard ne collecte pas.
- La dérive des entrées ne démontre pas à elle seule une baisse de précision ou un changement de relation entre entrées et labels.
- Les données de référence et les données nouvelles proviennent de simulations. Une validation sur des campagnes indépendantes est nécessaire pour juger la généralisation.
- Le statut Production du registre correspond au cycle de vie expérimental du projet, pas à une certification ou une preuve de disponibilité de l'API de prédiction.
- Aucun réentraînement, changement du seuil du modèle ou promotion automatique n'est déclenché.
