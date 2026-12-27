# Contrat de données Machine Learning — Phase 3

## 1. Objectif et périmètre

L'objectif est de développer un modèle supervisé de classification
binaire des anomalies dans les mesures de qualité de l'air.

Les données proviennent de capteurs IoT simulés et non de capteurs
physiques déployés sur le terrain.

Ce document complète le contrat de données de la Phase 1.

Référence Git analysée :
f80c9ebf67f50ca9d3c8e8fe0324d43629128f8f

Sources analysées :

- docs/contrat-donnees.md
- simulator/producer.py
- streaming/consumer.py
- sql/01_schema.sql
- sql/02_seed_sensors.sql

Les choix méthodologiques devront être confirmés expérimentalement.

## 2. Sources de données

| Table | Utilisation |
|---|---|
| sensors | Référentiel des capteurs |
| raw_measurements | Traçabilité |
| processed_measurements | Variables explicatives |
| ground_truth_anomalies | Labels supervisés |
| anomalies | Comparaison avec les règles métier |
| daily_aggregates | Agrégats quotidiens |
| stream_progress | Orchestration Airflow |
| pipeline_metrics | Monitoring DataOps |

Le simulateur publie dans raw_data.
Le consumer valide les mesures, alimente PostgreSQL
et publie dans processed_data.

La clé primaire des mesures traitées est composée
de sensor_id et event_ts.

La colonne is_anomaly est initialisée à False
dans la version analysée du consumer.
Elle ne constitue pas la vérité terrain du modèle.

## 3. Référentiel des capteurs

| Capteur | Localisation | Zone |
|---|---|---|
| CAP_001 | Anza - zone portuaire | industrielle |
| CAP_002 | Agadir centre | trafic |
| CAP_003 | Hay Mohammadi | residentielle |
| CAP_004 | Inezgane - gare routière | trafic |
| CAP_005 | Ait Melloul - centre | residentielle |
| CAP_006 | Ait Melloul - zone industrielle | industrielle |

| Polluant (µg/m³) | Industrielle | Trafic | Résidentielle |
|---|---:|---:|---:|
| PM2.5 | 30 | 22 | 12 |
| PM10 | 55 | 40 | 25 |
| NO2 | 45 | 60 | 20 |
| O3 | 60 | 50 | 70 |

Le simulateur tient compte du trafic, de l'ensoleillement
et du bruit aléatoire gaussien.

Intervalle par défaut : 2 secondes.
Probabilité de déclenchement des anomalies : 3 %.

Cette probabilité ne représente pas nécessairement
la proportion finale des anomalies.

## 4. Typologie des anomalies

| Type | Comportement | Traitement envisagé |
|---|---|---|
| pic_soudain | Facteur multiplicatif de 4 à 8 | Classification |
| valeur_impossible | Valeur hors limites physiques | Classification |
| valeur_manquante | Mesure NULL | Prétraitement |
| incoherence_pm | PM2.5 supérieur à PM10 | Classification |
| capteur_bloque | Valeurs répétées sur 5 à 15 cycles supplémentaires | Analyse temporelle |
| capteur_silencieux | Absence de message puis silence de 10 à 30 cycles | Monitoring |

Les capteurs silencieux ne produisent pas de mesure
pendant leur période de silence.

La détection des capteurs bloqués nécessite un historique.
Les moyennes glissantes seules ne garantissent pas leur détection.

## 5. Dictionnaire des variables explicatives

### 5.1. Modèle de référence

| Variable | Type SQL | Unité | Plage de validation |
|---|---|---|---|
| pm2_5 | REAL | µg/m³ | 0 à 1000 |
| pm10 | REAL | µg/m³ | 0 à 1000 |
| no2 | REAL | µg/m³ | 0 à 1000 |
| o3 | REAL | µg/m³ | 0 à 1000 |
| temperature | REAL | °C | -40 à 60 |
| humidity | REAL | % | 0 à 100 |

Les plages correspondent aux règles du consumer.
Les valeurs hors plage ne doivent pas être supprimées
automatiquement, car elles peuvent représenter des anomalies.

### 5.2. Modèle enrichi

| Variable | Type SQL | Description |
|---|---|---|
| pm2_5_avg_1h | REAL | Moyenne glissante PM2.5 |
| pm10_avg_1h | REAL | Moyenne glissante PM10 |
| no2_avg_1h | REAL | Moyenne glissante NO2 |

Les moyennes sont calculées par capteur sur les mesures valides.
La mesure courante est incluse lorsqu'elle est valide.

La fenêtre est conservée en mémoire et dépend de l'historique,
des redémarrages et de l'ordre de traitement des messages.

Les configurations à six et neuf variables seront comparées.

### 5.3. Métadonnées

- sensor_id : identification du capteur.
- event_ts : découpage chronologique.
- zone_type : contexte environnemental optionnel.

Ces métadonnées sont exclues des variables initiales.

## 6. Construction de la variable cible

La variable cible est nommée target.

| Valeur | Signification |
|---|---|
| 0 | Absence d'anomalie injectée correspondante |
| 1 | Présence d'anomalie injectée correspondante |

Les labels proviennent de ground_truth_anomalies.

La classe 0 ne garantit pas la conformité physique
ou sanitaire de la mesure.

Le type d'anomalie est réservé à l'analyse des performances.

Les anomalies silencieuses sont traitées séparément,
car elles ne produisent pas de mesure à classifier.

## 7. Jointure temporelle

Le simulateur enregistre le timestamp original dans PostgreSQL,
mais transmet le timestamp Kafka avec une précision milliseconde.

La correspondance proposée repose sur sensor_id et sur
la troncature du timestamp du Ground Truth à la milliseconde.

Requête SQL de référence :

    SELECT
        p.sensor_id,
        p.event_ts,
        p.pm2_5,
        p.pm10,
        p.no2,
        p.o3,
        p.temperature,
        p.humidity,
        p.pm2_5_avg_1h,
        p.pm10_avg_1h,
        p.no2_avg_1h,
        CASE WHEN EXISTS (
            SELECT 1
            FROM ground_truth_anomalies AS g
            WHERE g.sensor_id = p.sensor_id
              AND p.event_ts =
                  date_trunc('milliseconds', g.event_ts)
              AND g.injected_type <> 'capteur_silencieux'
        ) THEN 1 ELSE 0 END AS target
    FROM processed_measurements AS p
    ORDER BY p.event_ts, p.sensor_id;

EXISTS évite la multiplication des lignes en cas
de plusieurs événements correspondants.

Cette requête reste à valider sur les données du projet.

Les événements non appariés et les ambiguïtés éventuelles
devront être quantifiés avant la validation des labels.

## 8. Prétraitement des données

Le prétraitement sera intégré dans des pipelines Scikit-learn.

Opérations prévues :

- Vérification des types et de l'unicité des mesures.
- Contrôle des valeurs manquantes et non finies.
- Imputation ajustée exclusivement sur le Train.
- Étude des indicateurs de valeurs manquantes.
- Standardisation selon les besoins du modèle.
- Conservation des valeurs anormales exploitables.
- Gestion éventuelle du déséquilibre des classes.

Les opérations de rééquilibrage seront limitées au Train.

Le prétraitement et l'ordre des variables devront rester
identiques entre l'entraînement et l'inférence.

## 9. Prévention du Data Leakage

| Variable exclue | Justification |
|---|---|
| target | Variable cible |
| injected_type | Information sur la classe réelle |
| metric du Ground Truth | Information sur l'anomalie injectée |
| is_anomaly | Indicateur de détection |
| is_valid | Résultat des règles de validation |
| validation_errors | Résultat des règles de validation |
| ingested_at | Métadonnée technique |
| processed_at | Métadonnée technique |
| created_at | Métadonnée du Ground Truth |

L'exclusion des résultats de validation permet d'évaluer
un modèle initial indépendant des règles métier explicites.

Le découpage proposé est chronologique.

| Ensemble | Proportion indicative |
|---|---:|
| Train | 70 % |
| Validation | 15 % |
| Test | 15 % |

Les frontières temporelles seront communes aux capteurs.

Les épisodes de capteurs bloqués ne devront pas être
répartis entre plusieurs ensembles.

Les proportions pourront être adaptées selon le volume
disponible et la distribution des classes.

Aucune variable temporelle ne devra exploiter
des observations futures.

Le Test sera réservé à l'évaluation finale.

## 10. Protocole expérimental

| Modèle | Rôle |
|---|---|
| DummyClassifier | Référence minimale |
| LogisticRegression | Classification linéaire |
| RandomForestClassifier | Classification non linéaire |

Deux configurations seront comparées :

- Configuration A : six mesures physiques.
- Configuration B : six mesures et trois moyennes glissantes.

La métrique principale sera le F1-score de la classe anomalie.

Métriques complémentaires :

- Precision.
- Recall.
- Accuracy.
- ROC-AUC.
- Average Precision.
- Matrice de confusion.

Les paramètres, métriques et artefacts seront enregistrés
avec MLflow Tracking.

Le modèle retenu sera versionné dans MLflow Model Registry
avec validation des transitions Staging et Production.

L'inférence sera intégrée dans FastAPI.

L'orchestration sera assurée par Airflow avec un opérateur
personnalisé pour l'intégration de MLflow.

Aucun modèle final n'est sélectionné à ce stade.

## 11. Limites et points de vigilance

| Référence | Observation |
|---|---|
| PV-01 | Différence de précision des timestamps |
| PV-02 | Absence de mesures des capteurs silencieux |
| PV-03 | Taux d'injection différent de la prévalence réelle |
| PV-04 | Absence de graine aléatoire explicite |
| PV-05 | Ground Truth enregistré avant confirmation Kafka |
| PV-06 | is_anomaly initialisé à False |
| PV-07 | Moyennes calculées sur les mesures valides |
| PV-08 | Inclusion de la mesure courante dans les moyennes |
| PV-09 | Perte de la fenêtre lors du redémarrage |
| PV-10 | Hypothèse d'ordre temporel des mesures |
| PV-11 | Absence de détection du silence dans le consumer analysé |
| PV-12 | Absence d'unicité temporelle dans le Ground Truth |
| PV-13 | Absence de clés étrangères entre les tables concernées |
| PV-14 | Absence d'index dédié à la jointure du Ground Truth |

Ces observations résultent d'une analyse statique du code.

Leurs conséquences devront être vérifiées expérimentalement.

Toute modification des composants partagés devra être
coordonnée avec les autres membres du groupe.

## 12. Critères de validation

| Contrôle | Résultat attendu |
|---|---|
| Conformité au schéma PostgreSQL | Vérifiée |
| Unicité des mesures extraites | Vérifiée |
| Correspondance des labels | Vérifiée |
| Événements non appariés | Quantifiés et expliqués |
| Distribution des classes | Documentée |
| Présence des deux classes par ensemble | Vérifiée |
| Chevauchement temporel | Aucun |
| Doublons entre les ensembles | Aucun |
| Utilisation de données futures | Aucune |
| Variables cibles parmi les Features | Aucune |
| Prétraitement ajusté uniquement sur Train | Vérifié |
| Compatibilité entraînement et inférence | Vérifiée |

Ce contrat constitue une base de conception pour les lots
suivants de la Phase 3.

La validation expérimentale sera réalisée sur les données
produites par le pipeline IoT du projet.
