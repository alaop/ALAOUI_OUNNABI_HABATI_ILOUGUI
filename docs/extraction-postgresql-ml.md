# Extraction PostgreSQL pour le Machine Learning

**Projet :** DataMLOps - Surveillance de la qualité de l'air<br>
**Phase :** Phase 3 - Machine Learning et MLOps<br>
**Responsabilité :** Extraction et validation des données<br>
**Statut :** Documentation technique finalisee apres validation experimentale<br>
**Date :** 10 décembre 2026

## 1. Objectifs

Cette étape prépare les données nécessaires à l'entraînement
des modèles de détection d'anomalies dans les mesures de
qualité de l'air.

Les objectifs sont les suivants :

- Extraire les observations depuis PostgreSQL.
- Respecter le contrat de données du projet.
- Construire une cible binaire à partir des anomalies injectées.
- Préserver les mesures originales et les valeurs manquantes.
- Assurer la traçabilité des campagnes expérimentales.
- Produire un dataset exploitable par les modèles de classification.
- Vérifier la reproductibilité de l'extraction.

L'extraction ne réalise ni imputation, ni normalisation,
ni entraînement de modèles.

## 2. Architecture technique

La chaîne expérimentale repose sur les composants suivants :

    Simulateur IoT
          |
          v
    Kafka - raw_data
          |
          v
    Consumer Python
          |
          v
    PostgreSQL
          |
          v
    ml/config.py
          |
          v
    ml/extract.py
          |
          v
    Dataset Pandas / CSV
          |
          v
    Préparation des données ML

Les mesures sont produites par le simulateur, transportées
par Kafka, traitées par le consumer puis enregistrées dans
PostgreSQL.

Le module d'extraction exploite principalement deux tables :

| Table | Rôle |
|---|---|
| processed_measurements | Observations et variables explicatives |
| ground_truth_anomalies | Anomalies injectées par le simulateur |

La table sensors fournit le référentiel des capteurs.

La table raw_measurements permet de vérifier les comptages
de la chaîne d'ingestion.

La table anomalies ne constitue pas la source de vérité
utilisée pour construire la cible ML.

## 3. Environnement expérimental

Les expérimentations ont été réalisées dans une machine
virtuelle Ubuntu, avec des services Docker isolés.

| Composant | Version ou configuration |
|---|---|
| Ubuntu | 24.04.5 LTS |
| Python | 3.12.3 |
| PostgreSQL | 16.15 |
| Kafka | 3.9.1 |
| Psycopg2-binary | 2.9.10 |
| Pandas | 2.2.3 |
| Pytest | 9.2.0 |
| Mémoire virtuelle | Environ 5,8 Gio |
| Processeurs virtuels | 4 |

Les services expérimentaux sont distincts des services
utilisés par les autres membres du projet.

| Service | Configuration |
|---|---|
| PostgreSQL | 127.0.0.1:5433 |
| Kafka | 127.0.0.1:19092 |
| Base expérimentale | air_quality_ml |
| Topic source | raw_data |
| Partitions Kafka | 3 |
| Capteurs simulés | 6 |

Les scripts du simulateur et du consumer utilisés pendant
les campagnes proviennent de la révision de référence :

    f80c9ebf67f50ca9d3c8e8fe0324d43629128f8f

Les données, journaux et paramètres privés sont conservés
hors du dépôt Git.

## 4. Configuration PostgreSQL

Le module ml/config.py définit une configuration immuable
à travers la classe DatabaseConfig.

Les paramètres sont externalisés :

| Variable | Description |
|---|---|
| POSTGRES_HOST | Adresse du serveur |
| POSTGRES_PORT | Port PostgreSQL |
| POSTGRES_DB | Nom de la base |
| POSTGRES_USER | Utilisateur |
| POSTGRES_PASSWORD | Mot de passe |
| POSTGRES_CONNECT_TIMEOUT | Délai de connexion facultatif |

Les variables d'environnement sont prioritaires sur les
valeurs chargées depuis un fichier de configuration.

Les paramètres obligatoires, le port et le délai de
connexion font l'objet de validations.

Le mot de passe est exclu de la représentation textuelle
de l'objet DatabaseConfig.

Cette protection ne constitue pas un chiffrement du secret.
Les fichiers contenant les identifiants ne doivent pas être
publiés dans Git ni affichés dans les journaux.

Les transactions d'extraction sont ouvertes en lecture seule,
avec le niveau d'isolation REPEATABLE READ.

## 5. Protocole de collecte

Deux campagnes expérimentales distinctes ont été organisées.

| Paramètre | Pilote | Principale |
|---|---:|---:|
| Durée programmée | 120 s | 1800 s |
| Intervalle de simulation | 1 s | 0,5 s |
| Taux de déclenchement des anomalies | 0,10 | 0,03 |
| Taille maximale des lots consumer | 50 | 50 |
| Nombre de capteurs | 6 | 6 |

La campagne pilote vérifie le fonctionnement de la chaîne
avant la collecte principale.

La campagne principale vise à constituer un dataset plus
volumineux pour les expérimentations ML.

Un objectif expérimental minimal de 15000 observations a
été retenu. Il s'agit d'un choix méthodologique du projet.

Le taux de déclenchement des anomalies ne correspond pas
directement à la proportion finale d'observations anormales.

Certaines anomalies persistent pendant plusieurs cycles,
notamment les blocages de capteurs.

Les campagnes sont séparées par leurs bornes temporelles.
Les observations pilotes ne doivent pas être intégrées
au dataset principal destiné à l'entraînement.

## 6. Résultats de la campagne pilote

La campagne pilote a été réalisée le 10 décembre 2026.

| Indicateur | Résultat |
|---|---:|
| Messages produits | 634 |
| Messages consommés | 634 |
| Mesures brutes enregistrées | 634 |
| Mesures traitées enregistrées | 634 |
| Mesures valides | 599 |
| Mesures invalides | 35 |
| Anomalies injectées enregistrées | 154 |
| Observations de classe 0 | 485 |
| Observations de classe 1 | 149 |
| Proportion de classe 1 | 23,50 % |
| Variables explicatives | 9 |
| Colonnes du dataset | 12 |
| Capteurs représentés | 6 |
| Doublons dans le dataset | 0 |

Les offsets Kafka observés à la fin de la campagne pilote
présentent un retard nul sur les trois partitions.

### 6.1. Correspondance des anomalies

| Type | Injectées | Appariées | Non appariées |
|---|---:|---:|---:|
| capteur_bloque | 104 | 104 | 0 |
| capteur_silencieux | 5 | 0 | 5 |
| incoherence_pm | 7 | 7 | 0 |
| pic_soudain | 10 | 10 | 0 |
| valeur_impossible | 11 | 11 | 0 |
| valeur_manquante | 17 | 17 | 0 |
| Total | 154 | 149 | 5 |

Les cinq anomalies silencieuses ne correspondent pas à
des observations mesurées. Leur absence dans le dataset
de classification est attendue.

### 6.2. Distribution par capteur

| Capteur | Observations |
|---|---:|
| CAP_001 | 104 |
| CAP_002 | 83 |
| CAP_003 | 90 |
| CAP_004 | 119 |
| CAP_005 | 119 |
| CAP_006 | 119 |
| Total | 634 |

### 6.3. Valeurs manquantes

| Variable | Valeurs manquantes |
|---|---:|
| pm2_5 | 4 |
| pm10 | 1 |
| no2 | 2 |
| o3 | 3 |
| temperature | 3 |
| humidity | 4 |
| pm2_5_avg_1h | 0 |
| pm10_avg_1h | 0 |
| no2_avg_1h | 0 |
| Total | 17 |

Les 17 anomalies de type valeur_manquante ont été
vérifiées individuellement par les tests d'intégration.

Aucune observation n'a été supprimée pendant l'extraction.

## 7. Campagne principale

<!-- MAIN_CAMPAIGN_RESULTS_BEGIN -->

**Statut : VALIDATION_EXPERIMENTALE_REUSSIE**

### Resultats de la campagne principale

La campagne principale a ete realisee le 10 decembre 2026 dans un environnement experimental isole.

| Indicateur | Resultat |
|---|---:|
| Debut UTC | 2026-12-10T12:05:41+00:00 |
| Fin UTC | 2026-12-10T12:35:44+00:00 |
| Duree totale | 1803 s |
| Messages produits | 19053 |
| Messages consommes | 19053 |
| Objectif minimal | 15000 |
| Observations extraites | 19053 |
| Colonnes | 12 |
| Variables explicatives | 9 |
| Metadonnees | 2 |
| Variable cible | 1 |
| Capteurs | 6 |
| Classe normale | 17761 |
| Classe anomalie | 1292 |
| Taux d'anomalies | 6.78 % |
| Mesures invalides | 271 |
| Cellules manquantes | 98 |
| Valeurs infinies | 0 |
| Doublons | 0 |
| Controles finaux reussis | 38/38 |

### Coherence Kafka et PostgreSQL

| Partition | Committed | End | Lag |
|---:|---:|---:|---:|
| 0 | 3245 | 3245 | 0 |
| 1 | 6567 | 6567 | 0 |
| 2 | 9875 | 9875 | 0 |

| Table PostgreSQL | Nombre de lignes |
|---|---:|
| `raw_measurements` | 19687 |
| `processed_measurements` | 19687 |
| `ground_truth_anomalies` | 1539 |
| `sensors` | 6 |
| `anomalies` | 0 |

Les comptages cumules incluent les 634 observations de la campagne pilote. Les offsets Kafka et les comptages raw et processed concordent sur 19687 observations.

### Distribution des observations par capteur

| Capteur | Observations |
|---|---:|
| CAP_001 | 3215 |
| CAP_002 | 3171 |
| CAP_003 | 3145 |
| CAP_004 | 3202 |
| CAP_005 | 3194 |
| CAP_006 | 3126 |

### Qualite des variables explicatives

| Variable | Valeurs manquantes | Valeurs infinies |
|---|---:|---:|
| `pm2_5` | 13 | 0 |
| `pm10` | 15 | 0 |
| `no2` | 21 | 0 |
| `o3` | 15 | 0 |
| `temperature` | 18 | 0 |
| `humidity` | 16 | 0 |
| `pm2_5_avg_1h` | 0 | 0 |
| `pm10_avg_1h` | 0 | 0 |
| `no2_avg_1h` | 0 | 0 |

Les valeurs manquantes et les mesures invalides sont conservees pour la preparation ML.

### Audit des labels

| Type | Total | Apparies | Non apparies |
|---|---:|---:|---:|
| `capteur_bloque` | 912 | 912 | 0 |
| `capteur_silencieux` | 93 | 0 | 93 |
| `incoherence_pm` | 83 | 83 | 0 |
| `pic_soudain` | 109 | 109 | 0 |
| `valeur_impossible` | 90 | 90 | 0 |
| `valeur_manquante` | 98 | 98 | 0 |
| **Total** | **1385** | **1292** | **93** |

Les 93 labels de capteurs silencieux ne correspondent a aucune observation.
Tous les autres labels sont apparies.
La cible binaire contient exactement 1292 observations positives.

### Performances observees de l'extraction

- Duree finale : 0.8905 s.
- Debit final : 21395.83 observations/s.
- Une execution precedente a mesure environ 4,905 s.
- Ces mesures ponctuelles ne constituent pas un benchmark de performance.

### Integrite des livrables

- Dataset CSV : 1729922 octets.
- Comparaison integrale apres relecture : conforme.
- Empreinte identique avant et apres correction du format de relecture des dates.
- SHA256 : `d96c1b471be300751861cd057fed4873dfaaa34e40f8808e0fec91c818c6f0b9`.
- Rapport experimental : `validation-main.json`.
- Audit des labels : `label-audit-main.csv`.
- Les livrables experimentaux sont conserves hors du depot Git.

### Limites et implications pour la preparation ML

- La classe normale represente 93.22 % des observations, contre 6.78 % pour la classe anomalie.
- Les capteurs bloques representent 70.59 % des labels positifs.
- Une accuracy elevee ne suffit donc pas pour evaluer la detection des anomalies.
- La preparation doit respecter la chronologie et limiter les risques de fuite de donnees.
- Les donnees sont synthetiques et couvrent une periode d'environ trente minutes.
- La collecte acceleree ne reproduit pas toutes les conditions d'un deploiement reel.
- Les moyennes glissantes d'une heure sont calculees sur un historique disponible plus court.
- Les anomalies silencieuses necessitent une detection temporelle distincte.
- La validation de l'extraction ne constitue pas une validation des performances des modeles.

<!-- MAIN_CAMPAIGN_RESULTS_END -->

Le protocole final vérifie notamment :

- La fin effective de la collecte.
- La cohérence des compteurs de production et consommation.
- Les offsets Kafka sur les trois partitions.
- Les comptages PostgreSQL.
- La séparation des campagnes.
- L'intégrité des observations.
- La correspondance des anomalies injectées.
- La présence des deux classes.
- Les valeurs manquantes et infinies.
- La conformité de l'export CSV.
- Le temps d'extraction.

## 8. Construction de la cible

La variable cible est construite à partir de la table
ground_truth_anomalies.

Une observation appartient à la classe 1 lorsqu'une anomalie
injectée exploitable correspond au même capteur et au même
horodatage aligné à la milliseconde.

Une observation appartient à la classe 0 lorsqu'aucune
anomalie injectée exploitable ne lui correspond.

La classe 0 signifie donc absence de label positif injecté.
Elle ne garantit pas à elle seule la normalité physique
absolue de la mesure.

La requête utilise le principe suivant :

    CASE WHEN EXISTS (
        SELECT 1
        FROM ground_truth_anomalies AS g
        WHERE g.sensor_id = p.sensor_id
          AND p.event_ts =
              date_trunc('milliseconds', g.event_ts)
          AND g.injected_type <> 'capteur_silencieux'
    ) THEN 1 ELSE 0 END AS target

L'alignement temporel est nécessaire car les horodatages
du simulateur et des messages Kafka peuvent présenter
des précisions différentes.

L'utilisation de EXISTS évite de multiplier les observations
lorsqu'une correspondance existe dans la table des labels.

Les éventuels labels multiples sont contrôlés séparément
dans le protocole de validation finale.

La colonne is_anomaly de processed_measurements n'est pas
utilisée comme cible d'apprentissage.

## 9. Contrat des variables

Le dataset contient douze colonnes.

| Variable | Catégorie | Unité |
|---|---|---|
| sensor_id | Métadonnée | Identifiant |
| event_ts | Métadonnée | UTC |
| pm2_5 | Feature | microgrammes/m3 |
| pm10 | Feature | microgrammes/m3 |
| no2 | Feature | microgrammes/m3 |
| o3 | Feature | microgrammes/m3 |
| temperature | Feature | degrés Celsius |
| humidity | Feature | pourcentage |
| pm2_5_avg_1h | Feature enrichie | microgrammes/m3 |
| pm10_avg_1h | Feature enrichie | microgrammes/m3 |
| no2_avg_1h | Feature enrichie | microgrammes/m3 |
| target | Cible | 0 ou 1 |

Deux ensembles de variables sont disponibles :

- Ensemble de base : six mesures environnementales.
- Ensemble enrichi : six mesures et trois moyennes glissantes.

Les métadonnées sont conservées pour la traçabilité,
le découpage temporel et l'analyse des capteurs.

Les moyennes glissantes sont produites en amont par le
consumer. Leur état est conservé en mémoire pendant son
exécution et peut être réinitialisé lors d'un redémarrage.

Les valeurs manquantes, infinies ou physiquement incorrectes
ne sont pas corrigées par le module d'extraction.

Leur traitement relève de la préparation du dataset.

## 10. Intégrité et prévention du Data Leakage

Les périodes d'extraction sont définies par des intervalles
semi-ouverts :

    start <= event_ts < end

Les dates doivent comporter un fuseau horaire explicite.

Les observations sont triées par event_ts et sensor_id.

Le module vérifie :

- La présence et l'ordre des colonnes attendues.
- L'absence de métadonnées manquantes.
- L'unicité des couples sensor_id et event_ts.
- La nature numérique des variables explicatives.
- L'ordre chronologique.
- Le caractère binaire de la cible.

L'extraction et l'audit des labels peuvent être réalisés
dans une même transaction REPEATABLE READ.

Les colonnes suivantes sont exclues des features :

- target ;
- injected_type ;
- metric ;
- is_anomaly ;
- is_valid ;
- validation_errors ;
- ingested_at ;
- processed_at.

Les étapes ultérieures devront appliquer un découpage
chronologique des données.

Les transformations apprises, notamment l'imputation et
la normalisation, devront être ajustées exclusivement
sur les données d'entraînement.

La séparation des périodes et l'exclusion des labels
réduisent les risques de fuite de données. Elles ne
remplacent pas la validation du pipeline d'entraînement.

## 11. Tests et validation

Les tests sont organisés dans trois fichiers.

| Fichier | Périmètre |
|---|---|
| ml/tests/test_config.py | Configuration PostgreSQL |
| ml/tests/test_extract.py | Extraction et validation unitaires |
| ml/tests/test_extract_integration.py | Intégration PostgreSQL réelle |

Les résultats obtenus sont les suivants :

| Catégorie | Réussis | Échecs |
|---|---:|---:|
| Tests unitaires | 93 | 0 |
| Tests d'intégration | 14 | 0 |
| Total | 107 | 0 |

Les 107 tests ont également été exécutés ensemble avec
succès lors de la validation globale.

Les contrôles couvrent notamment :

- Les configurations valides et invalides.
- Les dates et les fuseaux horaires.
- Les datasets vides ou non conformes.
- Les doublons et les cibles invalides.
- La conservation des valeurs manquantes.
- La conservation des valeurs infinies.
- Les connexions en lecture seule.
- Les requêtes paramétrées.
- La protection contre l'écrasement des exports.
- La comparaison intégrale du CSV pilote.
- La reproductibilité de l'extraction.
- L'appariement individuel des anomalies manquantes.

Le taux de réussite des tests exécutés est de 100 %.

Ce résultat ne constitue pas une mesure de couverture
exhaustive du code.

## 12. Guide d'utilisation

### 12.1. Prérequis

Utiliser un environnement Python compatible avec les
dépendances ML du projet.

Configurer les paramètres PostgreSQL et vérifier que
les tables nécessaires sont disponibles.

Les dépendances doivent être installées conformément
au lot de préparation de l'environnement ML.

### 12.2. Extraction en ligne de commande

Depuis la racine du projet :

    python -m ml.extract --help

Exemple d'extraction de la campagne pilote, en utilisant
un fichier de configuration privé adapté :

    python -m ml.extract \
        --env-file /chemin/prive/.env \
        --start 2026-12-10T12:00:50Z \
        --end 2026-12-10T12:02:51Z \
        --output data/dataset-pilot.csv

Le fichier de destination ne doit pas déjà exister.

Le module refuse d'écraser un export existant.

### 12.3. Tests unitaires

    python -m pytest \
        ml/tests/test_config.py \
        ml/tests/test_extract.py -q

Ces tests ne nécessitent pas de connexion PostgreSQL réelle.

### 12.4. Tests d'intégration

Les tests d'intégration utilisent la campagne pilote
de référence et ses fichiers expérimentaux.

    export DATAMLOPS_TEST_ENV_FILE=/chemin/prive/.env
    export DATAMLOPS_TEST_PILOT_DIR=/chemin/campagne-pilote

    python -m pytest \
        ml/tests/test_extract_integration.py -v

En l'absence de configuration expérimentale, ces tests
sont ignorés explicitement par Pytest.

Ils ne doivent pas être considérés comme réussis lorsqu'ils
n'ont pas été exécutés.

### 12.5. Validation globale

Après configuration des paramètres d'intégration :

    python -m pytest ml/tests -q

## 13. Limites et perspectives

Les données utilisées proviennent d'un simulateur.
Les résultats ne démontrent pas une généralisation
à des mesures collectées sur des capteurs réels.

La durée des campagnes et l'accélération de la fréquence
d'échantillonnage limitent la diversité temporelle
des observations.

La distribution des anomalies dépend des mécanismes
d'injection et de leur durée.

Les blocages de capteurs peuvent nécessiter des variables
temporelles supplémentaires pour être détectés efficacement.

Les anomalies silencieuses nécessitent un mécanisme
spécifique de surveillance de l'absence de messages.

Les moyennes glissantes dépendent de l'état du consumer
et de l'ordre de réception des observations.

Les comptages et offsets permettent de vérifier la cohérence
des campagnes observées, mais ne garantissent pas une
sémantique générale de traitement exactement une fois.

L'optimisation des requêtes sur des volumes beaucoup
plus importants reste à étudier.

Les prochaines étapes concernent la préparation des données,
le découpage temporel, l'entraînement de plusieurs modèles
et le suivi des expérimentations avec MLflow.
