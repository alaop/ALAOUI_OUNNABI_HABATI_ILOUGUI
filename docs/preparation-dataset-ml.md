# Preparation du dataset pour le Machine Learning

## 1. Objectif

Cette etape prepare les observations issues de PostgreSQL
pour la classification binaire des anomalies de qualite
de l'air. Elle vise a conserver les informations utiles
tout en limitant les risques de fuite de donnees.

## 2. Origine et integrite des donnees

Le dataset provient d'une campagne synthetique d'environ
30 minutes realisee le 10 decembre 2026.

| Indicateur | Valeur |
|---|---:|
| Observations | 19053 |
| Capteurs | 6 |
| Variables explicatives | 9 |
| Observations normales | 17761 |
| Anomalies exploitables | 1292 |
| Taux d'anomalies | 6,7811 % |
| Valeurs manquantes | 98 |
| Doublons | 0 |

Empreinte SHA256 du dataset source :

    d96c1b471be300751861cd057fed4873dfaaa34e40f8808e0fec91c818c6f0b9

Les donnees experimentales et les fichiers de configuration
prives ne sont pas versionnes dans Git.

## 3. Analyse exploratoire

Les 98 observations contenant une valeur manquante
correspondent a des anomalies injectees.

Les controles physiques ont identifie 173 observations
presentant des mesures impossibles ou incoherentes.

Les valeurs atypiques detectees par la methode IQR ne
correspondent pas systematiquement a des anomalies.

Aucune suppression automatique des valeurs extremes
n'est appliquee.

## 4. Configurations de variables

### Baseline

- pm2_5
- pm10
- no2
- o3
- temperature
- humidity

### Enriched

Les six variables precedentes sont completees par :

- pm2_5_avg_1h
- pm10_avg_1h
- no2_avg_1h

Les identifiants des capteurs, dates, labels detailles et
indicateurs de validation ne sont pas des variables
explicatives.

## 5. Decoupage chronologique

Le protocole vise des proportions de 70 %, 15 % et 15 %
pour Train, Validation et Test.

Le premier decoupage traversait deux groupes de mesures
associees a des capteurs bloques.

La premiere frontiere a ete deplacee de 5,315 secondes.
La seconde frontiere est restee inchangee.

Frontieres retenues en UTC :

- Train / Validation : 2026-12-10 12:26:59.174
- Validation / Test : 2026-12-10 12:31:16.703

| Ensemble | Observations | Normales | Anomalies |
|---|---:|---:|---:|
| Train | 13386 | 12416 | 970 |
| Validation | 2808 | 2687 | 121 |
| Test | 2859 | 2658 | 201 |
| Total | 19053 | 17761 | 1292 |

Aucune observation n'a ete supprimee ou partagee entre
plusieurs ensembles.

## 6. Groupes d'anomalies temporelles

Les labels consecutifs de type capteur_bloque sont
regroupes par capteur.

Cette methode a identifie 84 groupes conservateurs
couvrant 912 observations.

La frontiere sure la plus proche de la date initiale
est retenue. En cas d'egalite, la date anterieure est
privilegiee.

Ces groupes ne constituent pas necessairement des
episodes physiques independants.

## 7. Couverture des anomalies

| Type | Train | Validation | Test |
|---|---:|---:|---:|
| Capteur bloque | 701 | 68 | 143 |
| Incoherence PM | 62 | 10 | 11 |
| Pic soudain | 71 | 19 | 19 |
| Valeur impossible | 62 | 11 | 17 |
| Valeur manquante | 74 | 13 | 11 |

Les cinq types exploitables sont representes dans
les trois ensembles.

Les 93 labels de capteurs silencieux ne correspondent
pas a des observations recues. Leur detection releve
d'un mecanisme temporel distinct.

## 8. Strategie de pretraitement

L'imputation utilise la mediane calculee sur Train.

Un indicateur binaire fixe est ajoute pour chaque
variable afin de conserver l'information relative
aux valeurs manquantes.

La regression logistique utilise StandardScaler
apres imputation des variables numeriques.

Random Forest ne necessite pas cette standardisation.

| Configuration | Entrees | Sorties |
|---|---:|---:|
| Logistic baseline | 6 | 12 |
| Logistic enriched | 9 | 18 |
| Random Forest baseline | 6 | 12 |
| Random Forest enriched | 9 | 18 |

Les indicateurs binaires ne sont pas standardises.

## 9. Prevention des fuites de donnees

Les statistiques d'imputation et de standardisation
sont ajustees exclusivement sur Train.

Validation et Test utilisent uniquement transform.

Les labels detailles sont reserves a l'audit et a
l'evaluation par type d'anomalie.

Le choix des modeles, hyperparametres et seuils
s'effectue sans utiliser les performances sur Test.

Les moyennes glissantes utilisent l'historique des
observations valides du capteur, avec la mesure
courante lorsqu'elle est valide.

L'audit de reconstruction causale compare les valeurs
stockees a des moyennes recalculees sans observation
future, dans la limite de la precision des donnees.

Cette verification ne constitue pas une preuve
generale d'absence de toute fuite de donnees.

## 10. Reproductibilite

Le module ml/split.py expose les fonctions :

- annotate_dataset
- identify_blocked_groups
- choose_boundaries
- split_dataset

Le module ml/preprocess.py expose les fonctions :

- get_feature_columns
- select_features
- build_preprocessor
- fit_preprocessor
- transform_features

Exemple de reproduction du decoupage :

    import pandas as pd
    from ml.split import split_dataset

    dataset = pd.read_csv(
        "dataset-main.csv",
        float_precision="round_trip",
    )

    labels = pd.read_csv("label-metadata.csv")

    splits, boundaries, groups = split_dataset(
        dataset,
        labels,
    )

Le fichier label-metadata.csv doit contenir une ligne
par observation avec le capteur, la date et le type
d'anomalie, ou la valeur normal.

Les labels silencieux doivent etre exclus avant
l'annotation des observations recues.

Exemple de pretraitement :

    from ml.preprocess import (
        fit_preprocessor,
        transform_features,
    )

    processor = fit_preprocessor(
        splits["train"],
        "logistic",
        "enriched",
    )

    x_train = transform_features(
        splits["train"],
        processor,
        "enriched",
    )

    x_validation = transform_features(
        splits["validation"],
        processor,
        "enriched",
    )

## 11. Validation technique

Les tests couvrent le contrat des variables, les
types numeriques, les valeurs manquantes, les valeurs
infinies, la conservation des mesures, les dimensions,
les statistiques apprises et la reproductibilite du
decoupage.

Les tests experimentaux necessitent les donnees
privees de la campagne.

Les variables d'environnement utilisees sont :

- DATAMLOPS_TEST_ENV_FILE
- DATAMLOPS_TEST_PILOT_DIR
- DATAMLOPS_TEST_PREPARATION_DIR
- DATAMLOPS_TEST_SOURCE_DATASET

Execution de la suite :

    python -m pytest ml/tests -q -ra

## 12. Limites experimentales

La campagne est synthetique et de courte duree.

La fenetre nominale des moyennes glissantes est
d'une heure, mais la campagne principale ne fournit
pas une heure complete d'historique.

Les ensembles chronologiques peuvent conserver une
dependance temporelle liee au meme environnement.

Le taux d'anomalies varie entre les ensembles.

Les resultats ne permettent pas de conclure a une
generalisation sur des capteurs reels ou sur une
longue periode.

## 13. Conclusion

Le protocole fournit des ensembles chronologiques
reproductibles et des preprocesseurs adaptes aux
modeles supervises retenus.

L'entrainement et la comparaison des classificateurs
font l'objet des etapes suivantes.

## 14. Resultats de validation

| Controle | Resultat |
|---|---:|
| Tests precedents LOT 04 | 107 |
| Tests de preprocessing | 50 |
| Tests de decoupage | 16 |
| Suite globale | 173 reussis |
| Configurations de preprocessing | 4 |
| Transformations experimentales | 12 |
| Comparaisons des moyennes glissantes | 57159 |
| Ecarts hors tolerance | 0 |
