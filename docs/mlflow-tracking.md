# Suivi des experiences avec MLflow

## 1. Objectif

Le suivi des experiences constitue une etape de la phase MLOps
du projet de detection des anomalies de qualite de l'air.

Il permet de centraliser les configurations, les resultats
scientifiques, les modeles entraines et les artefacts
necessaires a leur comparaison et a leur tracabilite.

## 2. Architecture

L'environnement local utilise MLflow 3.18.0 avec un serveur
HTTP accessible uniquement sur l'interface de boucle locale.

- Adresse : http://127.0.0.1:5000
- Stockage des metadonnees : SQLite
- Stockage des artefacts : repertoire local persistant
- Bibliotheque de modelisation : scikit-learn
- Serialisation native : Skops

SQLite est utilise pour la validation locale. Cette
configuration ne constitue pas une architecture de production.
Une integration persistante avec les services du projet
reste a realiser.

## 3. Organisation du module

Le module `ml/tracking.py` regroupe les fonctions de validation,
de creation des experiences, de gestion des runs, de logging
des resultats et de verification des modeles et artefacts.

La classe immuable `TrackingRunSpec` represente l'identite
scientifique d'une configuration experimentale.

## 4. Identification des experiences

L'experience scientifique est nommee
`datamlops_air_quality_anomaly_detection`.

Les neuf configurations sont identifiees de EXP01 a EXP09.

| Experience | Modele | Variables | Ponderation |
|---|---|---|---|
| EXP01 | Dummy | Baseline | Non |
| EXP02 | Logistic Regression | Baseline | Non |
| EXP03 | Logistic Regression | Baseline | Balanced |
| EXP04 | Logistic Regression | Enriched | Non |
| EXP05 | Logistic Regression | Enriched | Balanced |
| EXP06 | Random Forest | Baseline | Non |
| EXP07 | Random Forest | Baseline | Balanced |
| EXP08 | Random Forest | Enriched | Non |
| EXP09 | Random Forest | Enriched | Balanced |

Chaque identite est associee a une cle SHA256 construite
a partir de la configuration, des empreintes des fichiers
scientifiques et du commit Git de reference.

## 5. Gestion du cycle de vie des runs

Les runs sont crees dans une experience active appartenant
au projet DataMLOps.

Les fonctions recherchent les identites existantes avant
toute creation. Un run supprime ou dans un etat incompatible
est refuse.

La prevention des doublons repose sur une execution
sequentielle. Elle ne constitue pas un verrou distribue
ni une garantie d'atomicite en presence de plusieurs
processus concurrents.

## 6. Parametres et metriques

Les resultats existants des phases d'entrainement et
d'evaluation sont importes sans nouvel entrainement.

Les parametres comprennent notamment les configurations
des classifieurs, les variables, les seuils et les
empreintes des modeles.

Les metriques comprennent les resultats de validation
avant et apres optimisation du seuil.

Les metriques du jeu de test sont reservees au modele
selectionne EXP06.

Les resultats importes sont relus et compares aux sources.

## 7. Enregistrement des modeles

Les modeles natifs sont enregistres avec Skops.

Le Model ID est cree explicitement dans l'experience
du run source avant l'appel de logging du modele.

Cette procedure evite une association implicite avec
l'experience Default.

Les types Skops autorises sont fournis par l'appelant
apres inspection du modele authentifie. Une liste de types
non approuves ne doit pas etre acceptee automatiquement.

Les fichiers Joblib originaux sont conserves comme
artefacts de tracabilite. Ils ne doivent etre charges
que depuis une source de confiance.

## 8. Verification des predictions

Les modeles sont recharges depuis MLflow et compares
aux probabilites de validation sauvegardees.

La tolerance absolue est fixee a 1e-10.

Les decisions binaires doivent egalement etre identiques
pour le seuil optimise, y compris au voisinage du seuil.

Le logging des modeles est effectue au step 1, tandis
que les metriques scientifiques sont conservees au step 0.
Les metriques restent associees aux runs sources.

## 9. Artefacts scientifiques

Les artefacts comprennent les pipelines originaux,
les metriques, les predictions, les rapports,
les resultats d'optimisation et les figures.

Chaque fichier est telecharge apres son enregistrement.
Son empreinte SHA256 est comparee a celle de la source.

Les artefacts communs de comparaison et d'evaluation
finale sont associes au run EXP06.

## 10. Resultats de la validation experimentale

| Indicateur | Resultat |
|---|---:|
| Runs scientifiques termines | 9 |
| Modeles natifs READY | 9 |
| Parametres preserves | 359 |
| Metriques preservees | 229 |
| Historiques uniques verifies | 229 |
| Probabilites comparees | 25272 |
| Classifications comparees | 25272 |
| Ecart absolu maximal | 0.0 |
| Artefacts verifies | 48 |
| Figures incluses | 7 |

La validation du bloc C.2 R6 a dure 138,144 secondes.
Cette duree concerne le logging et les controles associes,
et non la latence d'inference de l'API.

## 11. Modele selectionne

Le modele EXP06 est une Random Forest utilisant les six
variables de base, sans ponderation des classes.

Le seuil de decision optimise est 0,28.

La prediction d'une anomalie doit etre obtenue en comparant
la probabilite de la classe positive a ce seuil.

La methode predict standard du classifieur n'applique pas
automatiquement ce seuil optimise.

Le statut READY confirme la disponibilite du modele
enregistre. Il ne correspond pas a une promotion en production.

## 12. Gestion des incidents

Un premier modele a ete associe par erreur a l'experience
Default pendant la validation du logging.

Ce modele a ete supprime logiquement apres sauvegarde
et verification de l'etat du stockage.

Son ancienne reference dans les sorties du run est conservee
comme trace historique. Aucun changement SQL direct n'a
ete realise pour effacer cette reference.

La creation explicite du Model ID et la correction
de l'import MLflow ont ensuite ete validees.

En cas d'echec partiel, il faut inspecter les runs,
les modeles et le journal avant de reprendre le logging.

## 13. Tests et reproductibilite

Les tests unitaires utilisent des clients simules.

Les tests d'integration utilisent une base SQLite temporaire
et un repertoire d'artefacts dedie. Ils n'ecrivent pas
dans l'experience scientifique validee.

Commandes depuis la racine du projet :

    PYTHONPATH=. .venv/bin/python -m pytest -q ml/tests/test_tracking.py

    PYTHONPATH=. .venv/bin/python -m pytest -q ml/tests/test_tracking_integration.py

Les tests d'integration utilisent des donnees synthetiques.
Leur entrainement de test ne modifie pas les modeles
scientifiques du projet.

Les preuves experimentales sont conservees hors du depot
dans le repertoire local de sauvegarde du projet.

## 14. Limites et perspectives

Le modele selectionne presente une precision elevee sur
le jeu de test, mais un rappel limite, notamment pour
les anomalies de type capteur bloque.

Une amelioration future pourra exploiter des variables
temporelles causales et une nouvelle evaluation independante.

Le suivi MLflow ne corrige pas les limites scientifiques
du modele.

La gestion du registre, la promotion controlee des modeles,
le service FastAPI et l'orchestration Airflow sont traites
dans les lots suivants.

La persistance apres redemarrage du serveur local et
l'integration finale avec les services du projet restent
a verifier.
