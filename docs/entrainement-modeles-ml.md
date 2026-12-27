# Entrainement des modeles de classification

## 1. Objectif

Ce travail concerne la phase 3 du projet DataMLOps.
Il compare plusieurs modeles de classification binaire
pour detecter les anomalies de qualite de l'air.
Il prepare leur integration dans MLflow.

## 2. Donnees experimentales

| Ensemble | Observations | Normales | Anomalies |
|---|---:|---:|---:|
| Train | 13386 | 12416 | 970 |
| Validation | 2808 | 2687 | 121 |
| Test | 2859 | 2658 | 201 |

Le decoupage est chronologique.
Les groupes de mesures bloquees sont proteges.
Le Test n'est pas utilise pour choisir les modeles.

## 3. Variables explicatives

Baseline : six mesures physiques.
Enriched : six mesures et trois moyennes glissantes.
Les identifiants, dates et etiquettes sont exclus.

## 4. Pretraitement

L'imputation utilise les medianes du Train.
Les indicateurs de valeurs manquantes sont conserves.
La standardisation est appliquee a Logistic Regression.
Les statistiques ne sont pas ajustees sur Validation.

## 5. Modeles et protocole

Trois familles sont comparees : DummyClassifier,
Logistic Regression et Random Forest.

Parametres : random_state=42, seuil initial=0.5.
Logistic Regression : lbfgs, C=1, max_iter=2000.
Random Forest : 100 arbres, n_jobs=2.
La ponderation balanced est comparee a None.

## 6. Configurations experimentales

| ID | Modele | Variables | Ponderation |
|---|---|---|---|
| EXP01 | dummy | baseline | None |
| EXP02 | logistic | baseline | None |
| EXP03 | logistic | baseline | balanced |
| EXP04 | logistic | enriched | None |
| EXP05 | logistic | enriched | balanced |
| EXP06 | random_forest | baseline | None |
| EXP07 | random_forest | baseline | balanced |
| EXP08 | random_forest | enriched | None |
| EXP09 | random_forest | enriched | balanced |

## 7. Metriques

Le F1-score de la classe anomalie est prioritaire.
Accuracy, precision, recall, ROC-AUC et Average
Precision completent l'analyse.

## 8. Resultats sur Validation

| ID | Accuracy | Precision | Recall | F1 | ROC-AUC | AP |
|---|---:|---:|---:|---:|---:|---:|
| EXP01 | 0.956909 | 0.000000 | 0.000000 | 0.000000 | 0.500000 | 0.043091 |
| EXP02 | 0.967949 | 1.000000 | 0.256198 | 0.407895 | 0.749673 | 0.455244 |
| EXP03 | 0.743590 | 0.099063 | 0.611570 | 0.170507 | 0.747797 | 0.412857 |
| EXP04 | 0.969729 | 1.000000 | 0.297521 | 0.458599 | 0.640128 | 0.429673 |
| EXP05 | 0.788818 | 0.091696 | 0.438017 | 0.151645 | 0.671184 | 0.398462 |
| EXP06 | 0.975071 | 1.000000 | 0.421488 | 0.593023 | 0.662975 | 0.464581 |
| EXP07 | 0.969729 | 1.000000 | 0.297521 | 0.458599 | 0.653117 | 0.481383 |
| EXP08 | 0.975427 | 1.000000 | 0.429752 | 0.601156 | 0.737420 | 0.475121 |
| EXP09 | 0.968661 | 1.000000 | 0.272727 | 0.428571 | 0.655272 | 0.470980 |

## 9. Matrices de confusion

| ID | TN | FP | FN | TP |
|---|---:|---:|---:|---:|
| EXP01 | 2687 | 0 | 121 | 0 |
| EXP02 | 2687 | 0 | 90 | 31 |
| EXP03 | 2014 | 673 | 47 | 74 |
| EXP04 | 2687 | 0 | 85 | 36 |
| EXP05 | 2162 | 525 | 68 | 53 |
| EXP06 | 2687 | 0 | 70 | 51 |
| EXP07 | 2687 | 0 | 85 | 36 |
| EXP08 | 2687 | 0 | 69 | 52 |
| EXP09 | 2687 | 0 | 88 | 33 |

## 10. Cout de l'entrainement

| ID | Temps observe (s) | Taille (octets) |
|---|---:|---:|
| EXP01 | 0.121118 | 1290 |
| EXP02 | 0.263119 | 1836 |
| EXP03 | 0.925578 | 1850 |
| EXP04 | 0.195007 | 2027 |
| EXP05 | 0.713674 | 2036 |
| EXP06 | 8.134523 | 995711 |
| EXP07 | 2.286975 | 1679632 |
| EXP08 | 2.763981 | 1081236 |
| EXP09 | 3.500870 | 1841466 |

Ces temps correspondent a une execution unique
dans une machine virtuelle.
Ils ne constituent pas un benchmark de latence API.

## 11. Analyse des resultats

Le meilleur F1 provisoire est obtenu par EXP08.
F1-score : 0.601156.
Recall : 0.429752.
Anomalies detectees : 52 sur 121.
Anomalies manquees : 69.

La ponderation balanced ne garantit pas un gain.
Les quatre configurations ponderees obtiennent
un F1 inferieur a leur equivalent non pondere
au seuil initial de 0.5.

Le meilleur resultat reste provisoire.
Aucun modele de production n'est selectionne.

## 12. Reproductibilite et tests

- Tests unitaires : 46.
- Tests d'integration : 27.
- Tests globaux : 246.
- Neuf pipelines sauvegardes et verifies.
- Neuf controles de reentrainement.
- Neuf controles des statistiques du Train.

Les artefacts Joblib sont locaux et de confiance.
Le chargement de fichiers inconnus est interdit.

## 13. Utilisation du module

Exemple Python :

    from ml.train import default_experiments
    from ml.train import fit_model, evaluate_model

    config = default_experiments()[0]
    pipeline, duration = fit_model(train, config)
    metrics = evaluate_model(pipeline, validation, config)

Les DataFrames train et validation doivent respecter
le contrat des donnees du projet.

## 14. Limites et perspectives

Les donnees sont issues d'une simulation courte.
La generalisation aux capteurs reels reste a verifier.
Le Test a deja fait l'objet de controles statistiques
pendant la preparation des donnees.
Il ne constitue donc pas un ensemble totalement aveugle.
Il n'a cependant pas servi a evaluer ou choisir un modele.

La selection du modele et du seuil doit utiliser
exclusivement Train et Validation.
Une analyse par type d'anomalie reste necessaire.

## 15. Integration MLOps

Les prochaines etapes concernent l'evaluation finale,
MLflow Tracking, Model Registry, les transitions
Staging et Production, FastAPI et Airflow.

L'operateur Airflow personnalise et le service API
utilisant le modele de production restent a realiser.
Ces composants sont requis par le sujet du projet.
