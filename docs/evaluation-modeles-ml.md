# Evaluation et selection des modeles ML

## 1. Objectif

Cette etape compare les modeles de classification
binaire entraines au LOT 06 et selectionne une
configuration reproductible pour l'integration MLOps.

La classe positive correspond aux anomalies injectees
associees aux observations exploitables.

## 2. Protocole experimental

- Entrainement : 13 386 observations.
- Validation : 2 808 observations.
- Test : 2 859 observations.
- Neuf configurations de modeles.
- 99 seuils compris entre 0,01 et 0,99.
- 891 combinaisons modele-seuil.
- Selection exclusivement sur Validation.
- Evaluation finale apres gel de la configuration.
- Aucun reentrainement pendant la selection.

Les probabilites proviennent des pipelines conserves
apres l'entrainement du LOT 06.

## 3. Critere de selection

Le F1-score de la classe anomalie constitue le
critere principal. Les egalites sont departagees
par la precision, le recall, l'identifiant croissant
de l'experience puis le seuil decroissant.

La prediction est positive lorsque la probabilite
de la classe anomalie est superieure ou egale au seuil.

## 4. Comparaison des modeles

| Experience | Seuil | Precision | Recall | F1-score |
|---|---:|---:|---:|---:|
| EXP06 | 0.28 | 100.00 % | 43.80 % | 60.92 % |
| EXP08 | 0.40 | 100.00 % | 43.80 % | 60.92 % |
| EXP07 | 0.24 | 98.15 % | 43.80 % | 60.57 % |
| EXP09 | 0.20 | 96.23 % | 42.15 % | 58.62 % |
| EXP04 | 0.15 | 95.92 % | 38.84 % | 55.29 % |
| EXP02 | 0.15 | 87.50 % | 34.71 % | 49.70 % |
| EXP05 | 0.64 | 97.56 % | 33.06 % | 49.38 % |
| EXP03 | 0.62 | 100.00 % | 31.40 % | 47.80 % |
| EXP01 | 0.99 | 0.00 % | 0.00 % | 0.00 % |

## 5. Configuration retenue

| Parametre | Valeur |
|---|---|
| Experience | EXP06 |
| Algorithme | Random Forest |
| Variables | Baseline, six mesures |
| Nombre d'arbres | 100 |
| Class weight | None |
| Random state | 42 |
| Seuil | 0,28 |
| Taille | 995711 octets |

EXP06 et EXP08 obtiennent les memes precision,
recall et F1-score apres optimisation du seuil.
EXP06 est retenu selon la regle de departage
definie avant les experimentations.

EXP08 presente toutefois un ROC-AUC et une Average
Precision superieurs sur Validation. La selection
ne constitue donc pas une superiorite universelle
d'EXP06 sur tous les criteres.

## 6. Resultats finaux

| Metrique | Validation | Test |
|---|---:|---:|
| accuracy | 97.58 % | 94.86 % |
| precision_anomaly | 100.00 % | 93.55 % |
| recall_anomaly | 43.80 % | 28.86 % |
| f1_anomaly | 60.92 % | 44.11 % |
| roc_auc | 66.30 % | 66.20 % |
| average_precision | 46.46 % | 40.42 % |

## 7. Matrice de confusion

| Classe reelle | Normal predit | Anomalie predite |
|---|---:|---:|
| Normal | 2654 | 4 |
| Anomalie | 143 | 58 |

## 8. Analyse par type d'anomalie

| Type | Total | Detectees | Manquees | Recall |
|---|---:|---:|---:|---:|
| capteur_bloque | 143 | 0 | 143 | 0.00 % |
| incoherence_pm | 11 | 11 | 0 | 100.00 % |
| pic_soudain | 19 | 19 | 0 | 100.00 % |
| valeur_impossible | 17 | 17 | 0 | 100.00 % |
| valeur_manquante | 11 | 11 | 0 | 100.00 % |

Les 143 anomalies de type capteur bloque ne sont
pas detectees sur Test. Les 58 anomalies observees
des quatre autres types sont toutes detectees.

Ces resultats concernent uniquement les observations
de la campagne experimentale utilisee.

## 9. Analyse de generalisation

La proportion des capteurs bloques parmi les anomalies
passe de 68/121 sur Validation a 143/201 sur Test.
Cette evolution explique directement la diminution
du recall global, puisque ces cas ne sont pas detectes.

Quatre faux positifs apparaissent egalement sur Test.
L'accuracy seule est insuffisante pour juger ce modele.

## 10. Performances computationnelles

- Observations : 2859.
- Temps batch : 0.187786 s.
- Debit batch : 15224.81 observations/s.
- Temps amorti par observation : 0.065682 ms.

Ces mesures proviennent d'une execution locale unique.
Elles ne constituent pas un benchmark de latence HTTP
ni une mesure independante par requete.

## 11. Limites scientifiques

- Recall global insuffisant pour un usage critique.
- Absence de detection des capteurs bloques observes.
- Donnees issues d'une campagne simulee unique.
- Absence de validation sur des campagnes independantes.
- Detection des capteurs silencieux hors du perimetre.
- Statistiques du Test deja examinees au LOT 05.

Le Test n'a pas servi a choisir le modele ou son seuil.
Il ne constitue cependant pas un ensemble totalement
aveugle au sens strict.

## 12. Perspectives d'amelioration

Des variables temporelles causales pourraient faciliter
la detection des repetitions de mesures : compteurs
de repetitions, differences successives et variabilite
sur fenetres historiques.

Une nouvelle version devra etre validee sur des donnees
independantes avant toute conclusion comparative.

## 13. Integration MLOps

Le pipeline EXP06 et le seuil 0,28 sont conserves
pour l'integration experimentale avec MLflow, FastAPI
et Airflow.

La promotion dans le registre devra rester controlee.
Le statut Production dans un environnement de projet
ne constitue pas une certification de fiabilite
pour une utilisation operationnelle critique.

## 14. Tracabilite

- SHA256 du modele : `86547c2cf9bb3c2d32368561550af6a38315050a5133f55d0b347e22b6dbeec9`.
- SHA256 du Test : `a7994a663486e417c2e3ecf75c63dd51d0e89d480e4150b9b0702e919413f885`.
- Configuration gelee avant evaluation finale.
- Aucun changement de seuil apres lecture du Test.
- Artefacts experimentaux conserves hors Git.

## 15. Figures disponibles

1. Comparaison des neuf modeles.
2. Evolution du F1-score selon le seuil.
3. Matrice de confusion finale.
4. Courbe ROC.
5. Courbe Precision-Recall.
6. Recall par type d'anomalie.
7. Comparaison Validation/Test.
