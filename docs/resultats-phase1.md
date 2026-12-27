# Résultats de la Phase 1

Généré le 2026-12-10 19:41 UTC par `streaming/evaluate_phase1.py`.

## Volume et qualité des données

| Indicateur | Valeur |
|---|---|
| Messages reçus (`raw_measurements`) | 47525 |
| Mesures traitées | 47525 |
| Mesures valides | 46816 (98.5 %) |
| Mesures invalides | 709 (1.5 %) |
| Période couverte | 2026-11-10 19:37 → 2026-12-10 19:39 UTC |

## Détection d'anomalies (règles métier vs vérité terrain)

Évaluation par message : un message est positif si le simulateur y a injecté une anomalie.

| Indicateur | Valeur |
|---|---|
| Vrais positifs | 2918 |
| Faux positifs | 208 |
| Faux négatifs | 442 |
| Vrais négatifs | 43957 |
| **Précision** | **0.933** |
| **Rappel** | **0.868** |
| **F1** | **0.900** |

### Rappel par type d'anomalie injectée

| Type injecté | Injectées | Détectées | Rappel |
|---|---|---|---|
| capteur_bloque | 2436 | 1995 | 81.9 % |
| incoherence_pm | 245 | 245 | 100.0 % |
| pic_soudain | 215 | 214 | 99.5 % |
| valeur_impossible | 248 | 248 | 100.0 % |
| valeur_manquante | 216 | 216 | 100.0 % |
| capteur_silencieux (épisodes) | 218 | 217 | 99.5 % |

### Anomalies détectées (table `anomalies`)

| Catégorie | Type | Nombre |
|---|---|---|
| panne_capteur | capteur_bloque | 1994 |
| panne_capteur | valeur_impossible | 248 |
| panne_capteur | incoherence_pm | 245 |
| panne_capteur | capteur_silencieux | 217 |
| panne_capteur | valeur_manquante | 216 |
| pollution | pic_soudain | 391 |
| pollution | seuil_depasse | 355 |

## Performance du streaming

| Indicateur | Valeur |
|---|---|
| Latence moyenne capteur → PostgreSQL (temps réel) | 580 ms |
| Latence p95 (pire fenêtre d'une minute) | 1037 ms |
| Débit maximal du consumer (rattrapage du backfill) | 731 messages/s |
| Fenêtres temps réel utilisées pour la latence | 1 |

## Batch quotidien

| Indicateur | Valeur |
|---|---|
| Jours agrégés | 31 |
| Lignes dans `daily_aggregates` | 1116 |
| Durée moyenne d'une exécution | 22.9 ms |
| Exécutions en échec | 0 |

## Lecture des résultats

- **capteur_bloque (rappel 81,9 %)** : la règle exige 3 mesures identiques de suite ; les 2 premières mesures
  d'un épisode bloqué sont indiscernables d'une mesure normale, elles restent donc non détectées.
  C'est l'essentiel des 442 faux négatifs.
- **Faux positifs (208)** : surtout des règles de pollution (`pic_soudain`, `seuil_depasse`) déclenchées
  juste après un pic injecté (la moyenne 1h reste basse) ou par des niveaux naturellement élevés aux heures de pointe
  en zone industrielle. Ce sont des pollutions plausibles, pas des pannes.
- **Latence** : mesurée sur la fenêtre temps réel (simulateur à 2 s d'intervalle). La première fenêtre, qui contient
  le rattrapage des dernières minutes de l'historique, est exclue.
- **Débit** : 731 messages/s pendant le rattrapage de l'historique (lots de 500 messages, une transaction par lot).

