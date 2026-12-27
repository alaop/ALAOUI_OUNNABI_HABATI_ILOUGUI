# Planification DataOps, backfill et alertes

## Planification quotidienne

Le DAG `air_quality_daily_pipeline` utilise `0 2 * * *` (02:00 UTC).
Il agrège la veille civile UTC, dérivée de la fin de l'intervalle Airflow,
et non de la date d'exécution réelle. `catchup=False`.
Les déclenchements manuels conservent le paramètre `day` et le contrat
historique MLOps. Les déclenchements planifiés ne peuvent pas lancer MLOps.
Aucune promotion automatique. Un jour vide ou incomplet échoue explicitement.

Après validation et configuration de l'infrastructure, activer **uniquement**
le DAG quotidien via l'interface Airflow. Si le scheduler est actif, cette
action autorise des traitements réels ; vérifier la base cible au préalable.
Le paramètre global de pause à la création reste inchangé.

## Backfill

DAG manuel `air_quality_backfill_pipeline`, sans catchup ni entraînement.
Exemple de configuration (adapter aux données réellement disponibles) :

```json
{"start":"2026-12-01","end":"2026-12-03"}
```

Plage inclusive de 1 à 31 jours UTC terminés. Les deux tâches vérifient
d'abord toutes les correspondances raw/processed, puis réutilisent
l'agrégation et le contrôle de contrat existants. Les deux DAGs partagent
un verrou PostgreSQL de session : ils ne lancent pas simultanément le batch
d'agrégation. Le verrou ne protège pas les exécutions externes à ces DAGs.
Les agrégats sont mis à jour par l'upsert existant ; les métriques d'exécution
sont ajoutées à chaque nouvelle tentative. Un échec intermédiaire peut donc
laisser des jours déjà agrégés ; les vérifier avant une reprise manuelle.
Vérifier la base cible avant tout déclenchement.

## Slack (alternative aux alertes email)

Configurer une URL Incoming Webhook dans la variable privée
`DATAMLOPS_SLACK_WEBHOOK_URL` de l'environnement Compose, jamais dans Git.
Recréer les services Airflow concernés seulement après approbation.
Les tâches des deux DAGs notifient leur échec final, pas une tentative
intermédiaire. Le message contient uniquement les identifiants DAG/tâche.
Sans webhook, l'échec est journalisé localement et aucun message n'est envoyé.
Un problème réseau Slack n'altère pas l'erreur initiale.

## Validation

Les 32 tests ciblés ont réussi.

Une validation runtime isolée avec Airflow 2.10.5 et PostgreSQL
a confirmé :

- Une exécution quotidienne planifiée réussie.
- Deux exécutions réussies du backfill sur trois jours.
- La stabilité du nombre de lignes agrégées après réexécution.
- Le rejet attendu d'une plage contenant une journée absente.
- L'absence de déclenchement MLOps.
- La journalisation de l'échec sans webhook Slack configuré.

La concurrence réelle entre les deux DAGs, la réception externe
Slack et l'exécution simultanée de tous les services Compose
restent à valider.
