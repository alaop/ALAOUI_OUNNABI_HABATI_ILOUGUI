# Surveillance des pipelines DataOps

**LOT 07 — KAN-52**

## 1. Objectif

Fournir un espace indépendant de supervision des traitements streaming et batch, de la qualité des messages et de la progression des consumers.

Le dashboard exploite les métriques déjà produites par les phases précédentes, sans modifier les données, les pipelines, les règles de détection ni les modèles ML. Il distingue les données opérationnelles disponibles dans l'environnement local des ressources historiques restaurées au LOT 02.

## 2. Architecture et sources

```mermaid
flowchart LR
    S["Simulateur"] --> K["Kafka"]
    K --> C["Consumer streaming"]
    C --> P[("air_quality")]
    B["Agrégation quotidienne"] --> P
    H[("air_quality_phase4 restaurée")] --> A["API FastAPI DataOps"]
    P --> A
    A --> D["DataOps Monitoring"]
```

| Fichier | Responsabilité |
|---|---|
| `dashboards/dataops_monitoring.py` | API de lecture des métriques, agrégation des indicateurs et état des heartbeats |
| `dashboards/dataops_monitoring.html` | Interface indépendante, graphiques, filtres, journal et exports CSV |
| `dashboards/server.py` | Intégration du routeur et service de la page web |
| `docs/phase4-dataops-monitoring.md` | Documentation technique et résultats de validation |

| Source sélectionnée | Base PostgreSQL | Périmètre |
|---|---|---|
| Opérationnelle (`live`) | `air_quality` | Écritures du pipeline local, historique récent et progression des consumers |
| Historique (`historical`) | `air_quality_phase4` | Données restaurées de la livraison Phase 3 |

Les tables consultées sont `pipeline_metrics` et `stream_progress`. La première contient les fenêtres streaming et les tentatives d'agrégation quotidienne (volumes, latences, durées et statuts consignés). La seconde contient le dernier événement, le dernier heartbeat et le compteur cumulatif du consumer.

Les transactions PostgreSQL sont en lecture seule, avec isolation REPEATABLE READ pour conserver un instantané cohérent au sein d'une réponse. La connexion utilise la configuration de l'environnement du projet ; les identifiants confidentiels restent hors Git.

## 3. Démarrage local

Depuis la racine du dépôt, après installation des dépendances et restauration des ressources du LOT 02 :

```bash
docker compose up -d postgres kafka kafka-init
source .venv/bin/activate
python -m uvicorn dashboards.server:app --host 127.0.0.1 --port 8502
```

Ouvrir [http://127.0.0.1:8502/dataops](http://127.0.0.1:8502/dataops).

Kafka et le simulateur ne sont pas nécessaires pour consulter les métriques déjà enregistrées dans PostgreSQL. Pour alimenter de nouvelles mesures, les commandes suivantes peuvent être lancées dans deux terminaux distincts :

```bash
source .venv/bin/activate
POSTGRES_DB=air_quality python streaming/consumer.py --batch 6
```

```bash
source .venv/bin/activate
POSTGRES_DB=air_quality python simulator/producer.py --interval 2 --duration 180
```

Ne pas lancer un deuxième consumer si le consumer de la simulation est déjà actif. Les mesures sont synthétiques.

## 4. Interface

L'interface comprend cinq vues :

- **Vue d'ensemble** : indicateurs adaptés à la source, dernières écritures et synthèse des pipelines.
- **Supervision Streaming** : volumes, anomalies, débit par fenêtre, latence moyenne et P95 par fenêtre, qualité des messages.
- **Traitements Batch** : tentatives, statuts connus, durées, dernière agrégation réussie et historique.
- **État des consumers** : fraîcheur du heartbeat, dernier événement traité, compteur cumulatif.
- **Journal des traitements** : dernières écritures, filtres par pipeline et statut, recherche et export CSV.

Les filtres portent sur la date d'enregistrement des métriques (`recorded_at`), et non sur la date des mesures agrégées. La période opérationnelle est relative à l'heure PostgreSQL ; la période historique est relative à la dernière métrique de la base restaurée. Les dates affichées sont en UTC.

L'actualisation automatique des données opérationnelles intervient toutes les 15 secondes lorsque la page est visible. Elle peut être suspendue ; une actualisation manuelle reste disponible. La source historique est consultée comme un instantané, sans actualisation automatique.

Les valeurs indisponibles sont représentées par « — » ; les graphiques sans observations affichent un état vide. Une interruption de lecture est signalée explicitement ; le dernier instantané éventuellement conservé est indiqué comme non actualisé.

## 5. Indicateurs et règles de calcul

### 5.1 Streaming

Le consumer écrit une ligne de métriques pour une fenêtre non vide, lorsque le délai nominal de 60 secondes est écoulé. La durée réelle de la fenêtre peut donc différer de 60 secondes.

| Indicateur | Calcul / interprétation |
|---|---|
| Fenêtres consignées | Nombre de lignes streaming de la sélection |
| Messages consignés | Somme des compteurs `nb_messages` |
| Invalides | Somme des compteurs `nb_invalid` |
| Anomalies consignées | Somme des compteurs `nb_anomalies` ; plusieurs anomalies peuvent concerner un même message |
| Part d'invalides | Somme des invalides / somme des messages sur les fenêtres dont les deux compteurs sont cohérents |
| Débit par fenêtre | Nombre de messages / durée réelle de la fenêtre en secondes |
| Latence moyenne des fenêtres | Moyenne non pondérée des latences moyennes enregistrées |
| P95 maximal par fenêtre | Maximum des P95 renseignés ; ce n'est pas un P95 global |

Les interruptions entre fenêtres ne sont pas remplacées par des mesures nulles artificielles. Le graphique de latence sépare les fenêtres éloignées de plus de 150 secondes.

Le code existant de production des métriques streaming consigne les fenêtres non vides au statut success. Les échecs et les fenêtres sans messages ne sont pas recensés exhaustivement. Aucun taux de réussite global du streaming n'est donc calculé.

### 5.2 Batch

Les écritures de `daily_batch` correspondent aux tentatives d'agrégation d'une journée de données. Une relance peut retraiter la même journée.

- Le taux de succès consigné est le nombre de statuts success divisé par le nombre de statuts success et failed connus. Il n'est pas calculé sans statut admissible.
- La durée moyenne porte uniquement sur les tentatives réussies dont la durée est renseignée.
- Le nombre de fenêtres distinctes est calculé à partir des couples `window_start`, `window_end`.
- Les volumes du dernier batch réussi se rapportent à cette seule exécution. Les volumes de plusieurs tentatives ne sont pas additionnés pour estimer le nombre de mesures uniques.

### 5.3 Progression et heartbeat

Le consumer existant vise un heartbeat toutes les 15 secondes, y compris sans arrivée de nouveaux messages.

| Âge du dernier heartbeat au moment de la lecture | État |
|---|---|
| De 0 à 45 s inclus | Récent |
| Plus de 45 s et jusqu'à 120 s inclus | En retard |
| Plus de 120 s | Ancien |
| Date absente | Non vérifié |
| Date future | Horloge incohérente |
| Source historique | Historique, sans jugement de fraîcheur |

Ces seuils sont des règles de surveillance choisies pour ce dashboard, et non des garanties de disponibilité. Le dernier événement traité et le compteur cumulatif restent distincts du heartbeat et du filtre de période. Un heartbeat récent associé à un événement ancien est possible lorsqu'aucune nouvelle mesure n'est reçue.

## 6. API et exports

| Méthode | Route | Description |
|---|---|---|
| GET | `/dataops` | Dashboard DataOps |
| GET | `/api/dataops-monitoring` | Instantané des métriques, progressions et règles de surveillance |

Paramètres de l'API :

- `source` : `live` (défaut) ou `historical`.
- `minutes` : entier entre 0 et 10 080 ; 1 440 par défaut, 0 pour toutes les écritures de la source.

Exemples de contrôle :

```bash
curl -fsS "http://127.0.0.1:8502/api/dataops-monitoring?source=live&minutes=1440" | python -m json.tool
curl -fsS "http://127.0.0.1:8502/api/dataops-monitoring?source=historical&minutes=0" | python -m json.tool
```

La réponse comprend la source et sa période, les synthèses, les fenêtres streaming, les tentatives batch, la progression des consumers, les écritures récentes et les paramètres de surveillance. Les synthèses couvrent la sélection entière ; les listes sont limitées aux 180 dernières fenêtres streaming, 100 dernières tentatives batch et 100 dernières écritures du journal. Le dernier batch réussi est recherché dans toute la sélection. Les exports CSV portent sur les listes récupérées, avec application des filtres locaux pour le journal.

Une erreur d'accès ou de lecture PostgreSQL produit une réponse HTTP 503. Les paramètres sont validés par FastAPI. Swagger est disponible à `http://127.0.0.1:8502/docs`.

## 7. Validation fonctionnelle locale

Contrôles réalisés sur Ubuntu/VirtualBox les 25 et 26 décembre 2026. Les valeurs ci-dessous correspondent aux instantanés observés, et ne sont pas constantes dans le temps.

### Source opérationnelle — 24 heures

| Indicateur | Résultat observé |
|---|---:|
| Fenêtres streaming consignées | 116 |
| Messages consignés | 18 955 |
| Messages invalides | 254 |
| Messages valides sur fenêtres renseignées | 18 701 |
| Part d'invalides | 1,34 % |
| Anomalies consignées | 1 340 |
| Moyenne des latences moyennes | 244,9 ms |
| Maximum des P95 par fenêtre | 1 652,6 ms |
| Messages de la dernière fenêtre | 74 |
| Débit de la dernière fenêtre | 1,01 msg/s |
| Consumers connus | 1 |
| Compteur cumulatif de messages traités | 27 024 |
| Tentatives batch dans la sélection | 0 |

Les réponses API ont été obtenues sans erreur. Les captures de contrôle montrent les cinq vues, les graphiques, les valeurs cohérentes avec l'API et l'état vide du batch pour la sélection opérationnelle. Lors du contrôle du consumer, son heartbeat avait environ 13 secondes, tandis que son dernier événement remontait à environ trois heures : cela distingue l'activité du processus de l'arrivée de nouvelles mesures.

### Source historique — tout l'historique

| Indicateur | Résultat observé |
|---|---:|
| Tentatives consignées | 3 |
| Succès consignés | 3 |
| Échecs consignés | 0 |
| Taux de succès consigné | 100 % |
| Fenêtres de données distinctes | 1 |
| Durée moyenne des succès | 267,5 ms |
| Durée maximale des succès | 336,9 ms |
| Mesures du dernier batch réussi | 19 687 |
| Invalides du dernier batch réussi | 306 |
| Part d'invalides du dernier batch réussi | 1,55 % |
| Durée du dernier batch réussi | 154,1 ms |

Les trois tentatives traitent la journée du 10 décembre 2026. Le dernier succès a été enregistré le 11 décembre 2026 à 10:17:15 UTC. Le total brut des compteurs des trois tentatives est 59 061, mais il ne correspond pas à des mesures uniques. Le dashboard présente séparément le nombre de tentatives et les mesures de la dernière agrégation réussie.

Le contrôle visuel de la vue Batch historique confirme ces résultats et les trois durées représentées sur le graphique.

### Contrôles complémentaires

Des tests de la logique JavaScript avec réponses API simulées ont vérifié le changement de source, les indicateurs historiques, les infobulles, le filtre du journal, les données vides et la gestion d'une réponse HTTP 503. Les exports CSV et l'actualisation automatique sont implémentés ; la vérification de bout en bout des téléchargements, des interruptions réseau réelles et du comportement sur plusieurs tailles d'écran reste à compléter lors du LOT 08.

## 8. Limites et intégration

- Les lignes de `pipeline_metrics` ne sont pas des DagRuns Airflow. L'état en direct du scheduler, des tâches, des DAG et le lag Kafka ne sont pas interrogés par cette API.
- Les statistiques de latence sont celles des fenêtres consignées par le consumer, et non des mesures exhaustives de bout en bout ou de latence HTTP.
- Le heartbeat renseigne une activité enregistrée, pas un test de disponibilité réseau.
- Le taux de succès batch est limité aux tentatives consignées et ne constitue pas une mesure générale de fiabilité.
- Le suivi reste en lecture seule ; aucun lancement d'agrégation, changement de modèle, réentraînement ou modification des données n'est déclenché.
- Les contrôles portent sur l'environnement local et les ressources simulées livrées. Une validation à charge de production n'a pas été réalisée.

Le dashboard est disponible comme espace indépendant. Son raccordement à la page d'accueil commune aux espaces Data Catalog, Air Quality Monitoring, ML Model Monitoring et DataOps Monitoring, ainsi que les tests transversaux, relèvent du LOT 08 — KAN-53.
