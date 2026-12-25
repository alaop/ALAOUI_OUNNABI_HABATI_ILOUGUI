# Dashboard de surveillance de la qualité de l'air

**LOT 05 — KAN-50**

## 1. Objectif

Mettre à disposition une interface web de surveillance des mesures environnementales, de l'activité des stations IoT et des anomalies détectées par le pipeline de streaming. Le dashboard de monitoring est distinct du Data Catalog, qui documente les ressources et la qualité des données historiques.

## 2. Architecture

```mermaid
flowchart LR
    S["Simulateur de capteurs"] --> K["Kafka : raw_data"]
    K --> C["Consumer streaming"]
    C --> P[("PostgreSQL : air_quality")]
    C --> T["Kafka : processed_data"]
    C --> A["Kafka : anomalies"]
    P --> API["FastAPI : API de monitoring"]
    API --> D["Dashboard AirQuality"]
```

- `dashboards/index.html` : interface web, graphiques, carte, filtres, historique et notifications.
- `dashboards/server.py` : service FastAPI et agrégats de surveillance.
- `dashboards/monitoring_extra.py` : mesures détaillées, état des stations, règles métier et regroupement des incidents.
- `streaming/anomaly_rules.py` : règles de détection utilisées par le pipeline.

Le dashboard interroge la base opérationnelle `air_quality` en lecture seule. La base historique restaurée `air_quality_phase4` reste distincte. Le dashboard ne modifie ni le pipeline de détection, ni les données, ni le modèle ML. Les mesures de démonstration proviennent du simulateur de capteurs et ne constituent pas des observations environnementales réelles.

## 3. Démarrage

Exécuter les commandes depuis la racine du dépôt. PostgreSQL et Kafka doivent être disponibles, avec la base initialisée et les paramètres de connexion renseignés dans `.env`. L'environnement Python doit contenir les dépendances du projet, notamment `confluent-kafka`, `psycopg2-binary`, `python-dotenv`, `fastapi` et `uvicorn`.

Démarrer l'infrastructure si nécessaire :

```bash
docker compose up -d postgres kafka kafka-init
```

Terminal 1 — consumer :

```bash
source .venv/bin/activate
POSTGRES_DB=air_quality python streaming/consumer.py --batch 6
```

Terminal 2 — simulation continue :

```bash
source .venv/bin/activate
POSTGRES_DB=air_quality python simulator/producer.py --interval 2
```

Terminal 3 — dashboard :

```bash
source .venv/bin/activate
python -m uvicorn dashboards.server:app --host 127.0.0.1 --port 8502
```

Ouvrir [http://127.0.0.1:8502/](http://127.0.0.1:8502/) dans le navigateur. Les services s'exécutent dans des terminaux distincts. Le simulateur et le consumer doivent rester actifs pour alimenter le dashboard en nouvelles mesures.

## 4. Fonctionnalités

- Actualisation automatique toutes les 5 secondes, désactivable, et actualisation manuelle.
- Filtrage par station et période : 15 minutes, 1 heure, 6 heures ou 24 heures.
- Indicateurs : nombre de mesures traitées et valides, anomalies détectées et dernière mesure.
- Moyennes des mesures valides, dernières valeurs individuelles et graphiques d'évolution.
- Six métriques : PM2.5, PM10, NO₂ et O₃ (µg/m³), température (°C) et humidité (%). Les deux dernières unités sont les conventions retenues pour le projet d'après les valeurs simulées.
- Carte des stations à partir de leurs coordonnées enregistrées dans PostgreSQL, avec fond OpenStreetMap facultatif (connexion Internet requise).
- État des stations selon la fraîcheur des dernières mesures, indépendamment du filtre temporel.
- Tableau des 50 dernières anomalies et tableau des 40 dernières mesures individuelles dans la sélection ; export CSV des lignes disponibles dans ces vues.
- Affichage des horodatages en UTC, interface responsive et animations respectant la préférence de réduction des mouvements.

Les graphiques représentent des moyennes par intervalle de temps et ne sont pas un indice AQI. Une absence de mesure récente indique un retard de données, pas nécessairement une panne matérielle.

## 5. Règles métier de détection

Les règles sont exposées par l'API à partir de `streaming/anomaly_rules.py`.

| Indicateur | Seuil de pollution du projet |
| --- | ---: |
| PM2.5 | 75 µg/m³ |
| PM10 | 150 µg/m³ |
| NO₂ | 200 µg/m³ |
| O₃ | 180 µg/m³ |

Un pic soudain peut être détecté si PM2.5, PM10 ou NO₂ dépasse trois fois sa moyenne glissante sur une heure, avec au moins cinq mesures antérieures dans la fenêtre. Les pannes détectées incluent les valeurs impossibles ou manquantes, l'incohérence PM, le blocage du capteur (trois répétitions identiques des six valeurs non nulles) et le silence (écart supérieur au maximum de 20 secondes et de cinq fois l'intervalle habituel, détecté lors de la réception suivante).

Ces seuils sont des paramètres internes du projet, non des recommandations sanitaires. La sévérité de chaque événement est déterminée par le pipeline.

## 6. Gestion intelligente des notifications

L'objectif est d'éviter une notification individuelle pour chaque anomalie répétée.

### Regroupement et priorités

Les anomalies sont regroupées par capteur et catégorie (`pollution` ou `panne_capteur`). Un incident peut contenir plusieurs types d'anomalies et plusieurs métriques. Il conserve la sévérité maximale observée.

| Sévérité | Comportement |
| --- | --- |
| Faible | Historique, sans popup ni son. |
| Moyenne | En observation à la première mesure ; confirmation à partir de deux horodatages distincts de sévérité moyenne. |
| Élevée | Signal visuel rouge et priorité immédiate, sans attendre une deuxième mesure. |

Le compteur de la cloche représente les incidents actifs significatifs (y compris les incidents moyens en observation), et non le total des anomalies. Les incidents sont globaux : changer de capteur ou de période ne déclenche pas artificiellement de nouvelles notifications.

### Cycle de vie

- **Ouverture / confirmation** : notification d'un incident confirmé ou élevé.
- **Escalade** : notification si la sévérité devient élevée.
- **Rappel** : toutes les 15 minutes pour un incident confirmé persistant, lorsque le dashboard fonctionne.
- **Résolution** : après au moins deux minutes sans nouvelle anomalie du groupe et réception d'une mesure valide sans anomalie. Faute de mesure de confirmation, l'incident reste en attente ; l'absence de données ne signifie pas que le problème est résolu.

Les notifications ordinaires sont regroupées avec un délai minimal d'une minute entre les popups. Une nouvelle alerte élevée peut passer en priorité après un popup ordinaire, mais les alertes élevées répétées restent limitées. Le statut rouge reste visible sur les incidents élevés actifs ; une courte animation signale les nouvelles transitions critiques.

L'utilisateur peut choisir le mode intelligent, les alertes élevées uniquement ou désactiver les popups et le son. Le signal sonore est facultatif, désactivé par défaut et réservé aux nouvelles transitions critiques. Le premier chargement affiche les incidents existants sans déclencher une rafale de notifications historiques.

L'état des incidents est recalculé à partir des données PostgreSQL, sans nouvelle table ni migration. L'API retourne les incidents actifs et jusqu'à vingt résolutions significatives récentes (24 heures). Les popups, rappels et sons sont gérés dans la session web ; ce mécanisme n'est pas un service de notification persistant en arrière-plan.

## 7. API REST

| Méthode | Route | Description |
| --- | --- | --- |
| GET | `/` | Interface de monitoring |
| GET | `/api/monitoring` | Stations, agrégats, séries temporelles, nombre et liste des anomalies |
| GET | `/api/monitoring/details` | Mesures individuelles, activité des stations, anomalies détaillées, incidents, règles et unités |

Les deux routes de données acceptent `minutes` (1 à 1440, 15 par défaut) et `sensor_id` (facultatif). L'activité des stations et les incidents globaux ne dépendent pas de cette sélection. Les accès à PostgreSQL sont en lecture seule, les valeurs de filtres SQL sont paramétrées et une indisponibilité de lecture renvoie une erreur HTTP 503.

Exemples de vérification :

```bash
curl -fsS "http://127.0.0.1:8502/api/monitoring?minutes=15"
curl -fsS "http://127.0.0.1:8502/api/monitoring/details?minutes=15&sensor_id=CAP_001"
```

La documentation interactive FastAPI est accessible à l'adresse `http://127.0.0.1:8502/docs`.

## 8. Validation et limites

Les essais locaux ont confirmé l'alimentation de PostgreSQL par le simulateur et le consumer, l'affichage des mesures dans le dashboard, la visualisation cartographique, les notifications et l'affichage des unités. Des essais fonctionnels avec données simulées ont également été réalisés sur le regroupement des incidents et les transitions de notification.

Pour reproduire la validation :

- vérifier que les deux routes API renvoient des données JSON ;
- vérifier l'évolution des valeurs et des graphiques pendant l'exécution du simulateur ;
- tester les filtres, la carte et les exports CSV ;
- observer le regroupement, la sévérité, les rappels et la résolution des incidents lorsque les événements correspondants se produisent ;
- vérifier le mode silencieux et le signal sonore facultatif.

La solution est destinée à une démonstration locale. Les seuils et délais de gestion des incidents sont des paramètres du projet. Les performances sur un volume de production, les notifications persistantes hors navigateur et le déploiement sécurisé nécessitent une validation ou des travaux complémentaires.
