# LOT 04 — Data Lineage et Data Quality

**Ticket Jira :** KAN-49

## 1. Objectif

Assurer la traçabilité des données et mesurer leur
complétude et leur fraîcheur.

## 2. Data Lineage

- Analyse automatique du code source.
- Identification des lectures et écritures PostgreSQL.
- Identification des entrées et sorties Kafka.
- Génération du fichier lineage.json.
- Visualisation interactive des transformations.

Le lignage repose sur une analyse statique du code,
et non sur un suivi des exécutions en temps réel.

## 3. Data Quality

Calcul automatique des indicateurs de qualité
sur la table processed_measurements.

| Indicateur | Résultat |
|---|---:|
| Mesures traitées | 19 687 |
| Complétude globale | 99,90 % |
| Valeurs manquantes | 115 |
| Indicateurs analysés | 6 |
| Programmes référencés | 4 |
| Topics Kafka référencés | 3 |

Dernière mesure : 10/12/2026 à 12:35 UTC.
Contrôle effectué le 23/12/2026.

La fraîcheur observée correspond à des données
historiques restaurées.

## 4. Exécution

```bash
source .venv/bin/activate
python catalog/collect_metadata.py
python catalog/collect_lineage.py
python catalog/collect_quality.py
python -m http.server 8501 --bind 127.0.0.1 --directory catalog
```

## 5. Validation

- Vérification des relations avec le code source.
- Vérification des résultats par requêtes SQL.
- Validation des visualisations dans Firefox.
- Exclusion des fichiers JSON générés du suivi Git.