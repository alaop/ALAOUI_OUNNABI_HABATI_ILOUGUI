# LOT 03 — Data Catalog

**Ticket Jira :** KAN-48

## 1. Objectif

Mettre en place un catalogue de données simplifié
avec collecte automatique des métadonnées PostgreSQL
et une interface web de consultation.

## 2. Travaux réalisés

- Collecte automatique des tables et des colonnes.
- Identification des types de données et de la nullité.
- Collecte des métadonnées des capteurs IoT.
- Génération du fichier metadata.json.
- Développement d'une interface web interactive.
- Recherche et visualisation des métadonnées.

## 3. Résultats de validation

| Indicateur | Résultat |
|---|---:|
| Tables référencées | 8 |
| Colonnes référencées | 69 |
| Capteurs référencés | 6 |

## 4. Exécution

Depuis la racine du projet :

```bash
docker compose up -d postgres
source .venv/bin/activate
python catalog/collect_metadata.py
python -m http.server 8501 --bind 127.0.0.1 --directory catalog
```

Interface accessible sur http://127.0.0.1:8501.

## 5. Gestion des fichiers

Le fichier metadata.json est généré localement et
exclu du suivi Git.

La collecte peut être relancée pour mettre à jour
les métadonnées.

## 6. Prochaine étape

Intégration du Data Lineage et des métriques
de Data Quality (KAN-49).