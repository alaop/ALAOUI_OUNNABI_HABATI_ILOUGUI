# Phase 4 — LOT 01 : Préparation de l’environnement

**Ticket Jira :** KAN-46  
**Date :** 11/12/2026  
**Branche :** feature/KAN-46-phase4-environment

## 1. Environnement technique

- Ubuntu 24.04 LTS (VirtualBox)
- Python 3.12.3
- Git 2.43.0
- Docker et Docker Compose
- Visual Studio Code
- PostgreSQL 16 (Docker)

## 2. Travaux réalisés

- Clonage du dépôt depuis la release v0.3.0-mlops.
- Création et publication de la branche de travail.
- Configuration locale du fichier .env.
- Téléchargement et démarrage de PostgreSQL 16.
- Vérification de la présence des huit tables.
- Création de l’environnement virtuel Python .venv.
- Vérification de l’exclusion de .env et .venv du suivi Git.

## 3. Résultats de validation

- Docker : opérationnel.
- PostgreSQL : état Healthy.
- Nombre de tables : 8.
- Nombre de mesures brutes avant restauration : 0.
- Branche locale et distante : disponibles.

## 4. Respect des contraintes

- Aucune modification du code des phases précédentes.
- Aucun réentraînement des modèles.
- Aucun identifiant confidentiel ajouté au dépôt.
- Restauration des données existantes prévue dans le LOT 02.