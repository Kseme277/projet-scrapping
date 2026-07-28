# Projet Scrapping — Offres d'emploi Cameroun

Pipeline de données pour collecter, transformer et visualiser les offres d'emploi publiées sur **[minajob.net](https://minajob.net)** et **[Cameroun Desk](https://www.cameroondesks.com/) **, ainsi que les informations des entreprises qui les publient.

## Architecture

![Architecture ETL](docs/architecture.png)

| Étape | Outil | Rôle |
| --- | --- | --- |
| **Extract** | Python | Scraping des offres d'emploi et des fiches entreprises |
| **Transform** | dbt | Nettoyage, normalisation et modélisation des données |
| **Load** | PostgreSQL | Stockage des données brutes et transformées |
| **Report** | Looker | Tableaux de bord et reporting |
| **Orchestrate & Automate** | Apache Airflow | Planification et orchestration du pipeline Extract → Transform → Load |
| **Containerize** | Docker | Conteneurisation de l'environnement (reproductible et portable) |

## Sources

- **minajob.net** — offres d'emploi et infos entreprises
- **Cameroun Desk** — offres d'emploi et infos entreprises

## Données collectées

- Offres d'emploi (titre, description, localisation, type de contrat, date de publication, etc.)
- Informations des entreprises ayant publié les offres
- Fichiers / pièces jointes associés aux annonces (lorsqu'ils sont disponibles)

## Stack technique

- **Python** — extracteurs / scrapers
- **Apache Airflow** — orchestration des DAGs
- **dbt** — transformations SQL
- **PostgreSQL** — entrepôt de données
- **Looker** — reporting
- **Docker** — conteneurisation

## Structure du projet (cible)

```text
.
├── dags/                 # DAGs Airflow
├── scrapers/             # Scripts Python d'extraction
├── dbt/                  # Modèles et tests dbt
├── docker/               # Dockerfiles & init DB
├── data/                 # Données locales (ignorées par git)
├── docs/                 # Documentation & schémas
├── docker-compose.yml
├── .env.example
├── .gitignore
└── README.md
```

## Apprentissage

| Fichier | Pour quoi |
| --- | --- |
| [`docs/BOOTCAMP-INTERACTIF.md`](docs/BOOTCAMP-INTERACTIF.md) | **Parcours pratique 12 jours** (labs + checkpoints) |
| [`docs/PROGRESS.md`](docs/PROGRESS.md) | Carnet de bord / checklist |
| [`docs/COURS-AWS-PIPELINE.md`](docs/COURS-AWS-PIPELINE.md) | Théorie détaillée (référence) |

Commence par le **bootcamp Jour 1**, ouvre le cours seulement quand un lab le demande.

## Prérequis

- Docker & Docker Compose
- Python 3.11+
- Compte AWS (cible cloud) + accès Looker ou QuickSight (reporting)

## Démarrage rapide

> À compléter au fur et à mesure de la mise en place du dépôt.

```bash
cp .env.example .env
docker compose up -d
```

## Licence

Usage privé / projet de data engineering.
