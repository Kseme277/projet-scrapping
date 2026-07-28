# Projet Scrapping — Offres d'emploi Cameroun

Pipeline de données pour collecter, transformer et visualiser les offres d'emploi publiées sur **[MinaJobs](https://cameroun.minajobs.net)** et **[Cameroon Desk](https://www.cameroondesks.com/)**, ainsi que les informations des entreprises qui les publient.

> Note : le domaine `minajob.net` n’est plus le site d’emploi ; la source réelle est **minajobs.net**.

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

- **MinaJobs** (`cameroun.minajobs.net`) — offres d'emploi et infos entreprises
- **Cameroon Desk** (`cameroondesks.com`) — offres d'emploi et infos entreprises

## Scrapers (Extract)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Les deux sources (30 offres/source, 2 pages, détails MinaJobs)
python -m scrapers --source all --logical-date $(date -I) --out data/raw

# Scrape + mapping vers le DTO de ton API partenaire
python -m scrapers --source cameroundesk --max-offers 10 --format partner_api

# Reformater un fichier déjà scrapé (sans re-télécharger)
python -m scrapers.format_cli -i data/raw/source=cameroundesk/dt=2026-07-28/jobs.json -f partner_api

# Une seule source, sans pages détail (plus rapide)
python -m scrapers --source minajobs --no-with-details --max-offers 20
python -m scrapers --source cameroundesk --max-offers 20
```

Sortie brute : `data/raw/source=<source>/dt=<YYYY-MM-DD>/jobs.json`  
Sortie formatée : `data/formatted/partner_api/source=<source>/dt=<YYYY-MM-DD>/jobs.json`  
Contrat : [`docs/contrat-donnees.md`](docs/contrat-donnees.md)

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
