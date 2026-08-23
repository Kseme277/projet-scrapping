# Projet Scrapping — Offres d'emploi Cameroun

Pipeline **Extract → Load → Report**, orchestré par **Apache Airflow 3.1.1**, via Docker Compose (doc officielle).

Sources : [MinaJobs](https://cameroun.minajobs.net) · [Cameroon Desk](https://www.cameroondesks.com)

![Architecture](docs/architecture.png)

## Apprendre

→ **[`docs/COURS-A-Z.md`](docs/COURS-A-Z.md)** — cours complet style OpenClassrooms  
  (métier DE, concepts, Airflow 3.1.1, dissection du projet, labs, carrière)  
→ [`docs/contrat-donnees.md`](docs/contrat-donnees.md)  
→ [`docs/CAHIER-CHARGES-CYBER.md`](docs/CAHIER-CHARGES-CYBER.md) — pour l’équipe cybersécurité (AWS + sécu)  
→ [`SECURITY.md`](SECURITY.md) — rétention, secrets, durcissement conteneurs, CI sécu

## Versions

| Composant | Version |
| --- | --- |
| Airflow | **3.1.1** ([doc compose](https://airflow.apache.org/docs/apache-airflow/3.1.1/howto/docker-compose/index.html)) |
| Postgres | 16 |
| Redis | 7.2 |
| Metabase | v0.63.1.x |

## Démarrage local

```bash
cp .env.example .env
mkdir -p data logs config plugins
docker compose up airflow-init
docker compose up -d
```

| Service | URL | Login |
| --- | --- | --- |
| Airflow 3 (API Server) | http://localhost:8080 | `airflow` / `airflow` |
| Metabase | http://localhost:3000 | à créer |
| Postgres métier | `localhost:5433` | `jobs` / `jobs` |

```bash
docker compose --profile tools run --rm scraper
LOAD_INPUT=/data/raw/source=cameroundesk/dt=$(date -I)/jobs.json \
  docker compose --profile tools run --rm loader
```

## Structure

```text
scrapers/   Extract
loaders/    Load (upsert)
dags/       DAG Airflow 3
docker/     Image AF 3.1.1 + SQL
docs/       Cours A→Z
```
