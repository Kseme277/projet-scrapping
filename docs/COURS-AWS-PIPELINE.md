# Cours complet — Pipeline Data Offres d'emploi sur AWS

> Objectif : comprendre et construire **toi-même** un pipeline cloud qui scrape minajob.net et Cameroun Desk **chaque jour**, stocke les données, **évite les doublons**, transforme avec dbt, charge dans PostgreSQL, reporte (Looker/QuickSight), le tout orchestré par Airflow sur AWS.
>
> Tu écris les scrapers. Ce cours te donne l’architecture, les concepts, la structure, les DAGs, le déploiement et la supervision.

---

## Table des matières

1. [Vision du produit data](#1-vision-du-produit-data)
2. [Concepts fondamentaux](#2-concepts-fondamentaux)
3. [Architecture AWS cible](#3-architecture-aws-cible)
4. [Structure du projet (repo)](#4-structure-du-projet-repo)
5. [Modèle de données & anti-doublons](#5-modèle-de-données--anti-doublons)
6. [Workflow métier (bout en bout)](#6-workflow-métier-bout-en-bout)
7. [Airflow : concepts + DAGs](#7-airflow--concepts--dags)
8. [Déploiement AWS de A à Z](#8-déploiement-aws-de-a-à-z)
9. [Supervision & alerting](#9-supervision--alerting)
10. [Sécurité, coûts, bonnes pratiques](#10-sécurité-coûts-bonnes-pratiques)
11. [Plan d’apprentissage semaine par semaine](#11-plan-dapprentissage-semaine-par-semaine)
12. [Checklist de validation](#12-checklist-de-validation)

---

## 1. Vision du produit data

### Ce que tu construis

Un système qui, **tous les jours à heure fixe** :

1. Va chercher les nouvelles offres sur **minajob.net** et **Cameroun Desk**
2. Récupère aussi les **infos entreprises** et éventuels **fichiers**
3. Dépose le brut dans un **lac de données (S3)**
4. Charge / fusionne dans **PostgreSQL** **sans créer de doublons**
5. Transforme avec **dbt** (tables propres pour l’analyse)
6. Alimente des **rapports** (Looker ou QuickSight)
7. Te **prévient** si ça casse

### Ce que tu ne fais pas dans ce cours

- Le code HTML parsing / Selenium / BeautifulSoup des sites → **à toi**
- Les dashboards Looker finaux → tu les construiras une fois les tables marts prêtes

### Principe pédagogique

```text
Local (Docker)  →  comprendre le flux
     ↓
AWS (même logique)  →  remplacer chaque brique par un service managé
```

Tu apprends d’abord le **flux**, ensuite le **cloud**.

---

## 2. Concepts fondamentaux

### 2.1 ETL vs ELT

| | ETL | ELT (souvent préféré aujourd’hui) |
| --- | --- | --- |
| Ordre | Extract → Transform → Load | Extract → Load → Transform |
| Où on transforme | avant la base | dans la base (SQL / dbt) |
| Ton projet | schéma pédagogique Extract→Transform→Load | en pratique : scrapers → S3/RDS brut → **dbt transforme dans Postgres** |

**Recommandation pour toi :** fais de l’**ELT** :

- Extract = scrapers Python
- Load = JSON/Parquet dans S3 + tables `raw_*` dans Postgres
- Transform = dbt (staging → intermediate → marts)

Ton schéma “Extract / Transform / Load / Report” reste valide côté orchestration ; techniquement dbt tourne **après** le chargement brut.

### 2.2 Lac de données vs entrepôt

- **Data lake (S3)** : fichiers bruts (JSON, HTML, PDF). Peu cher, historique complet, rejouable.
- **Data warehouse / DB analytique (RDS Postgres ici)** : tables structurées, SQL, dbt, dashboards.

Règle d’or : **ne jamais perdre le brut**. Si dbt ou le schéma change, tu rejoues depuis S3.

### 2.3 Idempotence

Une tâche est **idempotente** si la relancer 2 fois donne le même résultat (pas de doublons, pas d’explosion de lignes).

Exemples :

- Mauvais : `INSERT` aveugle à chaque run → doublons
- Bon : `INSERT ... ON CONFLICT DO UPDATE` (upsert) sur une clé métier
- Bon : écrire un fichier S3 avec une clé unique par run : `s3://bucket/raw/minajob/dt=2026-07-28/run_id=xxx/jobs.json`

### 2.4 Clé métier (business key) vs clé technique

- **Clé technique** : `id` auto-incrémenté Postgres → interne
- **Clé métier** : ce qui identifie “la même offre” dans le monde réel

Exemples de clés métier offres :

- URL canonique de l’annonce
- `(source, external_id)` si le site a un ID
- Hash stable de `(titre + entreprise + ville + date_publication)` en dernier recours (fragile)

**Sans bonne clé métier, tu ne peux pas dédupliquer correctement.**

### 2.5 Orchestration

**Airflow** ne scrape pas “lui-même” : il **déclenche**, **ordonne**, **réessaie**, **alerte**.

Concepts Airflow :

| Concept | Définition |
| --- | --- |
| **DAG** | Graphe acyclique = ton workflow (ensemble de tâches + dépendances) |
| **Task** | Une unité de travail (scraper minajob, load, dbt…) |
| **Operator** | Type de tâche (`PythonOperator`, `DockerOperator`, `BashOperator`, ECS, etc.) |
| **Schedule** | Quand ça tourne (`0 6 * * *` = tous les jours à 06:00) |
| **Execution date / logical date** | “Pour quelle journée” le run travaille |
| **XCom** | Petit échange de métadonnées entre tasks (pas des gros fichiers) |
| **Sensor** | Attend qu’une condition soit vraie |
| **Pool / concurrency** | Limite le parallélisme (utile pour ne pas DDoS les sites) |

### 2.6 Conteneurs

Tu empaquettes scrapers + deps dans une **image Docker**.

Sur AWS :

- **ECR** = registre d’images (comme Docker Hub privé)
- **ECS Fargate** = lance le conteneur sans gérer de serveur
- **Task Definition** = “quelle image, CPU, RAM, variables, rôle IAM”

### 2.7 IAM (le plus important en AWS)

Tu n’utilises **pas** ta clé root. Tu crées des **rôles** :

- Rôle ECS : droit `s3:PutObject` sur ton bucket
- Rôle MWAA : droit de lancer des tasks ECS, lire S3
- Utilisateur humain : console + least privilege

### 2.8 VPC (réseau)

Tes services vivent dans un **VPC** :

- Sous-réseaux **publics** : NAT / Load Balancer / éventuellement bastion
- Sous-réseaux **privés** : RDS, tasks ECS (sortent via NAT pour scraper le web)
- **Security Groups** : firewall (ex: Postgres n’accepte que ECS/MWAA sur le port 5432)

### 2.9 Partitionnement temporel

Toujours organiser S3 et tes tables par date :

```text
s3://job-offers-cameroun/raw/source=minajob/dt=2026-07-28/jobs.json
s3://job-offers-cameroun/raw/source=cameroundesk/dt=2026-07-28/jobs.json
```

Ça facilite : rejeu, debug, coûts, lifecycle (supprimer le brut > 90 jours si besoin).

---

## 3. Architecture AWS cible

```text
                    ┌─────────────────┐   ┌──────────────────┐
                    │  minajob.net    │   │  Cameroun Desk   │
                    └────────┬────────┘   └────────┬─────────┘
                             │                     │
                             ▼                     ▼
                    ┌────────────────────────────────────┐
                    │  ECS Fargate — scrapers Python     │
                    │  (images dans ECR)                 │
                    └────────────────┬───────────────────┘
                                     │
                     raw JSON/files  ▼
                    ┌────────────────────────────────────┐
                    │  S3  (data lake)                   │
                    │  raw/  curated/  artifacts/        │
                    └────────────────┬───────────────────┘
                                     │ load / upsert
                                     ▼
                    ┌────────────────────────────────────┐
                    │  RDS PostgreSQL                    │
                    │  raw_* → staging → marts (dbt)     │
                    └────────────────┬───────────────────┘
                                     │
                                     ▼
                    ┌────────────────────────────────────┐
                    │  QuickSight ou Looker              │
                    └────────────────────────────────────┘

     ┌───────────────────────────────────────────────────┐
     │  MWAA (Managed Airflow)                           │
     │  schedule quotidien → scrape → load → dbt → tests │
     └───────────────────────────────────────────────────┘

     CloudWatch Logs + Alarmes + (option) SNS email/Slack
     Secrets Manager pour mots de passe DB / tokens
```

### Mapping “ton schéma” → AWS

| Étape | Outil local | AWS |
| --- | --- | --- |
| Extract | Python | ECS Fargate + ECR |
| Transform | dbt | dbt dans ECS (ou task MWAA) sur RDS |
| Load | PostgreSQL | **RDS PostgreSQL** |
| Report | Looker | Looker **ou** Amazon QuickSight |
| Orchestrate | Airflow | **Amazon MWAA** |
| Containerize | Docker | **ECR + ECS** |
| Fichiers | disque | **S3** |
| Secrets | `.env` | **Secrets Manager** / SSM Parameter Store |
| Logs | fichiers | **CloudWatch Logs** |

### Alternative plus simple (si MWAA trop cher au début)

MWAA a un coût non négligeable. Pour **apprendre** :

1. Phase A : Airflow local (Docker Compose)
2. Phase B : même DAG, mais scrapers sur ECS + S3 + RDS
3. Phase C : remplace Airflow local par MWAA **ou** EventBridge + Step Functions

Le cours assume la cible **MWAA**, mais tu peux valider 80 % en local.

---

## 4. Structure du projet (repo)

Crée (toi-même) cette arborescence :

```text
projet-scrapping/
├── README.md
├── .gitignore
├── .env.example                 # jamais de secrets commités
├── docker-compose.yaml          # local : postgres + airflow (+ optionnel)
├── requirements.txt             # deps scrapers / utils
│
├── scrapers/                    # À TOI — logique métier scraping
│   ├── __init__.py
│   ├── common/
│   │   ├── http.py              # session, retries, headers, rate limit
│   │   ├── s3.py                # upload helpers
│   │   ├── keys.py              # construction clé métier / hash
│   │   └── models.py            # dataclasses JobOffer, Company
│   ├── minajob/
│   │   ├── list_offers.py
│   │   ├── parse_offer.py
│   │   └── parse_company.py
│   ├── cameroundesk/
│   │   ├── list_offers.py
│   │   ├── parse_offer.py
│   │   └── parse_company.py
│   └── cli.py                   # python -m scrapers.cli --source minajob --dt 2026-07-28
│
├── loaders/                     # charge S3 → Postgres (upsert)
│   ├── load_raw_jobs.py
│   └── load_raw_companies.py
│
├── dags/                        # DAGs Airflow (MWAA lit ce dossier via S3)
│   ├── dag_daily_job_offers.py
│   └── utils/
│       └── notifications.py
│
├── dbt/                         # projet dbt
│   ├── dbt_project.yml
│   ├── packages.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_minajob_jobs.sql
│   │   │   ├── stg_cameroundesk_jobs.sql
│   │   │   └── stg_companies.sql
│   │   ├── intermediate/
│   │   │   └── int_jobs_deduped.sql
│   │   └── marts/
│   │       ├── fct_job_offers.sql
│   │       └── dim_companies.sql
│   └── tests/
│
├── docker/
│   ├── Dockerfile.scraper
│   ├── Dockerfile.dbt
│   └── init-db/
│       └── 01_schemas.sql       # schemas raw, staging, marts
│
├── infra/                       # plus tard : Terraform ou CloudFormation (optionnel)
│   └── README.md                # notes de ce que tu as créé à la main
│
├── data/                        # local only — gitignored
│   ├── raw/
│   └── samples/                 # petits fixtures autorisés si besoin
│
└── docs/
    ├── architecture.png
    └── COURS-AWS-PIPELINE.md    # ce cours
```

### Responsabilités par dossier

| Dossier | Responsabilité |
| --- | --- |
| `scrapers/` | Extraire et normaliser en JSON (pas de SQL complexe) |
| `loaders/` | Upsert vers Postgres / lecture S3 |
| `dags/` | Ordonnancement uniquement (fin, pas de parsing HTML) |
| `dbt/` | Qualité, jointures, dédup “analytique”, marts |
| `docker/` | Images reproductibles |
| `infra/` | Documentation ou IaC de ton compte AWS |

**Règle :** un DAG Airflow ne doit pas contenir 500 lignes de BeautifulSoup. Il appelle des scripts / conteneurs.

---

## 5. Modèle de données & anti-doublons

### 5.1 Schémas Postgres recommandés

```text
raw          → tables miroir du JSON (peu de logique)
staging      → vues/tables dbt nettoyées (1 ligne / source row)
intermediate → dédup, union des sources
marts        → tables finales pour Looker
```

### 5.2 Tables brutes (exemple)

`raw.job_offers_events` (append-only, historique des scrapes) :

| Colonne | Type | Rôle |
| --- | --- | --- |
| event_id | uuid | id technique du record scrapé |
| scraped_at | timestamptz | quand le scraper a tourné |
| logical_date | date | journée Airflow |
| source | text | `minajob` / `cameroundesk` |
| business_key | text | clé anti-doublon |
| payload | jsonb | offre complète |
| payload_hash | text | hash du contenu (détecter updates) |

`raw.companies_events` : même idée.

### 5.3 Table “état courant” (pour dashboards)

`marts.fct_job_offers` : **une ligne par offre unique** (dernière version connue).

Stratégie anti-doublons en 3 couches :

#### Couche 1 — pendant le scrape (toi)

- Normalise l’URL (enlève tracking params)
- Calcule `business_key = source + ':' + external_id` (idéal)
- Si pas d’ID : `source + ':' + sha256(url_canonique)`

#### Couche 2 — pendant le load (upsert)

```sql
INSERT INTO raw.job_offers_current (
  business_key, source, title, company_key, url, payload, scraped_at, payload_hash
) VALUES (...)
ON CONFLICT (business_key) DO UPDATE SET
  title = EXCLUDED.title,
  payload = EXCLUDED.payload,
  payload_hash = EXCLUDED.payload_hash,
  scraped_at = EXCLUDED.scraped_at,
  updated_at = now()
WHERE raw.job_offers_current.payload_hash IS DISTINCT FROM EXCLUDED.payload_hash;
```

Effet :

- Même offre, même contenu → **no-op**
- Même offre, contenu changé → **update**
- Nouvelle offre → **insert**

#### Couche 3 — dans dbt (union multi-sources)

Parfois la même offre est postée sur les 2 sites. Dédup “cross-source” plus dure :

- Match approximatif : titre + entreprise + ville
- Ou ignore au début : accepte 2 lignes si 2 sources (simple)
- Plus tard : modèle `int_jobs_matched` avec règles

**Pour V1 : dédup intra-source obligatoire ; cross-source optionnelle.**

### 5.4 Fichiers joints

```text
s3://.../raw/source=minajob/dt=YYYY-MM-DD/files/{business_key}/{filename}
```

En DB : table `raw.job_files` avec `(business_key, filename, s3_uri, content_type, sha256)`.

`ON CONFLICT (business_key, sha256) DO NOTHING` → pas de doublon fichier.

---

## 6. Workflow métier (bout en bout)

### 6.1 Run quotidien (logique)

```text
[06:00] Airflow déclenche dag_daily_job_offers
   │
   ├─ 1. scrape_minajob          → écrit S3 raw/.../minajob/
   ├─ 2. scrape_cameroundesk     → écrit S3 raw/.../cameroundesk/
   │         (1 et 2 en parallèle)
   │
   ├─ 3. load_jobs_to_postgres   → upsert raw / current
   ├─ 4. load_companies_to_postgres
   ├─ 5. load_files_metadata
   │
   ├─ 6. dbt_run                 → staging → intermediate → marts
   ├─ 7. dbt_test                → tests de qualité
   │
   └─ 8. notify_success_or_fail
```

### 6.2 Contrats de données (ce que tes scrapers DOIVENT produire)

Fichier `jobs.json` (liste) — champs minimum :

```json
{
  "source": "minajob",
  "scraped_at": "2026-07-28T06:12:01+00:00",
  "logical_date": "2026-07-28",
  "offers": [
    {
      "external_id": "12345",
      "business_key": "minajob:12345",
      "url": "https://minajob.net/...",
      "title": "Développeur Python",
      "company_name": "ACME SARL",
      "company_key": "minajob:co:987",
      "location": "Douala",
      "contract_type": "CDI",
      "published_at": "2026-07-20",
      "description": "...",
      "files": [
        {"filename": "annonce.pdf", "local_or_temp_path": "..."}
      ]
    }
  ]
}
```

Tant que ce contrat est respecté, loaders + dbt + DAG restent stables même si le HTML du site change.

### 6.3 Rate limiting & respect des sites

Concepts à appliquer dans `scrapers/common/http.py` :

- Délai entre requêtes (ex: 1–3 s)
- Retry avec backoff sur 429/5xx
- User-Agent clair
- Timeout
- Ne scrape que ce dont tu as besoin
- Vérifie robots.txt / CGU (responsabilité légale / éthique)

Airflow `Pool` : max 1–2 scrapes lourds en parallèle.

---

## 7. Airflow : concepts + DAGs

### 7.1 Schedule quotidien

Dans le DAG :

```python
schedule="0 6 * * *"   # cron : minute heure jour mois jour_semaine
# Tous les jours à 06:00 (timezone du scheduler — configure Europe/Paris ou Africa/Douala)
```

Autres options :

- `schedule="@daily"` 
- Timezone : `pendulum.timezone("Africa/Douala")` sur le DAG

### 7.2 Squelette de DAG (à adapter, pas à copier aveuglément)

Fichier conceptuel `dags/dag_daily_job_offers.py` :

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
# En AWS, tu préféreras souvent EcsRunTaskOperator / DockerOperator

default_args = {
    "owner": "data",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": True,  # ou callback Slack/SNS
}

with DAG(
    dag_id="daily_job_offers",
    description="Scrape minajob + cameroundesk, load, dbt, daily",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule="0 6 * * *",
    catchup=False,          # important au début : ne pas rejouer tout l'historique
    max_active_runs=1,      # 1 seul run à la fois
    tags=["jobs", "cameroon", "etl"],
) as dag:

    scrape_minajob = PythonOperator(
        task_id="scrape_minajob",
        python_callable=...,  # ou lance ECS
    )

    scrape_cameroundesk = PythonOperator(
        task_id="scrape_cameroundesk",
        python_callable=...,
    )

    load_jobs = PythonOperator(task_id="load_jobs", python_callable=...)
    load_companies = PythonOperator(task_id="load_companies", python_callable=...)

    dbt_run = PythonOperator(task_id="dbt_run", python_callable=...)   # ou BashOperator: dbt run
    dbt_test = PythonOperator(task_id="dbt_test", python_callable=...) # dbt test

    # Parallèle puis séquentiel
    [scrape_minajob, scrape_cameroundesk] >> load_jobs >> load_companies >> dbt_run >> dbt_test
```

### 7.3 Variante AWS recommandée (ECS)

Au lieu d’exécuter le scrape **dans** le worker Airflow :

```text
MWAA task "scrape_minajob"
   → EcsRunTaskOperator
       → lance container ECR:scraper
           → args: --source minajob --logical-date {{ ds }}
           → écrit sur S3
```

Avantages :

- Isolation (deps Selenium ≠ deps Airflow)
- Scaling CPU/RAM par scraper
- Logs CloudWatch par task ECS
- MWAA reste léger

### 7.4 Macros Airflow utiles

| Macro | Signification |
| --- | --- |
| `{{ ds }}` | logical date `YYYY-MM-DD` |
| `{{ ts }}` | timestamp |
| `{{ run_id }}` | id unique du run |
| `{{ data_interval_start }}` | début d’intervalle |

Passe toujours `--logical-date {{ ds }}` à tes scrapers.

### 7.5 Catchup, backfill, rejeu

- `catchup=False` : au démarrage, ne crée pas 365 runs passés
- Plus tard, pour rejouer 7 jours : `airflow dags backfill -s 2026-07-20 -e 2026-07-27 daily_job_offers`
- Grâce à S3 partitionné + upsert, le backfill reste sûr

### 7.6 Tests dbt (qualité)

Exemples de tests dans dbt :

- `unique` sur `business_key` dans `fct_job_offers`
- `not_null` sur `title`, `source`, `url`
- `accepted_values` sur `source`
- Relation : chaque `company_key` existe dans `dim_companies`

Si `dbt test` échoue → le DAG échoue → alerte.

---

## 8. Déploiement AWS de A à Z

Fais les étapes **dans l’ordre**. Coche mentalement chaque case.

### Étape 0 — Compte & hygiène

1. Compte AWS (ou Organisation)
2. Active MFA sur le root
3. Crée un utilisateur IAM admin (pour toi) — arrête d’utiliser root
4. Budget alarm : ex. alerte à 20 USD / 50 USD
5. Choisis une région : `eu-west-1` (Irlande) ou `eu-central-1` (Francfort) — **reste cohérent**

### Étape 1 — VPC

Crée (console VPC “wizard” ou Terraform plus tard) :

- 1 VPC `10.0.0.0/16`
- 2 AZ
- 2 subnets publics + 2 privés
- Internet Gateway
- NAT Gateway (coût !) pour que ECS privé sorte scraper le web
- Security Groups :
  - `sg-ecs-scraper` : egress HTTPS/HTTP
  - `sg-rds` : ingress 5432 **seulement** depuis `sg-ecs-scraper` + `sg-mwaa`
  - `sg-mwaa` : selon doc MWAA

### Étape 2 — S3

Buckets (exemples) :

- `job-offers-<ton-nom>-raw` (data)
- `job-offers-<ton-nom>-mwaa` (DAGs, plugins, requirements pour MWAA)

Active :

- Block Public Access
- Versioning (utile)
- Encryption SSE-S3

Préfixe data :

```text
raw/source=.../dt=.../
curated/...
dbt/artifacts/...
```

### Étape 3 — Secrets Manager

Secrets :

- `job-offers/rds/credentials` → user, password, host, dbname
- éventuels tokens

Tes containers lisent le secret au runtime (pas de mot de passe dans l’image).

### Étape 4 — RDS PostgreSQL

- Engine PostgreSQL 15/16
- Instance petite pour apprendre (`db.t4g.micro` si éligible)
- Dans subnet privé
- DB name `jobs`
- Crée les schemas : `raw`, `staging`, `intermediate`, `marts`
- Prends un snapshot après init

Crée les contraintes `UNIQUE (business_key)` tôt.

### Étape 5 — ECR

```bash
# Conceptuel — à exécuter quand tu seras prêt
aws ecr create-repository --repository-name job-offers/scraper
docker build -f docker/Dockerfile.scraper -t job-offers/scraper .
docker tag ...
docker push ...
```

Même chose pour `job-offers/dbt` si image séparée.

### Étape 6 — ECS (cluster Fargate)

1. Cluster ECS
2. Task Definition scraper :
   - image ECR
   - CPU/RAM modestes
   - variables : `BUCKET`, `SOURCE`, `LOGICAL_DATE`
   - rôle d’exécution + rôle tâche (S3 write, Secrets read)
   - logs → CloudWatch `/ecs/job-offers/scraper`
3. Test manuel : “Run task” avec `--source minajob`

Quand le JSON apparaît dans S3, l’extract cloud fonctionne.

### Étape 7 — Loader

Deux options :

- A) Le scraper écrit S3 **et** upsert Postgres (simple au début)
- B) Task séparée `loader` qui lit S3 et upsert (plus propre)

B est mieux pédagogiquement (séparation Extract/Load).

### Étape 8 — dbt sur RDS

En local d’abord :

```bash
cd dbt
dbt debug
dbt run
dbt test
```

Puis image Docker dbt avec `profiles.yml` généré depuis Secrets Manager (ne committe pas `profiles.yml` avec mots de passe — déjà dans `.gitignore`).

### Étape 9 — MWAA

1. Bucket S3 MWAA avec dossiers :

```text
s3://...-mwaa/
  dags/
  requirements.txt
  plugins/   (optionnel)
```

2. Upload tes DAGs
3. Crée l’environnement MWAA (version Airflow récente supportée)
4. Attache droits IAM : RunTask ECS, lecture S3 data, etc.
5. Ouvre l’UI Airflow → active le DAG → Trigger test

### Étape 10 — Reporting

- **QuickSight** : data source RDS (ou Athena sur S3 plus tard)
- **Looker** : connexion SSL à RDS (souvent via IP allowlist / VPN / tunnel — plus avancé)

Pour apprendre AWS : **QuickSight** est plus simple.

### Étape 11 — Déploiement continu (plus tard)

GitHub Actions :

1. Sur push `main` : build image → push ECR
2. Upload DAGs → S3 MWAA (MWAA les sync)
3. (option) `dbt ci` sur une DB de staging

Tu n’as pas besoin de CI le jour 1.

---

## 9. Supervision & alerting

### 9.1 Ce que tu dois pouvoir répondre

- Le DAG d’aujourd’hui a-t-il réussi ?
- Combien d’offres nouvelles / mises à jour ?
- Quel scraper a planté ?
- La DB est-elle pleine / CPU saturé ?

### 9.2 Couches de supervision

| Couche | Outil | Quoi surveiller |
| --- | --- | --- |
| Orchestration | UI MWAA / Airflow | état DAG, durée, retries |
| Compute | ECS + CloudWatch | tasks stopped, CPU, OOM |
| Stockage | S3 | présence du préfixe `dt=today` |
| Base | RDS Performance Insights / CloudWatch | connexions, CPU, storage |
| Data quality | dbt tests + table de métriques | nulls, uniques, volumes |
| Alertes | SNS → email / Slack | fail DAG, no data, RDS low storage |

### 9.3 Métriques data à logger chaque run

Écris une table `marts.pipeline_run_metrics` :

| run_id | logical_date | source | offers_scraped | offers_inserted | offers_updated | files_uploaded | duration_s |

Le DAG (dernière task) insert ces compteurs. Dashboard QuickSight dessus = supervision métier.

### 9.4 Alarmes CloudWatch utiles

- MWAA / Airflow : callback `on_failure` → SNS
- ECS : task exit code != 0
- Règle custom : “si `offers_scraped == 0` alors fail” (souvent un site cassé / sélecteur HTML mort)
- RDS : `FreeStorageSpace` bas

### 9.5 Logs

Standardise le logging JSON dans les scrapers :

```text
{"level":"INFO","source":"minajob","event":"scrape_done","count":123,"dt":"2026-07-28"}
```

CloudWatch Logs Insights pourra agréger.

---

## 10. Sécurité, coûts, bonnes pratiques

### Sécurité

- Pas de secrets dans Git
- S3 privé
- RDS privé
- IAM least privilege
- MFA
- Rotation des mots de passe

### Coûts (ordre de grandeur pédagogique)

| Service | Impact coût |
| --- | --- |
| NAT Gateway | souvent cher si toujours on |
| MWAA | cher pour un petit projet |
| RDS | moyen (éteindre en dev si possible) |
| ECS Fargate | faible si 1 run/jour de quelques minutes |
| S3 | très faible au début |
| QuickSight | according to capacity |

**Astuce apprentissage :** Airflow **local** + ECS/S3/RDS cloud = bon compromis coût/compétence.

### Bonnes pratiques data

- Brut immuable dans S3
- Upsert sur clé métier
- `max_active_runs=1`
- Timeouts + retries
- Tests dbt obligatoires dans le DAG
- Documente le contrat JSON des scrapers

### Légalité / éthique scraping

- Respecte les CGU
- Ne surcharge pas les sites
- Données personnelles : minimise, sécurise, durée de rétention

---

## 11. Plan d’apprentissage semaine par semaine

### Semaine 1 — Fondations

- [ ] IAM, région, budget alert
- [ ] VPC basique compris (même sur papier)
- [ ] Bucket S3 + upload manuel d’un JSON sample
- [ ] Postgres local via Docker Compose
- [ ] Définir `business_key` pour 5 vraies offres (exercice papier)

### Semaine 2 — Scrapers locaux

- [ ] Structure `scrapers/`
- [ ] Scraper minajob → JSON conforme au contrat
- [ ] Scraper cameroundesk → même contrat
- [ ] Script CLI `--source` `--logical-date`
- [ ] Upload S3 depuis ton laptop (SDK boto3)

### Semaine 3 — Load + anti-doublons

- [ ] Schemas SQL `raw` / tables current
- [ ] Loader upsert `ON CONFLICT`
- [ ] Relancer 2 fois : vérifier 0 doublon
- [ ] Table métriques run

### Semaine 4 — dbt

- [ ] Projet dbt connecté à Postgres
- [ ] `stg_*`, `int_*`, `marts.*`
- [ ] Tests unique/not_null
- [ ] Première requête utile (offres par ville / par source)

### Semaine 5 — Airflow local

- [ ] Docker Compose Airflow
- [ ] DAG daily avec tes scripts
- [ ] Schedule, retries, `catchup=False`
- [ ] Simulation d’échec + retry

### Semaine 6 — Conteneurs & ECS

- [ ] Dockerfile scraper
- [ ] ECR + run task Fargate
- [ ] Vérifier raw dans S3 + upsert RDS
- [ ] CloudWatch logs lisibles

### Semaine 7 — Orchestration cloud & report

- [ ] Brancher le DAG sur ECS operators **ou** MWAA
- [ ] Alerte SNS email sur failure
- [ ] QuickSight premier dashboard
- [ ] Relire ce cours et annoter ce qui diffère de ta réalité

---

## 12. Checklist de validation

Ton système est “complet” quand :

- [ ] Un run quotidien part sans action manuelle
- [ ] Les 2 sources écrivent dans S3 partitionné par date
- [ ] Relancer le DAG ne crée **aucun doublon** d’offres
- [ ] Une offre modifiée sur le site met à jour la ligne (hash)
- [ ] dbt run + dbt test sont dans le DAG
- [ ] Un échec scraper ou test t’envoie une alerte
- [ ] Tu peux expliquer chaque flèche de l’architecture
- [ ] Aucun secret n’est dans Git
- [ ] Tu sais où regarder les logs (Airflow, CloudWatch, RDS)

---

## Annexes

### A. Cron utile

| Expression | Sens |
| --- | --- |
| `0 6 * * *` | chaque jour 06:00 |
| `0 6 * * 1-5` | jours ouvrés |
| `0 */6 * * *` | toutes les 6 heures (souvent trop agressif pour du scrape) |

### B. Commandes mentales du flux

```bash
# 1) scrape local
python -m scrapers.cli --source minajob --logical-date 2026-07-28 --out data/raw

# 2) upload
aws s3 sync data/raw s3://bucket/raw/

# 3) load
python -m loaders.load_raw_jobs --dt 2026-07-28

# 4) transform
cd dbt && dbt run && dbt test
```

Le DAG ne fait que **chaîner** ces étapes automatiquement.

### C. Erreurs classiques

| Symptôme | Cause probable |
| --- | --- |
| Doublons | pas de `business_key` / pas d’upsert |
| DAG OK mais 0 offres | sélecteurs HTML cassés — ajoute un fail si count=0 |
| ECS timeout | site lent / headless browser trop lourd |
| MWAA ne voit pas le DAG | mauvais chemin S3 / sync delay |
| dbt ne se connecte pas | security group RDS / mauvais secret |
| Facture surprise | NAT + MWAA laissés allumés |

### D. Glossaire express

- **DAG** : workflow Airflow
- **Fargate** : ECS sans serveur à gérer
- **Upsert** : insert ou update
- **Mart** : table finale métier
- **Logical date** : “journée de données” du run
- **Idempotent** : rejouable sans dégâts
- **Least privilege** : droits IAM minimaux

---

## Comment utiliser ce cours

1. Ne code pas tout le premier jour.
2. Suis le plan semaine par semaine.
3. À chaque étape, écris 5 lignes dans `infra/README.md` : ce que tu as créé sur AWS (IDs, noms).
4. Quand tu bloques sur un concept (VPC, IAM, DAG, upsert…), pose une question **ciblée** — on débuggera le concept, sans faire le projet à ta place.

Tu construis un vrai pipeline pro : scrape → S3 → upsert Postgres → dbt → report, orchestré chaque jour, observable, sans doublons.
