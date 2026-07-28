# Devenir Data Engineer — Cours complet (OpenClassrooms style)

> **Projet d’application :** pipeline d’offres d’emploi Cameroun  
> (MinaJobs + Cameroon Desk → Lake fichier → Postgres → Metabase)  
> **Orchestration :** Apache Airflow **3.1.1** · **Docker Compose** officiel

---

## Comment utiliser ce cours

Ce document est pensé comme un **parcours OpenClassrooms** :

1. Tu lis une **partie** (théorie)
2. Tu fais le **TP / mise en pratique** associé
3. Tu valides avec la **checklist « En résumé »**
4. Tu ne sautes pas les parties : chaque concept sert au projet

| Badge | Signification |
| --- | --- |
| 🟢 | À faire maintenant (local) |
| 🟡 | Comprendre maintenant, pratiquer plus tard |
| 🔵 | Carrière / niveau senior |

**Prérequis :** savoir lancer un terminal, notions de Python (variables, fonctions, `if`/`for`), curiosité.

**Versions de la stack (ne pas utiliser d’anciennes versions « au feeling ») :**

| Outil | Version | Pourquoi |
| --- | --- | --- |
| Apache Airflow | **3.1.1** | Doc compose officielle actuelle |
| PostgreSQL | **16** | Image du compose officiel |
| Redis | **7.2** | Broker Celery |
| Metabase | **v0.63.1.x** | BI locale récente |
| Python scrapers | **3.12** | Image `python:3.12-slim` |

Docs officielles à garder ouvertes :
- [Airflow 3.1.1 — Docker Compose](https://airflow.apache.org/docs/apache-airflow/3.1.1/howto/docker-compose/index.html)
- [Upgrading to Airflow 3](https://airflow.apache.org/docs/apache-airflow/3.1.1/installation/upgrading_to_airflow3.html)

---

# PARTIE 0 — Bienvenue & carte du parcours

## Objectifs pédagogiques

À la fin de ce cours, tu seras capable de :

- Expliquer **ce que fait un Data Engineer** au quotidien (et ce qu’il ne fait pas)
- Maîtriser le vocabulaire : DAG, ELT, lake, warehouse, upsert, idempotence, contrat de données, orchestration…
- Lire et modifier **ce dépôt** (scrapers, loader, DAG, Docker)
- Faire tourner la stack locale Airflow 3.1.1 + Postgres + Metabase
- Décrire un plan de déploiement AWS (S3, RDS, MWAA) sans magie noire
- Construire ta **feuille de route** vers un niveau junior → confirmé → senior

## Plan du cours

| Partie | Titre | Niveau |
| --- | --- | --- |
| 1 | Le métier Data Engineer | Fondations |
| 2 | Les données : concepts fondamentaux | Fondations |
| 3 | Architectures & patterns de pipelines | Intermédiaire |
| 4 | Outils de l’écosystème (carte) | Intermédiaire |
| 5 | Python appliqué au Data Engineering | Intermédiaire |
| 6 | Bases de données & SQL pour le DE | Intermédiaire |
| 7 | Orchestration avec Airflow 3 | Avancé |
| 8 | Conteneurs, Docker Compose & DevOps | Intermédiaire |
| 9 | Cloud AWS pour la data | Avancé |
| 10 | Qualité, observabilité, sécurité | Avancé |
| 11 | **Le projet scrapping — dissection complète** | Projet |
| 12 | Labs guidés (pratique) | Projet |
| 13 | Déployer sur AWS (guide étape par étape) | Projet |
| 14 | Ta carrière : étapes futures | 🔵 |
| **15** | **Encyclopédie technique DE (tous les concepts)** | Référence |

---

# PARTIE 1 — Le métier Data Engineer

## Chapitre 1.1 — Qui est le Data Engineer ?

### Analogie

Imagine une ville. Les **Data Analysts / Scientists** sont les urbanistes et les décideurs qui lisent des cartes.  
Le **Data Engineer**, c’est celui qui construit les **routes, canalisations, ponts et panneaux** pour que l’eau (la donnée) arrive propre, à l’heure, et mesurable.

Sans toi : dashboards vides, modèles ML qui s’entraînent sur du bruit, équipes qui copient-collent Excel.

### Mission en une phrase

> Rendre les données **disponibles, fiables, documentées et rejouables** pour le reste de l’organisation.

### Ce que fait un Data Engineer (oui : tout le périmètre réel)

Voici le catalogue complet des responsabilités que tu croiseras en entreprise.  
Tu ne feras pas tout le jour 1 — mais tu dois **connaître l’existence** de chaque domaine.

#### A. Collecte (Ingestion / Extract)

- Brancher des **sources** : API REST, bases OLTP, fichiers CSV/Parquet, événements Kafka, logs, **web scraping** (ton cas)
- Gérer l’auth (clés API, OAuth, IAM)
- Respecter les quotas / rate limits / robots.txt
- Choisir batch vs streaming

#### B. Stockage

- Concevoir un **data lake** (fichiers bruts, partitions)
- Concevoir un **warehouse** (tables analytiques)
- Choisir formats : JSON, Parquet, Avro, ORC
- Gérer rétention, cycle de vie, coûts

#### C. Transformation

- Nettoyer (nulls, types, encodages)
- Dédupliquer
- Joindre des domaines (clients × commandes…)
- Modéliser (étoile, flocon, Data Vault, One Big Table…)
- Outils typiques : SQL, **dbt**, Spark, Polars

#### D. Orchestration

- Planifier (cron / schedules)
- Enchaîner les tâches (DAG)
- Retries, alertes, SLAs
- Outils : **Airflow**, Dagster, Prefect, Mage, Step Functions

#### E. Qualité & tests

- Tests de schéma (contrat)
- Tests de volume (0 lignes = alerte)
- Tests d’unicité / nullité
- Outils : Great Expectations, dbt tests, Soda

#### F. Observabilité

- Logs, métriques, traces
- Lineage (d’où vient cette colonne ?)
- Data catalogs
- Outils : OpenLineage, DataHub, Monte Carlo, CloudWatch

#### G. Serving / consommation

- Exposer des tables « marts » pour Looker / Metabase / Power BI
- APIs de données
- Feature stores (ML)

#### H. Plateforme & infra

- Docker / Kubernetes
- CI/CD des pipelines
- IaC (Terraform)
- Coûts cloud
- Sécurité (IAM, chiffrement, PII/RGPD)

#### I. Collaboration

- Contrats avec product / analystes
- Documentation
- Revues de code
- On-call (être réveillé quand le DAG casse à 6h)

### Ce qu’un DE ne fait **pas** (en priorité)

| Rôle | Focus |
| --- | --- |
| Data Analyst | Questions métier, dashboards, SQL ad hoc |
| Data Scientist | Modèles, stats, expérimentation |
| Analytics Engineer | Souvent dbt + marts (chevauchement avec DE) |
| ML Engineer | Serving de modèles, feature pipelines ML |
| Backend Engineer | APIs produit, latence utilisateur |

En petite boîte, tu porteras plusieurs casquettes. En grande boîte, tu seras spécialisé.

## Chapitre 1.2 — Une journée type

1. Alerte Slack : DAG `daily_job_offers` failed  
2. Tu ouvres Airflow → logs task `scrape_minajobs` → HTML changé / sélecteur cassé  
3. Tu corriges le parser, tu ajoutes un test  
4. Tu rejoues le run (idempotent → pas de doublons)  
5. Tu documentes le changement dans le contrat de données  
6. Daily : tu ajoutes une colonne `salary_normalized` côté staging (dbt)  
7. Fin de journée : PR + revue

## Chapitre 1.3 — Soft skills indispensables

- **Rigueur** : une clé métier mal définie = chaos pendant 2 ans  
- **Paranoïa saine** : « et si on relance 2 fois ? »  
- **Communication** : expliquer un lag de 3h à un PM sans jargon toxique  
- **Priorisation** : mieux vaut un pipeline simple fiable qu’une usine à gaz

### En résumé — Partie 1

- Le DE construit les **tuyaux** : collecter, stocker, transformer, orchestrer, surveiller  
- Tu es responsable de la **fiabilité** plus que du plus beau graphique  
- Ce projet te forme sur Extract / Load / Orchestration / Report — le cœur du métier

---

# PARTIE 2 — Les données : concepts fondamentaux

## Chapitre 2.1 — Qu’est-ce qu’une donnée « de production » ?

Une donnée utile pour l’entreprise a 4 propriétés :

1. **Exactitude** — elle reflète le réel  
2. **Fraîcheur** — elle arrive à temps (SLA)  
3. **Complétude** — les champs critiques sont présents  
4. **Traçabilité** — on sait d’où elle vient

## Chapitre 2.2 — Source / OLTP / OLAP

| Terme | Sens | Exemple |
| --- | --- | --- |
| **Source / système opérationnel** | Là où naît l’info | Site MinaJobs |
| **OLTP** | Base transactionnelle (beaucoup de petits writes) | Postgres app e-commerce |
| **OLAP** | Analyse (gros reads, agrégats) | Warehouse, BI |

Tu **ne scrapes jamais pour écraser** une base OLTP métier sans contrat. Tu **extrais** vers ton monde analytique.

## Chapitre 2.3 — ETL vs ELT

### ETL (Extract → Transform → Load)

Tu transformes **avant** de charger (souvent hors SQL). Historique, outils type Informatica / Talend.

### ELT (Extract → Load → Transform)

Tu charges le **brut**, tu transformes **ensuite** (SQL / dbt) dans le warehouse.

**Notre projet = ELT** :

```text
Extract (Python scrapers)
  → Load brut (JSON fichiers + table raw.*)
  → Transform (futur : dbt sur staging / marts)
```

Pourquoi ELT ?  
- Tu ne perds jamais le brut (rejeu)  
- Les transformations sont versionnées en SQL  
- Les analystes peuvent itérer sans redemander un scrape

## Chapitre 2.4 — Data Lake vs Data Warehouse vs Lakehouse

| Concept | Forme | Force | Faiblesse |
| --- | --- | --- | --- |
| **Data Lake** | Fichiers (S3, disque) | Historique, flexibilité | Facile de créer un « data swamp » |
| **Data Warehouse** | Tables SQL | Requêtes métier, gouvernance | Schéma plus rigide |
| **Lakehouse** | Lake + couches table (Iceberg/Delta) | Best of both | Complexité plateforme |

**Chez toi (local) :**

- Lake = dossier `data/raw/...` (+ `data/formatted/...`)  
- Warehouse = Postgres `postgres-jobs` (schémas `raw` → `marts`)

## Chapitre 2.5 — Couches médaille (bronze / silver / gold)

Convention moderne (souvent Databricks, mais universelle) :

```text
bronze / raw          → quasi brut
silver / staging      → nettoyé, typé
gold / marts          → prêt pour la BI
```

Dans ton SQL d’init (`docker/init-db/01_schemas.sql`) :

```text
raw → staging → intermediate → marts
```

Tu n’as encore peuplé que **`raw`**. C’est normal pédagogiquement : d’abord faire arriver la donnée, ensuite la modeler.

## Chapitre 2.6 — Clés : technique, métier, naturelle, surrogate

| Type | Exemple | Usage |
| --- | --- | --- |
| **Surrogate / technique** | `id SERIAL` | Interne DB |
| **Naturelle** | numéro d’offre sur le site | Fragile si le site change |
| **Métier (`business_key`)** | `minajobs:43550` | Identité stable cross-système |
| **Composite** | `source + external_id` | Souvent = business_key |

**Règle d’or :** toute table « current » d’entités doit avoir une **clé métier unique** claire.

Dans ce projet :

```text
business_key = "{source}:{external_id}"
# fallback si pas d’id : source:sha256(url)[:24]
```

Code : `scrapers/common/keys.py` → `make_business_key`.

## Chapitre 2.7 — Idempotence

Une opération est **idempotente** si la relancer N fois donne le **même état final**.

Exemples :

- ❌ `INSERT` aveugle → doublons  
- ✅ `UPSERT` sur `business_key`  
- ✅ écrire un fichier au même chemin en l’écrasant  
- ✅ charger seulement si `payload_hash` a changé

Sans idempotence, tu as peur de « rejouer ». Avec, tu **répares** en relançant.

## Chapitre 2.8 — Upsert

**Upsert** = UPDATE or INSERT.

En SQL Postgres :

```sql
INSERT INTO raw.job_offers_current (...)
VALUES (...)
ON CONFLICT (business_key) DO UPDATE SET
  title = EXCLUDED.title,
  ...
WHERE raw.job_offers_current.payload_hash IS DISTINCT FROM EXCLUDED.payload_hash;
```

Le `WHERE ... IS DISTINCT FROM` évite d’écrire pour rien si le contenu n’a pas bougé.  
C’est exactement ce que fait `loaders/load_jobs.py`.

## Chapitre 2.9 — Contrat de données

Un **contrat** = accord stable entre producteurs et consommateurs sur :

- chemins de fichiers  
- noms de champs  
- types  
- règles de nullité  
- sémantique (`published_at` = date site ou date scrape ?)

Chez toi : `docs/contrat-donnees.md`.

Le scraper **MinaJobs** peut changer de HTML. Le contrat `jobs.json` doit rester stable pour le loader.

## Chapitre 2.10 — Partitionnement (Hive-style)

Convention de dossiers :

```text
data/raw/source=cameroundesk/dt=2026-07-28/jobs.json
```

Avantages :

- filtrer sans ouvrir tous les fichiers  
- compatible S3 + Athena / Spark plus tard  
- clair pour un humain

`dt=` = **logical date** (la journée de données), pas forcément « maintenant ».

## Chapitre 2.11 — Hash de contenu (`payload_hash`)

On calcule un empreinte SHA-256 des champs métier pertinents.  
Si le hash change → l’offre a bougé → on update.  
Sinon → `unchanged`.

Ça sert à :

- idempotence fine  
- audit (« qu’est-ce qui a changé ? »)  
- économiser les writes

### En résumé — Partie 2

- ELT > ETL pour ce projet  
- Lake (fichiers) + Warehouse (SQL)  
- `business_key` + upsert + `payload_hash` = anti-doublons professionnel  
- Le contrat de données protège tout le monde

---

# PARTIE 3 — Architectures & patterns de pipelines

## Chapitre 3.1 — Batch vs Streaming

| | Batch | Streaming |
| --- | --- | --- |
| Fréquence | toutes les X heures/jours | continu |
| Latence | minutes → heures | secondes |
| Complexité | plus simple | plus dure |
| Chez toi | ✅ scrape quotidien 06:00 | pas nécessaire |

## Chapitre 3.2 — Patterns classiques

### Full refresh
On recharge tout. Simple, cher, parfois OK (petites tables).

### Incremental
On ne prend que le **delta** (depuis hier). Ici : upsert = forme d’incrémental.

### CDC (Change Data Capture)
On lit le journal des changements d’une DB (Debezium…). Hors scope projet.

### Fan-out / Fan-in
- Fan-out : 1 tâche → N parallèles (tes 2 scrapes en parallèle)  
- Fan-in : N tâches → 1 agrégation

### Medallion
Déjà vu (bronze/silver/gold).

## Chapitre 3.3 — Architecture cible de CE projet

```text
┌─────────────┐   ┌──────────────────┐
│ MinaJobs    │   │ Cameroon Desk    │
│ (HTML)      │   │ (JSON feed)      │
└──────┬──────┘   └────────┬─────────┘
       │ Extract           │ Extract
       └─────────┬─────────┘
                 ▼
        data/raw/.../jobs.json     ← Lake local
                 │
                 ├─► data/formatted/partner_api/...   (DTO partenaire)
                 ▼
        Postgres raw.job_offers_current   ← Warehouse
                 │
                 ▼
              Metabase                     ← Report
                 ▲
        Airflow 3.1.1 (schedule + retries)
```

Plus tard cloud :

```text
Scrapers (ECS) → S3 raw → (dbt) → RDS → Looker/QuickSight
         ▲
       MWAA
```

## Chapitre 3.4 — Séparation des responsabilités

| Couche code | Responsabilité |
| --- | --- |
| `scrapers/` | Extract + format |
| `loaders/` | Load SQL |
| `dags/` | Orchestration **fine** (appels, pas de logique métier lourde) |
| `docker/` | Packaging / init DB |
| `docs/` | Contrats & cours |

**Anti-pattern :** tout coller dans le fichier DAG.  
**Bon pattern (chez toi) :** le DAG appelle `run_scrape_source` et `load_jobs_file`.

### En résumé — Partie 3

- Batch quotidien suffit pour des offres d’emploi  
- Architecture en couches + code métier hors DAG  
- Penser dès maintenant au chemin cloud (S3/RDS/MWAA)

---

# PARTIE 4 — Carte des outils (écosystème DE)

Tu n’as pas besoin de tous les maîtriser. Tu dois savoir **à quoi sert chaque famille**.

## 4.1 Ingestion

| Outil | Usage |
| --- | --- |
| Python `requests` + BS4 | APIs & scraping (ton projet) |
| Airbyte / Fivetran | Connecteurs SaaS managés |
| Kafka / Kinesis | Streaming events |
| Meltano / Singer | Taps/targets open source |

## 4.2 Transformation

| Outil | Usage |
| --- | --- |
| **dbt Core / Cloud** | SQL transform versionné (à viser ensuite) |
| Spark / Databricks | Gros volumes |
| Polars / Pandas | Transform locale / mid-size |
| SQL brut | Toujours utile |

## 4.3 Orchestration

| Outil | Usage |
| --- | --- |
| **Apache Airflow 3** | Standard industrie (ton choix) |
| Dagster | Software-defined assets |
| Prefect | DX moderne |
| Mage | Simple / notebooks |
| GitHub Actions | CI/CD **code**, pas métier data quotidien |

## 4.4 Stockage

| Outil | Usage |
| --- | --- |
| PostgreSQL | Warehouse local / mid |
| Snowflake / BigQuery / Redshift | Cloud warehouses |
| S3 / GCS / Azure Blob | Lake |
| Iceberg / Delta / Hudi | Tables sur lake |

## 4.5 BI / Report

| Outil | Usage |
| --- | --- |
| **Metabase** | Local / PME (chez toi) |
| Looker | Sémantique fort (cible partenaire) |
| QuickSight | AWS natif |
| Power BI / Tableau | Entreprise |

## 4.6 Qualité & catalog

Great Expectations, Soda, dbt tests, DataHub, OpenMetadata…

## 4.7 Conteneurs & cloud

Docker, Compose, Kubernetes, Terraform, AWS/GCP/Azure.

### En résumé — Partie 4

Tu construis un **socle portable** : Python + Postgres + Airflow + Docker.  
Les outils cloud viennent **ensuite**, pas avant la maîtrise locale.

---

# PARTIE 5 — Python pour le Data Engineer

## Chapitre 5.1 — Ce que tu utilises vraiment

Pas du machine learning. Plutôt :

- scripts CLI (`argparse`)  
- HTTP (`requests`)  
- parsing HTML/JSON  
- dataclasses / typing  
- I/O fichiers  
- drivers DB (`psycopg2`)  
- packaging (`python -m scrapers`)

## Chapitre 5.2 — Patterns du dépôt

### Package exécutable

```bash
python -m scrapers --source cameroundesk --max-offers 5
```

→ `scrapers/__main__.py` appelle `cli.main`.

### Dataclasses modèles

`JobOffer`, `ScrapeResult` dans `scrapers/common/models.py` : structure claire avant JSON.

### Client HTTP partagé

`HttpClient` :
- délai entre requêtes (politesse / anti-ban)  
- retries sur 429/5xx  
- timeout  
- User-Agent identifiable

### Formatters branchables

Protocole / registry `FORMATTERS["partner_api"]` : tu peux ajouter un format sans casser le scrape.

### Séparation CLI / lib

- CLI = arguments humains  
- `tasks.run_scrape_source` = même logique pour Airflow  
→ **une seule vérité**, deux portes d’entrée.

## Chapitre 5.3 — Scraping éthique & robuste

1. Identifier ton bot (User-Agent)  
2. Throttle (delay)  
3. Retries bornés  
4. Ne pas scraper si une **API officielle** existe (Cameroon Desk : feed JSON = mieux que HTML)  
5. Prévoir que le HTML **cassera** : logs + tests + alertes volume=0  
6. Stocker le brut pour rejouer le parse sans re-frapper le site

### En résumé — Partie 5

Python DE = **ingénierie de pipelines**, pas notebooks improvisés.  
Code réutilisable, testable, appellable depuis Airflow.

---

# PARTIE 6 — Bases de données & SQL pour le DE

## Chapitre 6.1 — Pourquoi Postgres ici ?

- Gratuit, local, standard SQL  
- JSONB parfait pour garder le payload brut  
- `ON CONFLICT` pour upsert  
- Même famille que RDS Postgres en AWS

## Chapitre 6.2 — Schémas (namespaces)

```sql
CREATE SCHEMA raw;
CREATE SCHEMA staging;
CREATE SCHEMA intermediate;
CREATE SCHEMA marts;
```

Ça isole les couches. Un analyste ne devrait lire que `marts` (idéal).

## Chapitre 6.3 — Table actuelle

`raw.job_offers_current` :

| Colonne | Rôle |
| --- | --- |
| `business_key` | PK anti-doublons |
| `source` | `minajobs` / `cameroundesk` |
| `payload` | JSONB offre complète |
| `payload_hash` | détection de changement |
| `scraped_at` / `updated_at` | audit temporel |
| champs dénormalisés | title, url, company… pour SQL rapide |

## Chapitre 6.4 — Table métriques (préparée)

`marts.pipeline_run_metrics` existe pour stocker plus tard : offres scrapées, inserts, updates, durée.  
**Pas encore branchée** au loader — exercice futur excellent.

## Chapitre 6.5 — Requêtes que tu dois savoir écrire

```sql
-- Volume par source
SELECT source, count(*) FROM raw.job_offers_current GROUP BY 1;

-- Dernières offres
SELECT title, company_name, updated_at
FROM raw.job_offers_current
ORDER BY updated_at DESC
LIMIT 20;

-- Doublons impossibles si PK OK
SELECT business_key, count(*)
FROM raw.job_offers_current
GROUP BY 1 HAVING count(*) > 1;
```

### En résumé — Partie 6

SQL est le **langage universel** du DE.  
Postgres local = terrain d’entraînement pour RDS cloud.

---

# PARTIE 7 — Orchestration avec Apache Airflow 3.1.1

## Chapitre 7.1 — Pourquoi Airflow ?

Parce que tu as besoin de :

- un calendrier fiable  
- un graphe de dépendances  
- des retries  
- des logs centralisés  
- une UI pour les non-initiés (toi aujourd’hui, ton équipe demain)

## Chapitre 7.2 — Vocabulaire exhaustif

| Terme | Définition simple |
| --- | --- |
| **DAG** | Workflow = graphe de tâches sans cycle |
| **Task** | Une unité (`scrape_minajobs`) |
| **Operator** | Type de task (Python, Bash, Empty…) |
| **Sensor** | Task qui **attend** une condition |
| **Task Instance** | Exécution d’une task pour un run |
| **DAG Run** | Une exécution du DAG |
| **Schedule** | Expression cron / timetable |
| **Logical date (`ds`)** | Journée de données du run |
| **Data interval** | Intervalle [start, end) couvert par le run |
| **catchup** | Rejouer l’historique manqué |
| **backfill** | Relancer un intervalle passé volontairement |
| **Retry / retry_delay** | Politique de rejeu sur échec |
| **execution_timeout** | Kill si trop long |
| **XCom** | Petit message entre tasks (pas un data lake !) |
| **Variable** | Config clé/valeur (UI) |
| **Connection** | Creds vers systèmes externes |
| **Pool** | Limite de parallélisme nommé |
| **Queue** | Routage Celery |
| **Provider** | Package d’intégrations |
| **Executor** | Mécanisme d’exécution |
| **Scheduler** | Décide quoi lancer |
| **Worker** | Exécute le code |
| **API Server** | UI + API HTTP (**Airflow 3**) |
| **DAG Processor** | Parse les fichiers DAG (processus séparé en AF3) |
| **Triggerer** | Gère les triggers deferrables |
| **Fernet key** | Chiffrement des connexions |
| **SLA** | Engagement de délai |

## Chapitre 7.3 — Executors

| Executor | Idée | Quand |
| --- | --- | --- |
| LocalExecutor | Processus sur la machine scheduler | Petits setups |
| **CeleryExecutor** | Workers + broker Redis | Compose officiel 3.1.1 |
| KubernetesExecutor | 1 Pod / task | Prod K8s |
| CeleryKubernetesExecutor | Hybride | Avancé |

Ton `docker-compose.yml` : **CeleryExecutor + Redis + Postgres métadonnées**.

## Chapitre 7.4 — Architecture Airflow 3 (locale)

```text
airflow-apiserver   → UI http://localhost:8080
airflow-scheduler   → planification
airflow-dag-processor → parse dags/
airflow-worker      → exécute scrape/load
airflow-triggerer   → deferrables
postgres            → métadonnées Airflow
redis               → broker Celery
```

Différence AF2 → AF3 utile à retenir :

- `webserver` classique → **`api-server`**  
- `schedule_interval` → **`schedule`**  
- `PythonOperator` → `airflow.providers.standard.operators.python`  
- contexte : préférer `ds`, `data_interval_start` (macros legacy retirées)

## Chapitre 7.5 — Ton DAG `daily_job_offers`

Fichier : `dags/dag_daily_job_offers.py`

```text
scrape_minajobs      → load_minajobs
scrape_cameroundesk  → load_cameroundesk
```

Propriétés :

- `schedule="0 6 * * *"`  
- `catchup=False`  
- `max_active_runs=1`  
- retries = 1 / 5 min  
- timeout = 2 h  

Variables Airflow :

| Variable | Défaut | Rôle |
| --- | --- | --- |
| `jobs_max_offers` | 10 | Limite volume (0 = illimité) |
| `jobs_max_pages` | 2 | Pagination |
| `jobs_output_format` | partner_api | Format de sortie |
| `jobs_with_details` | false | Détail HTML MinaJobs |

## Chapitre 7.6 — Cron

```text
* * * * *
│ │ │ │ └── jour semaine (0=dimanche)
│ │ │ └──── mois
│ │ └────── jour du mois
│ └──────── heure
└────────── minute
```

`0 6 * * *` = tous les jours à 06:00 (timezone du scheduler — à connaître en prod).

## Chapitre 7.7 — Bonnes pratiques DAG

1. Logique métier **hors** du fichier DAG  
2. Tasks **petites** et observées  
3. Idempotence  
4. Pas de gros payloads en XCom  
5. Secrets hors du code (Variables/Connections/Secrets Backend)  
6. Tags clairs (`jobs`, `cameroon`…)  
7. `catchup=False` tant que tu n’as pas conçu le backfill

### En résumé — Partie 7

Airflow = chef d’orchestre.  
AF 3.1.1 = api-server + dag-processor + Celery.  
Ton DAG est volontairement mince : c’est une qualité.

---

# PARTIE 8 — Conteneurs & Docker Compose

## Chapitre 8.1 — Concepts

| Terme | Sens |
| --- | --- |
| Image | Recette immuable |
| Container | Processus isolé basé sur une image |
| Dockerfile | Instructions de build |
| Volume | Persistance disque |
| Network | DNS interne (`postgres-jobs`) |
| Healthcheck | « Es-tu prêt ? » |
| Profile Compose | Services optionnels (`tools`, `flower`) |

## Chapitre 8.2 — Pourquoi Docker pour la data ?

- Même stack pour toi / collègue / CI  
- Airflow + Redis + 2 Postgres + Metabase = enfer sans Compose  
- Proche du runtime cloud (ECS)

## Chapitre 8.3 — Images du projet

### `docker/Dockerfile.airflow`

```dockerfile
FROM apache/airflow:3.1.1
# libs système XML/Postgres
# pip install apache-airflow==${AIRFLOW_VERSION} -r requirements.txt
```

Bonne pratique officielle : **réinstaller Airflow à la même version** quand tu ajoutes des deps.

### `docker/Dockerfile.scraper`

Python 3.12 slim + scrapers/loaders pour runs one-shot (`profile: tools`).

## Chapitre 8.4 — Deux Postgres : pourquoi ?

| Service | Rôle |
| --- | --- |
| `postgres` | Métadonnées Airflow (users, dag runs, xcom…) |
| `postgres-jobs` | **Données métier** offres |

Mélanger les deux = anti-pattern (sauvegardes, droits, charge).

Port hôte métier : **5433** (souvent 5432 déjà pris).

## Chapitre 8.5 — Services utiles

| Service | Port | Rôle |
| --- | --- | --- |
| airflow-apiserver | 8080 | UI |
| metabase | 3000 | BI |
| postgres-jobs | 5433 | SQL métier |
| flower (profile) | 5555 | Monitoring Celery |
| scraper / loader (tools) | — | TP sans DAG |

### En résumé — Partie 8

Docker n’est pas « DevOps pure » : c’est un **outil de survie** du Data Engineer moderne.

---

# PARTIE 9 — Cloud AWS (théorie utile)

## Chapitre 9.1 — Mapping local → cloud

| Local | AWS |
| --- | --- |
| `data/raw` | **S3** |
| `postgres-jobs` | **RDS PostgreSQL** |
| Airflow Compose | **MWAA** (ou ECS + Airflow self-managed) |
| Image Docker | **ECR** + **ECS/Fargate** |
| Metabase | EC2/ECS, ou **QuickSight** / Looker |
| Logs | **CloudWatch** |
| Droits | **IAM** |
| Réseau | **VPC** (+ NAT si privé) |

## Chapitre 9.2 — Ce qui coûte cher

- MWAA allumé H24  
- NAT Gateway  
- RDS trop gros  
- transferts data

**Règle apprentissage :** budget alert + destroy ce que tu n’utilises pas.

## Chapitre 9.3 — Airflow vs GitHub Actions (encore)

| | Airflow | GitHub Actions |
| --- | --- | --- |
| Orchestre | pipelines **données** | build/test/**deploy code** |
| Cadence | métier (quotidien) | push / PR |

Les deux coexistent.

### En résumé — Partie 9

Apprends le mapping mental local→AWS.  
Ne déploie pas avant d’avoir un pipeline local **vert**.

---

# PARTIE 10 — Qualité, observabilité, sécurité

## 10.1 Qualité

Tests minimaux d’un pipeline d’offres :

- volume > 0  
- `business_key` unique  
- `url` / `title` non null  
- `source` dans un enum  
- % de `location` vides sous seuil

## 10.2 Observabilité

- Logs Airflow par task  
- Métriques (`marts.pipeline_run_metrics` à brancher)  
- Alertes email/Slack sur échec  
- Lineage simple : documenter source → table

## 10.3 Sécurité & conformité

- Pas de secrets dans Git (`.env` gitignored)  
- PII : une offre peut contenir emails/téléphones → minimiser, chiffrer, rétention  
- RGPD si données personnelles UE  
- IAM least privilege en AWS

### En résumé — Partie 10

Un pipeline « qui marche parfois » n’est pas un pipeline.  
La qualité fait partie du **Definition of Done**.

---

# PARTIE 11 — Le projet : dissection complète (méthodes utilisées)

Cette partie explique **exactement** ce qui a été construit et **comment**.

## Chapitre 11.1 — Objectif métier

Chaque jour, collecter les offres Cameroun depuis 2 sources hétérogènes, les normaliser vers un contrat unique, les charger sans doublons, les visualiser, et préparer un format API partenaire.

## Chapitre 11.2 — Arborescence utile

```text
scrapers/          Extract + formatters
loaders/           Upsert Postgres
dags/              Orchestration AF3
docker/            Dockerfiles + SQL init
docs/              Cours + contrat
docker-compose.yml Compose officiel AF 3.1.1 adapté
data/              Lake local (gitignored)
```

## Chapitre 11.3 — Extract MinaJobs (HTML)

**Fichier :** `scrapers/minajobs/__init__.py`  
**Méthode :** HTTP GET HTML + **BeautifulSoup (lxml)**

1. Lister `/offres-emplois-stages` (+ `?p=n`)  
2. Regex sur liens détail : `/emplois-stage-recrutement/{id}/...`  
3. Extraire entreprise via liens `/stages-emplois-a/.../{id}`  
4. Option `with_details` : ouvrir chaque fiche pour localisation, contrat, description, fichiers  
5. Construire `JobOffer` + `business_key` + `payload_hash`  
6. Écrire `data/raw/source=minajobs/dt=.../jobs.json`

**Pourquoi HTML ?** Pas de feed stable simple → scraping structurel.

## Chapitre 11.4 — Extract Cameroon Desk (JSON)

**Fichier :** `scrapers/cameroundesk/__init__.py`  
**Méthode :** feed Blogger `alt=json` + parse entries

```text
https://www.cameroondesks.com/feeds/posts/default/-/jobs?alt=json&max-results=25&start-index=1
```

1. `get_json` paginé  
2. `post-id` → `external_id`  
3. Lien `rel=alternate` → url  
4. HTML du contenu → texte (BS4) + heuristiques company/location  
5. Pas de second round-trip détail (le feed contient déjà le corps)

**Leçon DE :** toujours préférer une **API/feed** au HTML si disponible.

## Chapitre 11.5 — Socle commun

| Module | Méthode |
| --- | --- |
| `common/http.py` | Delay 1.2s, retry 429/5xx, timeout 30s |
| `common/keys.py` | `business_key`, `payload_hash`, canonical URL |
| `common/models.py` | Dataclasses → `to_dict()` |
| `common/io.py` | `output_path` Hive + `write_json` |
| `tasks.py` | Point d’entrée Airflow + format + option S3 |
| `cli.py` | Point d’entrée humain |

## Chapitre 11.6 — Formatter `partner_api`

**Fichiers :** `formatters/partner_api.py` + `mappings.py`

Méthode : **adapter pattern**

- Entrée : offre contrat interne  
- Sortie : DTO (`title`, `contractType`, `workCities`, `status=PENDING`, …)  
- Heuristiques regex : CDI/CDD/STAGE, villes, langues, documents (CV par défaut)

CLI sans re-scrape :

```bash
python -m scrapers.format_cli -i data/raw/.../jobs.json -f partner_api
```

## Chapitre 11.7 — Load Postgres

**Fichier :** `loaders/load_jobs.py`

Méthode :

1. Lire JSON contrat  
2. `psycopg2.connect` via env `POSTGRES_*`  
3. `INSERT ... ON CONFLICT (business_key) DO UPDATE`  
4. Skip si `payload_hash` identique  
5. Retourner stats `{offers, written, unchanged}`

## Chapitre 11.8 — Orchestration

Méthode Airflow :

- `PythonOperator` (provider standard AF3)  
- `context["ds"]` comme `logical_date`  
- Variables pour régler le volume sans redéployer  
- 2 branches parallèles source→load

## Chapitre 11.9 — Report Metabase

Méthode :

1. Metabase tourne en Compose  
2. Tu crées une connexion JDBC vers `postgres-jobs`  
3. Tu explorres `raw.job_offers_current`  
4. Plus tard : questions SQL + dashboard « offres du jour »

## Chapitre 11.10 — Décisions d’architecture (pourquoi comme ça)

| Décision | Pourquoi |
| --- | --- |
| 2 stratégies d’extract, 1 contrat | Découplage source/consommateur |
| Fichiers + DB | Lake rejouable + SQL BI |
| Upsert hash-aware | Idempotence + perf |
| DAG mince | Testable hors Airflow |
| Compose officiel 3.1.1 | Moins de dettes / doc à jour |
| Profile `tools` | Apprendre Extract/Load sans UI |
| Pas de scripts AWS dans le repo (pour l’instant) | Apprentissage manuel console/CLI |

### En résumé — Partie 11

Tu as un **vrai mini data platform local** : ingestion multi-source, contrat, lake, warehouse, orchestre, BI.

---

# PARTIE 12 — Labs guidés 🟢

## Lab 0 — Préparer

```bash
cd "/home/kseme/Documents/Projet scrapping"
cp .env.example .env
mkdir -p data logs config plugins
```

Garde `AIRFLOW_UID=50000` si tu as eu des soucis de permissions.

## Lab 1 — Comprendre sans Docker

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m scrapers --source cameroundesk --max-offers 5 --format partner_api -v
ls data/raw/source=cameroundesk/dt=$(date -I)/
```

**À observer :** structure JSON, `business_key`, fichier formaté.

## Lab 2 — Stack Airflow 3.1.1

```bash
docker compose up airflow-init
docker compose up -d
docker compose ps
```

Ouvre http://localhost:8080 → `airflow` / `airflow`  
Unpause `daily_job_offers` → Trigger → lis les logs.

## Lab 3 — Extract/Load one-shot

```bash
docker compose --profile tools run --rm scraper
LOAD_INPUT=/data/raw/source=cameroundesk/dt=$(date -I)/jobs.json \
  docker compose --profile tools run --rm loader
docker compose exec postgres-jobs \
  psql -U jobs -d jobs \
  -c "SELECT source, count(*) FROM raw.job_offers_current GROUP BY 1;"
```

## Lab 4 — Metabase

1. http://localhost:3000 → compte admin  
2. Database PostgreSQL : host `postgres-jobs`, port `5432`, db/user/pass `jobs`  
3. Crée une question : count par `source`

## Lab 5 — Casser pour apprendre

1. Coupe le réseau / mauvais sélecteur → volume 0  
2. Relance le load 2 fois → `unchanged` doit monter  
3. Change une Variable Airflow `jobs_max_offers` → re-trigger

## Lab 6 — Lire le code comme un pro

Ordre de lecture recommandé :

1. `docs/contrat-donnees.md`  
2. `scrapers/common/models.py` + `keys.py`  
3. `cameroundesk/__init__.py` puis `minajobs/__init__.py`  
4. `loaders/load_jobs.py`  
5. `dags/dag_daily_job_offers.py`  
6. `docker-compose.yml` (services)

### En résumé — Partie 12

La pratique ancre la théorie. Chaque lab doit te laisser une **preuve** (fichier, ligne SQL, screenshot mental).

---

# PARTIE 13 — Déployer sur AWS (guide exact) 🟡

> Ne commence que si Labs 2–4 sont verts. Active une **alerte budget**.

### Étape 0 — Hygiène compte
MFA root, user IAM perso, région fixe (`eu-west-1`), Budget 20 USD.

### Étape 1 — CLI
```bash
aws configure
aws sts get-caller-identity
```

### Étape 2 — S3 lake
Bucket privé `job-offers-<toi>-data` → upload un `jobs.json` sous `raw/source=.../dt=.../`.

### Étape 3 — Bucket MWAA
`job-offers-<toi>-mwaa` → sync `dags/`, et packages nécessaires selon doc MWAA.

### Étape 4 — VPC
2 AZ, public+private, NAT si besoin. Note vpc-id + subnets privés.

### Étape 5 — RDS Postgres
Petite instance, subnet privé, sécurité limitée. Rejoue `01_schemas.sql`.

### Étape 6 — MWAA
Version Airflow récente supportée, `mw1.small`, pointe vers `dags/`. Attends 20–40 min. Trigger. **Delete** après apprentissage.

### Étape 7 — Report
QuickSight ou Looker sur RDS.

### Étape 8 — CI/CD (plus tard)
GitHub Actions : lint → build image → ECR → sync S3 DAGs.  
À écrire toi-même quand le manuel est compris.

---

# PARTIE 14 — Ta carrière : devenir un vrai Data Engineer 🔵

## Niveau 0 — Ce cours (tu es ici)

- Vocabulaire DE  
- Un pipeline batch réel  
- Airflow 3 local  
- SQL + Docker

## Niveau 1 — Junior opérationnel (4–8 semaines)

- [ ] Ajouter **dbt** : modèles `staging` + `marts` (offres par ville/jour)  
- [ ] Brancher `pipeline_run_metrics`  
- [ ] Tests dbt (`unique`, `not_null`)  
- [ ] Alertes Airflow (email)  
- [ ] Documenter un runbook « DAG failed »  
- [ ] Lire *Fundamentals of Data Engineering* (Reis & Housley)

## Niveau 2 — Junior solide (2–4 mois)

- [ ] Déployer **une** fois sur AWS (puis détruire)  
- [ ] Partitionner S3 + Athena ou DuckDB  
- [ ] CI : ruff + pytest sur parsers  
- [ ] Great Expectations ou dbt tests sur volumes  
- [ ] Ajouter une 3ᵉ source (API propre si possible)  
- [ ] Comprendre IAM / VPC au niveau explication whiteboard

## Niveau 3 — Confirmé (6–12 mois)

- [ ] Spark ou BigQuery/Snowflake sur un vrai volume  
- [ ] Streaming intro (Kafka) — même un mini lab  
- [ ] Infra as Code (Terraform) pour S3+RDS  
- [ ] Data contracts + versioning  
- [ ] Cost monitoring  
- [ ] Mentorer : expliquer Airflow à quelqu’un d’autre

## Niveau 4 — Senior (ensuite)

- Design de plateforme  
- Gouvernance, privacy, SLOs data  
- Choix build vs buy (Airbyte, MWAA, Snowflake…)  
- Incident management data  
- Influence produit / roadmap data

## Compétences transverses à travailler toujours

| Compétence | Comment |
| --- | --- |
| SQL avancé | Fenêtres, CTE, plans d’exécution |
| Modélisation | Kimball, grain, SCD Type 2 |
| Python | Packaging, tests, typing |
| Git | PR propres, commits clairs |
| Communication | ADR (Architecture Decision Records) |
| Anglais tech | Docs Airflow/AWS se lisent en anglais |

## Portfolio : ce que tu peux montrer

1. Ce repo GitHub (README clair + architecture)  
2. Une capture Metabase  
3. Un court write-up : « Pourquoi upsert + business_key »  
4. Plus tard : un diagramme AWS + coût estimé  
5. Une PR dbt avec tests

## Erreurs classiques à éviter

- Apprendre 10 outils en surface au lieu d’en maîtriser 3 en profondeur  
- Déployer AWS trop tôt (facture + frustration)  
- Négliger le contrat de données  
- Mettre la logique métier dans les DAGs  
- Aucun test → peur de refactor

---

# PARTIE 15 — Encyclopédie technique : tout ce qu’un Data Engineer doit connaître

> Cette partie est ta **référence**. Tu n’as pas à tout maîtriser jour 1.  
> Objectif : **ne jamais découvrir un terme en entretien sans l’avoir vu ici**.  
> Pour chaque concept : définition → pourquoi ça compte → lien avec ce projet (si pertinent).

---

## 15.1 — Socle système & Linux

| Concept | Définition | Pourquoi un DE |
| --- | --- | --- |
| **Shell / Bash** | Interface texte pour piloter la machine | 80 % du travail DE passe par le terminal |
| **PATH** | Liste des dossiers où le shell cherche les commandes | Comprendre `command not found` |
| **Processus / PID** | Programme en cours d’exécution | Debugger Docker, tuer un worker coincé |
| **Stdout / stderr / exit code** | Sortie normale, erreurs, code retour (0 = OK) | CI, Airflow, scripts |
| **Redirections** `>`, `>>`, `\|` | Envoyer/enchaîner des flux | Logs, pipelines Unix |
| **Permissions** `rwx` / `chmod` / `chown` | Qui peut lire/écrire/exécuter | Volumes Docker, `AIRFLOW_UID` |
| **Variables d’environnement** | Config hors du code (`POSTGRES_HOST`) | 12-factor app, secrets |
| **Cron** | Planificateur OS | Ancêtre d’Airflow ; utile en secours |
| **SSH** | Connexion distante chiffrée | Bastion, serveurs, Git |
| **Disk / inode / df / du** | Espace disque | Lakes qui remplissent le disque |
| **UTF-8 / encoding** | Représentation des caractères | Scraping FR/accents cassés |

**À savoir taper :** `ls`, `cd`, `pwd`, `cat`, `less`, `grep`, `find`, `curl`, `jq`, `ps`, `top`, `df`, `chmod`, `tar`, `scp`.

---

## 15.2 — Réseau (niveau DE)

| Concept | Définition |
| --- | --- |
| **IP / DNS** | Adresse numérique / nom résolu (`postgres-jobs`) |
| **Port** | « Porte » d’un service (5432 Postgres, 8080 Airflow) |
| **TCP vs UDP** | Fiable vs best-effort (tes APIs = TCP) |
| **HTTP / HTTPS** | Protocole web ; HTTPS = TLS |
| **Méthodes HTTP** | GET, POST, PUT, PATCH, DELETE |
| **Status codes** | 2xx OK, 4xx client, 5xx serveur ; **429** = rate limit |
| **Headers** | User-Agent, Authorization, Content-Type |
| **JSON / XML** | Formats d’échange |
| **REST** | Style d’API ressource + HTTP |
| **GraphQL** | API requête flexible (moins courant en ingestion batch) |
| **Webhook** | Le système source **pousse** un event vers toi |
| **Proxy / reverse proxy** | Intermédiaire (nginx devant une UI) |
| **Firewall / Security Group** | Filtrage de ports (AWS) |
| **VPC / subnet / NAT** | Réseau privé cloud + sortie Internet |
| **Latency vs throughput** | Délai vs volume/seconde |

**Lien projet :** `HttpClient` gère timeout, retries 429/5xx, delay = politesse réseau.

---

## 15.3 — Git & collaboration

| Concept | Définition |
| --- | --- |
| **Repository** | Historique du projet |
| **Commit** | Snapshot + message |
| **Branch** | Ligne de développement parallèle |
| **Merge / Rebase** | Intégrer des branches |
| **Pull Request (PR)** | Revue avant merge |
| **Remote / origin** | Copie sur GitHub |
| **`.gitignore`** | Ne pas versionner secrets/data/logs |
| **Semantic commits** | Messages clairs (`fix`, `feat`, `docs`) |
| **CODEOWNERS / reviews** | Qui valide quoi |
| **Tag / release** | Version figée |

**Règle DE :** jamais committer `.env`, clés AWS, dumps DB, `data/raw`.

---

## 15.4 — SQL approfondi (le langage #1)

### Types de jointures
`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS` — savoir dessiner le résultat.

### Agrégations
`GROUP BY`, `HAVING`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT(DISTINCT …)`.

### Fenêtres (window functions)
```sql
ROW_NUMBER() OVER (PARTITION BY business_key ORDER BY scraped_at DESC)
LAG(title) OVER (PARTITION BY business_key ORDER BY updated_at)
```
Indispensables pour dédupliquer et calculer des deltas.

### CTE
`WITH ... AS (...)` — lisibilité et étapes.

### Sous-requêtes / EXISTS
Filtrer par existence d’une relation.

### Transactions & ACID

| Lettre | Sens |
| --- | --- |
| **A**tomicity | Tout ou rien |
| **C**onsistency | Contraintes respectées |
| **I**solation | Concurrent runs ne se mélangent pas n’importe comment |
| **D**urability | Commit = persistant |

Niveaux d’isolation : Read Committed, Repeatable Read, Serializable…

### Index
B-tree, partial index, index sur `business_key` (PK), coût en écriture.

### EXPLAIN / EXPLAIN ANALYZE
Lire un plan d’exécution : Seq Scan vs Index Scan, coûts.

### Contraintes
PK, FK, UNIQUE, CHECK, NOT NULL.

### JSONB (Postgres)
Stocker le payload brut + indexer des chemins JSON.

### Vues / vues matérialisées
Abstraction SQL ; matérialisée = cache à rafraîchir.

---

## 15.5 — Modélisation de données

| Concept | Définition |
| --- | --- |
| **Grain** | « Une ligne = quoi ? » (ex. une offre à un instant) |
| **Normalisation (3NF…)** | Moins de redondance (OLTP) |
| **Dénormalisation** | Redondance volontaire pour la vitesse analytique |
| **Star schema** | Fait au centre + dimensions |
| **Snowflake** | Dimensions normalisées |
| **Fact table** | Mesures + clés de dimensions |
| **Dimension** | Contexte (date, entreprise, source…) |
| **Degenerate dimension** | Attribut dans la fait (ex. numéro offre) |
| **Junk dimension** | Flags regroupés |
| **SCD Type 1** | Écrase l’historique |
| **SCD Type 2** | Historise (valid_from / valid_to) |
| **SCD Type 3** | Colonne « previous_value » |
| **Wide table / OBT** | Une grosse table pour la BI simple |
| **Data Vault** | Hubs / Links / Satellites (entreprises complexes) |
| **Surrogate key** | Clé technique générée |
| **Natural key** | Clé du monde réel |

**Chez toi aujourd’hui :** table `current` = plutôt Type 1 (écrase via upsert).  
**Évolution naturelle :** table historique Type 2 `job_offers_history`.

---

## 15.6 — Formats de fichiers & stockage

| Format | Caractéristique | Usage typique |
| --- | --- | --- |
| **CSV** | Simple, fragile (séparateurs) | Échanges humains |
| **JSON / JSONL** | Flexible, verbeux | APIs, ton `jobs.json` |
| **Parquet** | Colonnaire, compressé | Lake analytique |
| **Avro** | Row-oriented + schéma | Streaming / Kafka |
| **ORC** | Colonnaire (Hive) | Hadoop écosystème |
| **Protobuf / Thrift** | Binaire contractuel | Services haute perf |

### Concepts associés
- **Row vs columnar storage** : analytique = colonnes  
- **Compression** : snappy, zstd, gzip (CPU vs taille)  
- **Schema evolution** : ajouter un champ sans casser les lecteurs  
- **Partitionnement** : `source=`, `dt=` (Hive style)  
- **Compaction** : fusionner petits fichiers (problème « small files »)  
- **Manifest / table format** : Iceberg, Delta Lake, Hudi (transactions sur lake)

---

## 15.7 — Systèmes distribués (indispensable en entretien)

| Concept | En une phrase |
| --- | --- |
| **Scalabilité verticale** | Plus gros serveur |
| **Scalabilité horizontale** | Plus de machines |
| **CAP theorem** | Consistency / Availability / Partition tolerance — trade-offs |
| **BASE** | Soft state, eventually consistent (souvent NoSQL) |
| **Réplication** | Copies pour HA / lecture |
| **Sharding / partition** | Découper les données |
| **Leader / follower** | Qui accepte les writes |
| **At-most-once** | Peut perdre un message |
| **At-least-once** | Peut dupliquer → **idempotence obligatoire** |
| **Exactly-once** | Sémantique forte (difficile ; souvent « effectively once ») |
| **Backpressure** | Ralentir le producteur si le conso n’arrive pas |
| **Poison pill** | Message qui fait planter le conso en boucle |
| **Dead letter queue (DLQ)** | Bac des messages irrécupérables |
| **Consensus** | Raft/Paxos (sous le capot des systèmes)

**Lien projet :** retries Airflow = at-least-once → upsert idempotent.

---

## 15.8 — Batch, micro-batch, streaming

| Mode | Latence | Exemples |
| --- | --- | --- |
| Batch | heures / jour | Ton DAG 06:00 |
| Micro-batch | minutes | Spark Structured Streaming triggers |
| Streaming | secondes | Kafka + Flink / Spark / Kinesis |

### Vocabulaire streaming
- **Event time vs processing time**  
- **Watermark** (gestion de la latence)  
- **Window** tumbling / sliding / session  
- **Kafka topic / partition / consumer group / offset**  
- **Checkpointing**

Tu n’en as pas besoin pour les offres d’emploi quotidiennes — mais tu dois **parler** le langage.

---

## 15.9 — Engines de calcul

| Engine | Idée |
| --- | --- |
| **SQL warehouse** (Postgres, Snowflake, BQ, Redshift) | Pushdown SQL |
| **Spark** | Distribue CPU/RAM sur un cluster ; DataFrame API |
| **Flink** | Streaming low-latency |
| **DuckDB** | OLAP embarqué local (excellent pour labs) |
| **Polars** | DataFrame rapide (Rust) en process |
| **Pandas** | OK en petit volume ; pas un moteur distribué |

**Mental model Spark :** lazy evaluation, stages, shuffles (coûteux), partitioning.

---

## 15.10 — Ingestion avancée

| Pattern | Sens |
| --- | --- |
| **Pull** | Tu vas chercher (scrape, API GET) |
| **Push** | La source t’envoie (webhook) |
| **CDC** | Lire les changements DB (Debezium, DMS) |
| **Snapshot + delta** | Full initial puis incrémental |
| **Watermark table** | Stocker « dernier id / dernière date vue » |
| **Idempotent consumer** | Rejouer sans doublon |
| **Schema registry** | Avro/Protobuf versionnés (Confluent…) |
| **Rate limiting / backoff** | Respecter les quotas |
| **Pagination** | cursor, offset, page number |
| **Authentification** | API key, OAuth2, mTLS, IAM sigv4 |

---

## 15.11 — Transformation & dbt (cible suivante)

| Concept | Sens |
| --- | --- |
| **dbt model** | Fichier SQL → table/view |
| **ref()** | Dépendance entre modèles |
| **source()** | Tables brutes déclarées |
| **materialization** | view / table / incremental / ephemeral |
| **incremental model** | N’insère que le nouveau |
| **tests** | unique, not_null, accepted_values, relationships |
| **exposures** | Dashboards documentés |
| **docs generate** | Catalogue |
| **packages** | dbt_utils, etc. |
| **seeds** | CSV de référence versionnés |

---

## 15.12 — Orchestration (au-delà du vocabulaire Airflow)

| Concept | Sens |
| --- | --- |
| **SLA** | Délai max acceptable |
| **Jitter** | Décalage aléatoire pour éviter les pics |
| **Backoff exponentiel** | 1s, 2s, 4s… entre retries |
| **Circuit breaker** | Stopper d’appeler un système malade |
| **Fan-out / fan-in** | Parallelisme puis agrégation |
| **Dynamic task mapping** (AF2.3+/3) | N tasks selon une liste |
| **Datasets / Assets** (AF3 mindset) | Déclencher sur disponibilité de données |
| **Deferable operators** | Attendre sans bloquer un worker |
| **Backfill** | Rejouer le passé volontairement |
| **Clear task** | Relancer une task instance |

---

## 15.13 — Qualité de données (dimensions)

Les 6 dimensions classiques :

1. **Accuracy** — correcte vs réel  
2. **Completeness** — pas de trous critiques  
3. **Consistency** — même règle partout  
4. **Timeliness** — à l’heure  
5. **Validity** — dans le domaine autorisé  
6. **Uniqueness** — pas de doublons

### Techniques
- Assertions SQL / dbt tests  
- Great Expectations / Soda  
- Anomaly detection (volume sudden drop)  
- Quarantine table (lignes invalides isolées)  
- Data contracts (versionnés)

---

## 15.14 — Observabilité data

| Pilier | Exemples |
| --- | --- |
| **Logs** | Airflow task logs |
| **Metrics** | rows in/out, durée, lag |
| **Traces** | suivi d’un run cross-services |
| **Lineage** | colonne ← modèle ← source |
| **Catalog** | DataHub, OpenMetadata, Glue Catalog |
| **Alerting** | PagerDuty, Slack, SNS |

OpenLineage + Marquez = standard émergent de lineage.

---

## 15.15 — Sécurité, privacy, gouvernance

| Concept | Sens |
| --- | --- |
| **IAM least privilege** | Le minimum de droits |
| **RBAC / ABAC** | Rôles / attributs |
| **Secrets manager** | Pas de secrets dans Git |
| **Encryption at rest / in transit** | Disque + TLS |
| **PII / PHI** | Données personnelles / santé |
| **Anonymisation / pseudonymisation** | Réduire le risque |
| **RGPD** | Bases légales, droit à l’oubli, rétention |
| **Column-level security** | Masquer des colonnes |
| **Audit log** | Qui a lu/écrit quoi |
| **Data classification** | Public / interne / confidentiel |
| **Retention policy** | Combien de temps on garde |

---

## 15.16 — Cloud & plateforme (concepts transverses)

| Concept | Sens |
| --- | --- |
| **IaaS / PaaS / SaaS** | Niveau de managed |
| **Object storage** | S3 = infinite disk HTTP |
| **Block storage** | EBS |
| **Managed DB** | RDS |
| **Serverless** | Lambda, Fargate, BQ slots flex |
| **IaC** | Terraform / CloudFormation / CDK |
| **CI/CD** | Build → test → deploy automatique |
| **Blue/green / canary** | Stratégies de déploiement |
| **Multi-AZ / DR** | Haute dispo / disaster recovery |
| **RPO / RTO** | Perte de données max / temps de retour |
| **FinOps** | Maîtrise des coûts cloud |
| **Egress cost** | Sortie de data = facture |

---

## 15.17 — Performance & optimisation

| Levier | Idée |
| --- | --- |
| **Predicate pushdown** | Filtrer tôt (SQL/Parquet) |
| **Column pruning** | Ne lire que les colonnes utiles |
| **Partition pruning** | Ne lire que `dt=...` |
| **Avoid shuffles** | Conception Spark |
| **Caching** | Matviews, Redis (avec prudence) |
| **Batch size** | Inserts par lots (`executemany`) |
| **Connection pooling** | Réutiliser les connexions DB |
| **Small files problem** | Trop de petits fichiers S3 |
| **Skew** | Une partition bien plus grosse |

---

## 15.18 — Testing pour pipelines

| Type | Exemple |
| --- | --- |
| **Unit test** | Parser HTML → `JobOffer` attendu |
| **Contract test** | JSON valide le schéma |
| **Integration test** | Scrape mock HTTP + load Postgres test |
| **Data test** | dbt `unique(business_key)` |
| **Smoke test** | DAG run sur 2 offres |
| **Regression** | Fixture figée de HTML/JSON |

Outils : `pytest`, `responses`/`httpx` mock, Testcontainers, dbt tests.

---

## 15.19 — Soft architecture & docs

| Artefact | Rôle |
| --- | --- |
| **ADR** | Décision d’architecture datée |
| **Runbook** | Que faire quand X casse |
| **Data contract** | Schéma + SLA |
| **ERD** | Diagramme entités |
| **README** | Entrée du repo |
| **Changelog** | Ce qui change pour les conso |

---

## 15.20 — Checklist « entretien Data Engineer »

Tu dois pouvoir expliquer au tableau (sans slides) :

- [ ] ETL vs ELT  
- [ ] Lake vs warehouse vs lakehouse  
- [ ] Idempotence + exactly-once « pratique »  
- [ ] Star schema + grain + SCD2  
- [ ] Pourquoi Parquet  
- [ ] Airflow : DAG, schedule, executor, retries  
- [ ] Comment tu dédupliques (`business_key`)  
- [ ] Comment tu gères un breaking change HTML/API  
- [ ] IAM least privilege  
- [ ] Comment tu testes un pipeline  
- [ ] Batch vs streaming : quand choisir quoi  
- [ ] Coût : ce qui fait grimper la facture AWS  

Si tu coches tout **et** que tu as fait les labs de ce repo → tu as un profil **junior DE crédible**.

### En résumé — Partie 15

Cette encyclopédie n’est pas à ingérer d’un coup.  
Méthode : **1 concept / jour**, le relier au projet, l’expliquer à voix haute 2 minutes.

---

# ANNEXES

## A. Glossaire express

| Mot | En une ligne |
| --- | --- |
| DAG | Workflow sans cycle |
| ELT | Load brut puis transform |
| Upsert | Insert ou update |
| Idempotence | Relancer = même résultat |
| Lake | Stockage fichiers brut |
| Warehouse | Stockage analytique SQL |
| Mart | Table finale BI |
| Orchestrateur | Planifie et enchaîne |
| Provider | Plugin Airflow |
| Celery | Exécution distribuée de tasks |
| Logical date | Jour de données du run |
| Business key | Identité métier stable |
| ACID | Garanties transactionnelles |
| SCD2 | Historisation des dimensions |
| Parquet | Format colonnaire compressé |
| CDC | Capture des changements DB |
| At-least-once | Livraison pouvant dupliquer |
| Lineage | Traçabilité d’origine des données |
| IAM | Gestion des droits cloud |
| dbt | Transformations SQL versionnées |
| Partition Hive | Dossiers `key=value/` |
| CAP | Trade-off distributed systems |
| FinOps | Optimisation des coûts cloud |

## B. Commandes utiles

```bash
docker compose up airflow-init
docker compose up -d
docker compose ps
docker compose logs -f airflow-scheduler
docker compose --profile tools run --rm scraper
docker compose down
docker compose down --volumes --remove-orphans
```

## C. URLs locales

| Service | URL | Auth |
| --- | --- | --- |
| Airflow 3 | http://localhost:8080 | airflow / airflow |
| Metabase | http://localhost:3000 | à créer |
| Postgres jobs | localhost:5433 | jobs / jobs |

## D. Fichiers « source de vérité »

| Sujet | Fichier |
| --- | --- |
| Contrat JSON | `docs/contrat-donnees.md` |
| DAG | `dags/dag_daily_job_offers.py` |
| Upsert | `loaders/load_jobs.py` |
| Schéma SQL | `docker/init-db/01_schemas.sql` |
| Compose | `docker-compose.yml` |

## E. Si tu bloques

Envoie **toujours** :

1. La partie/chapitre du cours  
2. La commande exacte  
3. Le message d’erreur complet  

---

## Conclusion

Un Data Engineer n’est pas quelqu’un qui « fait du Python sur des CSV ».  
C’est quelqu’un qui **industrialise** le chemin de la donnée : contrat, fiabilité, orchestration, observation, évolution.

Ce projet est ton **premier terrain de stage personnel**.  
Maîtrise-le en profondeur (Parties 11–12), consulte la **Partie 15** comme encyclopédie, puis monte les niveaux de la Partie 14.

**Prochaine action concrète :** Lab 1 puis Lab 2.  
Quand c’est vert, dis-moi où tu en es — on attaquera dbt ou le runbook d’incidents.
