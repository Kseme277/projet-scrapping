# Bootcamp interactif — Pipeline Offres d’emploi (AWS)

> **Méthode :** pratique d’abord → concept juste après → checkpoint → tu avances.  
> **Rythme rapide :** 12 jours · ~4–6 h/jour.  
> **Toi :** tu écris les scrapers. **Ce guide :** structure, labs, validation, déploiement.

### Tes 3 fichiers

| Fichier | Rôle |
| --- | --- |
| **Ce bootcamp** | Ce que tu *fais* chaque jour (labs) |
| [`COURS-AWS-PIPELINE.md`](COURS-AWS-PIPELINE.md) | Théorie détaillée (à ouvrir quand le lab le demande) |
| [`PROGRESS.md`](PROGRESS.md) | Ta checklist + réponses aux checkpoints |

### Règles du jeu

1. **Ne saute pas un checkpoint rouge** — sinon le jour suivant sera flou.
2. **Code minimal viable** — une offre, puis 10, puis le site entier.
3. **Une question floue max à la fin du jour** — note-la dans PROGRESS.
4. **Pas de secret dans Git.**

### Carte du parcours

```text
J1 Concepts + clés métier
J2 Structure repo + contrat JSON + Postgres local
J3 Premier “scraper” minimal + fichiers bruts
J4 Idempotence & upsert (anti-doublons)
J5 Loader S3-like + métriques
J6 dbt staging → marts + tests
J7 Airflow local : 1er DAG quotidien
J8 Dockerise scrapers + compose
J9 Compte AWS : IAM, S3, budget
J10 RDS + ECS/ECR (scraper cloud)
J11 Brancher le DAG sur le cloud + alertes
J12 Report + supervision + démo finale
```

---

# JOUR 1 — Comprendre le système (pratique papier)

**Durée :** 4–5 h · **Cours :** §1, §2.1–2.4, §3 début, §5 début

### Lab 1.1 — Pitch (15 min)

Écris dans `docs/PROGRESS.md` :

> En 5 lignes : mon pipeline fait X chaque jour, sans doublons, et m’alerte si Y.

### Lab 1.2 — Tracer une offre (30 min)

Prends **1 vraie offre** minajob. Remplis :

```text
URL:
Titre:
Entreprise:
external_id (si visible):
business_key proposée:
Où ira le JSON brut ? (chemin S3 imaginaire)
Où ira la ligne “courante” en Postgres ?
Qui déclenche le scrape demain matin ?
```

### Lab 1.3 — 5 clés métier (60 min)

- 3 offres **minajob**
- 2 offres **Cameroun Desk**  
Pour chacune : URL + `business_key`.  
Règle : `source:external_id` ou `source:sha256(url_canonique)`.

### Lab 1.4 — Dessine l’archi (45 min)

Sans regarder : sources → Extract → S3 → Load → dbt → Report + Airflow en bas.  
Puis compare avec `architecture.png` et cours §3.

### Lab 1.5 — Flashcards (45 min)

Définis en **une phrase** : ELT, data lake, upsert, DAG, ECS, S3, RDS, IAM.

### Checkpoint J1 (oral, 10 min)

1. ELT vs ETL chez toi ?  
2. Pourquoi S3 **et** Postgres ?  
3. Que se passe-t-il si tu relances le job 2 fois avec la même offre ?

**Passage J2 si :** tu as 5 `business_key` + dessin + 8 définitions.

---

# JOUR 2 — Structure + Postgres local

**Durée :** 5 h · **Cours :** §4, §5.1, annexe B

### Lab 2.1 — Créer l’arborescence (45 min)

Crée **toi-même** (dossiers vides + `.gitkeep` si besoin) :

```text
scrapers/common/  scrapers/minajob/  scrapers/cameroundesk/
loaders/  dags/  dbt/models/staging/  dbt/models/marts/
docker/init-db/  data/raw/  data/samples/  infra/
```

### Lab 2.2 — Contrat JSON (60 min)

Dans `docs/contrat-donnees.md`, définis le JSON **obligatoire** d’une offre (champs min du cours §6.2).  
Puis crée `data/samples/minajob_sample.json` avec **2 offres fictives** conformes (à la main).

### Lab 2.3 — Postgres local (90 min)

Dans `docker-compose.yaml` : service `db` Postgres 16, volume, port 5432, user/db/password via `.env.example`.  
Dans `docker/init-db/01_schemas.sql` : schemas `raw`, `staging`, `intermediate`, `marts`.  
`docker compose up -d` → connecte-toi (`psql` ou DBeaver) → `\dn` montre les schemas.

### Lab 2.4 — Table raw (60 min)

Crée SQL :

```sql
-- raw.job_offers_current
-- colonnes : business_key PK, source, title, url, company_name,
--            payload jsonb, payload_hash, scraped_at, updated_at
```

Insère à la main 2 lignes depuis ton sample (ou `INSERT`).

### Checkpoint J2

- [ ] `docker compose ps` → db healthy  
- [ ] 2 lignes dans `raw.job_offers_current`  
- [ ] Contrat JSON écrit  

**Passage J3 si :** DB tourne + sample + table.

---

# JOUR 3 — Scraper minimal (pratique)

**Durée :** 5–6 h · **Cours :** §6.2–6.3 · **Tu codes le scrape**

### Lab 3.1 — HTTP commun (45 min)

`scrapers/common/http.py` : session, timeout, retry simple, sleep 1–2 s entre requêtes, User-Agent.

### Lab 3.2 — Minajob : 1 page → 1 JSON (2–3 h)

Objectif **MVP** : extraire **au moins 5 offres** (titre, url, id si possible).  
Écris `scrapers/minajob/list_offers.py` + CLI :

```bash
python -m scrapers.cli --source minajob --logical-date YYYY-MM-DD --out data/raw
```

Sortie : `data/raw/source=minajob/dt=YYYY-MM-DD/jobs.json` conforme au contrat.

### Lab 3.3 — business_key dans le code (30 min)

`scrapers/common/keys.py` : fonction `make_business_key(source, external_id=None, url=None)`.

### Lab 3.4 — Cameroun Desk MVP (1–2 h)

Même contrat, **au moins 5 offres**. Si le site est dur : 3 offres OK pour aujourd’hui.

### Checkpoint J3

Relance le CLI 2 fois. Les fichiers JSON existent.  
Compte les offres. Note le nombre dans PROGRESS.

**Passage J4 si :** 2 sources produisent du JSON conforme (même partiel).

---

# JOUR 4 — Anti-doublons (le cœur)

**Durée :** 5 h · **Cours :** §5.2–5.3

### Lab 4.1 — payload_hash (30 min)

Hash stable du contenu utile (titre+description+… ou JSON canonique).

### Lab 4.2 — Upsert SQL (90 min)

Écris / exécute :

```sql
INSERT INTO raw.job_offers_current (...)
VALUES (...)
ON CONFLICT (business_key) DO UPDATE SET
  ...
WHERE raw.job_offers_current.payload_hash IS DISTINCT FROM EXCLUDED.payload_hash;
```

### Lab 4.3 — Loader Python (2 h)

`loaders/load_raw_jobs.py` : lit le JSON du jour → upsert.  
Test :

1. Load 1 → N lignes  
2. Load 2 (identique) → **même N**, 0 insert  
3. Change un titre dans le JSON → 1 update  

### Lab 4.4 — Table events append-only (45 min) — optionnel mais recommandé

`raw.job_offers_events` : chaque scrape ajoute des lignes (historique).  
`current` = état présent.

### Checkpoint J4 — preuve anti-doublons

Colle dans PROGRESS les comptes :

```text
avant: X lignes
après 2e load identique: X lignes
après titre modifié: X lignes, updated_at changé pour 1 clé
```

**Passage J5 si :** preuve chiffrée de non-doublon.

---

# JOUR 5 — Fichiers, entreprises, métriques

**Durée :** 5 h · **Cours :** §5.4, §9.3

### Lab 5.1 — Companies (2 h)

Scrape ou dérive `company_name` / `company_key` depuis les offres.  
Table `raw.companies_current` + upsert.

### Lab 5.2 — Fichiers (si dispo) (1–2 h)

Si PDF/PJ : stocke sous `data/raw/.../files/{business_key}/` + table métadonnées `(business_key, sha256)` unique.

Sinon : documente “pas de fichiers sur cette source” dans PROGRESS — OK.

### Lab 5.3 — Métriques de run (1 h)

Table `marts.pipeline_run_metrics` (même si schema marts encore vide) :

`logical_date, source, offers_scraped, inserted, updated, duration_s`

Le loader remplit ça à chaque run.

### Checkpoint J5

Une commande (script `run_local_once.sh`) enchaîne : scrape minajob → load → affiche métriques.

**Passage J6 si :** un run local bout-en-bout Extract→Load documenté.

---

# JOUR 6 — dbt (transform)

**Durée :** 5–6 h · **Cours :** §2.1 rappel, modèles §4

### Lab 6.1 — Init dbt (60 min)

```bash
# dans dbt/
dbt init  # ou projet manuel
dbt debug # profiles en local, pas commité
```

### Lab 6.2 — Staging (90 min)

`stg_jobs` : lecture `raw.job_offers_current`, types clean, rename.  
`stg_companies` idem.

### Lab 6.3 — Marts (90 min)

`fct_job_offers` + `dim_companies`.  
Tests dbt : `unique` business_key, `not_null` title/source/url.

### Lab 6.4 — `dbt run && dbt test` dans le flux (30 min)

Ajoute à `run_local_once.sh`.

### Checkpoint J6

`dbt test` vert. Requête SQL utile : *nombre d’offres par source / par ville*.

**Passage J7 si :** tests verts + 1 requête métier.

---

# JOUR 7 — Airflow local (orchestration)

**Durée :** 5–6 h · **Cours :** §2.5, §7

### Lab 7.1 — Airflow via Docker (2 h)

Ajoute services Airflow (ou image officielle docker-compose) + monte `dags/`.  
UI : localhost:8080.

### Lab 7.2 — Premier DAG (2 h)

`dags/dag_daily_job_offers.py` :

- `schedule="0 6 * * *"`
- `catchup=False`, `max_active_runs=1`, retries=2  
- tasks : scrape_minajob ∥ scrape_cameroundesk → load → dbt_run → dbt_test  
- passe `{{ ds }}` en logical-date

### Lab 7.3 — Trigger manuel + échec volontaire (1 h)

1. Trigger success  
2. Casses un test dbt → DAG rouge  
3. Répares → vert  

### Lab 7.4 — Règle “0 offre = fail” (30 min)

Si `offers_scraped == 0` → raise Exception (site cassé).

### Checkpoint J7

Screenshot ou note : DAG vert dans l’UI + compréhension de `{{ ds }}`.

**Passage J8 si :** schedule compris + 1 run orchestré local.

---

# JOUR 8 — Docker scrapers

**Durée :** 4–5 h · **Cours :** §2.6

### Lab 8.1 — Dockerfile.scraper (2 h)

Image qui lance le CLI.  
`docker build` + `docker run` → JSON dans volume monté.

### Lab 8.2 — Compose : db + scraper one-shot (1 h)

Documente la commande dans README.

### Lab 8.3 — Même chose pour dbt (optionnel 1 h)

### Checkpoint J8

Scrape **sans** utiliser ton venv local (uniquement container).

**Passage J9 si :** image scraper reproductible.

---

# JOUR 9 — AWS fondations (pratique console)

**Durée :** 4–5 h · **Cours :** §8 étapes 0–2, §10

### Lab 9.1 — Compte safe (60 min)

MFA root, user IAM perso, **budget alert** 20$/50$, région fixe (ex. `eu-west-1`).

### Lab 9.2 — S3 (60 min)

Bucket privé `job-offers-<toi>-raw`.  
Upload manuel de `data/samples/...`.  
Préfixe : `raw/source=minajob/dt=.../`.

### Lab 9.3 — IAM mental + premier rôle (60 min)

Note : quel rôle aura le droit `s3:PutObject` ?  
Crée un user/programmatic **ou** utilise AWS CloudShell pour :

```bash
aws s3 cp data/samples/minajob_sample.json s3://.../raw/source=minajob/dt=2026-07-28/
```

### Lab 9.4 — Carte VPC sur papier (45 min)

Dessine public/privé, où mettre RDS, où ECS, pourquoi NAT (coût).

### Checkpoint J9

Fichier visible dans S3 console + alerte budget active.

**Passage J10 si :** S3 OK + budget OK. (VPC papier suffit)

---

# JOUR 10 — RDS + ECR + ECS

**Durée :** 6 h · **Cours :** §8 étapes 3–7 · **Attention coûts**

### Lab 10.1 — Secrets Manager + RDS micro (2–3 h)

Postgres privé si possible ; sinon public **temporaire** + SG lock ton IP (apprentissage).  
Recrée schemas + tables.

### Lab 10.2 — ECR push image scraper (1–2 h)

Build → tag → push.

### Lab 10.3 — ECS Fargate Run Task (2 h)

Task Definition : env BUCKET, SOURCE, LOGICAL_DATE.  
Rôle : PutObject S3 + read secret.  
Run manuel → vérifie objet S3.

### Checkpoint J10

JSON du jour **produit par ECS** dans S3 (pas ton laptop).

**Passage J11 si :** extract cloud prouvé.

---

# JOUR 11 — Orchestration cloud + alertes

**Durée :** 5–6 h · **Cours :** §7.3, §8.9, §9

### Lab 11.1 — Choix orchestration (30 min)

| Option | Quand |
| --- | --- |
| A — Airflow local déclenche ECS | moins cher, très pédagogique |
| B — MWAA | proche prod, plus cher |

**Recommandé bootcamp rapide : A.**

### Lab 11.2 — DAG appelle ECS (2–3 h)

Task Airflow : run ECS scraper minajob + cameroundesk → loader (local ou ECS) → dbt.

### Lab 11.3 — SNS email on failure (1 h)

Callback Airflow `on_failure` → email.  
Teste en faisant échouer exprès.

### Lab 11.4 — Alarme “pas de fichier S3 aujourd’hui” (idée) (45 min)

EventBridge + Lambda **ou** simple check dans le DAG : list S3 prefix `dt={{ ds }}`.

### Checkpoint J11

Tu reçois un mail sur échec + un run success cloud extract.

**Passage J12 si :** alerte reçue au moins 1 fois (preuve).

---

# JOUR 12 — Report, supervision, démo

**Durée :** 5 h · **Cours :** §9, checklist §12

### Lab 12.1 — QuickSight ou SQL dashboard (2 h)

1 graphe : offres/jour/source.  
1 tableau : dernières offres.

### Lab 12.2 — Runbook (1 h)

`docs/RUNBOOK.md` : que faire si DAG rouge / 0 offre / RDS plein.

### Lab 12.3 — Démo 5 minutes (prépare le script) (1 h)

1. Montrer le DAG  
2. Montrer S3 raw du jour  
3. `SELECT count(*)` marts  
4. Montrer qu’un 2e run ne double pas  
5. Montrer une alerte  

### Lab 12.4 — Checklist finale cours §12 (1 h)

Coche tout dans PROGRESS.

### Checkpoint final

Tu remplis :

```text
☐ Run quotidien (même manuel schedule compris)
☐ 2 sources → S3
☐ Upsert sans doublons (preuve)
☐ dbt test dans le flux
☐ Alerte échec
☐ Je peux expliquer chaque flèche
☐ Aucun secret dans Git
```

---

# Mode “week-end intensif” (si tu compresses)

| Jour réel | Modules |
| --- | --- |
| Samedi | J1 + J2 + J3 |
| Dimanche | J4 + J5 + J6 |
| Semaine suivante soirs | J7 → J12 |

---

# Comment utiliser le cours “interactif”

À chaque lab, le bootcamp te dit **quoi faire**.  
Si tu bloques sur le *pourquoi* → ouvre la section cours indiquée.  
Si tu bloques sur le *comment coder le HTML* → c’est **ton** lab scraper (J3) : inspecte le DOM, itère.

### Boucle d’apprentissage (à répéter)

```text
1. Faire le lab jusqu’à un premier résultat moche
2. Lire 10–15 min de théorie liée
3. Améliorer le lab
4. Checkpoint
5. Écrire 3 lignes dans PROGRESS : ce que j’ai appris
```

### Aide “interactive” avec l’assistant

Quand tu demandes de l’aide, envoie **toujours** :

1. Numéro du jour + lab (ex. J4 Lab 4.3)  
2. Ce que tu as tenté  
3. Erreur / screenshot / SQL  
4. Ce que tu comprends déjà  

Je corrige / explique — **je ne fais pas le lab à ta place** sauf si tu le demandes explicitement.

---

# Prochaine action (maintenant)

1. Ouvre [`PROGRESS.md`](PROGRESS.md)  
2. Coche “Bootcamp démarré”  
3. Commence **Jour 1 Lab 1.1**  
4. Reviens ici dès le Checkpoint J1 terminé (ou si tu bloques sur Lab 1.3)
