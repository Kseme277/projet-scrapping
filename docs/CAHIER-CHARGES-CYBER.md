# Cahier des charges — Infra cloud & sécurité (équipe Cybersécurité)

**Projet :** pipeline Data Engineering — offres d’emploi Cameroun  
**Repo :** https://github.com/Kseme277/projet-scrapping  
**Public :** camarades cybersécurité (infra AWS + sécu)  
**Équipe Data :** scrapers, loader, DAG Airflow, reporting local  
**Équipe Cyber :** réseau, IAM, secrets, monitoring, déploiement cloud sécurisé

---

## 1. Cadrage du projet (pour comprendre sans être DE)

### 1.1 But métier

Chaque jour, le système :

1. **Collecte** des offres sur 2 sites (MinaJobs, Cameroon Desk)
2. **Stocke** le brut (fichiers JSON) puis en base Postgres
3. **Évite les doublons** (clé métier `business_key`)
4. **Orchestre** le tout avec Airflow (planification + retries + logs)
5. **Affiche** les données (Metabase en local ; Looker/QuickSight en cloud plus tard)

### 1.2 Ce que l’équipe Data a déjà livré (local)

| Couche | Rôle | Où dans le repo |
| --- | --- | --- |
| Scrapers | Extract HTTP (HTML + JSON feed) | `scrapers/` |
| Loader | Upsert Postgres | `loaders/` |
| DAG | Planning quotidien 06:00 | `dags/dag_daily_job_offers.py` |
| Docker Compose | Stack locale complète | `docker-compose.yml` |
| SQL init | Schémas `raw` / `marts` | `docker/init-db/01_schemas.sql` |
| Docs DE | Cours long | `docs/COURS-A-Z.md` |

### 1.3 Ce que l’équipe Cyber doit livrer

> **Votre mission :** faire tourner ce pipeline sur **AWS**, de façon **sécurisée, observable et peu coûteuse** (outils gratuits / free tier autant que possible).

Vous n’avez **pas** à réécrire les scrapers. Vous devez :

- Concevoir le **réseau** (VPC)
- Gérer les **identités & droits** (IAM)
- Protéger les **secrets**
- Choisir où tourne Airflow / DB / stockage
- Mettre logs, alertes, budget
- Documenter le déploiement + runbook incident

### 1.4 Hors scope (pour l’instant)

- Refonte du code métier Data
- Scraping de nouvelles sources
- Certification ISO / audit externe complet
- Haute dispo multi-région (trop cher pour un projet école)

---

## 2. Comment ça fonctionne (vue simple)

```text
Internet (sites emplois)
        │
        ▼
   Scrapers Python          ← Extract
        │
        ▼
   Fichiers JSON (lake)     ← data/raw/... en local ; S3 en cloud
        │
        ▼
   Loader → Postgres        ← raw.job_offers_current
        │
        ▼
   Metabase / BI            ← lecture SQL
        ▲
   Airflow 3.1.1            ← déclenche scrape puis load chaque jour
```

**Deux bases Postgres en local (important pour vous) :**

| Base | Usage | Sensibilité |
| --- | --- | --- |
| Postgres Airflow | métadonnées orchestration (users, runs, logs méta) | haute (auth UI) |
| Postgres jobs | données métier offres | moyenne (contenu public d’annonces, mais DB quand même à protéger) |

**Principe d’architecture à respecter en cloud :**  
**séparer** métadonnées Airflow et données métier (comme en local).

---

## 3. Stack locale — config & démarrage (pour tester avant le cloud)

### 3.1 Prérequis machine

- Docker + Docker Compose v2
- Git
- ~4 Go RAM libres recommandés
- Ports libres : **8080**, **3000**, **5433**

### 3.2 Configuration

```bash
git clone https://github.com/Kseme277/projet-scrapping.git
cd projet-scrapping
cp .env.example .env
mkdir -p data logs config plugins
```

Fichier `.env` (exemple) :

| Variable | Rôle |
| --- | --- |
| `AIRFLOW_UID` | user dans les containers (souvent `50000`) |
| `_AIRFLOW_WWW_USER_USERNAME` | login UI Airflow |
| `_AIRFLOW_WWW_USER_PASSWORD` | mot de passe UI (**à changer hors demo**) |
| `SCRAPE_*` / `LOAD_INPUT` | outils one-shot scraper/loader |

> ⚠️ Le `.env` est **gitignored**. Ne jamais committer de secrets.

### 3.3 Démarrer

```bash
docker compose up airflow-init
docker compose up -d
docker compose ps
```

| Service | URL | Identifiants demo |
| --- | --- | --- |
| Airflow UI | http://localhost:8080 | `airflow` / `airflow` |
| Metabase | http://localhost:3000 | **à créer au 1er lancement** (voir §3.4) |
| Postgres métier | `localhost:5433` | user/db/pass : `jobs` / `jobs` / `jobs` |

### 3.4 Metabase — configuration première fois (pas à pas)

Metabase sert à **visualiser** les offres en SQL (reporting). Au premier démarrage il n’y a **pas** de compte : tu dois tout initialiser.

1. Attendre que le container soit prêt :
   ```bash
   docker compose ps metabase
   # Status doit être "running" / healthy si défini
   ```
2. Ouvrir **http://localhost:3000**  
   - Au tout premier lancement Metabase peut mettre **1–2 minutes** (« Please wait… / Loading »).  
   - Si ça boucle trop longtemps : `docker compose logs -f metabase`.
3. **Choix de la langue** → Français (ou English).
4. **Créer le compte admin** (écran « Welcome ») :
   - Prénom / Nom  
   - Email (ex. `admin@local.test`)  
   - Mot de passe **fort** (à noter dans le gestionnaire d’équipe, **pas** dans Git)  
   - Entreprise / usage : optionnel (ex. `Projet Scrapping`)
5. **Collecte d’usage / newsletter** : tu peux refuser / skip selon l’écran.
6. **Ajouter une base de données** → choisir **PostgreSQL** (ne pas « I’ll add my data later » si tu veux finir le setup tout de suite).

   Remplir **exactement** (valeurs Docker internes) :

   | Champ Metabase | Valeur |
   | --- | --- |
   | Display name | `Jobs Postgres` (libre) |
   | Host | `postgres-jobs` |
   | Port | `5432` |
   | Database name | `jobs` |
   | Username | `jobs` |
   | Password | `jobs` |

   > **Important :** depuis Metabase (dans Docker), le host est le **nom du service** `postgres-jobs`, **pas** `localhost`.  
   > `localhost:5433` = uniquement depuis **ta machine hôte** (psql, DBeaver…).

7. Cliquer **Connect** / **Enregistrer**.  
   - Succès → Metabase scanne les tables.  
   - Échec → vérifier que `postgres-jobs` est healthy : `docker compose ps postgres-jobs`.
8. Finir le wizard (« You’re all set ») → arriver sur l’accueil Metabase.
9. Explorer les données :
   - Menu **Browse** → base `Jobs Postgres` → schéma **`raw`** → table **`job_offers_current`**
   - Ou **New → Question / SQL query** :

```sql
SELECT source, count(*) AS nb
FROM raw.job_offers_current
GROUP BY source
ORDER BY nb DESC;
```

10. (Optionnel) Créer un **Dashboard** « Offres Cameroun » avec :
    - nombre d’offres par source  
    - dernières offres (`ORDER BY updated_at DESC LIMIT 20`)

**Si tu as sauté l’ajout de DB au wizard :**  
**Settings (engrenage) → Admin settings → Databases → Add database → PostgreSQL** → mêmes champs que le tableau ci-dessus.

**Reset Metabase (repartir de zéro sur le setup) :**
```bash
docker compose stop metabase
docker compose rm -f metabase
docker volume rm "$(basename "$PWD" | tr '[:upper:]' '[:lower:]' | tr ' ' '')_metabase-data" 2>/dev/null || true
# sinon : docker volume ls | grep metabase  puis docker volume rm <nom>
docker compose up -d metabase
```
Puis refaire les étapes 2 → 9.

**Sécurité (même en local / pour le cloud plus tard) :**
- Le compte admin Metabase ≠ compte Airflow  
- Mot de passe fort, pas `airflow/airflow`  
- En AWS : Metabase **jamais** en `0.0.0.0/0` sans auth ; préférer VPN / IP allowlist / SSO

### 3.5 Tester Extract / Load sans attendre le cron

```bash
docker compose --profile tools run --rm scraper

LOAD_INPUT=/data/raw/source=cameroundesk/dt=$(date -I)/jobs.json \
  docker compose --profile tools run --rm loader
```

> Fais le load **avant** (ou juste après) la config Metabase : sinon la table `raw.job_offers_current` est vide et les questions renvoient 0 ligne.

### 3.6 Arrêter / reset

```bash
docker compose down
docker compose down --volumes --remove-orphans   # reset total (perd Postgres + Metabase)
```

### 3.7 Critère « local OK » avant de toucher AWS

- [ ] UI Airflow accessible
- [ ] DAG `daily_job_offers` visible
- [ ] Un scrape produit un JSON sous `data/raw/`
- [ ] Le loader remplit `raw.job_offers_current`
- [ ] Compte admin Metabase créé
- [ ] Base `Jobs Postgres` connectée (`postgres-jobs:5432` / `jobs`)
- [ ] Une question SQL affiche des offres (ou au moins la table visible)
---

## 4. Mission équipe Cybersécurité — livrables AWS

### 4.1 Objectif

Déployer une **cible cloud minimale sécurisée** qui reproduit le flux :

`Scrape → S3 (brut) → Load → RDS Postgres → (BI optionnelle)`  
orchestré par **Airflow managé (MWAA)** **ou** équivalent documenté (ECS), avec IAM + secrets + logs + budget.

### 4.2 Architecture cloud cible (recommandée projet école)

```text
                    ┌──────────── VPC ────────────┐
 GitHub (code)      │  Private subnets            │
        │           │   ┌─────────┐  ┌─────────┐  │
        │           │   │  MWAA   │  │   RDS   │  │
        ▼           │   │ Airflow │──│ Postgres│  │
     (CI option)    │   └────┬────┘  └────▲────┘  │
                    │        │            │       │
                    │        ▼            │       │
                    │   Workers / tasks ──┘       │
                    │        │                    │
                    └────────┼────────────────────┘
                             │ (IAM role)
                             ▼
                      S3 buckets (privés)
                      ├─ raw/          (lake)
                      └─ mwaa/dags/    (code DAGs)
                             │
                      CloudWatch logs + alarmes
                      Secrets Manager / SSM
                      Budget alert
```

### 4.3 Composants à provisionner

| # | Composant AWS | Rôle | Priorité |
| --- | --- | --- | --- |
| 1 | **Compte + MFA + Budget** | Hygiène & anti-facture | P0 |
| 2 | **VPC** (2 AZ, public/private) | Isolation réseau | P0 |
| 3 | **S3** data (privé, chiffrement) | Lake JSON brut | P0 |
| 4 | **S3** MWAA (DAGs) | Code orchestration | P0 |
| 5 | **RDS PostgreSQL** (privé) | Warehouse métier | P0 |
| 6 | **Secrets Manager** ou **SSM Parameter Store** | Mots de passe DB / tokens | P0 |
| 7 | **IAM roles** least privilege | Qui peut quoi | P0 |
| 8 | **MWAA** (small) **ou** ECS Fargate + Airflow | Orchestration | P0 |
| 9 | **Security Groups** | Ports stricts | P0 |
| 10 | **CloudWatch** logs + alarme échec | Observabilité | P1 |
| 11 | **SNS** email alerte | Notification | P1 |
| 12 | **ECR** (si image custom scrapers) | Registry Docker | P1 |
| 13 | QuickSight free / Metabase sur EC2 free tier | BI | P2 |
| 14 | WAF / Shield avancé | Optionnel (souvent overkill ici) | P3 |

### 4.4 Mapping local → cloud

| Local | Cloud |
| --- | --- |
| `data/raw/...` | Bucket S3 `…-data` préfixe `raw/` |
| `postgres-jobs` | RDS PostgreSQL |
| Postgres Airflow | inclus dans MWAA (géré) |
| `docker compose` Airflow | MWAA |
| Image scrapers | ECR + task ECS **ou** code monté dans env MWAA (selon design) |
| Metabase :3000 | QuickSight **ou** petite instance + SG restreint |
| Login `airflow/airflow` | Compte fort + pas d’exposition publique inutile |

---

## 5. Exigences sécurité (votre cœur de métier)

### 5.1 Identité & accès (IAM)

- MFA obligatoire sur le compte root + utilisateurs humains
- **Pas de clés d’accès longue durée** dans le repo / Discord / Notion
- Rôles IAM pour services (MWAA → S3/RDS, ECS → S3…)
- Principe **least privilege** (lecture S3 raw seulement où nécessaire)
- Séparer rôles : `data-engineer-dev`, `cyber-admin`, `readonly-audit`

### 5.2 Réseau

- RDS **sans** IP publique
- MWAA / workers en **subnets privés**
- Security Groups :
  - Postgres **5432** seulement depuis SG Airflow/workers
  - UI Airflow : idéalement via VPN / bastion / SSO, pas `0.0.0.0/0` en dur
- NACL par défaut OK au début ; documenter les flux autorisés
- NAT Gateway = coût : documenter alternative (endpoints S3 gateway = gratuit pour S3)

### 5.3 Données & chiffrement

- S3 : Block Public Access **ON**, encryption **SSE-S3** ou **SSE-KMS**
- RDS : encryption at rest activée
- TLS en transit (endpoints AWS / connexions DB SSL)
- Versioning S3 + lifecycle (ex. raw > 30j → Glacier / suppression) pour coût + hygiène

### 5.4 Secrets

- Mots de passe RDS **uniquement** dans Secrets Manager / SSM
- Rotation documentée (même manuelle au début)
- Interdit : secrets dans variables GitHub non protégées, screenshots Slack, `.env` commit

### 5.5 Journalisation & détection

- CloudTrail activé (région + idéalement multi-région si budget OK)
- Logs MWAA / ECS → CloudWatch
- Alarme : échec DAG répété, RDS CPU/storage, budget > seuil
- Garder une trace : qui a modifié IAM / SG (CloudTrail)

### 5.6 Surface d’attaque liée au scraping

Le scraping sort vers Internet : risque de **compromise supply-chain** limitée, mais aussi :

- Fuite de credentials si mal stockés
- SSRF / mauvaise config si un jour on « scrape une URL paramétrable » sans contrôle
- Conteneurs trop privilégiés

**Attendus Cyber :**

- User-Agent déjà présent côté Data ; ne pas ouvrir le worker avec `privileged: true`
- Pas d’accès shell admin large sur la prod
- Allowlist des domaines cibles (minaJobs / cameroon desk) dans la doc de risque

### 5.7 Conformité légère (projet école)

Les offres sont des données **publiques web**, mais :

- Pas de stockage inutile d’emails/téléphones si extraits un jour
- Politique de rétention écrite (ex. 90 jours raw)
- Mention dans le README cloud : finalité = projet pédagogique

---

## 6. Outils gratuits / low-cost recommandés

### 6.1 Toujours gratuits (ou quasi)

| Outil | Usage Cyber/Data |
| --- | --- |
| **GitHub** | Code, issues, PR |
| **Docker Desktop / Engine** | Recette locale |
| **AWS Free Tier** (12 mois / always free selon service) | Lab cloud |
| **IAM, VPC, S3 (peu de stockage), CloudWatch (quota)** | Socle sécu |
| **SSM Parameter Store** (standard) | Secrets simples gratuit |
| **AWS Budgets** | Alerte facture |
| **GitHub Actions** (minutes free) | CI lint / scan |
| **Trivy** / **Grype** | Scan vulnérabilités images |
| **tfsec** / **Checkov** | Scan IaC Terraform |
| **gitleaks** | Détection secrets dans Git |
| **OWASP ZAP** (option) | Smoke test surface web UI |
| **draw.io / Excalidraw** | Schéma réseau |

### 6.2 AWS : attention aux pièges payants

| Service | Note coût |
| --- | --- |
| **MWAA** | Souvent le plus cher du projet → `mw1.small`, **éteindre/delete** hors démo |
| **NAT Gateway** | Coût horaire + data → limiter, ou endpoints S3 |
| **RDS** | `db.t3.micro` / `t4g.micro` free tier si éligible |
| **EC2** | Free tier possible pour bastion/Metabase ; arrêter la nuit |
| **ECR** | OK si peu d’images |
| **QuickSight** | Essai / capacité limitée ; sinon Metabase self-host |

### 6.3 Compte AWS école

- 1 compte dédié projet (pas le compte perso « carte bancaire oubliée »)
- Budget alert **5–10 USD**
- Tag resources : `Project=job-offers`, `Team=cyber`, `Env=lab`
- Procédure **destroy** documentée (fin de sprint)

---

## 7. Plan de travail suggéré (équipe Cyber)

### Phase A — Découverte (0,5–1 j)
1. Lire ce cahier + README
2. Faire tourner le **local** (section 3)
3. Dessiner le schéma de flux + actifs à protéger

### Phase B — Fondations AWS (1–2 j)
1. MFA, IAM users, Budget
2. VPC + subnets + SG
3. S3 chiffrés + Block Public Access
4. Secrets Manager/SSM + RDS privé + restore du SQL `01_schemas.sql`

### Phase C — Orchestration (2–3 j)
1. Choisir MWAA **ou** ECS (trancher et justifier)
2. Déployer DAGs + dépendances
3. Rôle IAM MWAA → S3/RDS
4. Premier run cloud réussi (même 5 offres)

### Phase D — Sécu & preuve (1–2 j)
1. Scans : gitleaks, Trivy image, Checkov/tfsec si Terraform
2. Revue SG / IAM (pas de `*` inutile)
3. CloudTrail + 1 alarme SNS
4. Rapport : risques, mitigations, coûts estimés

### Phase E — Livrable final
Voir section 8.

---

## 8. Livrables attendus (checklist remise)

### Documents
- [ ] Schéma d’architecture cloud (réseau + services)
- [ ] Matrice des flux (source → destination → port → proto)
- [ ] Politique IAM (rôles + justificatifs least privilege)
- [ ] Gestion des secrets (où, qui, rotation)
- [ ] Estimation de coût mensuel + stratégie d’arrêt
- [ ] Runbook : « DAG failed » / « RDS unreachable » / « suspicion intrusion IAM »
- [ ] Rapport risques (likelihood × impact) top 10

### Technique
- [ ] Infra déployable (Terraform **ou** guide console pas-à-pas reproductible)
- [ ] Au moins 1 pipeline cloud vert (preuve logs)
- [ ] Bucket S3 non public (preuve config)
- [ ] RDS non public (preuve)
- [ ] Alerte budget active (capture)

### Bonus (bien vu en cybersécurité)
- [ ] CI GitHub Actions : gitleaks + Trivy
- [ ] Bastion / SSM Session Manager (pas de SSH clé ouverte au monde)
- [ ] Backup RDS automatisé + test de restore documenté

---

## 9. Répartition des responsabilités

| Sujet | Data Eng. | Cyber / Infra |
| --- | --- | --- |
| Scrapers / parsing | ✅ | support |
| Contrat JSON / loader | ✅ | — |
| DAG métier | ✅ | lecture seule |
| Docker local | ✅ (fait) | doit savoir démarrer |
| VPC / SG / IAM | conseil | ✅ |
| Secrets cloud | conseil | ✅ |
| MWAA / RDS / S3 prod | collab | ✅ owner |
| Scan vulnérabilités | collab | ✅ |
| BI cloud | option | option |
| Coûts & destroy | collab | ✅ owner |

**Règle d’or :** aucun changement IAM/SG/S3 public sans validation Cyber.

---

## 10. Critères d’acceptation (Definition of Done cloud)

Le lot Cyber est **accepté** si :

1. Un run scrap→load cloud produit des lignes dans RDS  
2. Aucun bucket data n’est public  
3. RDS inaccessible depuis Internet  
4. Secrets absents du Git  
5. Budget alert configurée  
6. Docs section 8 complètes  
7. Procédure d’**arrêt/destruction** testée une fois  

---

## 11. Contacts & ressources

| Ressource | Lien |
| --- | --- |
| Repo | https://github.com/Kseme277/projet-scrapping |
| Démarrage local | `README.md` |
| Contrat données | `docs/contrat-donnees.md` |
| Cours DE (optionnel) | `docs/COURS-A-Z.md` |
| Doc Airflow 3.1.1 Compose | https://airflow.apache.org/docs/apache-airflow/3.1.1/howto/docker-compose/index.html |
| AWS Free Tier | https://aws.amazon.com/free/ |
| MWAA pricing | console AWS / page pricing (à vérifier avant create) |

---

## 12. Message court à coller à l’équipe

> Le projet Data scrape 2 sites d’emplois, stocke en JSON + Postgres, et orchestre avec Airflow 3 en local (Docker).  
> **Votre job Cyber :** le porter sur AWS (VPC, S3, RDS, IAM, secrets, MWAA/ECS), gratuit/low-cost, sécurisé (rien de public, least privilege, logs, budget), et nous rendre un dossier architecture + preuves + runbook.  
> Commencez par faire tourner le local (`README`), puis Phase B du cahier.

---

*Document destiné à la collaboration Data ↔ Cybersécurité — projet pédagogique.*
