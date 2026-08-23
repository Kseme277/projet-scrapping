# Sécurité & conformité — projet pédagogique

Ce document couvre les points sécurité du côté **Data Engineering** de ce repo.
Le plan complet infra/cloud (VPC, IAM, RDS, MWAA, secrets AWS...) est piloté par
l'équipe Cybersécurité : voir [`docs/CAHIER-CHARGES-CYBER.md`](docs/CAHIER-CHARGES-CYBER.md).

## Finalité

Projet **pédagogique** (Data Engineering). Les données collectées sont des
offres d'emploi **publiques** publiées par des sites tiers (MinaJobs, Cameroon
Desk). Aucune donnée personnelle (email, téléphone) n'est extraite ni stockée
volontairement ; si un champ scrapé venait à en contenir, il doit être exclu du
payload avant chargement.

## Rétention des données

- `data/raw/` (JSON brut, local) et son équivalent S3 en cloud : rétention
  recommandée **90 jours**, purge/archivage au-delà (lifecycle S3 en cloud —
  voir §5.3 du cahier cyber).
- `raw.job_offers_current` (Postgres) : table d'état courant, pas d'historique
  infini — une ligne par `business_key`, remplacée à chaque nouveau scrape.

## Secrets

- Aucun secret n'est commité : `.env` est ignoré par Git (`.gitignore`), seul
  `.env.example` (valeurs de démo non sensibles) est versionné.
- Les identifiants par défaut (`airflow`/`airflow`, `jobs`/`jobs`) sont des
  **identifiants de démo locale uniquement** — à changer avant tout usage hors
  poste de dev, et à ne jamais réutiliser en cloud (Secrets Manager / SSM en
  prod, voir §5.4 du cahier cyber).
- CI : `gitleaks` scanne le repo à chaque push/PR ([.github/workflows/security.yml](.github/workflows/security.yml)).

## Conteneurs

- Aucun service ne tourne en `privileged: true`.
- L'image `docker/Dockerfile.scraper` s'exécute sous un utilisateur non-root
  (`scraper`, uid 1000) plutôt qu'en root.
- L'image `docker/Dockerfile.airflow` repasse en `USER airflow` après
  installation des dépendances système (root utilisé uniquement pour `apt-get`).
- CI : `Trivy` scanne les deux images pour vulnérabilités connues (CRITICAL/HIGH),
  en mode rapport pour l'instant (voir commentaire dans le workflow pour le
  passer en bloquant).

## Surface d'attaque scraping

- Domaines cibles fixes et documentés : `cameroun.minajobs.net`,
  `www.cameroondesks.com` (pas d'URL paramétrable par un appelant externe —
  pas de risque SSRF direct dans le code actuel).
- `HttpClient` (`scrapers/common/http.py`) déclare un User-Agent identifiable
  et applique un délai + des retries polis entre requêtes.

## Ce qui reste hors scope ici

VPC, IAM, RDS, MWAA, CloudTrail, budget AWS : voir la Phase B/C/D du
[cahier des charges cyber](docs/CAHIER-CHARGES-CYBER.md).
