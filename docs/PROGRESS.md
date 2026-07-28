# Progression bootcamp

> Mets à jour ce fichier **chaque jour**. C’est ton carnet de bord.

- [ ] Bootcamp démarré — date : ________
- [ ] Objectif personnel (1 phrase) :

---

## Jour 1 — Concepts

- [ ] Lab 1.1 Pitch
- [ ] Lab 1.2 Tracer une offre
- [ ] Lab 1.3 Cinq business_key
- [ ] Lab 1.4 Dessin architecture
- [ ] Lab 1.5 Flashcards
- [ ] Checkpoint J1 OK

**Mes business_key :**

```text
(minajob)
1.
2.
3.
(cameroundesk)
4.
5.
```

**Définitions (1 phrase) :**

| Concept | Ma définition |
| --- | --- |
| ELT | |
| Data lake | |
| Upsert | |
| DAG | |
| ECS | |
| S3 | |
| RDS | |
| IAM | |

**Questions encore floues :**

1.
2.
3.

---

## Jour 2 — Structure + Postgres

- [ ] Arborescence créée
- [ ] `docs/contrat-donnees.md`
- [ ] Sample JSON
- [ ] Postgres up
- [ ] Table `raw.job_offers_current` + 2 lignes
- [ ] Checkpoint J2 OK

**Notes :**

---

## Jour 3 — Scrapers MVP

- [ ] http.py
- [ ] minajob ≥ 5 offres JSON
- [ ] keys.py
- [ ] cameroundesk MVP
- [ ] Checkpoint J3 OK

**Counts :** minajob=___ cameroundesk=___

---

## Jour 4 — Anti-doublons

- [ ] payload_hash
- [ ] Upsert SQL
- [ ] Loader Python
- [ ] Preuve : 2e load = 0 doublon
- [ ] Checkpoint J4 OK

```text
avant:
après 2e load:
après update titre:
```

---

## Jour 5 — Companies / fichiers / métriques

- [ ] companies upsert
- [ ] fichiers OU documenté N/A
- [ ] pipeline_run_metrics
- [ ] `run_local_once.sh`
- [ ] Checkpoint J5 OK

---

## Jour 6 — dbt

- [ ] dbt debug OK
- [ ] staging
- [ ] marts + tests verts
- [ ] 1 requête métier
- [ ] Checkpoint J6 OK

**Requête :**

```sql

```

---

## Jour 7 — Airflow local

- [ ] UI Airflow
- [ ] DAG daily
- [ ] Trigger success
- [ ] Échec volontaire puis fix
- [ ] fail si 0 offre
- [ ] Checkpoint J7 OK

---

## Jour 8 — Docker

- [ ] Dockerfile.scraper
- [ ] Run container OK
- [ ] Checkpoint J8 OK

---

## Jour 9 — AWS fondations

- [ ] MFA + budget alert
- [ ] Bucket S3 + upload
- [ ] VPC papier
- [ ] Checkpoint J9 OK

**Région AWS :** ________  
**Bucket :** ________

---

## Jour 10 — RDS + ECS

- [ ] RDS + schemas
- [ ] Image dans ECR
- [ ] Task ECS → fichier dans S3
- [ ] Checkpoint J10 OK

---

## Jour 11 — Orchestration cloud + alertes

- [ ] Choix A (Airflow→ECS) ou B (MWAA) : ___
- [ ] DAG cloud extract
- [ ] Mail / alerte sur échec (preuve)
- [ ] Checkpoint J11 OK

---

## Jour 12 — Démo

- [ ] Report / graphe
- [ ] RUNBOOK.md
- [ ] Démo 5 min préparée
- [ ] Checklist cours §12
- [ ] BOOTCAMP TERMINÉ 🎉

**Preuve anti-doublons finale :**

**Lien / notes démo :**
