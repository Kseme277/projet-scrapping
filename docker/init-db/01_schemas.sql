-- =============================================================================
-- Init Postgres (exécuté UNE fois à la création du volume)
-- =============================================================================
-- raw          = données brutes / état courant des offres
-- staging      = (plus tard) couches dbt nettoyées
-- intermediate = (plus tard) jointures dbt
-- marts        = (plus tard) tables finales pour Metabase / Looker
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;

-- Une ligne = une offre unique (clé métier = anti-doublons)
CREATE TABLE IF NOT EXISTS raw.job_offers_current (
    business_key   TEXT PRIMARY KEY,
    source         TEXT NOT NULL,
    external_id    TEXT,
    title          TEXT,
    url            TEXT,
    company_name   TEXT,
    company_key    TEXT,
    location       TEXT,
    contract_type  TEXT,
    published_at   TEXT,
    description    TEXT,
    payload        JSONB,
    payload_hash   TEXT,
    scraped_at     TIMESTAMPTZ,
    updated_at     TIMESTAMPTZ DEFAULT now()
);

-- Métriques de runs (supervision métier)
CREATE TABLE IF NOT EXISTS marts.pipeline_run_metrics (
    id               BIGSERIAL PRIMARY KEY,
    run_id           TEXT,
    logical_date     DATE,
    source           TEXT,
    offers_scraped   INTEGER,
    offers_inserted  INTEGER DEFAULT 0,
    offers_updated   INTEGER DEFAULT 0,
    duration_s       NUMERIC,
    created_at       TIMESTAMPTZ DEFAULT now()
);
