"""
Loader — charge les offres scrapées (JSON) dans Postgres.

Pourquoi ce fichier existe ?
- Le scraper écrit des fichiers (Extract).
- Postgres stocke les lignes (Load).
- Metabase / Looker lisent Postgres (Report).
- ON CONFLICT (business_key) = anti-doublons (idempotence).

Usage :
  python -m loaders.load_jobs --input data/raw/source=cameroundesk/dt=2026-07-28/jobs.json
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path

import psycopg2
from psycopg2.extras import Json

logger = logging.getLogger(__name__)

UPSERT_SQL = """
INSERT INTO raw.job_offers_current (
    business_key, source, external_id, title, url, company_name, company_key,
    location, contract_type, published_at, description, payload, payload_hash,
    scraped_at, updated_at
) VALUES (
    %(business_key)s, %(source)s, %(external_id)s, %(title)s, %(url)s,
    %(company_name)s, %(company_key)s, %(location)s, %(contract_type)s,
    %(published_at)s, %(description)s, %(payload)s, %(payload_hash)s,
    %(scraped_at)s, now()
)
ON CONFLICT (business_key) DO UPDATE SET
    title = EXCLUDED.title,
    url = EXCLUDED.url,
    company_name = EXCLUDED.company_name,
    company_key = EXCLUDED.company_key,
    location = EXCLUDED.location,
    contract_type = EXCLUDED.contract_type,
    published_at = EXCLUDED.published_at,
    description = EXCLUDED.description,
    payload = EXCLUDED.payload,
    payload_hash = EXCLUDED.payload_hash,
    scraped_at = EXCLUDED.scraped_at,
    updated_at = now()
WHERE raw.job_offers_current.payload_hash IS DISTINCT FROM EXCLUDED.payload_hash;
"""


def db_connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        dbname=os.getenv("POSTGRES_DB", "jobs"),
        user=os.getenv("POSTGRES_USER", "jobs"),
        password=os.getenv("POSTGRES_PASSWORD", "jobs"),
    )


def load_jobs_file(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    source = data.get("source") or "unknown"
    scraped_at = data.get("scraped_at")
    offers = data.get("offers") or []

    inserted = 0
    updated = 0
    unchanged = 0

    with db_connect() as conn:
        with conn.cursor() as cur:
            for offer in offers:
                row = {
                    "business_key": offer["business_key"],
                    "source": source,
                    "external_id": offer.get("external_id"),
                    "title": offer.get("title"),
                    "url": offer.get("url"),
                    "company_name": offer.get("company_name"),
                    "company_key": offer.get("company_key"),
                    "location": offer.get("location"),
                    "contract_type": offer.get("contract_type"),
                    "published_at": offer.get("published_at"),
                    "description": offer.get("description"),
                    "payload": Json(offer),
                    "payload_hash": offer.get("payload_hash"),
                    "scraped_at": scraped_at,
                }
                cur.execute(UPSERT_SQL, row)
                # rowcount: 1 insert or update, 0 if WHERE skipped (unchanged hash)
                if cur.rowcount == 1:
                    # cannot distinguish insert vs update easily without RETURNING xmax;
                    # count as "written"
                    inserted += 1
                else:
                    unchanged += 1
        conn.commit()

    summary = {
        "file": str(path),
        "source": source,
        "offers": len(offers),
        "written": inserted,
        "unchanged": unchanged,
    }
    logger.info("Load summary: %s", summary)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load scraped jobs.json into Postgres")
    parser.add_argument("--input", "-i", type=Path, required=True, help="Path to jobs.json")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    load_jobs_file(args.input)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
