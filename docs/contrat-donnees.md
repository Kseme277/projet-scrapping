# Contrat de données — sortie scrapers

Chaque run écrit :

```text
data/raw/source=<source>/dt=<YYYY-MM-DD>/jobs.json
```

## Sources

| source id | Site réel |
| --- | --- |
| `minajobs` | https://cameroun.minajobs.net (MinaJobs — `minajob.net` est hors service) |
| `cameroundesk` | https://www.cameroondesks.com (label `jobs`, feed Blogger JSON) |

## Schéma `jobs.json`

```json
{
  "source": "minajobs",
  "scraped_at": "2026-07-28T10:00:00+00:00",
  "logical_date": "2026-07-28",
  "offers": [
    {
      "external_id": "43550",
      "business_key": "minajobs:43550",
      "url": "https://cameroun.minajobs.net/emplois-stage-recrutement/43550/...",
      "title": "...",
      "company_name": "...",
      "company_key": "minajobs:co:1012",
      "location": "...",
      "contract_type": "...",
      "published_at": "28/07/2026",
      "description": "...",
      "files": [{"filename": "...", "url": "..."}],
      "payload_hash": "...",
      "raw": {}
    }
  ]
}
```

`business_key` = `source:external_id` (base anti-doublons).

## Formats de sortie (système partenaire)

Le scrape produit d’abord le **contrat interne** ci-dessus, puis peut le **mapper** vers le DTO de ton API :

```bash
# Scrape + format partenaire en une commande
python -m scrapers --source cameroundesk --max-offers 5 --format partner_api

# Ou reformater un JSON déjà scrapé (sans re-scraper)
python -m scrapers.format_cli \
  --input data/raw/source=cameroundesk/dt=2026-07-28/jobs.json \
  --format partner_api
```

Sortie formatée :

```text
data/formatted/partner_api/source=<source>/dt=<YYYY-MM-DD>/jobs.json
```

### Schéma `partner_api` (exemple)

```json
{
  "title": "string",
  "description": "string",
  "workCountryLocation": "Cameroun",
  "workCities": ["Douala"],
  "contractType": "CDI",
  "status": "PENDING",
  "jobType": "FULL_TIME",
  "salary": "À négocier",
  "expirationDate": "2026-08-27T00:00:00Z",
  "isFeatured": false,
  "isUrgent": false,
  "requiredLanguages": ["Français", "Anglais"],
  "postNumber": 1,
  "tagDto": [
    {"name": "cameroundesk", "type": "source"},
    {"name": "cameroundesk:123", "type": "business_key"}
  ],
  "requiredDocuments": [{"type": "CV"}]
}
```

Pour ajouter un autre système client : créer un fichier dans `scrapers/formatters/` et l’enregistrer dans `FORMATTERS`.
