from __future__ import annotations

from typing import Any

from scrapers.formatters.mappings import (
    build_tags,
    detect_featured,
    detect_urgent,
    extract_cities,
    extract_languages,
    extract_post_number,
    extract_required_documents,
    extract_salary,
    guess_expiration_date,
    map_contract_type,
    map_job_type,
)


class PartnerApiFormatter:
    """
    Format attendu par le système partenaire (DTO offre d'emploi).

    Schéma cible :
      title, description, workCountryLocation, workCities, contractType,
      status, jobType, salary, expirationDate, isFeatured, isUrgent,
      requiredLanguages, postNumber, tagDto, requiredDocuments
    """

    name = "partner_api"

    def __init__(
        self,
        *,
        default_country: str = "Cameroun",
        default_status: str = "PENDING",
    ) -> None:
        self.default_country = default_country
        self.default_status = default_status

    def format_offer(self, offer: dict[str, Any], *, source: str | None = None) -> dict[str, Any]:
        enriched = dict(offer)
        if source and not enriched.get("source"):
            enriched["source"] = source

        cities = extract_cities(enriched)
        salary = extract_salary(enriched)

        return {
            "title": (enriched.get("title") or "").strip() or "Offre sans titre",
            "description": (enriched.get("description") or "").strip(),
            "workCountryLocation": self.default_country,
            "workCities": cities,
            "contractType": map_contract_type(enriched),
            "status": self.default_status,
            "jobType": map_job_type(enriched),
            "salary": salary or "À négocier",
            "expirationDate": guess_expiration_date(enriched),
            "isFeatured": detect_featured(enriched),
            "isUrgent": detect_urgent(enriched),
            "requiredLanguages": extract_languages(enriched),
            "postNumber": extract_post_number(enriched),
            "tagDto": build_tags(enriched),
            "requiredDocuments": extract_required_documents(enriched),
        }

    def format_batch(
        self,
        offers: list[dict[str, Any]],
        *,
        source: str | None = None,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        payload = {
            "format": self.name,
            "count": len(offers),
            "offers": [self.format_offer(o, source=source) for o in offers],
        }
        if meta:
            payload["meta"] = meta
        return payload
