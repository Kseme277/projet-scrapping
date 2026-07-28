from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any

from .keys import make_business_key, payload_hash


@dataclass
class JobFile:
    filename: str
    url: str
    content_type: str | None = None


@dataclass
class JobOffer:
    source: str
    external_id: str
    url: str
    title: str
    company_name: str | None = None
    company_key: str | None = None
    location: str | None = None
    contract_type: str | None = None
    published_at: str | None = None
    description: str | None = None
    files: list[JobFile] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def business_key(self) -> str:
        return make_business_key(self.source, external_id=self.external_id, url=self.url)


@dataclass
class ScrapeResult:
    source: str
    scraped_at: str
    logical_date: str
    offers: list[JobOffer]

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "scraped_at": self.scraped_at,
            "logical_date": self.logical_date,
            "offers": [offer_to_dict(o) for o in self.offers],
        }


def offer_to_dict(offer: JobOffer) -> dict[str, Any]:
    data = {
        "external_id": offer.external_id,
        "business_key": offer.business_key,
        "url": offer.url,
        "title": offer.title,
        "company_name": offer.company_name,
        "company_key": offer.company_key,
        "location": offer.location,
        "contract_type": offer.contract_type,
        "published_at": offer.published_at,
        "description": offer.description,
        "files": [asdict(f) for f in offer.files],
        "raw": offer.raw,
    }
    data["payload_hash"] = payload_hash(data)
    return data


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()
