from __future__ import annotations

from scrapers.formatters.base import OfferFormatter
from scrapers.formatters.partner_api import PartnerApiFormatter

FORMATTERS: dict[str, OfferFormatter] = {
    PartnerApiFormatter.name: PartnerApiFormatter(),
}


def get_formatter(name: str) -> OfferFormatter:
    key = name.strip().lower()
    if key not in FORMATTERS:
        known = ", ".join(sorted(FORMATTERS))
        raise ValueError(f"Unknown format '{name}'. Available: {known}")
    return FORMATTERS[key]


def list_formats() -> list[str]:
    return sorted(FORMATTERS)
