from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any


CAMEROON_CITIES = [
    "Douala",
    "Yaoundé",
    "Yaounde",
    "Bafoussam",
    "Garoua",
    "Maroua",
    "Buea",
    "Bamenda",
    "Kribi",
    "Ngaoundéré",
    "Ngaoundere",
    "Bertoua",
    "Ebolowa",
    "Limbe",
    "Edéa",
    "Edea",
]

CONTRACT_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("CDI", re.compile(r"\bCDI\b|contrat\s+à\s+durée\s+indéterminée", re.I)),
    ("CDD", re.compile(r"\bCDD\b|contrat\s+à\s+durée\s+déterminée", re.I)),
    ("STAGE", re.compile(r"\bstage\b|\bstagiaire\b|\binternship\b", re.I)),
    ("FREELANCE", re.compile(r"\bfree[\s-]?lance\b|\bconsultant\b|\bconsultance\b", re.I)),
    ("INTERIM", re.compile(r"\bintérim\b|\binterim\b|\btemporaire\b", re.I)),
]

JOB_TYPE_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("PART_TIME", re.compile(r"temps\s+partiel|part[\s-]?time", re.I)),
    ("INTERNSHIP", re.compile(r"\bstage\b|\bstagiaire\b|\binternship\b", re.I)),
    ("TEMPORARY", re.compile(r"temporaire|intérim|interim|vacation", re.I)),
    ("FREELANCE", re.compile(r"free[\s-]?lance|consultant|consultance", re.I)),
    ("FULL_TIME", re.compile(r"temps\s+complet|full[\s-]?time|\bCDI\b", re.I)),
]

LANGUAGE_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("Français", re.compile(r"fran[cç]ais|french", re.I)),
    ("Anglais", re.compile(r"anglais|english|fluent in english", re.I)),
    ("Allemand", re.compile(r"allemand|german", re.I)),
    ("Espagnol", re.compile(r"espagnol|spanish", re.I)),
]

DOC_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("CV", re.compile(r"\bCV\b|curriculum|resume", re.I)),
    ("COVER_LETTER", re.compile(r"lettre\s+de\s+motivation|cover\s+letter", re.I)),
    ("DIPLOMA", re.compile(r"dipl[oô]me|certificate|attestations?", re.I)),
    ("ID", re.compile(r"pi[eè]ce\s+d['’]?identit[eé]|passeport|cni\b", re.I)),
]


def _haystack(offer: dict[str, Any]) -> str:
    parts = [
        offer.get("title") or "",
        offer.get("description") or "",
        offer.get("contract_type") or "",
        offer.get("location") or "",
    ]
    return "\n".join(parts)


def map_contract_type(offer: dict[str, Any]) -> str:
    raw = (offer.get("contract_type") or "").strip().upper()
    aliases = {
        "CDI": "CDI",
        "CDD": "CDD",
        "STAGE": "STAGE",
        "STAGIAIRE": "STAGE",
        "INTERNSHIP": "STAGE",
        "FREELANCE": "FREELANCE",
        "CONSULTANCE": "FREELANCE",
        "CONSULTANT": "FREELANCE",
        "INTERIM": "INTERIM",
        "INTÉRIM": "INTERIM",
        "TEMPORAIRE": "INTERIM",
    }
    if raw in aliases:
        return aliases[raw]
    text = _haystack(offer)
    for value, pattern in CONTRACT_PATTERNS:
        if pattern.search(text):
            return value
    return "CDD"


def map_job_type(offer: dict[str, Any]) -> str:
    text = _haystack(offer)
    for value, pattern in JOB_TYPE_PATTERNS:
        if pattern.search(text):
            return value
    return "FULL_TIME"


def extract_cities(offer: dict[str, Any]) -> list[str]:
    text = _haystack(offer)
    found: list[str] = []
    seen: set[str] = set()
    for city in CAMEROON_CITIES:
        if re.search(rf"\b{re.escape(city)}\b", text, flags=re.IGNORECASE):
            normalized = "Yaoundé" if city.lower().startswith("yaound") else city
            normalized = "Ngaoundéré" if city.lower().startswith("ngaound") else normalized
            normalized = "Edéa" if city.lower() in {"edea", "édéa"} else normalized
            key = normalized.lower()
            if key not in seen:
                seen.add(key)
                found.append(normalized)
    location = (offer.get("location") or "").strip()
    if location and location.lower() not in {"tout-le-cameroun", "cameroun", "cameroon"}:
        # keep raw location if no city matched
        if not found:
            found.append(location)
    return found


def extract_languages(offer: dict[str, Any]) -> list[str]:
    text = _haystack(offer)
    langs: list[str] = []
    for name, pattern in LANGUAGE_PATTERNS:
        if pattern.search(text) and name not in langs:
            langs.append(name)
    return langs


def extract_required_documents(offer: dict[str, Any]) -> list[dict[str, str]]:
    text = _haystack(offer)
    docs: list[dict[str, str]] = []
    for doc_type, pattern in DOC_PATTERNS:
        if pattern.search(text):
            docs.append({"type": doc_type})
    if not docs:
        docs.append({"type": "CV"})
    return docs


def extract_salary(offer: dict[str, Any]) -> str | None:
    text = _haystack(offer)
    patterns = [
        r"salaire\s*:?\s*([^\n]+)",
        r"r[eé]mun[eé]ration\s*:?\s*([^\n]+)",
        r"salary\s*:?\s*([^\n]+)",
        r"(\d[\d\s]{2,}\s*(?:FCFA|XAF|€|EUR))",
    ]
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if match:
            value = match.group(1).strip()
            if value.lower() not in {"a negocier", "à négocier", "negociable", "negotiable"}:
                return value[:120]
            return value[:120]
    return None


def extract_post_number(offer: dict[str, Any]) -> int:
    text = _haystack(offer)
    match = re.search(
        r"(\d+)\s+(?:postes?|positions?|personnes?|profils?)\b",
        text,
        flags=re.IGNORECASE,
    )
    if match:
        return int(match.group(1))
    match = re.search(r"\b0?(\d)\s+poste", text, flags=re.IGNORECASE)
    if match:
        return int(match.group(1))
    return 1


def detect_urgent(offer: dict[str, Any]) -> bool:
    text = _haystack(offer)
    return bool(re.search(r"\burgent\b|\burgence\b|\bimmediat", text, flags=re.IGNORECASE))


def detect_featured(offer: dict[str, Any]) -> bool:
    text = _haystack(offer)
    return bool(re.search(r"\bpremium\b|\bfeatured\b|\bmise en avant\b", text, flags=re.IGNORECASE))


def guess_expiration_date(offer: dict[str, Any], default_days: int = 30) -> str:
    text = _haystack(offer)
    patterns = [
        r"date\s+limite[^0-9]{0,20}(\d{1,2}[/-]\d{1,2}[/-]\d{2,4})",
        r"deadline[^0-9]{0,20}(\d{1,2}[/-]\d{1,2}[/-]\d{2,4})",
        r"deadline[:\s]+([A-Za-z]+\s+\d{1,2}(?:st|nd|rd|th)?(?:\s*,?\s*\d{4})?)",
        r"avant\s+le\s+(\d{1,2}[/-]\d{1,2}[/-]\d{2,4})",
        r"(\d{4}-\d{2}-\d{2})",
    ]
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if not match:
            continue
        raw = match.group(1).strip()
        for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%Y-%m-%d", "%d/%m/%y", "%B %d %Y", "%B %dth %Y"):
            try:
                cleaned = re.sub(r"(st|nd|rd|th)", "", raw, flags=re.IGNORECASE)
                cleaned = re.sub(r",", "", cleaned)
                dt = datetime.strptime(cleaned, fmt).replace(tzinfo=timezone.utc)
                return dt.isoformat().replace("+00:00", "Z")
            except ValueError:
                continue

    published = offer.get("published_at")
    base = datetime.now(timezone.utc)
    if published:
        for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y"):
            try:
                base = datetime.strptime(published[:10], fmt).replace(tzinfo=timezone.utc)
                break
            except ValueError:
                continue
    return (base + timedelta(days=default_days)).isoformat().replace("+00:00", "Z")


def build_tags(offer: dict[str, Any]) -> list[dict[str, str]]:
    tags: list[dict[str, str]] = []
    source = offer.get("source")
    if source:
        tags.append({"name": str(source), "type": "source"})
    if offer.get("business_key"):
        tags.append({"name": str(offer["business_key"]), "type": "business_key"})
    if offer.get("company_name"):
        tags.append({"name": str(offer["company_name"]), "type": "company"})
    if offer.get("url"):
        tags.append({"name": str(offer["url"]), "type": "source_url"})
    return tags
