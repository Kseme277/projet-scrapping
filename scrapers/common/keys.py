from __future__ import annotations

import hashlib
import json
import re
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

TRACKING_PARAMS = {
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_term",
    "utm_content",
    "fbclid",
    "gclid",
}


def canonicalize_url(url: str) -> str:
    parts = urlsplit(url.strip())
    query = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if k.lower() not in TRACKING_PARAMS
    ]
    path = parts.path.rstrip("/") or "/"
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), path, urlencode(query), ""))


def make_business_key(
    source: str,
    external_id: str | None = None,
    url: str | None = None,
) -> str:
    source = source.strip().lower()
    if external_id:
        clean = re.sub(r"\s+", "", str(external_id).strip())
        return f"{source}:{clean}"
    if not url:
        raise ValueError("external_id or url is required to build a business_key")
    digest = hashlib.sha256(canonicalize_url(url).encode("utf-8")).hexdigest()[:24]
    return f"{source}:{digest}"


def payload_hash(payload: dict[str, Any]) -> str:
    """Stable hash of meaningful offer fields (for upsert / change detection)."""
    interesting = {
        "title": payload.get("title"),
        "company_name": payload.get("company_name"),
        "location": payload.get("location"),
        "contract_type": payload.get("contract_type"),
        "description": payload.get("description"),
        "url": canonicalize_url(payload["url"]) if payload.get("url") else None,
        "published_at": payload.get("published_at"),
    }
    raw = json.dumps(interesting, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()
