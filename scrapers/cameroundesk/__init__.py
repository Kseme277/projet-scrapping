from __future__ import annotations

import logging
import re
from html import unescape
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from scrapers.common.http import HttpClient
from scrapers.common.models import JobFile, JobOffer, ScrapeResult, utc_now_iso

logger = logging.getLogger(__name__)

SOURCE = "cameroundesk"
FEED_URL = "https://www.cameroondesks.com/feeds/posts/default/-/jobs"
BASE_URL = "https://www.cameroondesks.com/"


def _text(value: dict | None) -> str | None:
    if not value:
        return None
    raw = value.get("$t")
    return unescape(raw).strip() if raw else None


def _post_id(entry_id: str) -> str:
    # tag:blogger.com,1999:blog-xxx.post-1986734567665393945
    match = re.search(r"post-(\d+)", entry_id)
    return match.group(1) if match else entry_id


def _alternate_link(entry: dict) -> str | None:
    for link in entry.get("link", []):
        if link.get("rel") == "alternate" and link.get("type") == "text/html":
            return link.get("href")
    return None


def _guess_location(title: str, body: str) -> str | None:
    cities = [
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
        "Bertoua",
        "Ebolowa",
    ]
    haystack = f"{title}\n{body}"
    for city in cities:
        if re.search(rf"\b{re.escape(city)}\b", haystack, flags=re.IGNORECASE):
            return city
    match = re.search(r"Lieu(?: de travail)?\s*:\s*([^\n<]+)", haystack, flags=re.IGNORECASE)
    if match:
        return match.group(1).strip()
    return None


def _guess_company(title: str, body: str) -> str | None:
    patterns = [
        r"Recrutement\s+(.+?)\s+(?:juillet|août|septembre|octobre|novembre|décembre|janvier|février|mars|avril|mai|juin|\d{4})",
        r"Offres? d['’]emploi\s+(.+?)\s+(?:juillet|août|septembre|octobre|novembre|décembre|janvier|février|mars|avril|mai|juin|\d{4})",
        r"Entreprise\s*:\s*([^\n]+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, title, flags=re.IGNORECASE)
        if match:
            return match.group(1).strip(" :-")
    match = re.search(r"Entreprise\s*:\s*([^\n]+)", body, flags=re.IGNORECASE)
    if match:
        return match.group(1).strip()
    return None


def parse_feed_entry(entry: dict) -> JobOffer:
    external_id = _post_id(entry["id"]["$t"])
    title = _text(entry.get("title")) or f"offre-{external_id}"
    url = _alternate_link(entry) or urljoin(BASE_URL, f"p/{external_id}")
    html = _text(entry.get("content")) or ""
    soup = BeautifulSoup(html, "lxml")
    body_text = soup.get_text("\n", strip=True)

    files: list[JobFile] = []
    for anchor in soup.find_all("a", href=True):
        href = anchor["href"]
        lower = href.lower()
        if any(lower.endswith(ext) for ext in (".pdf", ".doc", ".docx", ".zip", ".xls", ".xlsx")):
            files.append(
                JobFile(
                    filename=anchor.get_text(strip=True) or href.rsplit("/", 1)[-1],
                    url=href,
                )
            )
        elif any(host in lower for host in ("drive.google.com", "docs.google.com", "dropbox.com")):
            files.append(
                JobFile(
                    filename=anchor.get_text(strip=True) or "piece-jointe",
                    url=href,
                    content_type="external",
                )
            )

    published = _text(entry.get("published"))
    categories = [c.get("term") for c in entry.get("category", []) if c.get("term")]

    return JobOffer(
        source=SOURCE,
        external_id=external_id,
        url=url,
        title=title,
        company_name=_guess_company(title, body_text),
        company_key=None,
        location=_guess_location(title, body_text),
        contract_type="stage" if any("stage" in (c or "").lower() for c in categories) else None,
        published_at=published[:10] if published else None,
        description=body_text[:5000] if body_text else None,
        files=files,
        raw={
            "categories": categories,
            "updated": _text(entry.get("updated")),
        },
    )


def scrape_cameroundesk(
    client: HttpClient | None = None,
    *,
    logical_date: str,
    max_pages: int = 3,
    page_size: int = 25,
    max_offers: int | None = 50,
) -> ScrapeResult:
    client = client or HttpClient(delay_seconds=0.8)
    offers: list[JobOffer] = []
    start_index = 1

    for page in range(max_pages):
        url = (
            f"{FEED_URL}?alt=json&max-results={page_size}&start-index={start_index}"
        )
        logger.info("Cameroon Desk feed page %s: %s", page + 1, url)
        payload = client.get_json(url)
        entries = payload.get("feed", {}).get("entry") or []
        if not entries:
            break
        for entry in entries:
            offers.append(parse_feed_entry(entry))
            if max_offers is not None and len(offers) >= max_offers:
                break
        if max_offers is not None and len(offers) >= max_offers:
            break
        start_index += page_size

    return ScrapeResult(
        source=SOURCE,
        scraped_at=utc_now_iso(),
        logical_date=logical_date,
        offers=offers[: max_offers] if max_offers is not None else offers,
    )
