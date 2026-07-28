from __future__ import annotations

import logging
import re
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from scrapers.common.http import HttpClient
from scrapers.common.models import JobFile, JobOffer, ScrapeResult, utc_now_iso

logger = logging.getLogger(__name__)

SOURCE = "minajobs"
BASE_URL = "https://cameroun.minajobs.net"
LIST_PATH = "/offres-emplois-stages"
DETAIL_RE = re.compile(r"/emplois-stage-recrutement/(\d+)(?:/([^?#]*))?")
COMPANY_RE = re.compile(r"/stages-emplois-a/([^/]+)/(\d+)")


def _humanize_slug(slug: str | None) -> str | None:
    if not slug:
        return None
    return slug.replace("-", " ").strip().title()


def parse_listing_page(html: str, base_url: str = BASE_URL) -> list[JobOffer]:
    soup = BeautifulSoup(html, "lxml")
    offers: list[JobOffer] = []
    seen: set[str] = set()

    for anchor in soup.find_all("a", href=True):
        match = DETAIL_RE.search(anchor["href"])
        if not match:
            continue
        external_id = match.group(1)
        if external_id in seen:
            continue
        seen.add(external_id)

        url = urljoin(base_url, anchor["href"].split("?")[0])
        title = " ".join(anchor.get_text(" ", strip=True).split())
        if not title:
            title = (match.group(2) or f"offre-{external_id}").replace("-", " ").strip()

        company_name = None
        company_key = None
        container = anchor.find_parent(["div", "tr", "li", "td", "article"]) or anchor.parent
        if container:
            for company_anchor in container.find_all("a", href=True):
                company_match = COMPANY_RE.search(company_anchor["href"])
                if not company_match:
                    continue
                company_key = f"minajobs:co:{company_match.group(2)}"
                text = company_anchor.get_text(strip=True)
                company_name = text or _humanize_slug(company_match.group(1))
                break

        if not company_name and " at " in title.lower():
            company_name = title.split(" at ", 1)[-1].strip() or None

        offers.append(
            JobOffer(
                source=SOURCE,
                external_id=external_id,
                url=url,
                title=title,
                company_name=company_name,
                company_key=company_key,
                raw={"list_path": url},
            )
        )
    return offers


def enrich_offer_from_detail(offer: JobOffer, html: str, base_url: str = BASE_URL) -> JobOffer:
    soup = BeautifulSoup(html, "lxml")
    content = soup.select_one(".content") or soup.body
    text = content.get_text("\n", strip=True) if content else ""

    h1 = soup.find("h1")
    if h1 and h1.get_text(strip=True):
        offer.title = h1.get_text(strip=True)

    def grab(*labels: str) -> str | None:
        alt = "|".join(labels)
        pattern = rf"(?:{alt})\s*:?\s*(.+)"
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if not match:
            return None
        value = match.group(1).strip().split("\n", 1)[0].strip()
        return value or None

    offer.location = (
        grab("Localisation", r"Lieu d'affectation", "Lieu du travail", "Ville")
        or offer.location
    )
    offer.contract_type = grab("Type de contrat", "Catégorie") or offer.contract_type
    offer.published_at = grab("Date de publication") or offer.published_at

    for company_anchor in soup.find_all("a", href=True):
        company_match = COMPANY_RE.search(company_anchor["href"])
        if not company_match:
            continue
        offer.company_key = f"minajobs:co:{company_match.group(2)}"
        text_name = company_anchor.get_text(strip=True)
        offer.company_name = text_name or _humanize_slug(company_match.group(1))
        break

    # Description: take main textual block, capped for JSON size
    description = None
    for heading in soup.find_all(["h2", "h3"]):
        if "description" in heading.get_text(strip=True).lower():
            parts: list[str] = []
            for sibling in heading.find_all_next(["p", "li", "h2", "h3"]):
                if sibling.name in {"h2", "h3"} and sibling is not heading:
                    if "description" not in sibling.get_text(strip=True).lower():
                        break
                parts.append(sibling.get_text(" ", strip=True))
                if sum(len(p) for p in parts) > 4000:
                    break
            description = "\n".join(p for p in parts if p)
            break
    if not description and content:
        description = content.get_text("\n", strip=True)[:4000]
    offer.description = description

    files: list[JobFile] = []
    for anchor in soup.find_all("a", href=True):
        href = urljoin(base_url, anchor["href"])
        lower = href.lower()
        if any(lower.endswith(ext) for ext in (".pdf", ".doc", ".docx", ".zip", ".xls", ".xlsx")):
            name = anchor.get_text(strip=True) or href.rsplit("/", 1)[-1]
            files.append(JobFile(filename=name, url=href))
        elif any(host in lower for host in ("drive.google.com", "docs.google.com", "dropbox.com")):
            name = anchor.get_text(strip=True) or "piece-jointe"
            files.append(JobFile(filename=name, url=href, content_type="external"))
    offer.files = files
    offer.raw["detail_fetched"] = True
    return offer


def scrape_minajobs(
    client: HttpClient | None = None,
    *,
    logical_date: str,
    max_pages: int = 3,
    max_offers: int | None = 50,
    with_details: bool = True,
) -> ScrapeResult:
    client = client or HttpClient()
    collected: list[JobOffer] = []
    seen_ids: set[str] = set()

    for page in range(max_pages):
        if page == 0:
            url = f"{BASE_URL}{LIST_PATH}"
        else:
            url = f"{BASE_URL}{LIST_PATH}?p={page + 1}"
        logger.info("MinaJobs list page %s: %s", page + 1, url)
        html = client.get_text(url)
        page_offers = parse_listing_page(html)
        if not page_offers:
            logger.warning("MinaJobs: no offers on page %s", page + 1)
            break

        for offer in page_offers:
            if offer.external_id in seen_ids:
                continue
            seen_ids.add(offer.external_id)
            collected.append(offer)
            if max_offers is not None and len(collected) >= max_offers:
                break
        if max_offers is not None and len(collected) >= max_offers:
            break

    if with_details:
        for index, offer in enumerate(collected, start=1):
            logger.info("MinaJobs detail %s/%s id=%s", index, len(collected), offer.external_id)
            try:
                detail_html = client.get_text(offer.url)
                enrich_offer_from_detail(offer, detail_html)
            except Exception:  # noqa: BLE001 - keep batch resilient
                logger.exception("Failed detail for %s", offer.url)

    return ScrapeResult(
        source=SOURCE,
        scraped_at=utc_now_iso(),
        logical_date=logical_date,
        offers=collected,
    )
