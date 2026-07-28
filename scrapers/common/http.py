"""
HTTP client partagé.

À comprendre :
- delay_seconds = politesse (ne pas bombarder les sites)
- Retry sur 429/5xx = résilience réseau
- User-Agent clair = bonne pratique
"""

from __future__ import annotations

import logging
import time
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

DEFAULT_HEADERS = {
    "User-Agent": (
        "ProjetScrappingBot/0.1 (+local research; contact: local-dev) "
        "Mozilla/5.0 (compatible; job-offers-etl)"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json,*/*;q=0.8",
    "Accept-Language": "fr-FR,fr;q=0.9,en;q=0.8",
}


class HttpClient:
    """HTTP client with retries, timeout and polite delay between requests."""

    def __init__(
        self,
        delay_seconds: float = 1.2,
        timeout: float = 30.0,
        max_retries: int = 3,
    ) -> None:
        self.delay_seconds = delay_seconds
        self.timeout = timeout
        self._last_request_at = 0.0
        self.session = requests.Session()
        self.session.headers.update(DEFAULT_HEADERS)
        retry = Retry(
            total=max_retries,
            backoff_factor=1.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET", "HEAD"),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

    def _throttle(self) -> None:
        elapsed = time.monotonic() - self._last_request_at
        wait = self.delay_seconds - elapsed
        if wait > 0:
            time.sleep(wait)

    def get(self, url: str, **kwargs: Any) -> requests.Response:
        self._throttle()
        logger.debug("GET %s", url)
        response = self.session.get(url, timeout=self.timeout, **kwargs)
        self._last_request_at = time.monotonic()
        response.raise_for_status()
        return response

    def get_text(self, url: str, **kwargs: Any) -> str:
        return self.get(url, **kwargs).text

    def get_json(self, url: str, **kwargs: Any) -> Any:
        return self.get(url, **kwargs).json()
