from __future__ import annotations

from typing import Any, Protocol


class OfferFormatter(Protocol):
    """Transform an internal scraped offer into an external API payload."""

    name: str

    def format_offer(self, offer: dict[str, Any], *, source: str | None = None) -> dict[str, Any]:
        ...

    def format_batch(
        self,
        offers: list[dict[str, Any]],
        *,
        source: str | None = None,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        ...
