from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

from scrapers.cameroundesk import scrape_cameroundesk
from scrapers.common.http import HttpClient
from scrapers.common.io import output_path, write_json
from scrapers.formatters import get_formatter, list_formats
from scrapers.minajobs import scrape_minajobs

SOURCES = ("minajobs", "cameroundesk", "all")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Scrape job offers from MinaJobs and Cameroon Desk.",
    )
    parser.add_argument(
        "--source",
        choices=SOURCES,
        default="all",
        help="Source to scrape (default: all)",
    )
    parser.add_argument(
        "--logical-date",
        default=date.today().isoformat(),
        help="Logical date YYYY-MM-DD (default: today)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("data/raw"),
        help="Output directory for raw JSON (default: data/raw)",
    )
    parser.add_argument(
        "--format",
        choices=["raw", *list_formats(), "all"],
        default="raw",
        help="Also emit a formatted payload for an external API (default: raw only)",
    )
    parser.add_argument(
        "--formatted-out",
        type=Path,
        default=Path("data/formatted"),
        help="Output directory for formatted JSON (default: data/formatted)",
    )
    parser.add_argument("--max-pages", type=int, default=2, help="Max list/feed pages")
    parser.add_argument(
        "--max-offers",
        type=int,
        default=30,
        help="Max offers per source (use 0 for unlimited)",
    )
    parser.add_argument(
        "--with-details",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Fetch MinaJobs detail pages (default: true)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=1.2,
        help="Delay between HTTP requests in seconds",
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    return parser


def _write_formats(
    *,
    raw_payload: dict,
    source: str,
    logical_date: str,
    format_choice: str,
    formatted_out: Path,
) -> None:
    if format_choice == "raw":
        return
    names = list_formats() if format_choice == "all" else [format_choice]
    for name in names:
        formatter = get_formatter(name)
        formatted = formatter.format_batch(
            raw_payload.get("offers") or [],
            source=source,
            meta={
                "source": source,
                "logical_date": logical_date,
                "scraped_at": raw_payload.get("scraped_at"),
            },
        )
        path = formatted_out / name / f"source={source}" / f"dt={logical_date}" / "jobs.json"
        write_json(path, formatted)
        logging.info("Formatted [%s] %s offers -> %s", name, formatted["count"], path)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    max_offers = None if args.max_offers == 0 else args.max_offers
    client = HttpClient(delay_seconds=args.delay)
    sources = ("minajobs", "cameroundesk") if args.source == "all" else (args.source,)

    total = 0
    for source in sources:
        if source == "minajobs":
            result = scrape_minajobs(
                client,
                logical_date=args.logical_date,
                max_pages=args.max_pages,
                max_offers=max_offers,
                with_details=args.with_details,
            )
        else:
            result = scrape_cameroundesk(
                client,
                logical_date=args.logical_date,
                max_pages=args.max_pages,
                max_offers=max_offers,
            )

        raw_payload = result.to_dict()
        path = output_path(args.out, result.source, args.logical_date)
        write_json(path, raw_payload)
        count = len(result.offers)
        total += count
        logging.info("Wrote %s offers -> %s", count, path)

        _write_formats(
            raw_payload=raw_payload,
            source=result.source,
            logical_date=args.logical_date,
            format_choice=args.format,
            formatted_out=args.formatted_out,
        )

    if total == 0:
        logging.error("No offers scraped — failing the run")
        return 1
    logging.info("Done. Total offers: %s", total)
    return 0


if __name__ == "__main__":
    sys.exit(main())
