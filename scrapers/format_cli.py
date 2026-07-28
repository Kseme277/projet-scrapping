from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

from scrapers.common.io import write_json
from scrapers.formatters import get_formatter, list_formats


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Reformat scraped jobs.json into an external API schema.",
    )
    parser.add_argument(
        "--input",
        "-i",
        type=Path,
        required=True,
        help="Path to scraped jobs.json",
    )
    parser.add_argument(
        "--format",
        "-f",
        default="partner_api",
        choices=list_formats(),
        help="Target format (default: partner_api)",
    )
    parser.add_argument(
        "--out",
        "-o",
        type=Path,
        default=None,
        help="Output JSON path (default: data/formatted/<format>/...)",
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    return parser


def default_out_path(input_path: Path, format_name: str) -> Path:
    # data/raw/source=x/dt=y/jobs.json -> data/formatted/partner_api/source=x/dt=y/jobs.json
    parts = list(input_path.parts)
    if "raw" in parts:
        idx = parts.index("raw")
        parts[idx] = "formatted"
        parts.insert(idx + 1, format_name)
        return Path(*parts)
    return input_path.with_name(f"{input_path.stem}.{format_name}.json")


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    raw = json.loads(args.input.read_text(encoding="utf-8"))
    offers = raw.get("offers") or []
    source = raw.get("source")
    formatter = get_formatter(args.format)
    payload = formatter.format_batch(
        offers,
        source=source,
        meta={
            "source": source,
            "logical_date": raw.get("logical_date"),
            "scraped_at": raw.get("scraped_at"),
            "input": str(args.input),
        },
    )
    out = args.out or default_out_path(args.input, args.format)
    write_json(out, payload)
    logging.info("Formatted %s offers [%s] -> %s", len(offers), args.format, out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
