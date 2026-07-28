from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

from scrapers.cameroundesk import scrape_cameroundesk
from scrapers.common.http import HttpClient
from scrapers.common.io import output_path, write_json
from scrapers.formatters import get_formatter
from scrapers.minajobs import scrape_minajobs

logger = logging.getLogger(__name__)


def _maybe_upload_s3(local_path: Path, s3_key: str) -> str | None:
    bucket = os.getenv("JOBS_S3_BUCKET", "").strip()
    if not bucket:
        logger.info("JOBS_S3_BUCKET not set — skip S3 upload")
        return None
    try:
        import boto3
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError("boto3 is required when JOBS_S3_BUCKET is set") from exc

    client = boto3.client("s3", region_name=os.getenv("AWS_DEFAULT_REGION") or None)
    client.upload_file(str(local_path), bucket, s3_key)
    uri = f"s3://{bucket}/{s3_key}"
    logger.info("Uploaded %s", uri)
    return uri


def run_scrape_source(
    source: str,
    *,
    logical_date: str,
    out_dir: str = "/tmp/job-offers/raw",
    formatted_out_dir: str = "/tmp/job-offers/formatted",
    max_pages: int = 2,
    max_offers: int | None = 30,
    with_details: bool = True,
    output_format: str = "partner_api",
    delay: float = 1.2,
) -> dict[str, Any]:
    """
    Callable Airflow task: scrape one source, write JSON, optional format + S3 upload.
    """
    if source not in {"minajobs", "cameroundesk"}:
        raise ValueError(f"Unsupported source: {source}")

    client = HttpClient(delay_seconds=delay)
    if source == "minajobs":
        result = scrape_minajobs(
            client,
            logical_date=logical_date,
            max_pages=max_pages,
            max_offers=max_offers,
            with_details=with_details,
        )
    else:
        result = scrape_cameroundesk(
            client,
            logical_date=logical_date,
            max_pages=max_pages,
            max_offers=max_offers,
        )

    if not result.offers:
        raise RuntimeError(f"No offers scraped for source={source} date={logical_date}")

    raw_payload = result.to_dict()
    raw_path = output_path(Path(out_dir), result.source, logical_date)
    write_json(raw_path, raw_payload)

    raw_s3 = _maybe_upload_s3(
        raw_path,
        f"raw/source={result.source}/dt={logical_date}/jobs.json",
    )

    formatted_path = None
    formatted_s3 = None
    if output_format and output_format != "raw":
        formatter = get_formatter(output_format)
        formatted = formatter.format_batch(
            raw_payload["offers"],
            source=result.source,
            meta={
                "source": result.source,
                "logical_date": logical_date,
                "scraped_at": raw_payload.get("scraped_at"),
            },
        )
        formatted_path = (
            Path(formatted_out_dir)
            / output_format
            / f"source={result.source}"
            / f"dt={logical_date}"
            / "jobs.json"
        )
        write_json(formatted_path, formatted)
        formatted_s3 = _maybe_upload_s3(
            formatted_path,
            f"formatted/{output_format}/source={result.source}/dt={logical_date}/jobs.json",
        )

    summary = {
        "source": result.source,
        "logical_date": logical_date,
        "offers_count": len(result.offers),
        "raw_path": str(raw_path),
        "raw_s3": raw_s3,
        "formatted_path": str(formatted_path) if formatted_path else None,
        "formatted_s3": formatted_s3,
    }
    logger.info("Scrape summary: %s", summary)
    return summary
