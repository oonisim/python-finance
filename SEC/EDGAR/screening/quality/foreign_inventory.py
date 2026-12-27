"""Inventory 20-F, 40-F and 6-K for review; classify only source-backed financial results."""

import argparse
import csv
import logging
import os
from datetime import date
from pathlib import Path

from src.service.provider.quality_data.sec_submissions import filing_document, submissions

FORMS = frozenset({"20-F", "40-F", "6-K"})
LOGGER = logging.getLogger(__name__)


def inventory(document: dict, as_of: date, since: date) -> list[dict]:
    """Use SEC accession metadata and primary-document links, never guess attachment URLs."""
    cik = int(document["cik"])
    recent = document["filings"]["recent"]
    records = []
    fields = ("form", "filingDate", "accessionNumber", "primaryDocument", "primaryDocDescription")
    for form, filed, accession, primary, description in zip(
        *(recent[k] for k in fields), strict=True
    ):
        if form not in FORMS or not since <= date.fromisoformat(filed) <= as_of:
            continue
        root = f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession.replace('-', '')}"
        records.append(
            {
                "cik": cik,
                "form": form,
                "filed": filed,
                "accession": accession,
                "description": description,
                "source_url": f"{root}/{primary}",
                "index_url": f"{root}/{accession}-index.htm",
                "statement_status": "annual"
                if form in ("20-F", "40-F")
                else "needs_document_review",
            }
        )
    return records


def main():
    """Cache selected foreign issuer submission histories and write an auditable manifest."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ciks", required=True)
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--since", type=date.fromisoformat, required=True)
    parser.add_argument("--as-of", type=date.fromisoformat, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--download", type=Path)
    parser.add_argument("--accessions", help="comma-separated explicit accession numbers")
    args = parser.parse_args()
    records = []
    for cik in sorted({int(x) for x in args.ciks.split(",")}):
        try:
            data = submissions(cik, args.cache, os.environ.get("SEC_USER_AGENT", ""))
            records.extend(inventory(data, args.as_of, args.since))
        except (ValueError, OSError, KeyError) as exc:
            LOGGER.warning("Foreign inventory unavailable cik=%s error=%s", cik, type(exc).__name__)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=(
                "cik",
                "form",
                "filed",
                "accession",
                "description",
                "source_url",
                "index_url",
                "statement_status",
            ),
        )
        writer.writeheader()
        writer.writerows(records)
    if args.download:
        selected = (
            set(args.accessions.split(","))
            if args.accessions
            else {row["accession"] for row in records if row["form"] in ("20-F", "40-F")}
        )
        for row in records:
            if row["accession"] in selected:
                for url in (row["source_url"], row["index_url"]):
                    try:
                        filename = Path(url).name
                        filing_document(
                            url,
                            args.download / str(row["cik"]) / row["accession"] / filename,
                            os.environ.get("SEC_USER_AGENT", ""),
                        )
                    except (ValueError, OSError) as exc:
                        LOGGER.warning(
                            "SEC document unavailable accession=%s error=%s",
                            row["accession"],
                            type(exc).__name__,
                        )
    LOGGER.info("Foreign inventory completed records=%s", len(records))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
