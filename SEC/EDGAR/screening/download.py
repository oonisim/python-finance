"""Download public SEC datasets sequentially into a validated reusable cache.

Dependencies: standard library only. CLI supplies contact, clock and HTTP opener.

flowchart LR
    Args --> paths --> cacheCheck
    cacheCheck -->|miss| HTTP --> tempFile --> validate --> replace
    cacheCheck -->|hit| validate
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import urllib.request
import zipfile
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

BASE: str = "https://www.sec.gov"
QUARTER: re.Pattern[str] = re.compile(r"\d{4}q[1-4]")
Opener = Callable[..., AbstractContextManager[BinaryIO]]
Clock = Callable[[], dt.date]


@dataclass(frozen=True)
class Dataset:
    """One known SEC dataset and its local cache name."""

    url: str
    filename: str
    kind: str


def validate(path: Path, kind: str) -> None:
    """Check dataset shape without decompressing the entire archive."""
    if kind == "tickers":
        value = json.loads(path.read_text(encoding="utf-8"))
        if not {"cik", "ticker", "exchange", "name"} <= set(value["fields"]) or not value["data"]:
            raise ValueError("invalid SEC exchange-ticker file")
        return
    if kind not in ("quarterly", "companyfacts"):
        raise ValueError("unsupported SEC dataset kind")
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        if kind == "quarterly" and "sub.txt" not in names:
            raise ValueError("quarterly dataset lacks sub.txt")
        if kind == "companyfacts" and not any(re.search(r"CIK\d{10}\.json$", n) for n in names):
            raise ValueError("companyfacts archive lacks CIK records")


def download(url: str, path: Path, kind: str, user_agent: str, opener: Opener) -> None:
    """Validate cache or download and atomically replace the complete file.

    Never log the contact header or raw network exception. No automatic retries;
    a failed request is a terminal outcome. Run one writer per cache directory.
    """
    if path.exists():
        validate(path, kind)
        return
    temp = path.with_name(path.name + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": user_agent})
    try:
        stream = temp.open("xb")
    except FileExistsError:
        raise RuntimeError("SEC cache already has a partial download; check writer") from None
    try:
        with stream, opener(request, timeout=120) as response:
            shutil.copyfileobj(response, stream, length=1024 * 1024)
        validate(temp, kind)
        temp.replace(path)
    except (OSError, ValueError, zipfile.BadZipFile):
        raise RuntimeError("SEC dataset download or validation failed") from None
    finally:
        temp.unlink(missing_ok=True)


def current_datasets(day: dt.date) -> list[Dataset]:
    """Return the two rolling archives for the supplied UTC snapshot date."""
    return [
        Dataset(
            f"{BASE}/Archives/edgar/daily-index/xbrl/companyfacts.zip",
            f"companyfacts-{day}.zip",
            "companyfacts",
        ),
        Dataset(
            f"{BASE}/files/company_tickers_exchange.json",
            f"company_tickers_exchange-{day}.json",
            "tickers",
        ),
    ]


def datasets(quarters: list[str], snapshot: bool, day: dt.date) -> list[Dataset]:
    """Build URLs from validated quarter identifiers and injected snapshot date."""
    if any(not QUARTER.fullmatch(quarter) for quarter in quarters):
        raise ValueError("quarters must be YYYYq1…YYYYq4")
    items = [
        Dataset(
            f"{BASE}/files/dera/data/financial-statement-data-sets/{quarter}.zip",
            f"{quarter}.zip",
            "quarterly",
        )
        for quarter in sorted(set(quarters))
    ]
    if snapshot:
        items.extend(current_datasets(day))
    return items


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Validate request scope and require explicit download selection."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--quarters", nargs="*", default=[])
    parser.add_argument(
        "--snapshot",
        action="store_true",
        help="download today's rolling companyfacts and ticker snapshot",
    )
    args = parser.parse_args(argv)
    if any(not QUARTER.fullmatch(quarter) for quarter in args.quarters):
        parser.error("quarters must be YYYYq1…YYYYq4")
    if not args.quarters and not args.snapshot:
        parser.error("select --quarters and/or --snapshot")
    return args


def run_download(args: argparse.Namespace, user_agent: str, clock: Clock, opener: Opener) -> None:
    """Execute a cache-only or sequential download job with injected dependencies."""
    if not user_agent or "@" not in user_agent:
        raise ValueError("set SEC_USER_AGENT to a contactable organization/name and email")
    args.output.mkdir(parents=True, exist_ok=True)
    for item in datasets(args.quarters, args.snapshot, clock()):
        path = args.output / item.filename
        cached = path.exists()
        download(item.url, path, item.kind, user_agent, opener)
        print(f"{'reuse' if cached else 'downloaded'} {item.filename}")


def utc_today() -> dt.date:
    """Resolve the execution date at the CLI boundary."""
    return dt.datetime.now(dt.UTC).date()


def main(argv: list[str] | None = None) -> None:
    """Compose the standard-library HTTP and time dependencies at entry."""
    args = parse_args(argv)
    user_agent = os.environ.get("SEC_USER_AGENT", "").strip()
    run_download(args, user_agent, utc_today, urllib.request.urlopen)


if __name__ == "__main__":
    main()
