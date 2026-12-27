"""Cache SEC facts for a supplied CIK ledger; no price or account access."""

import argparse
import csv
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from src.service.provider.quality_data.sec import SecCompanyFacts

LOGGER = logging.getLogger(__name__)


def main() -> None:
    """Fetch each CIK once, with at most four concurrent requests."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--cache", type=Path, required=True)
    args = parser.parse_args()
    with args.ledger.open(encoding="utf-8-sig", newline="") as stream:
        ciks = sorted({int(row["cik"]) for row in csv.DictReader(stream)})
    provider = SecCompanyFacts(args.cache, os.environ.get("SEC_USER_AGENT", ""), 1.0)

    def fetch(cik: int) -> bool:
        try:
            provider.get(cik)
            return True
        except (OSError, ValueError):
            return False

    with ThreadPoolExecutor(max_workers=4) as pool:
        successes = sum(pool.map(fetch, ciks))
    LOGGER.info("SEC cache complete successful=%s requested=%s", successes, len(ciks))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
