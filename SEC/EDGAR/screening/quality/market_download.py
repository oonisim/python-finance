"""Optional market-data composition root. No subscription or trading operations."""

import argparse
import csv
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

from src.service.provider.quality_data.yahoo import fetch


def main() -> None:
    """Write only dated observations returned by the market adapter."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--as-of", type=date.fromisoformat, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.ledger.open(encoding="utf-8-sig", newline="") as stream:
        tickers = sorted({row["ticker"] for row in csv.DictReader(stream)})
    with ThreadPoolExecutor(max_workers=4) as pool:
        groups = list(pool.map(lambda ticker: fetch(ticker, args.as_of, args.cache), tickers))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(
            stream, fieldnames=("ticker", "metric", "date", "value", "source_url")
        )
        writer.writeheader()
        writer.writerows(row for group in groups for row in group)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
