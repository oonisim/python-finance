"""Composition root: connect CLI configuration to the independent screen workflow."""

import argparse
import logging
import time
import uuid
from pathlib import Path

from screening.workflow import load_config, load_policy, run
from src.service.database import create_screen_store


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line paths and explicit observation date."""
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--companyfacts", type=Path, required=True)
    p.add_argument("--tickers", type=Path, required=True)
    p.add_argument("--quarterly", type=Path, nargs="*", default=[])
    p.add_argument("--policy", type=Path, default=Path(__file__).parent / "policy.json")
    p.add_argument("--consensus", type=Path)
    p.add_argument("--valuations", type=Path)
    p.add_argument("--reviews", type=Path)
    p.add_argument("--year", type=int, required=True)
    p.add_argument(
        "--as-of", required=True, help="ISO date; evidence and filings after this date are ignored"
    )
    p.add_argument("--db", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--ciks", help="optional comma-separated subset for development only")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> dict[str, int]:
    """Compose the local persistence adapter once and run the screen."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    args = parse_args(argv)
    config = load_config(args)
    policy = load_policy(config.policy)
    args.db.parent.mkdir(parents=True, exist_ok=True)
    store = create_screen_store("duckdb", path=args.db)
    try:
        return run(config, policy, store, uuid.uuid4().hex, time.monotonic)
    finally:
        store.close()


if __name__ == "__main__":
    main()
