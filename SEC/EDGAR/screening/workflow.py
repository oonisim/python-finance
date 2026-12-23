"""Run one deterministic screening job using only the persistence interface.

flowchart LR
    Config --> SECInput
    SECInput --> normalize
    Evidence --> evaluate
    normalize --> evaluate
    evaluate --> persist
    evaluate --> export
"""

import csv
import json
import logging
import zipfile
from argparse import Namespace
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from screening.evaluation import classify_issuer
from screening.evidence import Evidence, announcement_dates, read_evidence
from screening.model import Issuer, Policy, Report, Window
from screening.normalization import Filing, issuer_rows
from screening.results import Inputs, build_snapshot
from screening.sec_input import CIK_FILE, load_tickers, quarterly_ledger, sha256
from src.service.interface.database.store import ScreenSnapshot, ScreenStore

LOG = logging.getLogger(__name__)
OUTPUTS = (
    "reports",
    "issuer_screen",
    "verified_screen",
    "consensus_matches",
    "growth_candidates",
    "operating_candidates",
    "history_quarters",
)
COUNTS = ("issuers", "reports", "growth_candidates", "operating_candidates", "verified_screen")


@dataclass(frozen=True)
class Config:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """Paths and execution scope resolved by the explicit CLI composition root."""

    companyfacts: Path
    tickers: Path
    quarterly: tuple[Path, ...]
    policy: Path
    consensus: Path | None
    valuations: Path | None
    reviews: Path | None
    output: Path
    window: Window
    ciks: frozenset[int] | None


def load_config(args: Namespace) -> Config:
    """Validate the explicit temporal scope and normalize selected CIKs."""
    window = Window(args.year, date.fromisoformat(args.as_of))
    if window.year > window.as_of.year:
        raise ValueError("Screen year must not be in the future")
    return Config(
        args.companyfacts,
        args.tickers,
        tuple(args.quarterly),
        args.policy,
        args.consensus,
        args.valuations,
        args.reviews,
        args.output,
        window,
        frozenset(int(x) for x in args.ciks.split(",")) if args.ciks else None,
    )


def load_policy(path: Path) -> Policy:
    """Read and validate policy settings once, outside business logic."""
    values = json.loads(path.read_text(encoding="utf-8"))
    for key in ("excluded_ciks", "excluded_symbols", "excluded_sic", "review_sic"):
        values[key] = tuple(values[key])
    values["excluded_sic_ranges"] = tuple(tuple(pair) for pair in values["excluded_sic_ranges"])
    policy = Policy(**values)
    if policy.growth_floor < 0 or policy.pe_ceiling <= 0 or policy.price_ceiling <= 0:
        raise ValueError("Invalid screening thresholds")
    if policy.price_max_age_days < 0 or policy.review_max_age_days < 0:
        raise ValueError("Invalid evidence age limits")
    return policy


def read_company(archive: zipfile.ZipFile, member: str | None, cik: int) -> dict[str, Any]:
    """Read the scoped ZIP member and reject mismatched issuer identity."""
    obj = json.loads(archive.read(member)) if member else {}
    if member and obj.get("cik") is not None and int(obj["cik"]) != cik:
        raise ValueError("CIK mismatch in SEC company archive")
    return obj


def load_reports(
    config: Config,
    symbols: dict[int, list[tuple[str, str, str]]],
    ledger: dict[int, dict[str, Filing]],
    evidence: Evidence,
) -> list[Report]:
    """Read and normalize only selected SEC members; never extract ZIP paths."""
    reports = []
    announcements = announcement_dates(
        evidence, {cik: {r[0].upper() for r in rows} for cik, rows in symbols.items()}
    )
    window = config.window
    with zipfile.ZipFile(config.companyfacts) as archive:
        names = {
            int(m.group(1)): member
            for member in archive.namelist()
            if (m := CIK_FILE.search(member))
        }
        for cik in sorted(symbols):
            member = names.get(cik)
            obj = read_company(archive, member, cik)
            name = obj.get("entityName", symbols[cik][0][2])
            reports.extend(
                issuer_rows(
                    (cik, name),
                    obj,
                    ledger.get(cik, {}),
                    window,
                    announcements.get(cik, {}),
                )
            )
    return reports


def construct_snapshot(config: Config, policy: Policy, evidence: Evidence) -> ScreenSnapshot:
    """Assemble normalized inputs and invoke the independent policy evaluator."""
    symbols = load_tickers(config.tickers)
    if config.ciks is not None:
        symbols = {key: rows for key, rows in symbols.items() if key in config.ciks}
    ledger, sic = quarterly_ledger(config.quarterly, config.window.as_of, set(symbols))
    issuers = []
    for cik, rows in sorted(symbols.items()):
        code = sic.get(cik, (None,))[0]
        status, reason = classify_issuer(cik, [row[0] for row in rows], code, policy)
        issuers.append(Issuer(cik, rows[0][2], code, status, reason))
    reports = load_reports(config, symbols, ledger, evidence)
    return build_snapshot(Inputs(issuers, reports, symbols, evidence, policy, config.window))


def export_results(snapshot: ScreenSnapshot, output: Path) -> dict[str, int]:
    """Export stable named CSVs without letting the database define the business result."""
    output.mkdir(parents=True, exist_ok=True)
    for name in OUTPUTS:
        table = getattr(snapshot, name)
        destination = output / f"{name}.csv"
        with destination.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(table.columns)
            writer.writerows(table.rows)
        if not destination.is_file():
            raise OSError("Expected output artifact missing")
    return {name: len(getattr(snapshot, name).rows) for name in COUNTS}


def write_manifest(config: Config, counts: dict[str, int], malformed: int) -> None:
    """Retain input checksums and result totals for reproducibility."""
    paths = [
        config.companyfacts,
        config.tickers,
        config.policy,
        *config.quarterly,
        *[p for p in (config.consensus, config.valuations, config.reviews) if p],
    ]
    metadata = {
        "year": config.window.year,
        "as_of": str(config.window.as_of),
        "announcement_cutoff": str(config.window.cutoff),
        "scope": "selected CIKs" if config.ciks else "ticker snapshot",
        "snapshot_files": {str(p): {"bytes": p.stat().st_size, "sha256": sha256(p)} for p in paths},
        "counts": counts,
        "malformed_evidence_rows": malformed,
    }
    (config.output / "run_manifest.json").write_text(
        json.dumps(metadata, indent=2) + "\n",
        encoding="utf-8",
    )


def emit(job: str, outcome: str, elapsed: float, **data: object) -> None:
    """Log a sanitized structured job lifecycle; never include payloads or secrets."""
    event = {
        "job_id": job,
        "component": "screening.workflow",
        "operation": "screen",
        "outcome": outcome,
        "duration_ms": round(elapsed * 1000),
        **data,
    }
    LOG.log(logging.ERROR if outcome == "failed" else logging.INFO, json.dumps(event))


def run(
    config: Config, policy: Policy, store: ScreenStore, job: str, clock: Callable[[], float]
) -> dict[str, int]:
    """Evaluate evidence, persist one snapshot, and export an auditable result."""
    started = clock()
    emit(job, "started", 0)
    try:
        evidence = read_evidence(config.consensus, config.valuations, config.reviews)
        snapshot = construct_snapshot(config, policy, evidence)
        store.persist(snapshot)
        counts = export_results(snapshot, config.output)
        write_manifest(config, counts, evidence.malformed_rows)
    except Exception as error:
        emit(job, "failed", clock() - started, error_category=type(error).__name__)
        raise
    emit(
        job,
        "completed",
        clock() - started,
        counts=counts,
        malformed_evidence_rows=evidence.malformed_rows,
    )
    return counts
