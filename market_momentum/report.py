"""Serialize portable price and financial research observations and their lineage.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python stdlib | yes | CSV, JSON, hashing and files |
| market_momentum.workflow | yes | Workflow result and request contracts |

Call Flow
---------
write_report → flatten observations → _write_csv → build manifest → JSON

Pipeline/helper map
-------------------
digest produces canonical input hashes; _write_csv determines field order by
first appearance, writes header and rows; write_report assembles artifact paths.

Core mechanism and boundary
---------------------------
The result and provenance become signals.csv, optional replay.csv, and
manifest.json with input/policy/source/code identities and explicit limitations.
Report owns artifact serialization; domain and providers must not depend on it.
It does not retrieve prices, select providers, log operations or judge signals.
"""

import csv
import hashlib
import json
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

from market_momentum.workflow import ScanRequest, ScanResult


def digest(value: Any) -> str:
    """Compute canonical JSON SHA-256 for source and policy lineage.

    Args:
        value: JSON-compatible value or string-convertible input.

    Returns:
        Hexadecimal SHA-256 digest.

    Raises:
        ValueError: Non-finite numeric values are not supported.

    Usage::

        fingerprint = digest({"scope": ["BE"]})
    """
    return hashlib.sha256(json.dumps(
        value, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False
    ).encode("utf-8")).hexdigest()


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    """Serialize a table while preserving the first occurrence of each column.

    Args:
        path: Destination CSV path.
        rows: Flat report records; an empty list yields an empty file.

    Returns:
        None.

    Raises:
        OSError: Destination cannot be written.

    Usage::

        _write_csv(output / "signals.csv", signals)
    """
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with path.open("w", encoding="utf-8", newline="") as stream:
        if fields:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)


@dataclass(frozen=True)
class ReportProvenance:
    """Input and code identities passed from the executable root."""

    provider: str
    code_revision: str
    code_sha256: str
    financial_file_sha256: str | None


def write_report(
    output: Path, result: ScanResult, request: ScanRequest, provenance: ReportProvenance,
) -> dict[str, Any]:
    """Write reproducible research artifacts without changing the original findings.

    Args:
        output: Destination directory.
        result: Observations produced by the workflow.
        request: Original scope, cutoff, replay list and policy.
        provenance: Code and input identities provided by the composition root.

    Returns:
        Manifest dictionary with hashes, explicit limitations and stage counts.

    Raises:
        OSError: Directory or artifact write fails
        ValueError: Data is not finite JSON.

    Usage::

        manifest = write_report(output, result, request, provenance)
    """
    output.mkdir(parents=True, exist_ok=True)
    signals = [
        {**item.price, **{f"financial_{k}": v for k, v in item.financial.items()}}
        for item in result.observations
    ]
    transitions = [event for item in result.observations for event in item.transitions]
    _write_csv(output / "signals.csv", signals)
    if request.replay_symbols:
        _write_csv(output / "replay.csv", transitions)
    manifest = {
        "schema_version": 1,
        "universe": request.symbols, "universe_sha256": digest(request.symbols),
        "scope_count": len(request.symbols),
        "provider": provenance.provider,
        "source_snapshots": [item.source for item in result.observations],
        "policy": asdict(request.policy), "policy_sha256": digest(asdict(request.policy)),
        "code_revision": provenance.code_revision,
        "code_sha256": provenance.code_sha256,
        "financial_file_sha256": provenance.financial_file_sha256,
        "start": request.start, "as_of_session": request.end,
        "as_of_instant": request.as_of_instant,
        "replay_symbols": request.replay_symbols,
        "stage_counts": Counter(row["stage"] for row in signals),
        "replay_count": len(transitions),
        "limitations": [
            "Restricted universe, not a broad market screen.",
            "Later downloaded adjusted data is retrospective, not contemporaneous.",
            "Unknown calendar or split coverage is not positive evidence.",
            "Historical controls are diagnostics, not estimates of predictive performance.",
            "Price signals are independent of business/financial eligibility.",
        ],
    }
    (output / "manifest.json").write_text(
        json.dumps(manifest, sort_keys=True, indent=2, default=str, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    return manifest


def preserve_input_snapshot(path: Path, payload: bytes) -> None:
    """Atomically preserve a content-addressed input without accepting corrupt bytes.

    Args:
        path: Caller-selected content-addressed snapshot path.
        payload: Exact bytes whose digest determines the path.

    Raises:
        ValueError: Existing snapshot content conflicts with intended evidence.
        OSError: Source snapshot cannot be written atomically.

    Usage:
        preserve_input_snapshot(cache / "sha.financial.csv", source_bytes)
    """
    if path.exists():
        if path.read_bytes() != payload:
            raise ValueError("financial snapshot integrity mismatch")
        return
    temp_path: Path | None = None
    try:
        with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
            temp_path = Path(stream.name)
            stream.write(payload)
            stream.flush()
        temp_path.replace(path)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
