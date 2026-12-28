"""BDD integration at the public CLI boundary, no network or personal data."""

import csv
import json
import os
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

from market_momentum.cli import main


def _fixture(path: Path) -> None:
    fields = [
        "symbol", "date", "currency", "adjusted_close", "volume", "source_url",
        "exchange", "exchange_timezone", "split_coverage", "snapshot_id", "fetched_at",
        "raw_close", "calendar_completeness", "split_date",
    ]
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        day = date(2023, 1, 2)
        for index in range(300):
            while day.weekday() >= 5:
                day += timedelta(days=1)
            writer.writerow({
                "symbol": "TEST", "date": day, "currency": "USD",
                "adjusted_close": index + 100, "volume": 1000,
                "source_url": "https://example.test/source",
                "exchange": "NASDAQ", "exchange_timezone": "America/New_York",
                "split_coverage": "verified", "snapshot_id": "fixture",
                "fetched_at": "2025-01-01T00:00:00Z", "raw_close": index + 100,
                "calendar_completeness": "unknown",
            })
            day += timedelta(days=1)


def _command(history: Path, output: Path, cache: Path) -> list[str]:
    return [sys.executable, "-m", "market_momentum", "--provider", "csv",
            "--history-csv", str(history), "--symbols", "TEST,MISSING",
            "--start", "2023-01-01", "--as-of", "2024-02-23",
            "--output", str(output), "--cache-dir", str(cache), "--replay", "TEST"]


def test_main__retains_unknown_and_reproducible_output(tmp_path: Path) -> None:
    """Scenario: deterministic command line with missing source.
    Given: one valid CSV history and one unavailable symbol; OTEL env endpoint set.
    When: execute the documented CLI twice in independent output directories.
    Then: both runs exit 0, identical files, TEST repeated highs, MISSING unavailable.
    Test Condition: one run_id, lifecycle evidence, no external endpoint or source URL
        emitted, manifest scope=2 and snapshot hash length 64.
    """
    history = tmp_path / "history.csv"
    _fixture(history)
    first, second = tmp_path / "first", tmp_path / "second"
    env = dict(os.environ, OTEL_EXPORTER_OTLP_ENDPOINT="https://example.invalid/not-authorized")
    first_run = subprocess.run(
        _command(history, first, tmp_path / "cache"), capture_output=True,
        text=True, check=True, env=env,
    )
    subprocess.run(
        _command(history, second, tmp_path / "cache"), capture_output=True,
        text=True, check=True, env=env,
    )
    for name in ("signals.csv", "replay.csv", "manifest.json"):
        assert (first / name).read_bytes() == (second / name).read_bytes()
    with (first / "signals.csv").open(encoding="utf-8") as stream:
        results = {row["symbol"]: row for row in csv.DictReader(stream)}
    assert results["TEST"]["stage"] == "repeated_52_week_highs"
    assert results["MISSING"]["stage"] == "unavailable"
    assert results["TEST"]["financial_status"] == "unavailable"
    manifest = json.loads((first / "manifest.json").read_text())
    assert manifest["scope_count"] == 2
    assert len(manifest["source_snapshots"][0]["snapshot_id"]) == 64
    records = [json.loads(line) for line in first_run.stderr.splitlines()]
    assert len({record["run_id"] for record in records}) == 1
    assert records[0]["operation"] == "startup"
    assert records[-1]["operation"] == "shutdown"
    assert {"readiness", "history", "classify", "scan"} <= {r["operation"] for r in records}
    assert all(record["initiator"] == "user" and record["environment"] == "local"
               for record in records)
    assert "example.invalid" not in first_run.stderr
    assert "example.test" not in first_run.stderr


def test_main__requires_explicit_otlp_endpoint(tmp_path: Path) -> None:
    """Scenario: explicit remote telemetry requires a collector.
    Given: --telemetry otlp with no endpoint.
    When: invoke the executable.
    Then: exit status is 2 and stderr contains requires --otlp-endpoint.
    Test Condition: no endpoint is inferred; explicit configuration prevents egress.
    """
    cmd = _command(tmp_path / "not-read", tmp_path / "out", tmp_path / "cache")
    result = subprocess.run([*cmd, "--telemetry", "otlp"], capture_output=True, text=True,
                            check=False)
    assert result.returncode == 2
    assert "requires --otlp-endpoint" in result.stderr


def test_main__uncached_and_stale_output(tmp_path: Path) -> None:
    """Scenario: failed price sources and existing output do not report success.
    Given: valid CSV containing TEST only, and an output directory with an old file.
    When: scan missing symbol into new directory, then an occupied directory.
    Then: both calls return 2, first preserves unavailable observation, second preserves old file.
    Test Condition: unknown evidence and stale artifacts cannot masquerade as complete.
    """
    source = tmp_path / "history.csv"
    _fixture(source)
    out = tmp_path / "missing"
    args = _command(source, out, tmp_path / "cache")[3:]
    args[args.index("TEST,MISSING")] = "MISSING"
    args[args.index("TEST")] = "MISSING"
    assert main(args) == 2
    assert json.loads((out / "manifest.json").read_text())["stage_counts"] == {"unavailable": 1}
    sentinel = out / "previous.txt"
    sentinel.write_text("previous result")
    assert main(args) == 2
    assert sentinel.read_text() == "previous result"


def test_main__policy_and_asof(tmp_path: Path) -> None:
    """Scenario: explicit policy/instant are retained in audit metadata.
    Given: CSV price history and policy JSON specifying event_age=10.
    When: run with a timezone-aware cutoff and custom policy.
    Then: status 0, manifest event_age equals 10 and UTC cutoff is included.
    Test Condition: policy/temporal input appears in the report, bad policy fails with 2.
    """
    source = tmp_path / "history.csv"
    _fixture(source)
    policy = tmp_path / "policy.json"
    policy.write_text('{"event_age":10}')
    out = tmp_path / "custom"
    args = _command(source, out, tmp_path / "cache")[3:]
    assert main([*args, "--policy", str(policy), "--as-of-instant",
                 "2024-12-31T00:00:00Z"]) == 0
    manifest = json.loads((out / "manifest.json").read_text())
    assert manifest["policy"]["event_age"] == 10
    assert manifest["as_of_instant"] == "2024-12-31 00:00:00+00:00"
    policy.write_text('[]')
    args[args.index(str(out))] = str(tmp_path / "bad")
    assert main([*args, "--policy", str(policy)]) == 2


def test_main__shared_without_auth_and_unavailable_yahoo(tmp_path: Path) -> None:
    """Scenario: no private checkout or cached Yahoo prices.
    Given: diagnostic root without telemetry files, empty Yahoo cache.
    When: shared mode is explicitly requested, then cache-only default local.
    Then: explicit shared request exits 2, cache-only local writes unavailable price and exits 2.
    Test Condition: no secret lookup or network, and no successful empty screen.
    """
    args = ["--symbols", "TEST", "--start", "2024-01-01", "--as-of", "2024-12-31",
            "--cache-dir", str(tmp_path / "cache"), "--output", str(tmp_path / "out"),
            "--cache-only"]
    assert main([*args, "--telemetry", "shared", "--service-test-root", str(tmp_path)]) == 2
    assert main(args) == 2
    manifest = json.loads((tmp_path / "out" / "manifest.json").read_text())
    assert manifest["stage_counts"] == {"unavailable": 1}


@pytest.mark.parametrize("extra", [
    ["--as-of-instant", "invalid"], ["--as-of-instant", "2024-01-01T00:00:00"],
    ["--telemetry", "otlp"], ["--otlp-endpoint", "https://example.invalid"],
    ["--service-test-root", "unused"],
])
def test_main__invalid_configuration(tmp_path: Path, extra: list[str]) -> None:
    """Scenario: invalid time or ambiguous telemetry options.
    Given: documented CLI options plus an invalid timestamp or unauthorized mode combination.
    When: parse command before source or telemetry initialization.
    Then: SystemExit code exactly 2.
    Test Condition: timezone-naive cutoff and implicit endpoint selection are unsupported.
    """
    args = ["--symbols", "TEST", "--start", "2024-01-01", "--as-of", "2024-12-31",
            "--output", str(tmp_path / "out"), *extra]
    with pytest.raises(SystemExit) as error:
        main(args)
    assert error.value.code == 2
