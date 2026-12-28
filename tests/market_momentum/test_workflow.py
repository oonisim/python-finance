"""BDD tests for CLI/workflow source failures and evidence provenance.

Dependencies: pytest, stdlib CSV/JSON/hashlib, CLI composition.
Call Flow: build dated fixtures -> main -> workflow -> report -> verify artefacts.
Core mechanism: verify unavailable and stale price are not financial judgements,
input integrity and cancellation, and that no network or external service is used.
"""

import csv
import hashlib
import json
from pathlib import Path

from pytest import CaptureFixture, MonkeyPatch

from market_momentum import cli


def _files(folder: Path) -> tuple[Path, Path]:
    """Create independent, tiny source and financial evidence files."""
    history = folder / "history.csv"
    fields = ["symbol", "date", "currency", "adjusted_close", "volume", "source_url",
              "exchange", "exchange_timezone", "split_coverage", "snapshot_id",
              "fetched_at", "split_date"]
    with history.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerow({
            "symbol": "TEST", "date": "2024-01-03", "currency": "USD",
            "adjusted_close": 10, "volume": 100, "source_url": "https://example.test",
            "exchange": "NYSE", "exchange_timezone": "America/New_York",
            "split_coverage": "unknown", "snapshot_id": "fixture",
            "fetched_at": "2024-03-01T00:00:00Z", "split_date": "",
        })
    financial = folder / "evidence.csv"
    financial.write_text(
        "symbol,reported_on,period_end,basis,source_url,revenue,prior_revenue,eps,prior_eps,"
        "cfo,prior_cfo,period_start,prior_period_start,prior_period_end,currency,currency_units,"
        "eps_basis,cfo_scope,reported_at\n"
        "TEST,2024-01-15,2023-12-31,quarter,https://example.test/sec,120,100,0.2,0.1,12,10,"
        "2023-10-01,2022-10-01,2022-12-31,USD,full,gaap_diluted,core,\n",
        encoding="utf-8",
    )
    return history, financial


def _args(folder: Path, history: Path, financial: Path, output: str) -> list[str]:
    """Use explicit local paths and a bounded source interval."""
    return ["--symbols", "TEST", "--provider", "csv", "--history-csv", str(history),
            "--financial-evidence", str(financial), "--start", "2024-01-01",
            "--as-of", "2024-01-25", "--cache-dir", str(folder / "cache"),
            "--output", str(folder / output)]


def test_run__stale_price_keeps_financial_assessment(tmp_path: Path) -> None:
    """Scenario: old quote but valid current fiscal evidence.
    Given: Jan 3 price and Jan 15 published fiscal quarter with all metrics improving.
    When: scan Jan 25, over seven calendar days after last quote.
    Then: status 2, price stage stale and financial_status improving.
    Test Condition: input SHA equals preserved evidence bytes; no replay file exists.
    """
    history, financial = _files(tmp_path)
    assert cli.main(_args(tmp_path, history, financial, "out")) == 2
    with (tmp_path / "out" / "signals.csv").open(encoding="utf-8") as stream:
        [row] = list(csv.DictReader(stream))
    assert row["stage"] == "stale"
    assert row["financial_status"] == "improving"
    manifest = json.loads((tmp_path / "out" / "manifest.json").read_text())
    fingerprint = hashlib.sha256(financial.read_bytes()).hexdigest()
    assert manifest["financial_file_sha256"] == fingerprint
    snapshot = tmp_path / "cache" / f"{fingerprint}.financial.csv"
    assert snapshot.read_bytes() == financial.read_bytes()
    assert not (tmp_path / "out" / "replay.csv").exists()


def test_run__corrupt_financial_snapshot_rejected(tmp_path: Path) -> None:
    """Scenario: input-hash cache integrity mismatch.
    Given: source CSV plus file at its expected SHA path containing different bytes.
    When: run documented CLI.
    Then: status 2 and no output directory is created.
    Test Condition: a corrupt evidence cache never controls fiscal comparisons.
    """
    history, financial = _files(tmp_path)
    cache = tmp_path / "cache"
    cache.mkdir()
    fingerprint = hashlib.sha256(financial.read_bytes()).hexdigest()
    (cache / f"{fingerprint}.financial.csv").write_text("not original")
    assert cli.main(_args(tmp_path, history, financial, "out")) == 2
    assert not (tmp_path / "out").exists()


def test_run__unexpected_error_and_cancel_are_sanitized(
    tmp_path: Path, monkeypatch: MonkeyPatch, capsys: CaptureFixture[str],
) -> None:
    """Scenario: unexpected workflow error and user cancellation.
    Given: injected workflow raises RuntimeError with secret detail, then KeyboardInterrupt.
    When: call executable with local CSV/financial evidence.
    Then: first exit 2 with shutdown=error, second exit 130 with shutdown=cancelled.
    Test Condition: error category appears but raw secret detail does not.
    """
    history, financial = _files(tmp_path)
    args = _args(tmp_path, history, financial, "out")

    def fail(*_args: object, **_kwargs: object) -> None:
        """Simulate a provider/workflow error."""
        raise RuntimeError("private-example")

    def cancel(*_args: object, **_kwargs: object) -> None:
        """Simulate operator cancellation."""
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "run", fail)
    assert cli.main(args) == 2
    captured = capsys.readouterr().err
    assert "private-example" not in captured and "RuntimeError" in captured
    assert json.loads(captured.splitlines()[-1])["outcome"] == "error"
    monkeypatch.setattr(cli, "run", cancel)
    assert cli.main(args) == 130
    assert json.loads(capsys.readouterr().err.splitlines()[-1])["outcome"] == "cancelled"


def test_run__universe_and_duplicate_rejection(tmp_path: Path) -> None:
    """Scenario: explicit universe, duplicate entries and invalid replay target.
    Given: TEST listed twice, and a second run with replay symbol not in universe.
    When: call CLI with explicit universe file.
    Then: both exit 2 without writing output.
    Test Condition: duplicate work or replay outside selected scope cannot silently proceed.
    """
    history, financial = _files(tmp_path)
    args = _args(tmp_path, history, financial, "out")
    universe = tmp_path / "universe.txt"
    args[:2] = ["--universe", str(universe)]
    universe.write_text("# research\nTEST\nTEST\n")
    assert cli.main(args) == 2
    universe.write_text("# research\nTEST\n")
    assert cli.main([*args, "--replay", "OTHER"]) == 2
    assert not (tmp_path / "out").exists()
