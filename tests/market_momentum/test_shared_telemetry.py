"""Optional authorized shared-provider integration tests, with fake OTLP transport.

Dependencies: pytest, stdlib, CLI; optional private service and installed SDK only
when the test operator explicitly supplies an authorized diagnostic source root.
Call Flow: source-root fixture -> run CLI shared/OTLP mode -> verify same decisions,
structured run and span status, fake transport lifecycle; no real collector.
Core mechanism: keep the public clone test suite functional without private access.
"""

import importlib
import json
import os
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pytest import CaptureFixture, MonkeyPatch

from market_momentum.cli import main


@pytest.fixture(name="shared_source")
def _shared_source() -> Path:
    """Use an explicitly authorized test root, never discover private paths silently."""
    value = os.environ.get("MOMENTUM_DIAGNOSTIC_SERVICE_ROOT")
    if not value:
        pytest.skip("authorized shared diagnostic source not configured")
    root = Path(value)
    if not (root / "service/interface/telemetry/model.py").is_file():
        pytest.fail("configured shared diagnostic root lacks telemetry contract")
    return root


def _command(folder: Path, output: str) -> list[str]:
    """Write tiny source history and return the public CLI argument vector."""
    source = folder / "history.csv"
    source.write_text(
        "symbol,date,currency,adjusted_close,volume,source_url,exchange,exchange_timezone,"
        "split_coverage,snapshot_id,fetched_at,split_date\n"
        "TEST,2024-01-03,USD,10,100,https://example.test/quote,NYSE,America/New_York,"
        "unknown,test,2024-01-05T00:00:00Z,\n",
        encoding="utf-8",
    )
    return ["--symbols", "TEST", "--provider", "csv", "--history-csv", str(source),
            "--start", "2024-01-01", "--as-of", "2024-01-03",
            "--output", str(folder / output), "--cache-dir", str(folder / "cache")]


def test_main__shared_local_parity_and_failure(
    tmp_path: Path, shared_source: Path, capsys: CaptureFixture[str],
) -> None:
    """Scenario: shared service provider is an observational plug-in.
    Given: authorized diagnostic source and one completed CSV observation.
    When: execute local, shared, then shared with occupied output directory.
    Then: statuses 0,0,2; signals.csv equal; one shared run id; span outcome ok then error.
    Test Condition: shared metrics may omit high-cardinality run id; log records correlate.
    """
    assert main(_command(tmp_path, "local")) == 0
    capsys.readouterr()
    args = [*_command(tmp_path, "shared"), "--telemetry", "shared",
            "--service-test-root", str(shared_source)]
    assert main(args) == 0
    assert (tmp_path / "local" / "signals.csv").read_bytes() == (
        tmp_path / "shared" / "signals.csv").read_bytes()
    records = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    log_records = [record for record in records if "run_id" in record]
    assert len({record["run_id"] for record in log_records}) == 1
    assert log_records[-1]["attributes"]["outcome"] == "ok"
    assert main(args) == 2
    logs = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert logs[-1]["attributes"]["outcome"] == "error"


class _FakeTransport:
    """Protocol-compatible in-memory sink; no SDK exporter/collector calls."""

    def __init__(self) -> None:
        self.log_count = 0
        self.metric_count = 0
        self.started = 0
        self.ended = 0
        self.closed = False

    def log(self, _event: Any, _context: Any) -> None:
        """Count record delivery."""
        self.log_count += 1

    def metric(self, _kind: str, _name: str, _value: float, _unit: str,
               _attributes: Any) -> None:
        """Count measurements."""
        self.metric_count += 1
        if self.metric_count == 1:
            raise OSError("fake metric outage")

    def start_span(self, _name: str, context: Any, _attributes: Any) -> Any:
        """Return deterministic correlation fixture."""
        self.started += 1
        return SimpleNamespace(context=replace(context, trace_id="a" * 32, span_id="b" * 16))

    def end_span(self, _context: Any, _failed: bool) -> None:
        """Count span closure."""
        self.ended += 1

    def flush(self, _timeout_ms: int) -> bool:
        """Flush in-memory sink."""
        return True

    def close(self, _timeout_ms: int) -> bool:
        """Mark closure and simulate unsuccessful provider delivery."""
        self.closed = True
        return False


def test_main__otlp_fake_transport_and_degraded_close(
    tmp_path: Path, shared_source: Path, monkeypatch: MonkeyPatch, capsys: CaptureFixture[str],
) -> None:
    """Scenario: optional OTLP adapter constructed with fake transport.
    Given: authorized source and installed optional SDK, factory monkeypatched to in-memory sink.
    When: explicit HTTPS endpoint is requested.
    Then: exit 0, log/metric count positive, one start/end, closed true, degraded close warning.
    Test Condition: no real remote collector or socket call; output status unaffected by telemetry.
    """
    monkeypatch.syspath_prepend(str(shared_source))
    pytest.importorskip("opentelemetry.exporter.otlp.proto.http")
    module = importlib.import_module("service.provider.telemetry.opentelemetry.otlp")
    sink = _FakeTransport()

    def factory(endpoint: str, **_options: object) -> _FakeTransport:
        """Verify explicit authorized mode before returning in-memory adapter."""
        assert endpoint == "https://example.invalid"
        return sink
    monkeypatch.setattr(module, "create_otlp_transport", factory)
    assert main([*_command(tmp_path, "otlp"), "--telemetry", "otlp",
                 "--otlp-endpoint", "https://example.invalid",
                 "--service-test-root", str(shared_source)]) == 0
    assert sink.log_count > 0 and sink.metric_count > 0
    assert sink.started == sink.ended == 1 and sink.closed
    logs = capsys.readouterr().err
    assert "Shared telemetry close degraded" in logs
    assert "Shared telemetry degraded" in logs
