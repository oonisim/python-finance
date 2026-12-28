"""Tests for the local telemetry boundary, safe fields and degraded fallback.

Dependencies: stdlib logging/JSON and pytest's capture fixture; app telemetry bridge.
Call Flow: create LogRecord -> handler.emit -> parse output.
Core mechanism: prove safe fallback without remote SDK, secrets or real network.
"""

import json
import logging

import pytest
from pytest import CaptureFixture

from market_momentum.observability import LogContext, SharedHandler, counter_identity


def test_emit__fallback_on_observational_failure(capsys: CaptureFixture[str]) -> None:
    """Scenario: optional shared telemetry adapter degrades.
    Given: injected emitter raises a private transport error containing a secret.
    When: handler emits a constant operational log.
    Then: two JSON lines, first success observation and then degraded warning.
    Test Condition: run_id/environment/initiator retained; raw secret absent.
    """
    def unavailable(_: logging.LogRecord) -> bool:
        """Simulate an SDK delivery failure with sensitive detail."""
        raise RuntimeError("secret-example")
    handler = SharedHandler(LogContext("run", "test", "csv", "test"), emit_shared=unavailable)
    record = logging.LogRecord("test", logging.INFO, "", 0, "Boundary complete", (), None)
    record.operation, record.outcome = "history", "ok"
    handler.emit(record)
    text = capsys.readouterr().err
    records = [json.loads(line) for line in text.splitlines()]
    assert len(records) == 2
    assert records[0]["run_id"] == "run"
    assert records[0]["environment"] == records[0]["initiator"] == "test"
    assert records[1]["message"] == "Shared telemetry degraded"
    assert "secret-example" not in text


@pytest.mark.parametrize(("operation", "expected"), [
    ("snapshot_read", ("scanner.source.bytes", "By")),
    ("snapshot_fetch", ("scanner.source.bytes", "By")),
    ("history", ("scanner.history.sessions", "1")),
    ("scan", ("scanner.securities", "1")),
    ("other", ("scanner.items", "1")),
])
def test_counter_identity__preserves_units(
    operation: str, expected: tuple[str, str],
) -> None:
    """Scenario: telemetry preserves count semantics.
    Given: source bytes, history sessions, securities or an unknown operational count.
    When: resolve the shared-service metric identity.
    Then: metric name and unit equal the expected tuple.
    Test Condition: snapshot bytes are never mislabeled as security or session records.
    """
    assert counter_identity(operation) == expected
