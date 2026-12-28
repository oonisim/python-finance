"""BDD tests for atomic source evidence snapshots.

Dependencies: pytest, pathlib, app report writer.
Call Flow: preserve_input_snapshot -> content verification or atomic publish.
Core mechanism: prove repeatability and fail closed on physical write errors.
"""

from pathlib import Path

import pytest
from pytest import MonkeyPatch

from market_momentum import report
from market_momentum.report import preserve_input_snapshot


def test_preserve_input_snapshot__identical_and_conflicting(tmp_path: Path) -> None:
    """Scenario: content-addressed input reused.
    Given: missing path, then equal bytes, then conflicting bytes.
    When: preserve each payload.
    Then: first and second retain exact bytes, conflict raises ValueError.
    Test Condition: existing evidence is never silently overwritten.
    """
    path = tmp_path / "snapshot"
    preserve_input_snapshot(path, b"evidence")
    preserve_input_snapshot(path, b"evidence")
    assert path.read_bytes() == b"evidence"
    with pytest.raises(ValueError, match="integrity mismatch"):
        preserve_input_snapshot(path, b"tampered")
    assert path.read_bytes() == b"evidence"
    assert list(tmp_path.iterdir()) == [path]


def test_preserve_input_snapshot__replace_failure_cleans_up(
    tmp_path: Path, monkeypatch: MonkeyPatch,
) -> None:
    """Scenario: physical atomic publish fails.
    Given: missing evidence target and filesystem replace fault.
    When: preserve input bytes.
    Then: OSError raised; output path missing and no temporary files remain.
    Test Condition: unsuccessful atomic publish cannot leave trusted partial evidence.
    """
    path = tmp_path / "snapshot"
    def unavailable(_source: Path, _target: Path) -> Path:
        """Simulate disk/rename failure before publishing."""
        raise OSError("simulated write fault")
    monkeypatch.setattr(Path, "replace", unavailable)
    with pytest.raises(OSError, match="simulated write fault"):
        preserve_input_snapshot(path, b"evidence")
    assert not path.exists()
    assert not list(tmp_path.iterdir())


def test_preserve_input_snapshot__temp_creation_failure(
    tmp_path: Path, monkeypatch: MonkeyPatch,
) -> None:
    """Scenario: physical temporary file creation fails.
    Given: missing destination and temp-file factory raising OSError.
    When: preserve input bytes.
    Then: OSError propagates, no snapshot or temporary file remains.
    Test Condition: failed creation cannot turn unreviewed bytes into evidence.
    """
    def unavailable(**_options: object) -> None:
        """Simulate filesystem allocation failure before opening a temporary file."""
        raise OSError("simulated allocation fault")
    monkeypatch.setattr(report, "NamedTemporaryFile", unavailable)
    with pytest.raises(OSError, match="simulated allocation fault"):
        preserve_input_snapshot(tmp_path / "snapshot", b"evidence")
    assert not list(tmp_path.iterdir())
