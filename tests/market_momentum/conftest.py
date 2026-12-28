"""Shared isolated source-root fixture.

Dependencies: pytest and pathlib.
Call Flow: repository_root fixture -> validated development source directory.
Core mechanism: test wiring only; no application dependencies or external calls.
"""

from pathlib import Path

import pytest


@pytest.fixture
def repository_root() -> Path:
    """Return the single repository location used for static review."""
    return Path(__file__).resolve().parents[2]
