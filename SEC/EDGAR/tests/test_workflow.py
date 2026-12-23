"""Test the reusable workflow with a substitute persistence port."""

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from screening.model import Policy, Window
from screening.workflow import Config, run
from src.service.interface.database.store import ScreenSnapshot, ScreenStore, Table


class MemoryStore(ScreenStore):
    """The workflow need not import the underlying database SDK."""

    def __init__(self) -> None:
        self.snapshot: ScreenSnapshot | None = None

    def persist(self, snapshot: ScreenSnapshot) -> None:
        self.snapshot = snapshot

    def close(self) -> None:
        pass


class WorkflowTest(TestCase):
    """Verify a substituted persistence capability and correlation."""

    def test_run__substitute_port(self) -> None:
        """The result does not depend on a concrete database."""
        with TemporaryDirectory() as directory:
            path = Path(directory)
            config = Config(
                path / "facts",
                path / "tickers",
                (),
                path / "policy",
                None,
                None,
                None,
                path,
                Window(2026, date(2026, 12, 23)),
                None,
            )
            policy = Policy(5, 50, 200, 7, 120, (), (), (), (), ())
            table = Table(("cik",), ((1,),))
            snapshot = ScreenSnapshot(*([table] * 9))
            store = MemoryStore()
            with (
                patch("screening.workflow.construct_snapshot", return_value=snapshot),
                patch("screening.workflow.write_manifest"),
                self.assertLogs("screening.workflow", level="INFO") as logs,
            ):
                counts = run(config, policy, store, "test-job", lambda: 1.0)
            self.assertIs(store.snapshot, snapshot)
            self.assertEqual(counts["verified_screen"], 1)
            self.assertTrue(all("test-job" in record for record in logs.output))
