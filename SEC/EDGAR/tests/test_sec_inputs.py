"""Tests for fail-closed SEC source parsing, injected downloads and history gaps."""

import argparse
import datetime as dt
import io
import json
import tempfile
import unittest
from pathlib import Path

from screening.download import datasets, download, run_download
from screening.history import IPO, Quarter, classify
from screening.model import Window
from screening.normalization import Filing, financial_facts, issuer_filings
from screening.sec_input import parse_submission


class SourceTest(unittest.TestCase):
    """Source records cannot disappear silently when evidence is malformed."""

    def test_malformed_fact_rejected(self) -> None:
        row = {
            "form": "10-Q",
            "accn": "a",
            "filed": "2026-03-01",
            "start": "2025-10-01",
            "end": "2025-12-31",
            "val": "nan",
        }
        source = {"Revenues": {"units": {"USD": [row]}}}
        with self.assertRaisesRegex(ValueError, "Malformed SEC original"):
            financial_facts(source, "Revenues", dt.date(2026, 12, 23))
        row["filed"] = "2027-03-01"
        self.assertEqual(financial_facts(source, "Revenues", dt.date(2026, 12, 23)), [])

    def test_malformed_selected_submission_rejected(self) -> None:
        row = {
            "cik": "1",
            "form": "10-Q",
            "filed": "20260210",
            "period": "20251231",
            "adsh": "",
            "sic": "",
        }
        with self.assertRaisesRegex(ValueError, "Malformed SEC submission"):
            parse_submission(row, dt.date(2026, 12, 23), {1})
        self.assertIsNone(parse_submission(row, dt.date(2026, 12, 23), {2}))

    def test_impossible_announcement_retains_filing(self) -> None:
        end = dt.date(2025, 12, 31)
        filed = dt.date(2026, 2, 10)
        filing = Filing("a", "10-K", filed, end)
        cutoff = dt.date(2026, 12, 23)
        result = issuer_filings({}, {"a": filing}, Window(2026, cutoff), {end: dt.date(2027, 1, 1)})
        self.assertEqual(result, [filing])

    def test_conflicting_same_day_accessions(self) -> None:
        from screening.normalization import Fact, q3_ytd

        annual = Fact(
            "annual", "10-K", dt.date(2026, 2, 1), dt.date(2025, 12, 31), dt.date(2025, 1, 1), 100
        )
        prior = Fact("annual", "10-K", annual.filed, dt.date(2024, 12, 31), dt.date(2024, 1, 1), 80)
        candidates = [
            Fact(accession, "10-Q", dt.date(2025, 11, 1), dt.date(2025, 9, 30), annual.start, value)
            for accession, value in (("a", 60), ("b", 70))
        ]
        filing = Filing("annual", "10-K", annual.filed, annual.end)
        self.assertEqual(q3_ytd(candidates, filing, annual, prior)[2], "unresolved")


class DownloadTest(unittest.TestCase):
    """Use a fake transport; tests never contact SEC."""

    def test_injected_clock_and_valid_cache(self) -> None:
        payload = json.dumps(
            {"fields": ["cik", "ticker", "exchange", "name"], "data": [[1, "A", "NYSE", "Example"]]}
        ).encode()
        calls = []

        def opener(request, **kwargs):
            calls.append(request.full_url)
            return io.BytesIO(payload)

        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp)
            path = output / "test.json"
            download("https://www.sec.gov/example", path, "tickers", "Org a@example.org", opener)
            download("https://www.sec.gov/example", path, "tickers", "Org a@example.org", opener)
            self.assertEqual(len(calls), 1)
            snapshot = datasets([], True, dt.date(2026, 12, 23))
            self.assertIn("2026-12-23", snapshot[0].filename)
            args = argparse.Namespace(output=output, quarters=[], snapshot=False)
            run_download(args, "Org a@example.org", lambda: dt.date(2026, 12, 23), opener)

    def test_partial_writer_not_removed(self) -> None:
        def no_network(*args, **kwargs):
            self.fail("existing partial file must block network")

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "test.json"
            partial = path.with_name(path.name + ".part")
            partial.write_text("owned", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "partial"):
                download(
                    "https://www.sec.gov/example", path, "tickers", "Org a@example.org", no_network
                )
            self.assertEqual(partial.read_text(encoding="utf-8"), "owned")

    def test_failed_validation_no_partial_file(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "test.json"
            with self.assertRaisesRegex(RuntimeError, "validation failed"):
                download(
                    "https://www.sec.gov/example",
                    path,
                    "tickers",
                    "Org a@example.org",
                    lambda *a, **k: io.BytesIO(b"invalid"),
                )
            self.assertFalse(path.exists())
            self.assertFalse(path.with_name(path.name + ".part").exists())


class HistoryBoundaryTest(unittest.TestCase):
    """Malformed dated evidence cannot exempt a missing current period."""

    def test_bad_first_public_date(self) -> None:
        ipo = IPO(
            dt.date(2024, 1, 1),
            dt.date(2024, 5, 1),
            "https://example.org/ipo",
            "https://example.org/report",
        )
        rows = [Quarter(2024, dt.date(2024, 3, 31), dt.date(2024, 5, 2), "pass")]
        self.assertEqual(classify(rows, 2024, 2022, ipo)[0], "unverified")
