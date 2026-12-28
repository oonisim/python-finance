"""Specify temporal eligibility and comparable accounting results using synthetic evidence.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| unittest, datetime, dataclasses, tempfile, pathlib (stdlib) | yes | Test harness |
| market_momentum.fundamentals | yes | Evidence loading and public assessment |

Call Flow
---------
unittest -> TestFinancialAssessment.test_*() -> evidence() -> assess()/load_evidence()
    -> assert timestamp eligibility, reporting comparability, values or rejection

Pipeline/helper map
-------------------
evidence() defines a synthetic Q1 current/prior pair with signed loss narrowing.
replace() isolates publication timestamp, revised revenue, period or cash metadata.
A temporary malformed CSV exercises the literal public file-loading boundary.
Both eligible and ineligible cases must remain valid; no real filings are inferred.

Ownership
---------
Test module owns synthetic fiscal fixtures and expectations only. Production does
not import it; it does not query filings or market data, implement policy or trade.
"""

import hashlib
import unittest
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from market_momentum.fundamentals import FinancialEvidence, assess, load_evidence


def evidence() -> FinancialEvidence:
    """A source-reviewed quarter with narrowing loss and improving cash flow."""
    return FinancialEvidence(
        symbol="TEST", reported_on=date(2025, 5, 1), period_end=date(2025, 3, 31),
        source_url="https://example.com/report", basis="quarter", revenue=120,
        prior_revenue=100, eps=-0.20, prior_eps=-0.50, cfo=8, prior_cfo=4,
        period_start=date(2025, 1, 1), prior_period_start=date(2024, 1, 1),
        prior_period_end=date(2024, 3, 31), currency="USD", currency_units="full",
        eps_basis="gaap_diluted", cfo_scope="core",
    )


class TestFinancialAssessment(unittest.TestCase):
    """Given source evidence, never use unavailable reports or invent missing data."""

    def test_conservative_same_day(self) -> None:
        """Scenario: Date-only reports are unavailable on publication day.

        Given: Synthetic TEST Q1 record published 2025-05-01 without exact timestamp.
        When: assess() runs as of publication date and the following date.
        Then: On May 1 status is unavailable.
        Then: On May 2 status is improving.
        Test Condition: No same-date availability is inferred without an exact timestamp.
        """
        row = evidence()
        self.assertEqual(assess("TEST", (row,), row.reported_on).status, "unavailable")
        self.assertEqual(assess("TEST", (row,), date(2025, 5, 2)).status, "improving")

    def test_report_after_close(self) -> None:
        """Scenario: After-close release is not incorporated into the earlier price decision.

        Given: Synthetic TEST Q1 reported at 21:00 UTC on 2025-05-01.
        When: assess() runs at 20:00 UTC and again exactly at the report timestamp.
        Then: First status equals unavailable.
        Then: At the report timestamp status equals improving.
        Test Condition: Publication cutoff comparison is inclusive only at/after exact release.
        """
        row = replace(evidence(), reported_at=datetime(2025, 5, 1, 21, tzinfo=UTC))
        early = datetime(2025, 5, 1, 20, tzinfo=UTC)
        self.assertEqual(assess("TEST", (row,), early.date(),
                                as_of_instant=early).status, "unavailable")
        self.assertEqual(assess("TEST", (row,), row.reported_on,
                                as_of_instant=row.reported_at).status, "improving")

    def test_loss_narrowing_and_customer_funds(self) -> None:
        """Scenario: Loss narrowing and customer-funds cash require distinct semantics.

        Given: Synthetic Q1 EPS -0.20 vs -0.50, revenue 120 vs 100, core CFO 8 vs 4.
        Given: Variant identifies CFO scope as customer_liability.
        When: assess() compares both independently as of 2025-05-02.
        Then: EPS change is +0.30 and revenue growth is +0.20.
        Then: Customer-liability status is partial and cfo_change is None.
        Test Condition: Signed EPS delta remains meaningful while unsupported core cash does not.
        """
        row = evidence()
        result = assess("TEST", (row,), date(2025, 5, 2))
        self.assertAlmostEqual(result.eps_change, 0.3)
        self.assertAlmostEqual(result.revenue_growth, 0.2)
        source = replace(row, cfo_scope="customer_liability")
        result = assess("TEST", (source,), date(2025, 5, 2))
        self.assertEqual(result.status, "partial")
        self.assertIsNone(result.cfo_change)

    def test_inconsistent_period_and_missing_cash(self) -> None:
        """Scenario: Incomplete or non-comparable fiscal evidence is partial.

        Given: Synthetic Q1 evidence, one variant period starts 2024-10-01
               and one variant has current CFO unset.
        When: assess() compares the two variants as of 2025-05-02.
        Then: Inconsistent period returns partial.
        Then: Missing cash returns partial.
        Test Condition: Neither incomparable periods nor missing cash can establish improvement.
        """
        row = evidence()
        as_of = date(2025, 5, 2)
        invalid = replace(row, period_start=date(2024, 10, 1))
        self.assertEqual(assess("TEST", (invalid,), as_of).status, "partial")
        self.assertEqual(assess("TEST", (replace(row, cfo=None),), as_of).status, "partial")

    def test_later_restatement_not_backfilled(self) -> None:
        """Scenario: Later restatement must not overwrite earlier available financial evidence.

        Given: Synthetic original revenue 120 vs 100, reported May 1; revision June 1 to 90.
        When: assess() runs as of May 2 and June 2 independently.
        Then: Earlier growth is +0.20.
        Then: Later growth is -0.10.
        Test Condition: Latest eligible report is selected without future backfill.
        """
        row = evidence()
        revised = replace(row, reported_on=date(2025, 6, 1), revenue=90)
        earlier = assess("TEST", (row, revised), date(2025, 5, 2))
        later = assess("TEST", (row, revised), date(2025, 6, 2))
        self.assertAlmostEqual(earlier.revenue_growth, 0.2)
        self.assertAlmostEqual(later.revenue_growth, -0.1)

    def test_csv_evidence_requires_headers(self) -> None:
        """Scenario: Malformed financial CSV is rejected at load.

        Given: Temporary synthetic CSV with header "bad" and value "value".
        When: load_evidence() parses the path.
        Then: ValueError is raised.
        Test Condition: Required identity columns cannot be silently omitted.
        """
        with TemporaryDirectory() as folder:
            path = Path(folder) / "bad.csv"
            path.write_text("bad\nvalue\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                load_evidence(path)


    def test_invalid_financial_records_rejected(self) -> None:
        """Scenario: Supplied invalid evidence cannot construct a fiscal observation.

        Given: Synthetic TEST report variants with missing identity, future period,
               nonfinite revenue, timezone-naive timestamp and conflicting report date.
        When: FinancialEvidence is reconstructed for each variant.
        Then: Every variant raises ValueError.
        Test Condition: Invalid observed values are rejected, rather than marked improving.
        """
        row = evidence()
        variants = (
            {"symbol": ""}, {"source_url": ""}, {"period_end": date(2025, 6, 1)},
            {"revenue": float("nan")}, {"cfo": float("inf")},
            {"reported_at": datetime(2025, 5, 1, 20)},
            {"reported_at": datetime(2025, 5, 2, 20, tzinfo=UTC)},
        )
        for overrides in variants:
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                replace(row, **overrides)

    def test_csv_complete_and_blank_values(self) -> None:
        """Scenario: A valid CSV preserves known figures and optional blank values.

        Given: Temporary synthetic two-record CSV with separately dated TEST evidence;
               first has complete current/prior figures, second leaves optional values blank.
        When: load_evidence() parses both.
        Then: First is equal to source-reviewed complete record with aware timestamp.
        Then: Second revenue, period start and reported timestamp are None.
        Test Condition: Source CSV round trip preserves types and does not convert blanks to zero.
        """
        base = evidence()
        header = (
            "symbol,reported_on,period_end,basis,source_url,revenue,prior_revenue,eps,"
            "prior_eps,cfo,prior_cfo,period_start,prior_period_start,prior_period_end,"
            "currency,currency_units,eps_basis,cfo_scope,reported_at"
        )
        filled = (
            "TEST,2025-05-01,2025-03-31,quarter,https://example.com/report,120,100,"
            "-0.20,-0.50,8,4,2025-01-01,2024-01-01,2024-03-31,USD,full,gaap_diluted,"
            "core,2025-05-01T20:00:00Z"
        )
        blank = "TEST,2025-06-01,2025-03-31,quarter,https://example.com/report" + "," * 14
        with TemporaryDirectory() as folder:
            path = Path(folder) / "valid.csv"
            path.write_text("\n".join((header, filled, blank)), encoding="utf-8")
            records = load_evidence(path)
        expected = replace(base, reported_at=datetime(2025, 5, 1, 20, tzinfo=UTC))
        self.assertEqual(records[0], expected)
        self.assertIsNone(records[1].revenue)
        self.assertIsNone(records[1].period_start)
        self.assertIsNone(records[1].reported_at)

    def test_invalid_csv_values_are_not_discarded(self) -> None:
        """Scenario: Invalid CSV date or number is rejected during public loading.

        Given: Temporary synthetic CSV with valid identity but malformed optional date/number.
        When: load_evidence() parses each variant.
        Then: Each raises ValueError.
        Test Condition: Only blanks map to absent fields; malformed nonempty data fails.
        """
        header = "symbol,reported_on,period_end,basis,source_url,revenue,period_start"
        row = "TEST,2025-05-01,2025-03-31,quarter,https://example.com/report"
        with TemporaryDirectory() as folder:
            path = Path(folder) / "bad.csv"
            for suffix in (",bad-number,", ",100,bad-date"):
                path.write_text(header + "\n" + row + suffix, encoding="utf-8")
                with self.subTest(suffix=suffix), self.assertRaises(ValueError):
                    load_evidence(path)

    def test_incomparable_metadata_is_partial(self) -> None:
        """Scenario: Unknown period, currency, units, basis or EPS comparability fails closed.

        Given: Synthetic reviewed Q1 with independent variants missing period or invalid units,
               currency, basis/EPS basis, duration mismatch or prior-year mismatch.
        When: assess() evaluates each independently.
        Then: Every result status equals partial.
        Test Condition: All required comparability metadata guards are independently active.
        """
        base = evidence()
        variants = (
            {"period_start": None}, {"prior_period_start": None}, {"prior_period_end": None},
            {"currency": "US"}, {"currency": "usd"}, {"currency_units": "thousands"},
            {"basis": "unknown"}, {"eps_basis": "adjusted"},
            {"prior_period_start": date(2023, 12, 20)},
            {"prior_period_start": date(2024, 2, 1), "prior_period_end": date(2024, 4, 30)},
        )
        for overrides in variants:
            with self.subTest(overrides=overrides):
                result = assess("TEST", (replace(base, **overrides),), date(2025, 5, 2))
                self.assertEqual(result.status, "partial")

    def test_ambiguous_same_date_and_time_is_partial(self) -> None:
        """Scenario: Conflicting source revisions cannot be ranked at ambiguous timestamp.

        Given: Synthetic originals and differing-revenue versions sharing date-only
               publication or exact same 20:00 UTC publication.
        When: assess() selects latest record on the next day.
        Then: Both ambiguity scenarios return partial with an ambiguity reason.
        Test Condition: Conflicting equal-time evidence cannot be deemed improving.
        """
        for timestamp in (None, datetime(2025, 5, 1, 20, tzinfo=UTC)):
            with self.subTest(timestamp=timestamp):
                original = replace(evidence(), reported_at=timestamp)
                changed = replace(original, revenue=90)
                result = assess("TEST", (original, changed), date(2025, 5, 2))
                self.assertEqual(result.status, "partial")
                self.assertIn("ambiguous", result.reason)

    def test_naive_cutoff_rejected(self) -> None:
        """Scenario: Financial decision cutoff cannot be timezone-naive.

        Given: TEST Q1 evidence and 2025-05-02 10:00 without timezone.
        When: assess() receives the naive cutoff.
        Then: ValueError is raised.
        Test Condition: Exact instant comparisons require a timezone.
        """
        with self.assertRaises(ValueError):
            assess("TEST", (evidence(),), date(2025, 5, 2),
                   as_of_instant=datetime(2025, 5, 2, 10))

    def test_latest_period_precedes_latest_restatement_of_old_period(self) -> None:
        """Scenario: Latest fiscal period wins over a later restatement of an older period.

        Given: Synthetic Q1 restatement June 1 and Q2 reported August 1,
               then old Q1 correction September 1.
        When: assess() evaluates October 1 with both records.
        Then: Report period ends June 30 and revenue growth equals 0.5.
        Test Condition: Period recency is resolved first; publication orders revisions within it.
        """
        old = replace(evidence(), reported_on=date(2025, 9, 1), revenue=90)
        newer = replace(evidence(), reported_on=date(2025, 8, 1),
                        period_start=date(2025, 4, 1), period_end=date(2025, 6, 30),
                        prior_period_start=date(2024, 4, 1), prior_period_end=date(2024, 6, 30),
                        revenue=150)
        result = assess("TEST", (old, newer), date(2025, 10, 1))
        self.assertEqual(result.period_end, date(2025, 6, 30))
        self.assertAlmostEqual(result.revenue_growth, 0.5)

    def test_missing_or_nonpositive_growth_base_is_partial(self) -> None:
        """Scenario: Undefined growth ratio or missing EPS is not fabricated.

        Given: Synthetic TEST variants with absent current revenue, zero/negative prior revenue,
               and missing EPS.
        When: assess() compares each as of the next day.
        Then: Each returns partial; missing metric is None.
        Test Condition: Growth denominator must be positive and signed EPS requires both values.
        """
        cases = (
            ({"revenue": None}, "revenue_growth"), ({"prior_revenue": 0}, "revenue_growth"),
            ({"prior_revenue": -1}, "revenue_growth"), ({"eps": None}, "eps_change"),
        )
        for overrides, attribute in cases:
            with self.subTest(overrides=overrides):
                result = assess("TEST", (replace(evidence(), **overrides),), date(2025, 5, 2))
                self.assertEqual(result.status, "partial")
                self.assertIsNone(getattr(result, attribute))


    def test_same_date_revision_order_uses_absolute_instant(self) -> None:
        """Scenario: Reporting revisions use absolute UTC instants, not local clock text.

        Given: Synthetic Q1 original at 20:00 UTC and revision at 17:00 UTC-04
               (21:00 UTC) on the same publication date.
        When: assess() evaluates 20:30 UTC and 21:30 UTC separately.
        Then: Earlier revenue growth is +0.2; later revenue growth is -0.1.
        Test Condition: Same-day aware timestamps are compared across offsets accurately.
        """
        row = replace(evidence(), reported_at=datetime(2025, 5, 1, 20, tzinfo=UTC))
        offset = timezone(timedelta(hours=-4))
        revised = replace(row, reported_at=datetime(2025, 5, 1, 17, tzinfo=offset), revenue=90)
        for hour, expected in ((20, 0.2), (21, -0.1)):
            with self.subTest(hour=hour):
                cutoff = datetime(2025, 5, 1, hour, 30, tzinfo=UTC)
                result = assess("TEST", (row, revised), cutoff.date(), as_of_instant=cutoff)
                self.assertAlmostEqual(result.revenue_growth, expected)


    def test_csv_evidence_matches_exact_hash(self) -> None:
        """Scenario: Pinned evidence parses precisely the bytes matching its expected digest.

        Given: One synthetic UTF-8 BOM CSV record and its SHA-256 hex digest.
        When: load_evidence() is called with that exact digest.
        Then: The returned record equals the one parsed in the unpinned mode.
        Test Condition: SHA verification does not change decoding or valid evidence.
        """
        payload = (
            "symbol,reported_on,period_end,basis,source_url\n"
            "TEST,2025-05-01,2025-03-31,quarter,https://example.com/report"
        ).encode("utf-8-sig")
        with TemporaryDirectory() as folder:
            path = Path(folder) / "snapshot.csv"
            path.write_bytes(payload)
            expected = hashlib.sha256(payload).hexdigest()
            pinned = load_evidence(path, expected_sha256=expected)
            self.assertEqual(pinned, load_evidence(path))
            self.assertEqual(pinned[0].symbol, "TEST")

    def test_csv_evidence_rejects_hash_mismatch(self) -> None:
        """Scenario: A changed financial CSV must not inherit its earlier snapshot digest.

        Given: Expected hash of synthetic TEST evidence with quarter basis;
               source file replaced by valid content declaring annual basis.
        When: load_evidence() is called with the original expected digest.
        Then: ValueError with SHA-256 mismatch is raised.
        Test Condition: A valid but changed input cannot acquire stale provenance.
        """
        original = (
            b"symbol,reported_on,period_end,basis,source_url\n"
            b"TEST,2025-05-01,2025-03-31,quarter,https://example.com/report"
        )
        with TemporaryDirectory() as folder:
            path = Path(folder) / "changed.csv"
            path.write_bytes(original.replace(b"quarter", b"annual"))
            expected = hashlib.sha256(original).hexdigest()
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                load_evidence(path, expected_sha256=expected)

    def test_csv_evidence_rejects_invalid_utf8(self) -> None:
        """Scenario: Digest verification alone does not make invalid byte encoding valid evidence.

        Given: Synthetic bytes containing invalid UTF-8 and matching SHA-256.
        When: load_evidence() decodes the verified snapshot.
        Then: UnicodeDecodeError is raised.
        Test Condition: Malformed data is not silently decoded with replacement.
        """
        payload = b"symbol,reported_on,period_end,basis,source_url\n\xff"
        with TemporaryDirectory() as folder:
            path = Path(folder) / "bad-encoding.csv"
            path.write_bytes(payload)
            with self.assertRaises(UnicodeDecodeError):
                load_evidence(path, expected_sha256=hashlib.sha256(payload).hexdigest())


if __name__ == "__main__":
    unittest.main()
