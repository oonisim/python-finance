"""Unit verification of evidence conversion and authority rules."""

from dataclasses import replace
from datetime import UTC, date, datetime
from unittest import TestCase

from screening.evidence import (
    Consensus,
    Evidence,
    announcement_dates,
    parse_cik,
    parse_date,
    parse_number,
    parse_time,
    source,
)


class EvidenceTest(TestCase):
    """Boundary parsing is fail-closed and does not guess source values."""

    def test_parse__invalid(self) -> None:
        """Reject unknown identifiers, dates, numbers, timezone and sources."""
        for value in ("", "bad", "0", "-1"):
            self.assertIsNone(parse_cik(value))
        self.assertIsNone(parse_date("2026-02-31"))
        for value in ("nan", "inf", "bad"):
            self.assertIsNone(parse_number(value))
        for value in ("", "2026-01-02", "2026-01-02T10:00:00"):
            self.assertIsNone(parse_time(value))
        for value in ("file:///secret", "http://", "https://a.invalid q", "https://["):
            self.assertFalse(source(value))

    def test_announcement_dates__source_and_symbol_conflict(self) -> None:
        """Wrong ticker or untrusted source cannot change the filing-year proxy."""
        when = datetime(2026, 2, 1, 12, tzinfo=UTC)
        base = Consensus(
            1,
            "GOOD",
            date(2025, 12, 31),
            when,
            None,
            None,
            None,
            "",
            "",
            None,
            None,
            "USD",
            "",
            "https://example.org",
        )
        evidence = Evidence((base,), (), (), 0)
        self.assertEqual(announcement_dates(evidence, {1: {"OTHER"}}), {})
        self.assertEqual(
            announcement_dates(
                Evidence((replace(base, actual_source_url="bad"),), (), (), 0), {1: {"GOOD"}}
            ),
            {},
        )
        conflicting = replace(base, announcement_at=when.replace(day=2))
        result = announcement_dates(Evidence((base, conflicting), (), (), 0), {1: {"GOOD"}})
        self.assertIsNone(result[1][base.period_end])
