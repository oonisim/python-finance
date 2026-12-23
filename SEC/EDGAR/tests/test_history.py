import datetime as dt
import unittest

from screening.history import IPO, Quarter, classify


def quarters(year):
    # calendar report dates for standard fiscal year; Q4 prior year to Q3 current year.
    return [
        Quarter(year, dt.date(y, m, d), dt.date(year, a, 15), "pass")
        for y, m, d, a in [
            (year - 1, 12, 31, 2),
            (year, 3, 31, 5),
            (year, 6, 30, 8),
            (year, 9, 30, 11),
        ]
    ]


class HistoryTest(unittest.TestCase):
    def test_five_years_and_earliest_failure(self):
        rows = [q for y in range(2022, 2027) for q in quarters(y)]
        self.assertEqual(classify(rows, 2026, 2022)[0], "pass")
        rows[10] = Quarter(rows[10].year, rows[10].period_end, rows[10].announcement_date, "miss")
        self.assertEqual(classify(rows, 2026, 2022)[:2], ("eliminated", 2024))
        rows.pop(18)
        self.assertEqual(classify(rows, 2026, 2022)[:2], ("unverified", 2026))

    def test_later_ipo_requires_evidence_and_continuity(self):
        rows = quarters(2026) + quarters(2025) + quarters(2024)[2:]
        ipo = IPO(
            dt.date(2024, 7, 1),
            dt.date(2024, 8, 15),
            "https://example.org/ipo",
            "https://example.org/release",
        )
        self.assertEqual(classify(rows, 2026, 2022, ipo)[0], "pass")
        self.assertEqual(classify(rows, 2026, 2022)[:2], ("unverified", 2024))
        bad = IPO(dt.date(2024, 7, 1), dt.date(2024, 8, 15), "", "https://example.org/release")
        self.assertEqual(classify(rows, 2026, 2022, bad)[:2], ("unverified", 2024))
        self.assertEqual(classify(rows[:-1], 2026, 2022, ipo)[:2], ("unverified", 2024))
        future = IPO(
            dt.date(2027, 1, 1),
            dt.date(2027, 3, 1),
            "https://example.org/ipo",
            "https://example.org/release",
        )
        self.assertEqual(classify([], 2026, 2022, future)[0], "unverified")
