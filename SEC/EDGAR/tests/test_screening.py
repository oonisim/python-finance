import csv
import json
import tempfile
import unittest
import zipfile
from pathlib import Path

from screening.cli import main
from screening.model import Window
from screening.normalization import Fact, Filing, date, issuer_filings, quarter_pair


def fact(acc, start, end, filed, val, form="10-Q"):
    return {"accn": acc, "start": start, "end": end, "filed": filed, "val": val, "form": form}


def data():
    periods = [
        ("a", "2025-01-01", "2025-12-31", "2026-02-15", "10-K"),
        ("b", "2026-01-01", "2026-03-31", "2026-05-15", "10-Q"),
        ("c", "2026-04-01", "2026-06-30", "2026-08-15", "10-Q"),
        ("d", "2026-07-01", "2026-09-30", "2026-11-15", "10-Q"),
    ]
    rev, op, cfo = [], [], []
    for tag, v, old in [
        (rev, [400, 100, 110, 120], [300, 80, 100, 110]),
        (op, [30, 10, 11, 12], [20, 9, 10, 11]),
    ]:
        for (acc, st, en, filed, form), now, prior in zip(periods, v, old, strict=True):
            tag += [
                fact(acc, st, en, filed, now * 1_000_000, form),
                fact(
                    acc,
                    str(int(st[:4]) - 1) + st[4:],
                    str(int(en[:4]) - 1) + en[4:],
                    filed,
                    prior * 1_000_000,
                    form,
                ),
            ]
    # The previous Q3 filing has the exact FY-to-date comparison for 10-K Q4.
    rev += [
        fact("y", "2025-01-01", "2025-09-30", "2025-11-15", 300_000_000),
        fact("y", "2024-01-01", "2024-09-30", "2025-11-15", 225_000_000),
    ]
    op += [
        fact("y", "2025-01-01", "2025-09-30", "2025-11-15", 21_000_000),
        fact("y", "2024-01-01", "2024-09-30", "2025-11-15", 15_000_000),
    ]
    for (acc, st, en, filed, form), now, prior in zip(
        periods, [35, 11, 23, 36], [28, 9, 20, 31], strict=True
    ):
        st = st[:4] + "-01-01"
        cfo += [
            fact(acc, st, en, filed, now * 1_000_000, form),
            fact(
                acc,
                str(int(st[:4]) - 1) + st[4:],
                str(int(en[:4]) - 1) + en[4:],
                filed,
                prior * 1_000_000,
                form,
            ),
        ]
    facts = {
        "RevenueFromContractWithCustomerExcludingAssessedTax": {"units": {"USD": rev}},
        "OperatingIncomeLoss": {"units": {"USD": op}},
        "NetCashProvidedByUsedInOperatingActivities": {"units": {"USD": cfo}},
    }
    return {"cik": 1, "entityName": "Fixture", "facts": {"us-gaap": facts}}, periods


def write_csv(path, header, rows):
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header.split(","))
        w.writerows(rows)


class ScreeningTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)
        b = self.base
        company, self.periods = data()
        with zipfile.ZipFile(b / "facts.zip", "w") as z:
            z.writestr("CIK0000000001.json", json.dumps(company))
            alias = dict(company)
            alias["cik"] = 2
            z.writestr("CIK0000000002.json", json.dumps(alias))
        (b / "tickers.json").write_text(
            json.dumps(
                {
                    "fields": ["cik", "name", "ticker", "exchange"],
                    "data": [
                        [1, "Fixture", "GOOD", "Nasdaq"],
                        [2, "Alias", "GOODC", "Nasdaq"],
                        [2, "Alias", "NVDA", "Nasdaq"],
                    ],
                }
            )
        )
        with zipfile.ZipFile(b / "2026q3.zip", "w") as z:
            z.writestr(
                "sub.txt",
                "cik\tfiled\tsic\tform\tperiod\tadsh\n"
                + "".join(
                    f"{cik}\t{filed.replace('-', '')}\t7372\t{form}\t"
                    f"{end.replace('-', '')}\t{acc}\n"
                    for cik in [1, 2]
                    for acc, start, end, filed, form in self.periods
                ),
            )
        self.consensus_rows = [
            [
                1,
                "GOOD",
                end,
                filed + "T20:00:00Z",
                filed + "T12:00:00Z",
                2,
                1,
                "gaap_diluted",
                "gaap_diluted",
                revenue * 1_000_000,
                (revenue - 1) * 1_000_000,
                "USD",
                "https://example.org/estimate",
                "https://example.org/actual",
            ]
            for (_, start, end, filed, form), revenue in zip(
                self.periods, [100, 100, 110, 120], strict=True
            )
        ]
        self.write_evidence()
        self.args = [
            "--companyfacts",
            str(b / "facts.zip"),
            "--tickers",
            str(b / "tickers.json"),
            "--quarterly",
            str(b / "2026q3.zip"),
            "--year",
            "2026",
            "--as-of",
            "2026-12-23",
            "--db",
            str(b / "screen.duckdb"),
            "--output",
            str(b / "output"),
            "--consensus",
            str(b / "consensus.csv"),
            "--valuations",
            str(b / "valuation.csv"),
            "--reviews",
            str(b / "reviews.csv"),
        ]

    def write_evidence(self, *, valuation=None, review=None):
        b = self.base
        write_csv(
            b / "consensus.csv",
            "cik,ticker,period_end,announcement_at,estimate_at,eps_actual,eps_estimate,"
            "actual_basis,estimate_basis,revenue_actual,revenue_estimate,currency,source_url,actual_source_url",
            self.consensus_rows,
        )
        write_csv(
            b / "valuation.csv",
            "cik,ticker,price_date,price_usd,ttm_gaap_eps,source_url",
            [valuation or [1, "GOOD", "2026-12-22", 20, 2, "https://example.org/price"]],
        )
        write_csv(
            b / "reviews.csv",
            "cik,review_date,industry_status,industry_source_url,social_status,"
            "social_source_url,core_earnings_status,core_earnings_source_url",
            [
                review
                or [
                    1,
                    "2026-12-22",
                    "pass",
                    "https://example.org/industry",
                    "pass",
                    "https://example.org/social",
                    "pass",
                    "https://example.org/filing",
                ]
            ],
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_entrypoint_complete_and_repeatable(self):
        counts = main(self.args)
        self.assertEqual(counts["growth_candidates"], 1)  # other security's CIK excluded
        self.assertEqual(counts["operating_candidates"], 1)
        self.assertEqual(counts["verified_screen"], 1)
        self.assertEqual(main(self.args), counts)
        self.assertTrue((self.base / "output/run_manifest.json").exists())

    def test_missing_or_duplicate_evidence_fails(self):
        self.consensus_rows[3][5] = ""
        self.write_evidence()
        self.assertEqual(main(self.args)["verified_screen"], 0)
        self.consensus_rows[3][5] = 2
        self.consensus_rows.append(self.consensus_rows[0].copy())
        self.write_evidence()
        self.assertEqual(main(self.args)["verified_screen"], 0)

    def test_wrong_cik_basis_or_post_announcement_fails(self):
        for col, val in [
            (0, 2),
            (1, "OTHER"),
            (7, "adjusted_diluted"),
            (4, "2026-11-16T01:00:00Z"),
            (9, 1),
        ]:
            old = self.consensus_rows[3][col]
            self.consensus_rows[3][col] = val
            self.write_evidence()
            self.assertEqual(main(self.args)["verified_screen"], 0)
            self.consensus_rows[3][col] = old

    def test_malformed_evidence_cannot_pass_historical_gate(self) -> None:
        """Unassignable evidence must invalidate a historical success claim too."""
        invalid = self.consensus_rows[0].copy()
        invalid[0] = "bad-cik"
        self.consensus_rows.append(invalid)
        self.write_evidence()
        self.assertEqual(main(self.args)["verified_screen"], 0)
        with (self.base / "output/history_quarters.csv").open(encoding="utf-8") as handle:
            self.assertTrue(
                all(row["quarter_status"] == "unknown" for row in csv.DictReader(handle))
            )

    def test_known_missing_report_cannot_be_hidden(self):
        # A separate ledger archive records an original filing omitted from
        # standardized Company Facts. The screen must not silently ignore it.
        with zipfile.ZipFile(self.base / "2026q2.zip", "w") as z:
            z.writestr(
                "sub.txt",
                "cik\tfiled\tsic\tform\tperiod\tadsh\n1\t20261030\t7372\t10-Q\t20260915\tmissing\n",
            )
        i = self.args.index("--quarterly") + 1
        args = [*self.args[:i], str(self.base / "2026q2.zip"), *self.args[i:]]
        self.assertEqual(main(args)["growth_candidates"], 0)

    def test_valuation_thresholds_stale_review_and_operating_trend(self):
        for price, eps in [(100, 2), (200, 10), (10, 0)]:
            self.write_evidence(
                valuation=[1, "GOOD", "2026-12-22", price, eps, "https://example.org/price"]
            )
            self.assertEqual(main(self.args)["verified_screen"], 0)
        self.write_evidence(
            valuation=[1, "NOT_THIS_ISSUER", "2026-12-22", 20, 2, "https://example.org/price"]
        )
        self.assertEqual(main(self.args)["verified_screen"], 0)
        self.write_evidence(
            review=[
                1,
                "2025-12-22",
                "pass",
                "https://example.org/i",
                "pass",
                "https://example.org/s",
                "pass",
                "https://example.org/c",
            ]
        )
        self.assertEqual(main(self.args)["verified_screen"], 0)
        self.write_evidence()
        company, _ = data()
        # Alter explicitly by current tag/accession rather than relying on row order.
        for x in company["facts"]["us-gaap"]["OperatingIncomeLoss"]["units"]["USD"]:
            if x["accn"] == "d" and x["end"] == "2026-09-30":
                x["val"] = 1_000_000
        with zipfile.ZipFile(self.base / "facts.zip", "w") as z:
            z.writestr("CIK0000000001.json", json.dumps(company))
        counts = main(self.args)
        self.assertEqual(counts["growth_candidates"], 1)
        self.assertEqual(counts["operating_candidates"], 0)


class FactTest(unittest.TestCase):
    def test_conflicting_annual_and_late_discovery(self):
        f = Filing("a", "10-K", date("2026-02-01"), date("2025-12-31"))
        facts = [Fact("a", "10-K", f.filed, f.end, date("2025-01-01"), v) for v in (10, 11)]
        self.assertIsNone(quarter_pair(facts, f)[0])
        known = {"b": Filing("b", "10-Q", date("2027-01-05"), date("2026-11-30"))}
        params = ({}, known, Window(2026, date("2027-01-10")))
        self.assertEqual(issuer_filings(*params, {}), [])
        self.assertEqual(
            issuer_filings(*params, {date("2026-11-30"): date("2026-12-30")}), list(known.values())
        )
