"""Comparable companyfacts values and provenance, without market or policy dependencies."""

from dataclasses import dataclass
from datetime import date
from typing import Any

from screening.normalization import (
    CFO,
    OPERATING,
    REVENUE,
    Fact,
    Filing,
    current_period,
    discover_filings,
    expected_prior,
    parse_fact,
    quarter_pair,
    unique,
    ytd_pair,
)

TAGS = {
    "revenue": REVENUE,
    "operating": (OPERATING,),
    "cfo": (CFO,),
    "capex": ("PaymentsToAcquirePropertyPlantAndEquipment",),
    "eps": ("EarningsPerShareDiluted", "EarningsPerShareBasicAndDiluted"),
    "income": ("NetIncomeLoss", "ProfitLoss"),
    "gross_profit": ("GrossProfit",),
    "operating_expenses": ("OperatingExpenses",),
    "rd": ("ResearchAndDevelopmentExpense",),
    "sga": ("SellingGeneralAndAdministrativeExpense",),
    "stock_comp": ("ShareBasedCompensation",),
    "labor": ("LaborAndRelatedExpense",),
    "da": (
        "DepreciationDepletionAndAmortization",
        "DepreciationDepletionAndAmortizationExpense",
        "DepreciationAndAmortization",
    ),
    "interest": (
        "InterestExpense",
        "InterestAndDebtExpense",
        "InterestExpenseDebt",
        "InterestExpenseNonoperating",
    ),
    "dividends": ("PaymentsOfDividendsCommonStock", "PaymentsOfDividends"),
    "dps": ("CommonStockDividendsPerShareDeclared",),
    "equity": ("StockholdersEquity",),
    "cash": ("CashAndCashEquivalentsAtCarryingValue",),
    "receivables": ("AccountsReceivableNetCurrent", "ReceivablesNetCurrent"),
    "contract_assets": ("ContractWithCustomerAssetCurrent",),
    "debt_current": ("LongTermDebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent"),
    "debt_noncurrent": (
        "LongTermDebtNoncurrent",
        "LongTermDebtAndCapitalLeaseObligationsNoncurrent",
    ),
    "borrowings": ("ShortTermBorrowings", "ShortTermDebtCurrent"),
    "maturing_debt": ("LongTermDebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent"),
}
PER_SHARE = frozenset({"eps", "dps"})


@dataclass(frozen=True)
class Comparison:
    """Comparable values with a standard tag and accessions as provenance."""

    value: float | None = None
    prior: float | None = None
    tag: str = ""
    method: str = ""
    accession: str = ""


def extract(company: dict[str, Any], cutoff: date) -> dict[str, list[Fact]]:
    """Parse relevant original filings, including USD/share facts."""
    gaap = company.get("facts", {}).get("us-gaap", {})
    result = {}
    for name, tags in TAGS.items():
        for tag in tags:
            unit = "USD/shares" if name in PER_SHARE else "USD"
            records = gaap.get(tag, {}).get("units", {}).get(unit, [])
            result[tag] = [fact for row in records if (fact := parse_fact(row, cutoff))]
    return result


def reports(index: dict[str, list[Fact]], start: date, cutoff: date) -> list[Filing]:
    """Retain one initial filing per period, without using later restatements."""
    filings = discover_filings(index, start, cutoff)
    result: dict[date, Filing] = {}
    for filing in sorted(filings.values(), key=lambda item: (item.filed, item.accession)):
        result.setdefault(filing.end, filing)
    return sorted(result.values(), key=lambda item: item.end)


def duration_pair(rows: list[Fact], filing: Filing, additive: bool) -> Comparison:
    """Read direct quarter; never subtract annual EPS or per-share rates."""
    if additive:
        value, prior, method, _ = quarter_pair(rows, filing)
        if value is not None and prior is not None:
            return Comparison(value, prior, method=method)
    own = [row for row in rows if row.accession == filing.accession]
    direct = current_period(own, filing.end, 70, 110)
    if direct:
        prior = expected_prior(own, direct, 70, 110)
        return Comparison(direct.value, prior.value if prior else None, method="direct")
    return Comparison()


def instant_pair(rows: list[Fact], filing: Filing) -> Comparison:
    """Compare balance sheet amounts at period-end without guessing absent balances."""
    own = [row for row in rows if row.accession == filing.accession and row.start is None]
    now = unique([row for row in own if row.end == filing.end])
    if not now:
        return Comparison()
    # Quarterly filings usually show preceding fiscal year end, not prior-year quarter.
    prior = [
        row
        for row in rows
        if row.start is None
        and row.filed <= filing.filed
        and 350 <= (filing.end - row.end).days <= 380
    ]
    if prior:
        target = min(abs((filing.end - row.end).days - 365) for row in prior)
        prior = [row for row in prior if abs((filing.end - row.end).days - 365) == target]
        first = min(row.filed for row in prior)
        old = unique([row for row in prior if row.filed == first])
    else:
        old = None
    return Comparison(now.value, old.value if old else None, method="instant")


def cumulative_pair(rows: list[Fact], filing: Filing) -> Comparison:
    """Read same-filing fiscal YTD and comparable prior fiscal YTD values."""
    value, prior = ytd_pair(rows, filing)
    return Comparison(value, prior, method="ytd")


def comparison(index: dict[str, list[Fact]], filing: Filing, name: str, basis: str) -> Comparison:
    """Choose a single standard tag for both comparable values; missing stays null."""
    partial = Comparison()
    for tag in TAGS[name]:
        rows = index.get(tag, [])
        if basis == "instant":
            result = instant_pair(rows, filing)
        elif basis == "ytd":
            result = cumulative_pair(rows, filing)
        else:
            result = duration_pair(rows, filing, name not in PER_SHARE)
        if result.value is not None:
            resolved = Comparison(result.value, result.prior, tag, result.method, filing.accession)
            if result.prior is not None:
                return resolved
            if partial.value is None:
                partial = resolved
    return partial


# Fiscal periods require distinct names for source evidence.
# pylint: disable-next=too-many-locals
def trailing(index: dict[str, list[Fact]], filings: list[Filing], name: str) -> Comparison:
    """Compute TTM from annual + current comparable YTD - prior YTD, same standard tag."""
    if not filings:
        return Comparison()
    latest = filings[-1]
    if latest.form == "10-K":
        return comparison(index, latest, name, "ytd")
    annuals = [filing for filing in filings if filing.form == "10-K"]
    if not annuals:
        return Comparison()
    annual = annuals[-1]
    # Filing must belong to the immediately following fiscal year.
    if not 60 <= (latest.end - annual.end).days <= 320:
        return Comparison()
    for tag in TAGS[name]:
        rows = index.get(tag, [])
        current, previous = ytd_pair(rows, latest)
        year, _ = ytd_pair(rows, annual)
        # Obtain prior TTM from prior annual and the same prior fiscal YTD.
        older = next(
            (f for f in reversed(annuals[:-1]) if 350 <= (annual.end - f.end).days <= 380), None
        )
        prior_periods = [f for f in filings if 350 <= (latest.end - f.end).days <= 380]
        if current is None or previous is None or year is None:
            continue
        old = None
        if older and len(prior_periods) == 1:
            old_year, _ = ytd_pair(rows, older)
            old_current, old_previous = ytd_pair(rows, prior_periods[0])
            if old_year is not None and old_current is not None and old_previous is not None:
                old = old_year + old_current - old_previous
        return Comparison(
            year + current - previous,
            old,
            tag,
            "annual_plus_ytd_less_prior",
            f"{annual.accession};{latest.accession}",
        )
    return Comparison()
