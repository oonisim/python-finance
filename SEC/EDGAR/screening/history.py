"""Progressively classify an already-screened current security over prior years.

Input quarter statuses come from the single-year screen's history_quarters.csv.
No historic data is downloaded by this helper.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
from dataclasses import dataclass
from pathlib import Path
from collections import defaultdict
from urllib.parse import urlsplit


@dataclass(frozen=True)
class Quarter:
    year: int
    period_end: dt.date
    announcement_date: dt.date | None
    status: str


@dataclass(frozen=True)
class IPO:
    ipo_date: dt.date
    first_announcement: dt.date
    ipo_source_url: str
    first_announcement_source_url: str

    def valid(self):
        urls = (urlsplit(self.ipo_source_url), urlsplit(self.first_announcement_source_url))
        return (self.ipo_date <= self.first_announcement
                and all(url.scheme in ("https", "http") and url.netloc for url in urls))


def classify(quarters: list[Quarter], latest: int, earliest: int,
             ipo: IPO | None = None) -> tuple[str, int | None, str]:
    """Return status, first backward failing/unknown year, and reason.

    Missing evidence is unverified. A documented IPO/first public earnings can
    exempt the pre-public interval, never a later missing quarter. For a
    partial first year, require its first observed announcement to equal the
    sourced first public earnings date and the period sequence to connect
    to newer complete years. Dates are UTC.
    """
    if earliest > latest:
        raise ValueError("earliest year must not exceed latest")
    evidence = ipo if ipo and ipo.valid() else None
    if evidence and evidence.first_announcement.year > latest:
        return "unverified", latest, "first public report not in screening window"
    newer_start = None
    for year in range(latest, earliest - 1, -1):
        rows = sorted((q for q in quarters if q.year == year),
                      key=lambda q: q.period_end)
        dated = [q for q in rows if q.announcement_date is not None
                 and q.announcement_date.year == year and q.period_end <= q.announcement_date]
        if evidence and year < evidence.first_announcement.year:
            if rows:
                return "unverified", year, "evidence conflicts with pre-public period"
            continue
        if len({q.period_end for q in rows}) != len(rows):
            return "unverified", year, "duplicate reporting period"
        if any(q.status == "miss" for q in dated):
            return "eliminated", year, "revenue or consensus miss"
        if len(dated) != len(rows) or any(q.status != "pass" for q in rows):
            return "unverified", year, "missing or invalid quarter evidence"
        if not rows:
            return "unverified", year, "missing reporting period"
        if evidence and year == evidence.first_announcement.year:
            if not 1 <= len(rows) <= 4 or rows[0].announcement_date != evidence.first_announcement:
                return "unverified", year, "first public quarter not established"
            if any(q.announcement_date < evidence.ipo_date for q in rows):
                return "unverified", year, "announcement before sourced IPO"
            # A partial first year at the latest edge cannot establish the
            # expected end of the sequence from newer reports alone.
            if len(rows) < 4 and newer_start is None and year == latest:
                return "unverified", year, "partial current-year sequence"
        elif len(rows) != 4:
            return "unverified", year, "expected four reports"
        if any(not 70 <= (b.period_end-a.period_end).days <= 110
               or b.announcement_date <= a.announcement_date for a,b in zip(rows,rows[1:])):
            return "unverified", year, "nonconsecutive periods or announcements"
        if newer_start is not None and not 70 <= (newer_start - rows[-1].period_end).days <= 110:
            return "unverified", year, "gap between reporting years"
        newer_start = rows[0].period_end
    return "pass", None, "all required quarters passed; pre-public years exempt only with evidence"


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candidates", type=Path, required=True,
                   help="current verified_screen.csv with cik,ticker")
    p.add_argument("--quarters", type=Path, nargs="+", required=True,
                   help="per-year history_quarters.csv files")
    p.add_argument("--ipos", type=Path, help="cik,ticker,ipo_date,first_announcement,ipo_source_url,first_announcement_source_url")
    p.add_argument("--latest", type=int, required=True)
    p.add_argument("--earliest", type=int, required=True)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    records = defaultdict(list)
    ipos = defaultdict(list)
    with args.candidates.open(encoding="utf-8",newline="") as f:
        candidates = {(int(r["cik"]), r["ticker"].upper()) for r in csv.DictReader(f)}
    for path in args.quarters:
        with path.open(encoding="utf-8",newline="") as f:
            for r in csv.DictReader(f):
                if not r["ticker"]:
                    continue
                key = (int(r["cik"]), r["ticker"].upper())
                if key in candidates:
                    when = dt.date.fromisoformat(r["announcement_date"]) if r["announcement_date"] else None
                    records[key].append(Quarter(int(r["year"]), dt.date.fromisoformat(r["period_end"]),
                                                when, r["quarter_status"]))
    if args.ipos:
        with args.ipos.open(encoding="utf-8",newline="") as f:
            for r in csv.DictReader(f):
                key=(int(r["cik"]),r["ticker"].upper())
                ipos[key].append(IPO(dt.date.fromisoformat(r["ipo_date"]),dt.date.fromisoformat(r["first_announcement"]),
                                     r["ipo_source_url"],r["first_announcement_source_url"]))
    args.output.parent.mkdir(parents=True,exist_ok=True)
    with args.output.open("w",encoding="utf-8",newline="") as f:
        w=csv.writer(f)
        w.writerow(["cik","ticker","history_status","stopped_year","reason"])
        for key in sorted(candidates):
            ipo=ipos[key][0] if len(set(ipos[key]))==1 else None
            w.writerow([*key,*classify(records[key],args.latest,args.earliest,ipo)])


if __name__ == "__main__":
    main()
