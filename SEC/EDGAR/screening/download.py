"""Explicit, sequential download of public SEC datasets into a reusable cache."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import re
import shutil
import urllib.request
import zipfile

BASE = "https://www.sec.gov"
QUARTER = re.compile(r"\d{4}q[1-4]")


def validate(path: Path, kind: str):
    if kind == "tickers":
        value = json.loads(path.read_text(encoding="utf8"))
        if not {"cik", "ticker", "exchange", "name"} <= set(value["fields"]) or not value["data"]:
            raise ValueError("invalid SEC exchange-ticker file")
    else:
        with zipfile.ZipFile(path) as z:
            if kind == "quarterly" and "sub.txt" not in z.namelist():
                raise ValueError("quarterly dataset lacks sub.txt")
            if kind == "companyfacts" and not any(re.search(r"CIK\d{10}\.json$", n) for n in z.namelist()):
                raise ValueError("companyfacts archive lacks CIK records")
            # Reading all CRCs here would decompress gigabytes; the analysis
            # validates each consumed file as it reads it. Central-directory
            # check detects incomplete zip downloads before reuse.


def download(url, path, kind, user_agent):
    if path.exists():
        validate(path, kind)
        print(f"reuse {path}")
        return
    temp = path.with_name(path.name + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": user_agent})
    try:
        with urllib.request.urlopen(req, timeout=120) as response, temp.open("wb") as f:
            shutil.copyfileobj(response, f, length=1024*1024)
        validate(temp, kind)
        temp.replace(path)
        print(f"downloaded {path}")
    finally:
        if temp.exists():
            temp.unlink()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--quarters", nargs="*", default=[])
    p.add_argument("--snapshot", action="store_true",
                   help="download today's rolling companyfacts and ticker snapshot")
    args = p.parse_args()
    if any(not QUARTER.fullmatch(q) for q in args.quarters):
        p.error("quarters must be YYYYq1…YYYYq4")
    if not args.quarters and not args.snapshot:
        p.error("select --quarters and/or --snapshot")
    user_agent = os.environ.get("SEC_USER_AGENT", "").strip()
    if not user_agent or "@" not in user_agent:
        p.error("set SEC_USER_AGENT to a contactable organization/name and email")
    args.output.mkdir(parents=True, exist_ok=True)
    for q in sorted(set(args.quarters)):
        download(f"{BASE}/files/dera/data/financial-statement-data-sets/{q}.zip",
                 args.output/f"{q}.zip","quarterly",user_agent)
    if args.snapshot:
        day=dt.datetime.now(dt.timezone.utc).date()
        download(f"{BASE}/Archives/edgar/daily-index/xbrl/companyfacts.zip",
                 args.output/f"companyfacts-{day}.zip","companyfacts",user_agent)
        download(f"{BASE}/files/company_tickers_exchange.json",
                 args.output/f"company_tickers_exchange-{day}.json","tickers",user_agent)


if __name__ == "__main__":
    main()
