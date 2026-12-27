"""Re-run the quality overlay using an existing candidate ledger and dated SEC cache."""

import argparse
import csv
import json
import logging
import math
from dataclasses import asdict, is_dataclass
from datetime import date
from pathlib import Path

from screening.quality.adoption import adoption_record
from screening.quality.cohort import coverage
from screening.quality.evaluation import QualityPolicy, investment_growth_track
from screening.quality.foreign import foreign_review, interim_review
from screening.quality.integrity import integrity_record
from screening.quality.scalability import scalability_record
from screening.quality.trend import TREND_METRICS, classify_trend
from screening.quality.workflow import evaluate, finish
from src.service.provider.quality_data.sec import SecCompanyFacts

LOGGER = logging.getLogger(__name__)


def rows(path: Path) -> list[dict]:
    """Read a UTF-8 CSV, permitting Excel BOM."""
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def market_data(path: Path | None, as_of: date) -> dict:
    """Read independent, timestamped metric records; retain newest unique observations."""
    records = {}
    if path:
        for row in rows(path):
            try:
                day = date.fromisoformat(row["date"])
                value = float(row["value"])
                if not 0 <= (as_of - day).days <= 7 or not math.isfinite(value):
                    continue
                if not row["source_url"].startswith("https://"):
                    continue
                unsigned = ("dividend_yield_pct", "cds_5y_bp", "price_usd")
                signed = TREND_METRICS
                if row["metric"] not in unsigned + signed or (
                    row["metric"] in unsigned and value < 0
                ):
                    continue
                key = row["ticker"].upper(), row["metric"]
                previous = records.get(key)
                if not previous or day > previous[0]:
                    records[key] = (day, value, row["source_url"])
                elif day == previous[0] and value != previous[1]:
                    records[key] = (day, None, "")
            except (KeyError, ValueError):
                LOGGER.warning("Invalid market evidence record")
    result: dict = {}
    for (ticker, metric), (day, value, source) in records.items():
        result.setdefault(ticker, {}).update(
            {metric: value, f"{metric}_date": str(day), f"{metric}_source": source}
        )
    return result


def serialize(value):
    """Convert immutable evidence records to JSON."""
    if is_dataclass(value):
        return asdict(value)
    raise TypeError(f"Unsupported output type: {type(value).__name__}")


# pylint: disable-next=too-many-locals,too-many-statements  # composition root for explicit IO
def main() -> None:
    """Compose cached facts, analytical policy, and external market evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--market", type=Path)
    parser.add_argument("--adoption", type=Path)
    parser.add_argument("--ipo", type=Path)
    parser.add_argument("--integrity", type=Path)
    parser.add_argument("--workforce", type=Path)
    parser.add_argument("--foreign-interim", type=Path)
    parser.add_argument("--as-of", type=date.fromisoformat, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--policy", type=Path)
    args = parser.parse_args()
    policy = (
        QualityPolicy(**json.loads(args.policy.read_text())) if args.policy else QualityPolicy()
    )
    provider = SecCompanyFacts(args.cache, "")
    market = market_data(args.market, args.as_of)
    adoption = (
        {row["ticker"].upper(): adoption_record(row, args.as_of) for row in rows(args.adoption)}
        if args.adoption
        else {}
    )
    ipo = {row["ticker"].upper(): row for row in rows(args.ipo)} if args.ipo else {}
    integrity = (
        {row["ticker"].upper(): integrity_record(row, args.as_of) for row in rows(args.integrity)}
        if args.integrity
        else {}
    )
    workforce = (
        {row["ticker"].upper(): scalability_record(row, args.as_of) for row in rows(args.workforce)}
        if args.workforce
        else {}
    )
    foreign_interim = (
        {
            row["ticker"].upper(): interim_review(row, args.as_of)
            for row in rows(args.foreign_interim)
        }
        if args.foreign_interim
        else {}
    )
    results, evidence = [], []
    for row in rows(args.ledger):
        ticker = row["ticker"]
        cik = int(row["cik"])
        try:
            company = provider.get(cik)
            metrics, observations = evaluate(company, args.as_of, policy)
            foreign, foreign_evidence = foreign_review(company, args.as_of)
            metrics.update(foreign)
            if foreign_evidence:
                observations.append({"foreign_period_comparisons": foreign_evidence})
        except (OSError, ValueError, KeyError) as exc:
            LOGGER.warning("Unavailable facts cik=%s error=%s", cik, type(exc).__name__)
            metrics, observations = {"facts_status": "unavailable"}, []
        record = {
            "ticker": ticker,
            "cik": cik,
            "prior_status": row.get("updated_status", ""),
            **finish(metrics, market.get(ticker.upper(), {}), policy),
            **adoption.get(ticker.upper(), {"societal_adoption_status": "unknown"}),
        }
        record["trend_status"] = classify_trend(record)
        record.update(foreign_interim.get(ticker.upper(), {}))
        record.update(workforce.get(ticker.upper(), {"scalability_status": "unverified"}))
        record["investment_growth_track"] = investment_growth_track(record, policy)
        record["coverage_cohort"] = coverage(
            observations, ipo.get(ticker.upper()), args.as_of, policy
        )
        record.update(integrity.get(ticker.upper(), {"integrity_status": "review_required"}))
        record["overall_status"] = (
            "excluded_trend"
            if record["trend_status"] == "persistent_downtrend_exclude"
            else "excluded_societal_or_lifecycle"
            if record["societal_adoption_status"] == "fail"
            else "watch_reversal"
            if record["trend_status"].startswith("reversal")
            else "unverified"
        )

        if record["integrity_status"].startswith("exclude_"):
            record["overall_status"] = record["integrity_status"]
        record["decision_reason"] = ";".join(
            filter(
                None,
                [
                    record.get("overall_status", ""),
                    record.get("warnings", ""),
                    record.get("missing", ""),
                ],
            )
        )
        results.append(record)
        evidence.append({"ticker": ticker, "cik": cik, "observations": observations})
    args.output.mkdir(parents=True, exist_ok=True)
    fields = list(dict.fromkeys(key for row in results for key in row))
    with (args.output / "quality.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(results)
    (args.output / "quality_evidence.json").write_text(
        json.dumps(evidence, default=serialize, indent=2), encoding="utf-8"
    )
    (args.output / "quality_manifest.json").write_text(
        json.dumps(
            {
                "as_of": str(args.as_of),
                "count": len(results),
                "policy": asdict(policy),
                "market_input": bool(args.market),
                "adoption_input": bool(args.adoption),
                "ipo_input": bool(args.ipo),
                "integrity_input": bool(args.integrity),
                "workforce_input": bool(args.workforce),
                "foreign_interim_input": bool(args.foreign_interim),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    LOGGER.info("Quality overlay complete count=%s", len(results))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
