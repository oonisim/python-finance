# EDGAR screening without AWS

## Objective

Find US-listed issuers with four consecutive quarterly revenue comparisons in a chosen year, each at least 5% above the same quarter a year earlier. Rank preliminary growth candidates by operating results and cash generation. **A candidate is not verified against analyst expectations until independent, comparable, dated evidence is provided.**

The pipeline runs locally against SEC bulk ZIPs and DuckDB. It does not make trades, access AWS by default, require an SEC API key, or fetch commercial estimates. It does not alter the existing [XML pipeline](../src/README.md) or [Athena queries](../aws/athena/query).

## Design

    CLI composition -> workflow -> normalize SEC -> typed facts
                                    evidence ----> pure evaluator
                                                        |
                                                  ScreenSnapshot
                                                    /        \
                                                 CSV       ScreenStore
                                                           /         \
                                                   DuckDB adapter    alternate capable store

    QueryService -> DuckDB query or Athena query (separate capability)

The pure policy evaluator has no database dependency. The persistence port accepts a
complete immutable snapshot; the DuckDB adapter only provides physical SQL schema,
parameter-bound inserts and an atomic replacement. The query port is a separate
capability, shared by the optional Athena adapter. Neither provider determines
eligibility, and Athena does not pretend to support local transactions or ingestion.

The query port accepts a trusted single SELECT and returns column names and rows
of strings/nulls. It is not a general SQL portability or security sandbox. The
DuckDB query adapter is read-only, and disables engine external file access and
unsigned extensions. Athena may query already published tables via an injected
authorized client; no remote upload or query is implicit.

The design follows [SERVICE_LAYER.md](https://github.com/oonisim/capability/blob/main/standard/system/SERVICE_LAYER.md).
See [DESIGN.md](DESIGN.md) for module ownership, verification and limits.

## Run

From the repository's `SEC/EDGAR` directory:

```bash
python -m venv .venv
.venv/bin/python -m pip install -r screening/requirements.txt

# Optional public SEC download. Reuse existing valid files; no silent refresh.
# Set your own contactable User-Agent, per SEC fair access guidance.
export SEC_USER_AGENT="Your Organization contact@example.org"
.venv/bin/python -m screening.download --output raw --quarters 2025q3 2025q4 2026q1 2026q2 2026q3 --snapshot

# Example uses already downloaded snapshots; replace filenames with actual paths.
.venv/bin/python -m screening.cli \
  --companyfacts raw/companyfacts-2026-12-23.zip \
  --tickers raw/company_tickers_exchange-2026-12-23.json \
  --quarterly raw/2025q3.zip raw/2025q4.zip raw/2026q1.zip raw/2026q2.zip raw/2026q3.zip \
  --year 2026 --as-of 2026-12-23 \
  --db output/edgar-v2.duckdb --output output

.venv/bin/python -m src.service.query_cli --provider duckdb --db output/edgar-v2.duckdb \
  --sql "SELECT cik,name,minimum_growth_pct FROM operating_candidates ORDER BY minimum_growth_pct DESC LIMIT 20"
```

Use one writer per cache directory; the downloader validates and atomically renames files but does not coordinate concurrent writers. The rolling archive contains public information available when downloaded. A historical run needs a recorded snapshot, not an archive downloaded later renamed to an older date. The quarterly Financial Statement Data Sets are grouped by filing date; a quarterly file may not exist yet. The Company Facts archive supplements more recent filings. Use `--ciks 104169,320193` to exercise a limited subset; the run manifest records that restricted scope. The data and database can be large and remain outside version control.

Athena support remains an optional injected-client query adapter. The caller must
supply a scoped, authorized short-lived session; no AWS access was exercised by the
screening workflow or tests. AWS remote queries may incur charges. See DESIGN.md
for the capability boundary and authorization.

Use a fresh output database when moving from the original feature-branch version:
the new provider materializes already-evaluated results as tables, not views.

## Inputs and evidence

SEC data supplies standardized consolidated USD facts. For each original 10-K/10-Q accession the application matches the current quarter against the comparable three-month period in the **same filing**. For fiscal Q4 it may derive the quarter from annual minus Q3 YTD, using the same revenue tag/currency and fiscal-year start, and preserving the YTD accession. Missing, conflicting or incomparable data does not pass. Four distinct consecutive report periods (70–110-day gaps) are required; duplicates or unusual calendars are not guessed.

The provisional inventory uses filing dates as a release-year proxy. Explicit time-zoned announcement evidence can override that proxy, including a prior-year release filed in January of the following year (as long as that filing was visible at the as-of date). The year and date gates in verified results use UTC announcement dates, not fiscal year labels. SEC standardized data alone may miss an earnings press release before filing, a report with only issuer-specific tags, or foreign 20-F/6-K disclosures. The current ticker snapshot can introduce survivorship bias; historic screening requires a point-in-time universe.

The configurable `policy.json` excludes known semiconductor/mining/data-center beneficiaries and large issuers at **CIK** level. SIC and symbol lists are nonexhaustive. A manual industry review must pass before any issuer is fully verified. This prevents relabeling an excluded issuer via another share class.

Operating gate: all four comparable GAAP operating income periods must be available, each current quarter operating income positive; the four-quarter total and latest comparable quarter cannot decline, and latest comparable year-to-date operating cash flow must be positive and nondeclining. These conservative proxies are not equivalent to normalized earnings; a company still needs source-backed core earnings review for non-operating gains, one-off taxes, acquisitions, cash timing, stock-based compensation, capitalized development and debt. Companies without standard operating income or cash flow facts remain unresolved. The preceding nine-month subtraction may be imperfect where annual and quarterly statements restate operations differently; review the underlying filing.

To verify candidates, supply all three CSVs with these headers via `--consensus`, `--valuations` and `--reviews`. Without these, `verified_screen.csv` is intentionally empty.

```text
# consensus.csv
cik,ticker,period_end,announcement_at,estimate_at,eps_actual,eps_estimate,actual_basis,estimate_basis,revenue_actual,revenue_estimate,currency,source_url,actual_source_url
# valuations.csv
cik,ticker,price_date,price_usd,ttm_gaap_eps,source_url
# reviews.csv
cik,review_date,industry_status,industry_source_url,social_status,social_source_url,core_earnings_status,core_earnings_source_url
```

- `period_end` is the actual fiscal quarter end; join on CIK/period and use the intended security ticker/earnings basis for every period. The quoted diluted GAAP TTM EPS must refer to the same security as its price.
- Announcement and estimate timestamps must be explicitly timezone-qualified ISO 8601 times. Estimate predates announcement. Do not manufacture a timestamp from a date-only or retrospective estimate. Exact timestamps and sources are supplied by the analyst; the program cannot independently validate a URL's contents or establish that an EPS comparison is authentic.
- EPS basis labels: `gaap_diluted`, `adjusted_diluted`, `gaap_basic`, `adjusted_basic`. Actual/estimate basis must agree, including split adjustments where applicable. Revenue values are unrounded **USD**, not millions. Rounding tolerance for the matched SEC revenue actual is max(US$10,000, 0.001% of revenue). Both actual EPS and revenue must meet or exceed their dated consensus; equality passes.
- Valuation: as-of share price > 0 and < US$200, positive TTM GAAP EPS, calculated P/E < 50, quote age ≤ 7 calendar days by default. Share price is split-dependent, not itself a valuation multiple. Latest review must be within 120 days (configurable). Industry, social contribution and core operating earnings statuses must be explicitly `pass` with supporting links; missing/conditional facts are not passes.
- External evidence uses provider/issuer sources available under the user's access rights. It is supplied, not fetched by this code. SEC EDGAR does not publish market analyst forecasts.

## Output and tests

- `issuer_screen.csv`: complete ticker-universe status for each CIK; missing report/operating facts and failed gates surfaced.
- `reports.csv`: original accession, fiscal period, matched revenue tag, comparison source, and operating/CFO facts.
- `growth_candidates.csv`, `operating_candidates.csv`: intermediate screens only.
- `consensus_matches.csv`: joined actuals and dated expected values per quarter.
- `verified_screen.csv`: only mechanically screened, profitable, valuation-limited, fully attested four-quarter matches.
- `run_manifest.json`: settings, input SHA-256 checksums and counts. The local database is rebuilt transactionally per run; public downloads are cached. DB commit and CSV/manifest publication are separate boundaries; rerun on output failure.

```bash
.venv/bin/python -m unittest discover -s tests -v
```

The synthetic fixtures cover normalization, policy decisions, fail-closed evidence, independent workflow injection, static layer boundaries, repeatability, and provider switching without AWS calls.

SEC sources: [financial statement data sets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets), [Company Facts APIs and bulk datasets](https://www.sec.gov/search-filings/edgar-application-programming-interfaces), [SEC access guidance](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data).

## Historical survivor continuation

Starting from the latest year's **verified** securities, run the configurable screen for each earlier year (2025, 2024, 2023, 2022 in the five-year example). Use point-in-time filing/announcement evidence, and use `--ciks` to restrict expensive fact processing to current survivors. The backward test is growth and earnings surprise, not a retrospective valuation/social investment backtest; current valuation, operating quality and issuer review select the initial set. Each run emits `history_quarters.csv`, distinguishing known growth/expectation misses from unverified evidence.

```bash
.venv/bin/python -m screening.history --candidates out2026/verified_screen.csv \
  --quarters out2026/history_quarters.csv out2025/history_quarters.csv \
             out2024/history_quarters.csv out2023/history_quarters.csv out2022/history_quarters.csv \
  --latest 2026 --earliest 2022 --ipos ipos.csv --output history.csv
```

For progressive execution, first provide just the 2026 and 2025 quarter files with `--latest 2026 --earliest 2025`. Collect the CIKs of rows whose `history_status` is `pass`, then run the 2024 single-year SEC screen using those CIKs only. Repeat with `--earliest 2024` and its quarter file; continue through 2022. This avoids processing eliminated securities in older years. The helper itself reads existing CSVs, not an automated data-fetch orchestration.

The history helper walks newest to oldest and stops each security at the first failed year or missing evidence. It checks period continuity across years. It will not exempt a newer issuer unless `ipos.csv` independently attests the IPO date and first public earnings date, with source links and matching first reported quarter. Pre-public years may then be exempt, but a missing later quarter cannot. A partially reported latest year is unverified. The helper evaluates supplied historical evidence; it does not fetch analyst forecasts, IPO dates or precompute all five years automatically.

## Enhanced quality and adoption overlay

See [quality/README.md](quality/README.md) for risk, lifecycle, IPO-cohort,
market-trend and independent-demand evidence workflows.
