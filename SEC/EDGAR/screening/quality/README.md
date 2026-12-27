# Quality growth and independent demand overlay

This supplements the established EDGAR screen, preserving historical consensus and
sector review rather than pretending an incomplete screen establishes a recommendation.
The primary research question is whether a growing, not-yet-mature company solves a
fundamental social problem (novel mechanism or critical enabling input) with proven
independent adoption. Quantitative quality, liquidity and integrity are distinct gates.

## Run from SEC/EDGAR

```bash
python -m venv .venv
.venv/bin/python -m pip install -r screening/requirements.txt -r screening/requirements-dev.txt
export SEC_USER_AGENT="Organization contact@example.org"
# ledger.csv contains ticker,cik fields; the older candidate ledger works unchanged.
# Use current-year preliminary candidates and a dated IPO/foreign-listing watchlist,
# NOT just five-year survivors; all US-listed tickers can be seeded from SEC exchange JSON.
.venv/bin/python -m screening.quality.download --ledger ledger.csv --cache raw/quality/2026-12-28
.venv/bin/python -m screening.quality.market_download --ledger ledger.csv \
  --cache raw/market --as-of 2026-12-28 --output output/market.csv
.venv/bin/python -m screening.quality.cli --ledger ledger.csv --cache raw/quality/2026-12-28 \
  --market output/market.csv --as-of 2026-12-28 --output output/quality
.venv/bin/python -m pytest -q tests
```

Optional CSV evidence inputs:

- `--ipo`: ticker,ipo_date,first_report_period_end,first_announcement,source_url,first_report_source_url
- `--adoption`: ticker,review_date,impact_status,adoption_status,impact_pathway,problem,mechanism,
  users,use_case,selection_reason,adoption_evidence,limitation,impact_source,adoption_source,
  lifecycle,lifecycle_evidence,lifecycle_source
- `--integrity`: ticker,review_date,decision,evidence,source_url
- `--market`: ticker,metric,date,value,source_url. Vendor-independent; add dated CDS spreads
  in basis points only when available. An unavailable metric remains null, never zero.
- `--policy`: JSON with overrides for QualityPolicy fields. See evaluation.py.

Conservative adoption decisions require both impact and actual adoption source-reviewed
pass, lifecycle recognition or expansion, and source-backed real users, use, reason and
limitations. Initiation is a research watch, maturity/decline are out of this mandate.
Integrity decisions: linked_customer_financing and material_conduct_problem are documented
exclusions; independent_demand_verified is a review pass, not a guarantee of no wrongdoing.
Unknown cases require review. Read contracts, funding, counterparty disclosures and audit
notes; numerical proxies cannot prove circularity. Do not conflate ordinary customer
investments with confirmed seller-financed demand.

## Methods and limitations

- Original 10-K/10-Q USD facts only; as-of filters prohibit look-ahead. Fiscal Q4 EPS is
  not annual EPS minus YTD EPS (weighted share denominators differ). Missing Q4 direct
  EPS is flagged. EPS percentage requires positive prior and current EPS.
- TTM additive flows: annual plus latest fiscal YTD less comparable prior YTD. Original
  annual and YTD accession provenance retained; compare years on the same concept.
  FCF=CFO minus cash PP&E payments; no capex fact is not zero. Cash runway uses
  unrestricted cash divided by annual negative FCF (not a forecast; excludes marketable
  securities, restricted cash, refinancing, contractual commitments). Net debt requires
  all debt components; where partial, calculate labelled lower bound only.
- ROE uses TTM reported net income divided by annual-average positive equity. This can
  include non-operating gains; operating income, operating cash, gross profit and FCF
  are assessed independently; leverage can inflate ROE. Operating/cash growth gaps,
  DSO proxy (closing AR / TTM sales * 365), AR vs revenue, cash conversion and dividend
  coverage are warnings, not fraud findings. Financial firms need sector-specific review.
- Shorter public history: a separately sourced IPO and first public report plus every
  consecutive comparable quarter since listing; 4–19 is not equivalent to 20; 1–3
  quarters are early watch. Missing data isn't evidence of a new IPO. Foreign 20-F/6-K/
  40-F, IFRS and non-USD reports require independent normalization; excluded from this
  mechanical US GAAP 10-Q/10-K overlay, not presumed to fail. Private issuers are IPO watch.
- Deliberate growth-investment losses are tracked separately: revenue growth and positive
  or improving operating cash, adequate cash runway and evidence of sustainable customer
  acquisition, unit economics, capital allocation and independent adoption are necessary.
  This is a watchlist, not a financial pass; a loss-to-profit transition or narrowing
  loss is not comparable positive EPS growth. No automatic investment recommendation.
- Yahoo public chart endpoint is unofficial, optional, and can be unavailable: dated
  USD stock close, adjusted-close trends, cash distributions over 12 months; avoid split
  affected dividend calculations. The 1/3/6/12-month returns and 50/200-day MA rules are
  transparent provisional heuristics. Reversal is separate watch, not a purchase signal.
  For IBKR use authorized/exported market observations; real-time/historical market data
  may require subscriptions (no automatic subscription or order). No universal free CDS
  feed assumed. Data source and date retained. Sources:
  [SEC companyfacts API](https://www.sec.gov/search-filings/edgar-application-programming-interfaces),
  [IBKR market data](https://interactivebrokers.github.io/tws-api/market_data),
  [IBKR dividends](https://www.ibkrguides.com/traderworkstation/dividend-column.htm).
- The original policy now explicitly permits copper-focused miners for review (SCCO,
  FCX, HBM, ERO, TGB); other mining exclusions remain. Mature diversified miners and
  ordinary consumer retail/beverages, ENPH and legacy exclusions remain outside scope.
  This is not a loophole for automatic acceptance of cyclical copper producers.
- No 20F/6K conversion, consensus vendor integration, or counterparty-network extraction
  is claimed. The earlier consensus/valuation screens still require their independent
  dated evidence. Quality results are review records, not a verified stock shortlist.
  The adoption/integrity inputs must be researched, not generated from financial ratios.

Outputs: quality.csv (reasons, numerical values, source evidence status, independent
cohorts), quality_evidence.json (accession-level values), quality_manifest.json (run policy).
Cached raw source data, review inputs and generated outputs stay out of Git. A rerun uses
the corresponding immutable dated cache; a newly downloaded snapshot is not a reconstructed
historical snapshot. The repository contains no user portfolio, credentials or tokens.

Design: SEC and optional market acquisition live in service provider adapters; CLI is
the explicit composition root; normalization, evaluation, cohort, trend and review policy
are pure application modules. Static AST boundary tests enforce dependency direction.

### Labor-light operating scale

`--workforce` accepts a specifically reviewed annual comparison CSV:
ticker,period_end,prior_period_end,source_url,comparable_basis,workforce_definition,
average_fte,prior_average_fte,revenue,prior_revenue,gross_profit,prior_gross_profit,
operating,prior_operating,cfo,prior_cfo,volume,prior_volume,personnel_cost,
prior_personnel_cost,includes_outsourcing. Both boolean labels are yes/no. Use like-for-like
average FTE, consistent accounting currency and workforce scope, full personnel costs
including external contractors where evidenced, and real volume (not price only).
Growing revenue, gross profit, operating income, CFO and volume per FTE should be reviewed
with full per-unit cost. Staffing and contractor cost growing as fast as sales merits
review; a temporary expansion investment is not automatically a failure. Expense tags
(R&D, SG&A, stock compensation, labor if disclosed) are separate proxies, not all fixed
costs or all wages. Missing annual workforce evidence stays unverified; do not infer
FTE from SEC monetary tags or use unrelated TTM revenue as the annual denominator.

### Foreign reporting: 20-F / 40-F / 6-K

Foreign SEC companyfacts are parsed separately by original accession, taxonomy
(US GAAP or IFRS), currency and genuine duration (annual, half-year or quarter).
No half-year is treated as a quarter. Per-share units/scales must be verified against
the original statement before valuation; country-specific reporting and customer
funds/regulated financial institutions require specialist review. 20-F and 40-F annual
results supply comparable annual facts; a 6-K qualifies for financial comparison only
when its tagged fact or reviewed financial statement establishes the relevant period.

Inventory actual filings, including untagged 6-K releases and their SEC exhibit index:

```bash
.venv/bin/python -m screening.quality.foreign_inventory --ciks 2099039,1322422,1853860,878518 \
  --cache raw/submissions/2026-12-28 --since 2022-01-01 --as-of 2026-12-28 \
  --output output/foreign-filings.csv
```

The recent submissions inventory does not guarantee full archived SEC history; older
submissions archives listed by SEC require further fetching. All 6-Ks are marked
needs_document_review; share buybacks and other events are not earnings releases.

When companyfacts lacks the tagged interim release, use a *reviewed* source excerpt
with `--foreign-interim` CSV columns ticker,period_end,prior_period_end,filed,basis,
currency,source_url, each of revenue, eps, operating, income, cfo, capex, gross_profit,
transaction_revenue, customer_funds_change, net_interest and matching prior_ fields.
Use full currency units, not millions; EPS per share, not cents. Do not automatically
rank SEC foreign funds/payments company cash flow as freely disposable cash. Customer
funds liability changes can be subtracted as a separate cash flow proxy, not a fully
normalized core FCF. The program preserves source and inter-period basis and does not
claim foreign quarter history or an audited consensus pass. Untagged 6-K exhibit
normalization is source-reviewed, not a universal autonomous HTML parser.

Add `--download raw/foreign-documents` to acquire the original SEC annual filing and
filing index for selected issuers. To fetch a specific 6-K (not every event filing),
supply `--accessions 0000950142-26-003018` with the same command. Associated exhibit
content still needs to be reviewed from the index where applicable. Document retrieval
is separate from financial normalization.
