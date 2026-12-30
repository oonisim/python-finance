# Market momentum scanner

Separately executable research application for price reversal, 63-/126-session
breakouts and repeated 252-session closing highs. The signals identify things to
investigate, not recommendations. They are separate from fundamental evidence
and the SEC EDGAR quality-growth application.

## Quick start

Python 3.11+; default history and local structured logging use the standard
library. From the repository root:

```sh
python -m market_momentum --start 2023-01-01 --as-of 2026-12-25 \
  --cache-dir cache/market-history --output output/market-momentum \
  --replay BE,ENR.DE,AI,COUR
```

Select an actual last completed exchange-local session date, not an intraday
partial price. `--as-of-instant 2026-12-24T20:00:00Z` adds an exact UTC cutoff;
it never extends the date interval. If an exchange's calendar cannot be certified,
its completeness is explicitly unknown. A retrospective adjusted series cannot
establish which exact historical data revisions were available that day.

Default scope is 156 research securities, not a complete market. The bundled
universe lists the 154 EDGAR overlay securities plus BE and ENR.DE from December
28, 2026. Use `--symbols BE,ENR.DE` or a newline list via `--universe FILE`.
For identical offline snapshots, rerun with the same dates, cache directory,
scope/policy and `--cache-only`. `--refresh` explicitly fetches new snapshots.
Yahoo's chart endpoint is unofficial, may fail, and has no guaranteed availability.
Explicit GBp/GBX pence quotes are converted to GBP at the Yahoo provider boundary;
raw and adjusted closes are both divided by 100, with original snapshots retained.
No credentials or paid entitlements are required. Outputs retain unavailable
symbols; exit status 2 when all sources are unavailable. Carry out a full
fundamentals/adoption/independent-demand check before treating a signal as actionable.

### Authorized CSV export

`--provider csv --history-csv FILE` takes the portable CSV v1 contract with required
columns: symbol,date,currency,adjusted_close,volume,source_url,exchange,exchange_timezone,
split_coverage,snapshot_id,fetched_at. Optional: raw_close,closed_at,split_date,
calendar_completeness,mic,adjustment_version. Dates ISO8601, timestamps timezone-aware;
sorted unique sessions per security; positive adjusted close; volume blank or nonnegative
integer; split coverage verified/unknown. Unknown coverage never confirms event volume. A last completed quote more than
seven calendar days before the effective requested cutoff is marked stale rather
than potentially producing an old buy-research signal; without a verified exchange
calendar this conservative guard does not prove the cause of the gap.
Concurrent fetches retain per-source SHA-256 and source records in the local cache;
do not commit raw observations or generated reports.

`--financial-evidence FILE` is a separately reviewed evidence input, not automatically
fetched from the market provider. Columns: symbol,reported_on,period_end,basis,source_url,
revenue,prior_revenue,eps,prior_eps,cfo,prior_cfo,period_start,prior_period_start,
prior_period_end,currency,currency_units,eps_basis,cfo_scope,reported_at. Use full currency
amounts, EPS per share with consistent accounting basis, compatible quarter/half-year/
annual/TTM periods, and either core or operating cash flow excluding customer funds.
Reports without release timestamps are conservatively eligible the following day.
Missing/unsupported data stays partial or unavailable.

## Shared telemetry (private git submodule; opt-in)

The public clone is usable without any private access. An authorized owner first runs:

```sh
git submodule update --init vendor/service
python -m market_momentum --start 2023-01-01 --as-of 2026-12-25 \
  --symbols BE,ENR.DE --output output/momentum --telemetry shared
```

The service gitlink pins the reviewed shared repository commit. Its provider owns
JSON logging, counters, histograms, traces, and lifecycle. The executable composition
root alone imports providers; no private implementation is copied into Finance.
The baseline runs stdlib logging only, without network telemetry even when OTEL
environment variables are set. To invoke the OTLP provider, install the private service
requirements and explicitly pass `--telemetry otlp --otlp-endpoint HTTPS_URL`;
no endpoint or external transport is configured by default. The endpoint must be
authorized; never include credentials in its URL. Shared/OTLP initialization failure
returns nonzero rather than silently switching to another mode. An explicit
`--service-test-root` can exercise separately restored source for diagnostics only;
it cannot establish authenticated pinned-submodule acceptance.

## Tests and verification

```sh
python -m venv .venv
. .venv/bin/activate
pip install -r market_momentum/requirements-dev.txt
python -m pytest
ruff check market_momentum market_data tests/market_momentum
pylint market_momentum market_data
```

See [design](doc/DESIGN.md) and [review](doc/REVIEW.md). Standards compliance,
independent review and actual source reproducibility are exit criteria, not optional
guidance. Replays use fixed thresholds and selected historical controls; they are
not validated signals of future investment returns.

For each run select a new or empty output directory to prevent mixing artifacts
from different runs. Use --policy config.json for explicit threshold overrides
matching fields in policy.Policy; the resolved policy and its SHA-256 are recorded
in the manifest. The code SHA-256 identifies exact scanner/provider Python files;
a dirty worktree is explicitly marked in the Git revision.

### Source-reviewed financial replay example

The sample at market_momentum/examples/sec_edgar_controls.csv contains C3.ai
(AI) and Coursera (COUR) direct, comparable quarter revenue and GAAP diluted EPS
observations from the earlier SEC EDGAR audit, with original accession-index URLs
and SEC filing dates. Quarter start/end and prior-year comparator use the disclosed
calendar fiscal-quarter endpoints. The cutoff defers date-only filing observations
until the following day; this does not imply exact earnings-announcement availability.
CFO is blank because the source audit has non-comparable trailing/other-period CFO;
this is explicitly partial evidence, not a fabricated quarterly cash flow or pass.
Add --financial-evidence market_momentum/examples/sec_edgar_controls.csv to the example
scan and inspect financial fields independently of price stage.

The hardened Yahoo cache binds each request metadata pointer to a retained
content-addressed retrieval-evidence file as well as the raw snapshot. Legacy
cache directories without those evidence files must be refreshed or replaced;
the application does not manufacture missing historical retrieval evidence.

For authorized shared-source diagnostic coverage tests, install the private
service's declared optional requirements, then set
MOMENTUM_DIAGNOSTIC_SERVICE_ROOT to the exact authorized service source root.
Run python -m pytest with pytest-cov for market_momentum and market_data and
branch coverage. Diagnostic tests remain skipped in an unauthenticated public
clone. This is not a substitute for validating the authenticated pinned submodule.
