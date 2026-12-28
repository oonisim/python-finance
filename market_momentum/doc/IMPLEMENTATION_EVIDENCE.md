# Momentum scanner implementation evidence — 2026-12-28

**Status: implementation candidate; NOT full release accepted.**
Design independently re-reviewed and passed prior to implementation. No main
merge. Acceptance is strict; incomplete coverage and authenticated submodule
verification prevent a claim that every mandatory standard is met.

## Design and review

- Design commit 3ffce826c726dd82d6ffeb0adc3580758fb2d3da precedes implementation.
- Capability standard revision fe00a00c602909519126038405d90f09a3e9c75d.
- Independent code review identified lifecycle cleanup, import aliases/re-exports,
  immutable input hash, stale output, dirty code revision, and split financial
  assessment issues. Repairs and boundary review in APP_REVIEW.md, CORE_REVIEW.md,
  PROVIDER_REVIEW.md. Static AST tests exercise nested/relative imports, exact
  executable root, forbidden composition re-exports and dynamic import aliases.
- Final interface is HistoryProvider.fetch(symbol, start, end, as_of_instant=...).
  Provider returns immutable history with source hash, exchange-local timing,
  corporate action coverage, validated inputs. A conservative stale safeguard
  marks a last quote more than seven calendar days before effective cutoff as
  stale; unknown exchange calendar does not prove cause or holiday.
- The reusable workflow, pricing rules, financial evidence, replay, output
  and service/adapter boundaries remain distinct. Finance mounts the shared
  private service at vendor/service as pinned gitlink, not copied source.

## Verification results

| Exit criterion | Evidence | Status |
|---|---|---|
| A1 standards | Ruff all pass, Pylint 10.00/10 for new production/test source; 72 tests passed. Coverage 972/1079 statements (90.08%), 222/280 branches (79.29%), 87.86% combined. | **Partial; full path coverage incomplete, particularly provider error paths and shared composition.** |
| A2 architecture | AST positive/negative boundary tests; exact CLI composition; no market SDK in application contract; shared service-owned telemetry interface. | Verified for current public source. |
| A3 price | 30 core tests, strict prior highs, recent trough/true crossover, failed breakout, full warmup, volume split/unknown, cutoff and replay. | Verified tested cases; one defensive scanner branch unreachable under validated nonempty History. |
| A4 financial | Date-only filed observation deferred to next day; timestamp, currency/period/EPS basis validation; 24 real source-reviewed AI/COUR example rows; quarter CFO unavailable. | Verified rules/examples, not a complete all-security financial overlay. |
| A5 reusable | Synthetic equivalent Yahoo/CSV price fixtures, native currency and source SHA validation; route different implementation through same port. | Verified tested cases; no live IBKR API. |
| A6 observability | Local/shared diagnostic 156 price CSV byte-identical, structured lifecycle/trace/run_id; failure span status error; default egress-free (socket audit); service SDK in-memory exporter tests 5 pass. | Partial: actual authenticated submodule checkout and external OTLP collector unverified. |
| A7 source verification | Actual 156/156 downloaded histories and repeated cache-only scan; 440 stage transitions across BE, ENR.DE, AI, COUR. | Verified restricted scope; later adjusted history not contemporaneous, split/calendar coverage unknown. |
| A8 delivery | Source-only feature branch; raw market cache and generated reports excluded; private repository gitlink points to 6979abdcb54fb258395eafb8ca5c59b14a2b1543. Existing EDGAR regression 37/37. | Private auth verification remains blocked; no automatic main merge. |

Public command:

    python -m market_momentum --start 2023-01-01 --as-of 2026-12-25 \
      --cache-dir cache/market-history --output output/momentum \
      --replay BE,ENR.DE,AI,COUR \
      --financial-evidence market_momentum/examples/sec_edgar_controls.csv

The initial scan and cache-only rerun use the 154 previously researched listed
identifiers plus BE and ENR.DE. 156/156 price histories available. As-of Dec 25
2026; providers return only completed local sessions. The actual outputs:

| Price classification | Count |
|---|---:|
| Repeated 52-week closing highs | 13 |
| Held breakout watch | 15 |
| Early reversal watch | 13 |
| Failed breakout | 29 |
| No qualifying signal | 86 |

All chart-provider split/calendar coverage remains unknown, so no volume-confirmed
breakout is claimed. Fixed rule historical transitions across the four controls:
139 failed breakouts, 93 breakout watches, 62 early reversals, 60 repeated highs,
82 no-signal and 4 insufficient-history transitions (440 total). No threshold
optimization or performance/false-positive-rate claim. Price-only local/shared
diagnostic signals.csv SHA256 ad78d87186c8727cf6c67b8842ca8f089786f387d45f5733c090461bd04ea630.
Price-only replay.csv SHA256 e7821d1ba4e2ede63045f864b1a37a3183195196837f3d9386a5047814bf8323.

### Actual financial overlay

The earlier SEC audit contains direct matched quarterly revenue and GAAP diluted
EPS observations for AI and COUR. The example CSV has 24 public factual rows
and original SEC accession index links; use the SEC filing date conservatively
rather than invent release timestamps. No quarterly CFO was reconstructed from
incompatible trailing values. The real 156-security replay with the example
input retained exactly the same price stage counts: 2 current partial and 154
unavailable financial statuses. Among 440 historical transitions, 174 have
eligible partial EPS/revenue observations; 266 have no eligible supplied financial
evidence.

Latest AI quarterly reported revenue -29.15% year-on-year, EPS change +0.23
(loss narrowed), still no price signal. COUR reported revenue +93.98% and EPS
change -0.05 (loss worsened); price early reversal watch. Acquisitions/mix can
distort growth; financial status is partial, not quality-growth acceptance.
These are sourced diagnostic examples, not a complete financial investment screen.

### Private integration limitations

Authenticated private Git clone returned no credentials in the Dot Cloud.
Exact private service source at the reviewed commit was independently restored
through the GitHub connector in a separate temporary location and exercised
through the documented CLI diagnostic source-root option; no private
implementation included in Finance. Default local mode emits no remote telemetry.
Shared mode without the private checkout fails explicitly, status 2. External
collector was deliberately not contacted. A genuine authorized recursive clone
is still required to verify the pinned gitlink end to end. The EDGAR app is
unchanged here; existing tests pass, future EDGAR shared telemetry migration is
not asserted complete. Full A1/A6/A8 mandatory acceptance remains blocked.

## Targeted follow-up verification (supersedes earlier coverage limitation)

Candidate commit 6da465881d653efc5c0928809e614c01547f4cfe was independently
read back via a fresh public clone: exact HEAD, mode-160000 gitlink, clean
workspace, 72 tests passed, 156 histories and 440 transitions with the source-reviewed
financial example. This follow-up strengthens the acceptance evidence.

- **Finance source:** 138 BDD tests passed, Ruff all checks passed, Pylint
  10.00/10. Exact combined measured coverage is 1117/1117 executable statements
  and 292/292 branches (100%) across all new market_data and market_momentum modules.
  Verified with explicitly authorized diagnostic private source and optional SDK
  installed, including actual shared local provider and fake OTLP transport tests.
  The public clone runs without private source; the two diagnostic tests skip
  unless the operator supplies an authorized root. All production function
  signatures declare typed parameters and returns.
- Provider-level 70 tests cover all 411/411 statements and 122/122 branches;
  core price/fiscal rule tests: 35, all 311/311 statements and 96/96 branches.
  Removed redundant unreachable conditions instead of constructing invalid
  histories contrary to the immutable nonempty contract.
- Corrected cache point-in-time metadata integrity: cached retrieval metadata
  must byte-match its archived content-addressed evidence in addition to the raw
  payload hash. Corruption/tampering fails closed (this is local integrity, not
  cryptographic source attestation). Old caches without archive evidence must
  be refreshed. Malformed UTF-8/zone source data becomes typed failures.
- Financial evidence is preserved via atomic replacement and SHA-256 verified on
  the exact bytes parsed, not a second mutable file read. Code identity recorded
  before execution. Explicit empty universe, invalid worker bound, duplicate
  security and invalid replay scope reject without broadening the request.
  Cancellation and unexpected errors retain structured shutdown status/redaction.
- Shared telemetry records source bytes, history sessions and securities using
  separately named metrics/units, not mislabeled counts. Fake OTLP factory
  and transport failure/close tests prove explicit configuration and independent
  classification outcomes. No real collector or socket contacted in these tests.
  The shared-source replay is diagnostic, not a genuine authenticated clone.
- Fresh Yahoo download into the hardened cache produced exactly 156 raw JSON
  snapshots, 156 archive evidence JSONs and 156 request metadata pointers; all
  sources available. Repeated cache-only local and shared diagnostic execution
  produced the same aggregate stage counts and 440 transitions as above.
  Financial-inclusive signals.csv and replay.csv each identical between modes:
  signals SHA256 a1b1e89d9aba9b78fc257829ca228e5bd1488aff94a0ca8210126def8772ef11;
  replay SHA256 7889f64e90d57c21bec069621dee4baa3d24b237b782cab33fa266aff9b9c48d.
  Shared JSON lines: 1414 total, 631 correlated logs, 470 duration metrics, 156
  source byte metrics, 156 session count metrics and 1 security count metric;
  one propagated run ID and one trace ID on event records. Price/financial
  quality remains independent of telemetry provider.

**Remaining acceptance limitation:** all measured Finance statements/branches
are now covered, and static/documentation/lint checks passed. A6/A8 authenticated
private recursive submodule checkout and actual authorized external collector
remain unverified. The tested private source was independently restored at
exact pinned commit; no private code is included in public Finance commits.
Separate private service delivery evidence does not establish the full combined
deployment acceptance, nor does this branch migrate existing EDGAR to shared
telemetry. The optional modern SDK emits known deprecation warnings for private
service import paths; its reviewed pinned version and in-memory exporter test
remain the supported compatibility evidence. No main merge or production
collector activation is requested.
