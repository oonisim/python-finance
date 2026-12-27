# Market momentum scanner — design and acceptance

Status: design proposed for independent review; implementation must be judged against
the acceptance criteria below. Repository remains `oonisim/python-finance`.
Language: Python (Go is an equally valid later implementation of the portable contracts).

## 1. Goal and exclusions

Find listed securities whose **first sustained reversal, breakout, or repeated new
highs** merit company research, before widespread market recognition. Detect price
transitions independently of fundamental growth and distinguish observation from
investment recommendation. This does not buy, place orders, subscribe to paid data,
require an account, or claim a broad market was screened from a restricted universe.
The initial verification universe is the previous 154-company EDGAR overlay plus BE
and ENR.DE (156 listed identifiers), not a full European or global market.
A scheduled full universe is not part of this implementation unless separately requested.
Business qualification (social value, lifecycle, adoption, integrity, cash/growth/
scalability) remains in the independent EDGAR research application.

## 2. Requirements and bounded components

```mermaid
flowchart LR
  CLI[market_momentum.cli composition] -->|configure inject| QP[History provider]
  CLI -->|inject interface + policy + run context| W[scan workflow]
  QP -->|implements| QI[HistoryProvider contract]
  W -->|depends only on| QI
  W --> D[Pure price indicators & signal classification]
  W --> F[Pure as-of financial comparison]
  W --> R[CSV + JSON audit output]
  CLI -->|configured provider| TP[Telemetry provider]
  TP -->|implements| TI[Telemetry interface]
  W -->|emit typed observation| TI
  QP -->|emit boundary telemetry| TI
  TP --> O[local structured logs; optional configured OTLP]
```

Each module owns one concern. A provider may normalize concrete source payloads but
never choose investment signals or import application code. Indicator functions only
accept typed immutable session observations and policy. The CLI is the only sanctioned
composition root for concrete provider imports. No global client, SDK import,
service locator, environment probing or networking in policy/indicator modules.

## 3. Repository structure

```
finance repository/
  market_momentum/
    doc/DESIGN.md            # this document, acceptance criteria
    doc/REVIEW.md            # independent review and resolution record
    README.md                # command and operational instructions
    cli.py                   # explicit composition root and output
    workflow.py              # injected port and run context; use case orchestration
    indicators.py            # pure signal mathematics
    scanner.py               # pure stage classification
    fundamentals.py          # dated evidence, no future data
    replay.py                # historical transitions
    policy.py                # immutable injectable config
  market_data/
    interface/history.py     # provider-neutral domain contract (stdlib only)
    provider/yahoo.py        # optional public quote source adapter
    provider/csv_history.py  # authorized adjusted-price export adapter
  tests/market_momentum/      # BDD per responsibility; static import checks
  vendor/service/             # future pinned private shared service git submodule
  SEC/EDGAR/                  # existing app unchanged by this branch
```

The market-data port is reusable in Finance independent of the app and has its own
namespace; do not create a top-level `service` package that shadows the submodule
package. If the portable quote port is later moved into the shared service repo,
provide an explicit versioned migration with contract tests, not duplicate policy
code. The EDGAR-local `src/service` is not blindly overwritten. A single pinned
`vendor/service` clone root can support both executable composition roots.
For private repository authentication, never embed tokens. Public nonrecursive clone
can execute the core scanner with local logging; shared telemetry integration must be
explicitly enabled with the owner-authorized submodule and a pinned reviewed commit.
Do not copy private implementation into public Finance. If the team chooses to
require the private submodule unconditionally, document that public unauthenticated
recursive clones cannot access it. No implicit main-branch merges.

## 4. Language-neutral contracts

- HistoryProvider.history(symbol, start, as_of) -> History. Immutable `History`
  has canonical security identifier (ticker/exchange suffix for MVP), native ISO
  currency, source URI, ordered unique trading-day `Session` records (market-local
  date ISO8601, adjusted close positive finite, raw close optional, volume optional
  nonnegative int), disclosed split dates. The provider owns exchange/timezone mapping,
  price adjustments and dated caching; it may not infer missing prices/volumes. Invalid
  identities, duplicate dates, invalid values and unavailable sources must explicitly fail.
  Inputs must be completed sessions; call after the exchange close with the last
  completed session if running intraday. No partial bars as daily records.
- The portable CSV adapter consumes symbol,date,currency,adjusted_close,volume,source_url.
  Explicit adjusted-close semantics and data rights. CSV source may be IBKR authorized
  export or any equivalent provider. No real-time/historical entitlement assumed; the
  IBKR API does not provide the full Fundamentals Explorer. Yahoo chart endpoint is
  unofficial and may be unavailable. Source failure is unknown, not no-signal.
- Financial evidence CSV: symbol,reported_on,period_end,basis,source_url,revenue,
  prior_revenue,eps,prior_eps,cfo,prior_cfo. Currency, units, comparable period and EPS
  basis must be established in the reviewed source; do not pair half-year with quarter.
  Use only statements issued by the requested as-of. Positive-base YoY growth; signed
  EPS change records loss narrowing. Missing cash data is partial, never pass.
  Historical replay with a filing-date proxy is conservative and not an announcement-
  time guarantee. No current vendor estimates passed off as historical estimates.
- Outputs signals.csv, optional replay.csv, manifest.json. Each signal has security,
  currency, market session date, source, thresholds/indicators, stage and financial
  evidence status. Unknown metrics are blank; stage evidence retains actual event dates.
  Manifest has universe scope, as-of, start, policy and provider. Signal output and
  evidentiary data independent from telemetry, so a telemetry adapter cannot change
  decisions. These file contracts are consumable by another language; Python in-process
  protocol itself is not a cross-language transport.

## 5. Business rules (initial configurable thresholds, no backfit guarantee)

Trade-day windows: 50/200 MA, 63/126/252 session prior closing highs, event age 20
sessions, meaningful prior 52-week drawdown 20%, event-volume ratio >=1.5 vs previous
20 sessions, >=3 strict rolling 252-day highs within the observation window.

1. **Early reversal watch:** significant peak-to-trough drawdown, actual 50-day
   crossover in recent window, latest close remains above 50-day MA. Not every bounce
   is a turnaround; confirm using further stages and business evidence.
2. **Breakout watch / volume confirmed:** above rising 50-day average, recent strict
   close exceeding prior 63/126-day highs. Event volume relative to preceding 20
   sessions, no future/current-day contamination; unknown or split-affected volume
   stays watch, never confirms. Distinguish 63 and 126 counts.
3. **Repeated 52-week highs:** at least 3 strict rolling 252-day closing highs within
   20 sessions, rising 50-day MA above 200-day MA and latest price above 200-day MA.
4. **No signal / insufficient history / unavailable or stale:** mutually explicit.
   Shorter listed history can produce initial 63-day signal with sufficient history,
   but 252-day evidence remains unknown, not a false negative. Missing data cannot
   be assigned zero. No stock is automatically excluded as an investment because it
   lacks price history. Price and fundamentals are separate output dimensions.
5. **Replay:** every historical decision only uses observations on/before its date.
   Require sufficient warmup. Record state transitions, not every day of the same
   signal; include false reversals as well. Present historical examples as a
   rule demonstration, not a validated prediction/return or survivorship-free backtest.
   Later vendor restatements/corporate adjustments remain point-in-time limitations.

ENR and Bloom Energy historical examples are sanity checks, not optimization targets.
Current momentum candidates must still undergo fundamental, adoption, independent
demand, maturity, risk and ethics review. No trading or automated recommendation.

## 6. Logging and telemetry

Cross-boundary calls and run orchestration produce structured single-line JSON logs:
UTC timestamp, level, logger, message, process, processName, exception, run_id,
component, operation, provider, outcome, duration_ms, record counts and sanitized
error class. One run ID propagated to parallel workers. Severity and verbosity
configurable, default INFO. Do not log raw provider payload, credentials/account
identifiers, confidential portfolio, contact email, or URL query tokens. Output
symbols only in user's local logs; avoid high-cardinality metric labels.

Shared service telemetry interface, provider and lifecycle design will be maintained
in the existing private `oonisim/service` repository. Separate structured logging,
counter/histogram and span facets behind a stable port; concrete OTel SDK imported by
the provider only. Default local JSON/no egress. An authorized, explicitly configured
OTLP endpoint can be used via an optional provider; no default endpoint and no silent
network when env variables happen to be set. Bounded exporter timeout, flush/shutdown,
error/degradation locally; telemetry failure may not change market classification.
Run identifiers and trace/span context are observational only. If required telemetry
initialization fails, terminate explicitly; optional failure is visible as degraded.
MVP integration may use local logging while private shared capability is reviewed,
but must clearly distinguish provider implementation and optional OTLP verification.

## 7. Acceptance / exit criteria (all mandatory for completion)

| ID | Requirement | Measurable verification |
|---|---|---|
| A1 | Standards compliance, no waivers by default | Review against capability standard system SERVICE_LAYER.md, DESIGN.md, OBSERVABILITY.md, Python STANDARD.md, test STANDARD.md; document SHA. Ruff and Pylint 10/10; unresolved violations block completion. |
| A2 | Interface/provider isolation | AST layer tests include nested/relative imports; exact allowlisted composition root; application cannot import concrete providers, providers cannot import application, port cannot import provider/SDK. Test valid and invalid adjacent cases. |
| A3 | Correct price detection | BDD tests demonstrate strict prior high, true moving-average crossover, relative volume excludes event/unknown/split, repeated highs, short history, stale failure; no future bars in historical decision. |
| A4 | Financial timing and business separation | BDD tests assert later report not visible, missing evidence partial, negative EPS absolute change and compatible period. No purchase recommendation. |
| A5 | Reusable portable interface | Same fixture through Yahoo raw snapshot and CSV provider yields same classifications where inputs are equivalent; native currency retained. Contract tests compare output, invalid values and provider failure. |
| A6 | Observability | Parse each JSON log record, same run ID across workers, boundary success/failure/duration/count, no leakage; optional telemetry provider no egress by default and preserves deterministic result. OTel path tested with fake/local authorized exporter if implemented, otherwise clearly marked pending. |
| A7 | Real data verification | Fresh pull of exact reviewed branch, run 156-symbol restricted scope and report available/unavailable counts. Historical replay of ENR.DE, BE and both signal/failure transitions. Result CSV consistent across same cached snapshot. |
| A8 | Delivery | Design + review + test evidence in app doc; source-only git branch, no personal data/cache/API secrets. Shared private telemetry branch and pinned submodule integration gated on review. Main not automatically merged. |

Design review precedes implementation approval; reviewers record findings, remedies and
unresolved criteria in REVIEW.md. Do not conflate a test passing with every exit criterion
met. In particular, optional telemetry remote exporter and authorized submodule integration
must be explicitly scoped and independently verified when included in the release.

References:
- https://github.com/oonisim/capability/blob/main/standard/system/SERVICE_LAYER.md
- https://github.com/oonisim/capability/blob/main/standard/system/DESIGN.md
- https://github.com/oonisim/capability/blob/main/standard/system/OBSERVABILITY.md
- https://github.com/oonisim/capability/blob/main/standard/code/python/STANDARD.md
- https://github.com/oonisim/capability/blob/main/standard/test/STANDARD.md
- https://www.interactivebrokers.com/support/faq/content/obtain-fundamental-data-via-tws-28236450
- https://opentelemetry.io/docs/languages/python/exporters/

## 8. Independent design review amendments (mandatory refinements)

Review found the concept sound but identified blockers. Amend the earlier requirements
as follows; these refine and supersede ambiguous date/evidence language above.

### Temporal contract and source integrity

- CLI accepts an explicit UTC `--as-of-instant` or a user-selected last-completed
  exchange-local session date; date-only mode may not silently include a live bar.
  Record exchange timezone/MIC when available; ticker alone is not a durable identity.
  If MIC mapping is unavailable, record provider exchange metadata and label it
  unverified, not join to another security. Historical replay uses only closes
  preceding the requested session cutoff. A same-day report without exact timestamp
  is conservatively eligible the following day, not at that day's market close.
- Preserve raw snapshots and their SHA-256, provider retrieval instant, adjustment
  version (unknown if not documented), security universe hash, policy hash, code
  revision, normalized source lineage. A later downloaded Yahoo adjusted series is
  a retrospective diagnostic, not contemporaneous point-in-time evidence. Do not
  claim performance, survivor-free precision or that the exact data existed historically.
- An exchange calendar or trusted expected session list is needed for full
  missing-session assurance. If absent, label calendar completeness unknown; detect
  duplicated/unordered dates and implausible intervals, but do not call missing
  weekdays holidays. No signal with insufficient warmup is distinguished from no signal.
- Market-history CSV v1 adds exchange, exchange_timezone, raw_close (optional),
  split_date or separate corporate-action table, split_coverage (verified or unknown),
  snapshot_id, fetched_at. Source without confirmed corporate-action coverage cannot
  volume-confirm a breakout. Validate finite price/volume, comparable units, currency
  and strictly ascending unique sessions; invalid row is not silently skipped.
- Financial evidence adds current/prior period starts/ends, ISO currency, currency
  units (full amounts; EPS per share), explicit EPS basis, and source release timestamp
  or date-only conservative next-day availability. Customer-liability driven CFO is
  not ordinary core cash flow (Wise and similar financial issuers); mark this category
  and require separately reviewed core cash evidence. Unknown basis/scope is partial.
  Never use a newer period or restatement to backfill a prior signal.

### Signal refinements

- Reversal requires a qualifying trough after the prior peak and a genuine 50-day
  crossover after that trough, within the event window, not an unrelated old drawdown.
- Breakout is not confirmed simply because a prior event exists: current adjusted
  close must hold the latest breakout level and be above rising trend. A failed
  breakout is an explicit state; nonconfirming volume is watch only.
- The 252-day repeated-high rule needs the entire event window after warmup (252
  preceding sessions for each event); otherwise label 52-week count partial/unknown.
  Equal highs are not new highs, and price gaps/split metadata uncertainty are surfaced.
- Demonstrate the same fixed parameters on ENR/BE and predefined controls from the
  156 symbol universe (losses, no signal, failed breakouts). These are diagnostics,
  not validation of future hit rates. Quantitative predictive evaluation requires
  preregistered point-in-time universe, independent holdout/windows and outcome metrics.
  Do not tune thresholds on known winners or declare false-positive rates from the
  current survivors.

### Release stages

A design review may be accepted after these blockers are addressed in the contract.
A baseline application release requires A1–A7 within its stated local-logging scope;
shared service integration is a separate mandatory end-to-end exit gate before the
full user-requested release. Use service-owned typed ports/facade, provider SPI,
explicit composition of local and OTLP providers, no app-side duplicate interface,
bounded lifecycle, and an authenticated pinned Git submodule. Verify the private
service namespace does not shadow the existing EDGAR local service package, run
EDGAR regression tests, and verify tests with both providers using safe fake/in-memory
exporter. No silent downgrade when explicitly requesting shared/OTLP service.
The source-only public clone may exercise a documented local baseline, but its success
does not certify shared integration. A claim of full completion is forbidden while
the integration or a mandatory standard-compliance test remains unverified.

### Final review clarifications (design PASS for implementation)

A6 explicitly includes initiator type, deployment/environment and host/container
identity as appropriate, run/trace correlation and lifecycle start, readiness,
execution success/failure and shutdown events with ordered assertions. The shared
service owns these fields and redaction; workload policy remains independent.
A8 reviewed design, review record, test/delivery evidence and clean source-only
commit apply to the baseline as well as full integration. Full release still
requires verified shared service gitlink and EDGAR regression. Design review
approval is not implementation approval.
