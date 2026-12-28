# Core momentum modules — boundary-leak review

Basis: `capability/standard/system/DESIGN.md` (responsibility boundary and dependency
direction); `SERVICE_LAYER.md` (interfaces and application policy); Python STANDARD
(module boundary validation), test STANDARD (measurable BDD). Source review only;
implementation acceptance still depends on integrated gates.

| Module | One owned concern | Allowed imports / reverse dependency forbidden | Responsibilities excluded | Boundary leak |
|---|---|---|---|---|
| policy | Immutable window/threshold validation | stdlib only; concrete providers, history interfaces and infrastructure must not import policy | No quotes, math execution, provider assembly | None |
| indicators | Pure numeric price/volume evidence | stdlib, history session interface and policy; concrete providers and contracts must not import application calculations | No classification, workflow, output or external fetch | None |
| scanner | Stage decision and evidence projection | stdlib, history interface, pure indicators and policy; providers and contracts must not import scanner | No downloads, filing analysis, trading or I/O | None |
| replay | Prefix-only traversal and stage transitions | stdlib, history interface, scanner/policy; upstream scanner and adapters do not import replay | No query, indicator reimplementation or predictive backtest claims | None |
| fundamentals | Source-reviewed fiscal evidence validation and as-of comparison | stdlib, CSV and filesystem path; price scanner/providers/contracts do not import fundamentals | No remote research, price policy, trading or report generation | None |
| tests/test_signals | Synthetic regression assertions for price/replay policy | test framework, public pure functions and immutable fixtures; production does not import tests | No provider or network activity | None |
| tests/test_fundamentals | Synthetic fiscal timing/comparability assertions | test framework, tempfile and public fiscal API; production does not import tests | No network, market history or investment recommendation | None |

The only lint suppressions in the core modules are scoped
`too-many-instance-attributes` on immutable DTO/threshold schemas. The field sets
are the documented portable evidence schema, not multiple behavioral concerns.

Scanner consumes only nonempty History values validated by the stable port. The old
defensive empty-history fallback was removed rather than bypassing immutable validation
to fabricate coverage; empty observations are a provider-contract rejection.

Financial evidence now optionally pins a lowercase SHA-256 digest, reading bytes once
and parsing only that verified snapshot. This preserves provenance under a source-file
change while retaining input/storage responsibility in the loader rather than workflow.
