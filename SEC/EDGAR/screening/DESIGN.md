# Screening boundaries and verification

The principal rule is: **normalize authoritative facts; evaluate one business policy;
persist the resulting snapshot without reinterpreting it.** A database implementation
must never become an investment-policy authority.

## Ownership and dependencies

| Module | Concern and allowed dependencies | Explicitly forbidden |
|---|---|---|
| screening.model | Immutable financial report and policy values; stdlib | SQL, I/O, SDK |
| screening.normalization | SEC raw facts → comparable quarter; model + stdlib | Investment decisions, DB, HTTP |
| screening.sec_input | Dated archive/ticker inventory and checksum; normalization types + stdlib | Investment eligibility, DB |
| screening.evidence | Explicit dated external evidence, parsing and unknown states; stdlib | SDK calls, fabricated estimates |
| screening.evaluation | Single authority for independent screening gates; model/evidence + stdlib | Storage, clocks, configuration discovery |
| screening.results | Convert decisions into named snapshot data; evaluation + port | SQL, concrete providers |
| screening.workflow | Coordinate file inputs, pure decisions, persistence and export; interfaces + application modules | Provider imports, AWS |
| screening.cli | Executable composition root config and resource lifecycle | Policy evaluation |
| screening.history | Historical continuation and IPO evidence | SQL, SDK |
| screening.download | Explicit public SEC cache acquisition | Business rules, credentials other than contact User-Agent |
| src.service.interface | Stable stdlib-only value objects and query/persistence contracts | SDK, provider, app |
| src.service.provider | SDK lifecycle, physical schema, error and result translation | App, investment policy |
| src.service.database | Exact sanctioned provider selection/wiring root | Business rules |
| src.service.query_cli | Exact sanctioned read-query entrypoint | Business rules |

A provider change affects schema mapping and adapter tests, not financial policy or the
workflow. A threshold change affects configuration/policy tests, not the database
provider. AST boundary tests inspect imports at any nesting level and package-relative
imports, with an explicit composition allowlist.

## Contracts and failure semantics

- Report preserves original accession, current/prior comparable revenue, operating
  income and YTD CFO. Unknown is None; no zero imputation. Conflicts do not choose
  an arbitrary observation. A report date and observation date are separate.
- Evidence carries immutable dated security estimates, current valuation and issuer
  review. A valid timestamp is explicitly zoned; malformed, ambiguous or missing evidence
  cannot satisfy the verified gate. Evidence URL shape is not source authentication.
- ScreenSnapshot explicitly names the nine output artifacts. ScreenStore replaces all
  atomically or rolls back. It does not support generic CRUD/schema commands.
- QueryService accepts trusted SELECT, text/null response, stable service error types.
  Engine dialects and transactional writes are not part of this shared contract.
- The CLI injects policy, temporal scope, job correlation and clock. Each screen emits
  start/completion/failure and sanitized exception category. The manifest stores source
  hashes and counts. Unknown evidence is neither a verified pass nor a known miss.
- A local database commit and CSV/manifest export are not one distributed transaction.
  A failed run must be rerun; do not use incomplete artifacts as authoritative.

## Security and operations

The workflow does not request API keys, AWS privileges, trade permissions or paid data.
SEC contact attribution is passed in at the download boundary; never commit contact
details. DuckDB disables engine access to external files and unsigned extensions for
this scoped application; use only trusted SELECT, not arbitrary end-user SQL.
Athena is only a query provider; use explicitly authorized scoped short-lived credentials,
pass a client in the composition root, and avoid broad policies. Live AWS tests are
opt-in, not part of CI. Logs must never contain SQL, evidence rows, private paths,
tokens, raw provider errors or credentials. Source evidence itself remains local.
No retries of ambiguous writes; SDK-managed transient retries are configuration-owned.
A local one-shot CLI has no long-running container, network server or orchestration
health probes; process exit status, logs and output manifest provide its execution evidence.

## Standards mapping

- [SERVICE_LAYER.md](https://github.com/oonisim/capability/blob/main/standard/system/SERVICE_LAYER.md):
  ports/adapters, explicit composition, capability separation and AST enforcement.
- [DESIGN.md](https://github.com/oonisim/capability/blob/main/standard/system/DESIGN.md):
  responsibility boundary, source authority, dependency direction, defensive unknown state.
- [implementation_note.md](https://github.com/oonisim/capability/blob/main/standard/system/implementation_note.md)
  and [Ken Thompson](https://github.com/oonisim/capability/blob/main/standard/system/ken_thompson.md):
  one normalization/evaluation mechanism, no duplicate provider policy.
- [SECURITY.md](https://github.com/oonisim/capability/blob/main/standard/system/SECURITY.md):
  scoped resources, explicit authentication, no credentials in source or logs.
- [OBSERVABILITY.md](https://github.com/oonisim/capability/blob/main/standard/system/OBSERVABILITY.md)
  and [DEBUG.md](https://github.com/oonisim/capability/blob/main/standard/system/DEBUG.md):
  correlation and reproducible manifest; no deployment telemetry required for CLI.
- [HYPOTHESIS_TEST.md](https://github.com/oonisim/capability/blob/main/standard/system/HYPOTHESIS_TEST.md):
  distinguish evidence, preliminary screen and independently verified decision.
- [PA.md](https://github.com/oonisim/capability/blob/main/standard/system/PA.md),
  [PLAN_CHAOS_MONKEY.md](https://github.com/oonisim/capability/blob/main/standard/system/PLAN_CHAOS_MONKEY.md):
  no server or distributed deployment in this change; live failure injection not applicable.
- [singleton_configuration_manager.md](https://github.com/oonisim/capability/blob/main/standard/system/singleton_configuration_manager.md):
  per-run config is injected, no shared mutable singleton needed.

Code conventions and coverage are evaluated separately from architectural conformance;
a passing behavioral suite does not establish complete code-style or branch coverage.
