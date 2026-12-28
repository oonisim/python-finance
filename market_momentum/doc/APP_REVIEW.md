# Application boundary and compliance review

Standard reference oonisim/capability commit fe00a00c602909519126038405d90f09a3e9c75d:
system DESIGN / SERVICE_LAYER / OBSERVABILITY, code/python/STANDARD and test/STANDARD.

Boundary-leak checks (SERVICE_LAYER Architecture and Dependency Rules):

| Module | Responsibility and permitted dependencies | Prohibited responsibilities/imports | Result |
|---|---|---|---|
| workflow | Injected market-data port, domain policy/scanner/replay/fundamentals, stdlib concurrency/logging; orchestrate use case | No provider, SDK, cache, concrete service lookup, signal arithmetic or output serialization | AST gate |
| report | Serialize workflow observations, policy and provenance into portable files using stdlib | No data retrieval, provider, domain decisions or telemetry | AST gate |
| observability | Local JSON line formatting, injected callback bridge, stdlib only | No concrete provider construction, SDK, business policy or data acquisition | AST gate |
| cli | Exact composition root constructs market/shared telemetry provider, validates CLI, delegates workflow/report | No signal or financial judgement, SDK internals, provider normalization | Exact root allowance |
| __main__ | Delegate invocation to cli | No independent composition, policy or providers | Exact entrypoint rule |
| __init__ | Package identity only | No initialization of provider, configuration or network | AST gate |

Independent peer implementation review raised lifecycle exception cleanup,
composition-root import/re-export bypass, dynamic import aliases, immutable
financial provenance, dirty revision handling, stale output, and financial
independence on missing prices. Remedies comprise bounded shared cleanup in finally,
unsuccessful span exception propagation, negative and non-rejection checks,
pinned evidence hash, code snapshot hash and dirty flag, new output directory,
separate assessment. Authenticated private submodule clone is not verified;
diagnostic source replay is explicitly distinguished.

Follow-up independently exercised temporal CSV boundaries, stale price with
improving fiscal evidence, content-addressed financial SHA mismatch and atomic
creation/replace failure, invalid empty/duplicate scope, cancellation and sanitized
unexpected failure, shared fake exporter and degraded closure. Corrected source
bytes/session/security metric identities and classification duration. All Finance
production statement and branch paths were covered with the explicit diagnostic
shared source available, with lint 10/10. The private authenticated Git checkout
and external collector remain separate unverified release conditions.
