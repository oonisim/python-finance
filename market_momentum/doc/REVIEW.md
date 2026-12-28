# Design review record

## Review 1 — independent review (2026-12-28)

Result: **conditional block**, concept approved, contract/exit criteria needed refinement.
Reviewed using capability commit fe00a00c602909519126038405d90f09a3e9c75d and
SERVICE_LAYER, system DESIGN, OBSERVABILITY, Python and test STANDARD.

| Severity | Finding | Resolution in design |
|---|---|---|
| P0 | Date-only as-of can include incomplete sessions and after-close news; future-adjusted series are not truly point-in-time. | Section 8 explicit UTC/session cutoffs, source hash/retrieval instant, date-only next-day financial availability, replay limitation. |
| P1 | CSV contract lacked exchange/timezone, split coverage and raw close. | Section 8 explicit metadata and volume-confirmation unknown behavior. Missing exchange calendar disclosed. |
| P1 | Financial evidence lacked periods, units, EPS basis; financial issuer CFO special. | Section 8 common reporting period and basis, source timestamp, customer-funds adjustment. |
| P1 | Old drawdown can falsely associate with unrelated crossover, breakout fallback may still count failed breakout, incomplete 252 warmup. | Section 8 recent trough ordering, hold threshold/failed state, full event-window coverage. |
| P1 | Baseline versus full telemetry acceptance ambiguous. | Section 8 explicit release stages; no silent fallback, shared repository gitlink/authenticated test and EDGAR regression mandatory. |
| P1 | Static layer checker and workflow ownership incomplete. | Exact root allowance and AST nested/relative checks, service/provider/app boundaries; workflow owns orchestration, CLI composition only. |
| P1 | Known winner replay is not evidence of predictive skill. | Predefined scope and controls; honest diagnostic, no threshold optimization or future return claim. |

Review resolutions above incorporated in design before any implementation commit.
Second review of the amended design and implementation evidence required before claiming
all acceptance/exit criteria met. User acceptance remains independent of internal review.

## Review 2 — amended design (2026-12-28)

**PASS FOR IMPLEMENTATION; NOT IMPLEMENTATION/RELEASE ACCEPTANCE.**
Independent reviewer re-read the amended design and confirmed all original conceptual
blockers resolved. Final minor clarifications: add initiator and host/environment
identity and lifecycle start/readiness/execute/failure/shutdown assertions, and make
reviewed documentation/delivery evidence part of baseline acceptance as well as the
full integrated release. These are included in the amendment below.

No independent approval of existing prototype or implementation has been given.
Exit criteria remain mandatory.

## Review 2 — amended design

**PASS for implementation only**, no conceptual blockers remain. Exact initiator/
execution environment and lifecycle evidence, plus baseline delivery evidence,
remain required. Implementation review and measured acceptance outcomes are
recorded in IMPLEMENTATION_EVIDENCE.md and boundary review documents. Neither
design approval nor passing tests implies full release acceptance.
