# Market-data provider boundary review

Reviewed against capability repository `fe00a00c602909519126038405d90f09a3e9c75d`:
system DESIGN (dependency direction, responsibility boundaries and observable
execution), SERVICE_LAYER, code/python/STANDARD, and test/STANDARD. This review
covers only the market_data boundary and its direct tests, not the application
or whole release.

## Per-module boundary-leak checks

### market_data/interface/history.py

Boundary-leak check:

- Aligns with system/DESIGN.md (dependency direction and single-responsibility scope)
  and SERVICE_LAYER.md (interface owns semantics).
- Owns one concern: immutable portable daily history values, validation and provider port.
- Imports Python standard library only; provider implementation, SDKs, infrastructure
  and application modules do not enter this upstream interface.
- Does not fetch data, interpret trading signals, select investments, or emit telemetry.
- No new boundary leak introduced.

### market_data/provider/yahoo.py

Boundary-leak check:

- Aligns with system/DESIGN.md (dependency direction, observable execution) and
  SERVICE_LAYER.md (concrete provider implements the contract).
- Owns one concern: Yahoo chart-source retrieval, exact-byte provenance and normalization
  to the market-history contract.
- Imports standard library, the stable market-history port and reusable local
  infrastructure; application workflow and policies import the port only.
- Does not classify prices, own business/financial policy, import the CSV adapter,
  claim complete corporate-action/calendar coverage or interpret source errors as no signal.
- No new boundary leak introduced.

### market_data/provider/csv_history.py

Boundary-leak check:

- Aligns with system/DESIGN.md (dependency direction and observable execution)
  and SERVICE_LAYER.md (provider transforms source values to the contract).
- Owns one concern: translating the authorized CSV-v1 export to the immutable port values.
- Imports standard library, the stable market-history port and reusable infrastructure;
  application workflow depends on the port, not this concrete provider.
- Does not choose signals, own financial policy, infer missing values, access the network,
  or import the Yahoo implementation.
- No new boundary leak introduced.

### market_data/lib/snapshot.py

Boundary-leak check:

- Aligns with system/DESIGN.md (dependency direction and infrastructure ownership)
  and SERVICE_LAYER.md (lib is upstream from service provider).
- Owns one concern: atomic local byte publication.
- Imports only stdlib filesystem functions, never service interfaces, providers or app modules.
- Does not interpret price records, choose cache keys, determine freshness or log business outcomes.
- No new boundary leak introduced.

### market_data/lib/observation.py

Boundary-leak check:

- Aligns with system/DESIGN.md (observable execution, dependency direction)
  and SERVICE_LAYER.md (common infrastructure).
- Owns one concern: sanitized structured observation of injected physical source operations.
- Imports only standard library; the provider injects its action, logger and expected exception type.
- Does not depend on the portable history contract, another provider, SDK, app module,
  raw exception content, network address, or business decisions.
- No new boundary leak introduced.

### Namespace modules

Boundary-leak check (each of market_data/__init__.py, interface/__init__.py,
provider/__init__.py and lib/__init__.py):

- Aligns with system/DESIGN.md (dependency direction) and SERVICE_LAYER.md (explicit ports).
- Owns one concern: package namespace.
- Each module imports nothing, does not re-export a facade or provider implementation.
- No transport, domain policy, service construction or dynamic loading.
- No new boundary leak introduced.

### tests/market_momentum/test_market_data.py

Boundary-leak check:

- Aligns with system/DESIGN.md (responsibility separation) and test/STANDARD.md.
- Owns one concern: downstream BDD verification of history contract, source adapters and
  sanitized physical-boundary telemetry with synthetic fixtures.
- Imports stdlib, public history contract and concrete adapters as subjects under test;
  production modules do not import any test code.
- Does not execute real network calls, instantiate application policy or access portfolio data.
- No new boundary leak introduced.

## Verification and limitations

- Run `python -m pytest tests/market_momentum/test_market_data.py --cov=market_data
  --cov-branch --cov-report=term-missing -q` (synthetic fixtures).
- Source smoke checks separately verified actual BE and ENR.DE Yahoo data for Jan 1
  to Feb 1, 2024 (22 USD sessions and 23 EUR sessions, respectively).
- Export/calendar and Yahoo split completeness are intentionally not inferred.
  Same-day session requires known close time; later vendor adjustments are not
  contemporaneous point-in-time evidence.
- Physical request/cache logs use the injected caller logger only, report byte
  count and duration, omit payload and URL, classify expected versus unexpected
  failure by exception type, and preserve the original error.
- Not yet a claim of full release or comprehensive source-vendor assurance.
