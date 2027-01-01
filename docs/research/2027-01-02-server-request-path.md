# Research: server request-path tests and routing seam

- **Date:** 2027-01-02
- **Verdict:** adapt
- **Ask from:** request to add server tests first, then reorganize request handling for future config and web-console APIs without changing behavior
- **Outcome:** pending

## Claim

Adding non-Docker HTTP behavior tests and extracting only a transport adapter, method/path router, and query fallback will add fast regression coverage and let a new method/body API register without changing query parsing, while the server test baseline stays green, the hot query path and streaming output stay unchanged, and no dependencies are added. This serves G1 and G5 under P1, P8, and P9.

## Principles check

- **P1:** Query execution and streaming output must not be rewritten or buffered; the seam only moves routing and response adaptation.
- **P8:** Main sources stay on Java 8.
- **P9:** All new code stays in `server`; no core or driver changes.
- **P3 / P6:** No new configuration options or dependencies.
- **P5:** Existing error status and body behavior is kept, including current edge cases.

## Goals check

- **Serves G1:** server baseline recorded on 2027-01-01 was 85/85 passed (12 unit, 73 integration). The gap was that request-path behavior was mostly covered only by Docker-backed integration tests.
- **Guardrails:** server executed tests ≥ 85, integration runtime ≤ 60 seconds, 100% pass on CI. G3: no server dependency changes. G5: keep full build and health checks intact.

## Cheapest falsifying check

Inspect current code and endpoint-addition history, then add characterization tests against unchanged production code before refactoring.

- Adopt only if the new HTTP tests run without Docker by using embedded DuckDB and pass against the current implementation.
- Adapt/stop if pinning current behavior requires production changes or Docker services.
- After refactoring, the original tests and characterization tests must stay green, and a router test must show method-specific routes can be registered without touching query parsing.

## Evidence

Observations at commit `93196cf`:

- `BridgeServer.dispatch()` mixed fixed-route matching with query mode, filename, format, and compression parsing. `JdkHttpServer` reached `HttpExchange` through `Object implementation` in seven places.
- Adding `/llms.txt` (`e6748cc`) touched 19 production lines and 26 test lines across three server files. Larger config endpoint work (`849fabf`) changed the central dispatch and adapter substantially. Simple routes are already cheap; a general framework was not justified.

Implementation check:

- Ten local HTTP behavior tests and four router tests were added. `mvn -pl server test` and `mvn -Dj8 -pl server test` pass 26/26 unit tests, up from 12; the HTTP test class runs in under 2 seconds without Docker.
- The original seven HTTP behavior tests passed before the refactor and after it; the added tests cover secret routes, authorization, overload, and cached query errors.
- `mvn -pl server verify` ran 73 integration tests: 26 passed and 47 container-backed query cases errored with connection refused against local Docker services; none of the errors were request-path tests. CI still needs to confirm the full suite.

## Verdict and next step

**Adapt.** Use the new local HTTP tests as the characterization gate, but limit the refactor to a transport-neutral request/response pair, an ordered method-aware router, focused handlers, and the query handler as fallback. Do not build generic middleware or a framework. Auth for future APIs remains undecided and outside this change.
