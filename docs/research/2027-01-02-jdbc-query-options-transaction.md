# Research: per-query JDBC options and streaming transactions

- **Date:** 2027-01-02
- **Verdict:** adapt
- **Ask from:** request to add per-query `fetch.size`, `read.only` and `transaction` options, including `pre.query`/`post.query` and server async queries, while keeping connections and JDBC operations minimal
- **Outcome:** pending

## Claim

Adding optional per-query JDBC settings and tying transaction finalization to result consumption (including server async timeout and unclaimed expiry) can guarantee one connection per datasource scope and one terminal commit or rollback without buffering streaming results, extra connections, or setter calls when options are unset, while preserving G1 correctness and G2 overhead.

## Principles check

- **P1:** Streaming must remain; results are not buffered to wait for commit, and connections/statements are reused.
- **P3:** Reuse existing query timeout settings instead of adding a transaction-only timeout knob.
- **P5:** Rollback failure discards the connection instead of returning it to the pool.
- **P8 / P9:** Core transaction primitives stay Java 8 compatible and dependency direction stays server → driver → core.

## Goals check

- **Serves G1:** new tests cover commit/rollback, timeout, early close, races, pre/main/post sharing, and server unclaimed/claimed async lifecycles; baseline 606 tests must remain green.
- **Guardrail G2:** unset options must produce zero extra setter/commit/rollback calls; default-path benchmark must stay ≤ 30%.
- **Guardrail G3:** core additions stay small; driver jar headroom was ~478 KB at the baseline.

## Cheapest falsifying check

Code-path trace at `ca6ff62` (rung 1, no prototype) before implementation. Reject if correctness requires buffering or an extra connection for timeout/cancel; otherwise adopt or adapt. Findings:

- `server.query.timeout` was parsed into a field but never used in server main/test code, so timeout enforcement had to be implemented rather than assumed.
- `Result.close()` ran cleanup unconditionally and `IterableResultSet` had no completion callback; distinguishing full consumption from early close required a consumption-aware wrapper, without buffering.
- `QueryParser.addExecutableBlock()` split pre/post into independent blocks with separate connections, so transaction scope had to be propagated through `QueryContext` and shared by target.
- Server direct and async SQL paths bypassed `JdbcExecutor`, and cache removal skipped closing active results; server needed its own transaction ownership and abort path.
- No requirement forced buffering or an extra connection; shared scheduler plus same-connection finalization were sufficient.

## Verdict and next step

**Adapt.** Implement a core `JdbcTransaction` with one terminal commit/rollback and timeout cancellation, a reference-counted `JdbcTransactionScope` group shared by pre/main/post, consumption-aware `Result` completion, server per-query headers plus sync/async transaction lifecycle, and tests for call counts, rollback, timeout, races, pre/post, unclaimed expiry, and claimed streaming.
