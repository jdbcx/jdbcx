# Design Principles

The durable decision rules for this project, in priority order. When two
principles conflict, the earlier one wins. Agents: load this file before
proposing options on any tradeoff. Humans approve changes to this file.

## P9 — Downward module dependencies only

**Rule:** When code sharing conflicts with module layering, we keep dependencies flowing only downward: server → driver → core (server may also depend directly on core); core never depends on driver or server, and driver never depends on server.
**Because:** Keeping lower layers independent makes core embeddable and driver usable without server; upward dependencies create cycles and coupling.
**Example:** `driver` depends on `jdbcx-core`; `server` depends on `jdbcx-driver` and `jdbcx-core`; shared code moves down to the lower module rather than reaching upward.
**Rejects:** Any core → driver, core → server, or driver → server dependency, including extracting server-only types into core or driver for convenience.

## P1 — Performance on the hot path

**Rule:** When execution-path performance conflicts with implementation simplicity, we choose performance; correctness and JDBC compatibility take precedence over both.
**Because:** JDBCX sits on the critical path of every query; throughput and latency are what users feel, but speed is only valuable when results are right.
**Example:** Result sets stay streaming, connections are reused, and caches and parallel execution are kept even though they add complexity to the driver and executors.
**Rejects:** Replacing streaming result sets with an in-memory list because it is simpler, or skipping type validation to go faster at the cost of correct results.

## P2 — Transparent dynamic queries

**Rule:** When the expressiveness and transparency of dynamic query substitution conflict with injection guardrails, we choose transparency.
**Because:** Users expect text-in, text-out behavior and own their escaping and security; implicit rewriting makes queries unpredictable.
**Example:** `{{ script: ... }}`, `{{ shell: ... }}`, and variable substitution results are embedded into SQL verbatim, without automatic escaping.
**Rejects:** Automatically escaping script output before SQL substitution, or restricting template substitution to bound parameters only.

## P3 — Convention over configuration

**Rule:** When adding a configuration knob conflicts with choosing a good default, we choose the default; add knobs only when necessary and keep explicit overrides.
**Because:** Every knob is maintenance and cognitive cost; good defaults let most users run without configuration.
**Example:** Default thread and connection-pool settings work out of the box and remain overridable, while internal details are not each exposed as an option.
**Rejects:** Adding a new Option for every internal parameter.

## P4 — Convenience first, explicit security

**Rule:** When zero-config convenience conflicts with secure-by-default, we choose convenience; authentication, encryption, and allowlists are enabled explicitly by the deployer.
**Because:** Most usage starts locally or in Docker, and locking everything down by default hurts onboarding; deployment docs cover hardening.
**Example:** `jdbcx.server.auth` defaults to `false`, an empty extension whitelist allows all extensions, and credential encryption is opt-in.
**Rejects:** Requiring JWT authentication by default on server startup, or denying all extensions by default.

## P5 — Severity-based error handling

**Rule:** When failing fast conflicts with graceful degradation, we decide by severity: serious errors follow the configured strategy (default `throw`), while minor issues may be ignored or degraded with a warning.
**Because:** Trivial noise should not abort a federated query, but real failures must not be swallowed.
**Example:** Base64 decoding ignores whitespace, extensions outside the whitelist are discarded with a warning, while SQL execution failures throw by default.
**Rejects:** Ignoring all exceptions and returning partial results; also aborting an entire query on every trivial parse warning.

## P6 — On-demand loading, slim artifacts

**Rule:** When bundling a capability conflicts with keeping core and driver slim, we choose runtime discovery; missing dependencies fail at the point of use.
**Because:** Core must stay embeddable and relocatable, and the driver's size and dependency surface should stay small.
**Example:** Core dependencies are mostly `provided`, the driver shades and relocates its bundled libraries, MCP uses the official SDK and requires JDK 17+, and script engines and `prqlc` are discovered through ServiceLoader or custom classpath.
**Rejects:** Bundling Rhino and every common JDBC driver into `jdbcx.jar`, or adding a runtime dependency to core for convenience.

## P7 — Clean evolution over backward compatibility

**Rule:** When a cleaner design conflicts with backward compatibility in the 0.x line, we choose the cleaner design, document the break, and avoid compatibility shims.
**Because:** Before 1.0 the design should converge, and compatibility layers slow evolution indefinitely.
**Example:** The custom ACL was replaced with JWT, `request.template.file` was removed, and default thread and pool settings were changed. (Revisit this principle at 1.0.)
**Rejects:** Keeping a `request.template.file` alias and deprecated code path forever.

## P8 — Java 8 compatibility

**Rule:** When modern Java features conflict with supporting Java 8, we choose Java 8 compatibility; newer APIs belong in the java17 overlay or behind runtime detection.
**Because:** JDBCX must run where only Java 8 is available, so compatibility is a distribution requirement.
**Example:** The main sources are Java 8 with a multi-release overlay at `src/main/java17`, and CI verifies the Java 8 path with `mvn -Dj8 install`.
**Rejects:** Raising the baseline to JDK 17 to simplify the code, or using `record`/`var` in Java 8 source.

## P10 — Reuse internal helpers and utilities

**Rule:** When the JDK or a dependency offers an equivalent of an existing internal helper, we choose the internal helper; when shared behavior is needed, extend `Checker`, `Utils`, or another existing utility instead of duplicating it or adding a parallel API.
**Because:** A single internal implementation keeps validation rules, error messages, and edge-case behavior consistent across modules, and fixes apply everywhere instead of drifting between copies.
**Example:** Use `Checker.nonNull(value, name)` instead of `Objects.requireNonNull`, and reuse `Checker.isNullOrEmpty` / `isNullOrBlank` rather than local null/blank checks.
**Rejects:** Adding `Objects.requireNonNull` next to `Checker.nonNull`, or introducing a private validation or string helper when an internal utility already covers the case.

## Changelog

- 2027-01-01 — Initial set, agreed with Zhichun Wu. P8 retains the Java 8 baseline for now; to be revisited later.
- 2027-01-01 — Added P9 (downward module dependencies: server → driver → core), requested by Zhichun Wu; placed first as highest priority.
- 2027-01-02 — Scoped P1: correctness and JDBC compatibility outrank performance; evidence: G1 is the top project goal but no principle ranked correctness above P1.
- 2027-01-02 — Added P10 (reuse internal helpers and utilities over JDK/dependency equivalents), requested by Zhichun Wu.
