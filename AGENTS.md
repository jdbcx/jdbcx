# AGENTS.md

## Project

JDBCX extends JDBC with multi-language queries, dynamic query substitution, and federated access. Maven multi-module Java project (group `io.github.jdbcx`):

- `core/` — `jdbcx-core`: shared library (data formats, compression, interpreters, query parsing)
- `driver/` — `jdbcx-driver`: JDBC wrapper driver; shades and relocates core/gson/jjwt/jmespath into `io.github.jdbcx.internal.*`
- `server/` — `jdbcx-server`: standalone HTTP bridge server (bundles the driver)

## Governance

- [PRINCIPLES.md](PRINCIPLES.md) — durable design principles and priority order; load before proposing options on any tradeoff.
- [GOALS.md](GOALS.md) — success metrics, baselines, targets, and guardrails.
- [GLOSSARY.md](GLOSSARY.md) — canonical project terminology.

## Build & Test

Java 8 baseline with a multi-release overlay at `src/main/java17` (there is no `src/main/java21` source directory — the java21 compile setup in the root POM is dead config); JDK 17+ builds compile the overlay via toolchains. CI compiles the Java 8 path with `-Dj8`, which also switches to Java 8-compatible dependency versions.

```bash
mvn install                                 # build + unit + integration tests
mvn install -DskipTests                     # skip everything
mvn install -DskipITs                       # unit tests only
mvn -Dj8 install                            # verify Java 8 compatibility

mvn test -pl core -Dtest=CompressionTest    # single unit test class
mvn verify -pl server -Dit.test=QueryInfoTest  # single integration test class
```

- **Install core first** (`mvn -pl core install`) before running driver/server tests — they depend on the `jdbcx-core` test-jar.
- Integration tests require **Docker**: Testcontainers starts services from `core/src/test/resources/docker-compose.yml` (ClickHouse 23.8, MySQL 9, MariaDB 11, PostgreSQL 17, Neo4j, FlightSQL, toxiproxy) via `BaseIntegrationTest`. macOS/Windows CI runs with `-DskipITs`.
- To use external servers instead of containers, create `test.properties` (current dir, `~/.jdbcx/`, or `core/src/test/resources/`) with `<name>.server=<host:port>` keys, e.g. `clickhouse.server=localhost:8123` — see `BaseIntegrationTest`.
- No separate lint/typecheck; compiler runs `-Xlint:all`.

### TestNG groups

Every `@Test` method must declare `groups = { "unit" }` or `groups = { "integration" }`. Surefire only runs `unit`; failsafe only runs `integration`. Untagged tests silently never run.

## Gotchas

- **License header is NOT enforced by the build**: the license/notice plugins are only configured in `pluginManagement` and never bound to a lifecycle phase, so missing headers do not fail the build. New files should still carry the Apache 2.0 header from `.github/license-header.template`; run `mvn license:format` to apply it manually.
- **Hand-written query parser**: the query parser is `driver/src/main/java/io/github/jdbcx/driver/QueryParser.java` — there is no generated parser. The root POM's `-Pccc`/congocc profile is dead config (no `Query.ccc` has ever existed in this repository); ignore it.
- Core declares most dependencies as `provided`; driver/server bundle them. When adding code to core, keep dependencies used by the driver relocatable (see driver shade config).
- Version comes from `${revision}` (`0.9.0-SNAPSHOT`); `.flattened-pom.xml` files are generated build artifacts.
- Test JVMs need `--add-opens=java.base/java.nio=ALL-UNNAMED` (already in surefire/failsafe config; required by Arrow).
- MCP interpreter requires JDK 17+; guard its tests with `skipTestsIfJdkIsOlderThan(...)`.

## Git Workflow

- All development happens directly on the `main` branch. Do not create feature branches or worktrees unless explicitly asked.
- NEVER run `git commit`, `git push`, `git stash`, or any history-rewriting command (amend/rebase/reset) unless the human partner explicitly requests it in the current task. Uncommitted working-tree changes are the expected deliverable of a coding task.

## Conventions

- 4-space indentation; no formatter/checkstyle enforced — match surrounding style.
- Commit messages: short, lowercase imperative (e.g. `bump dependencies`); squash-merged PRs referenced as `(#123)`.
- Document user-facing options in the relevant README (root, `driver/`, `server/`).
