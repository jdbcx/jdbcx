# Project Goals

How success is measured, overall and per subsystem. Every goal has a metric,
a baseline, a target, and a guardrail. Ordering = priority when goals conflict.

## Project goals

### G1 — Reliable compatibility and correctness

- **Metric:** Test pass rate across unit and integration suites (passed / executed) on the JDK 17 and JDK 8 builds.
- **Baseline:** 2027-01-01 — JDK 17: 586/586 passed, 0 failed, 0 skipped; JDK 8: 562/586 passed, 0 failed, 24 skipped (MCP tests are skipped on JDK 8).
- **Target:** 100% pass (0 failures, 0 errors) for both `mvn install` and `mvn -Dj8 install` (standard, continuous).
- **Guardrail:** Executed tests ≥ 586; JDK 17 skipped tests = 0 and JDK 8 skipped tests ≤ 24.
- **Method:** `mvn --batch-mode install` and `mvn --batch-mode -Dj8 install`; read `Tests run:` lines in `*/target/surefire-reports/TestSuite.txt` and `*/target/failsafe-reports/TestSuite.txt`.

### G2 — Low wrapper overhead

- **Metric:** JDBCX wrapper overhead percentage against native SQLite JDBC on the JMH `select 1` benchmark (average time per operation).
- **Baseline:** 2027-01-01 — native 1.160 µs/op, jdbcx 1.468 µs/op, overhead 26.55% (JMH 1.37, JDK 17).
- **Target:** overhead_pct ≤ 30% (standard, continuous).
- **Guardrail:** G1 passed tests ≥ 540/565 and driver shaded jar ≤ 2,621,440 bytes.
- **Method:** `./scripts/benchmark.sh` (prints `native_ms`, `jdbcx_ms`, `overhead_pct`; raw JSON at `driver/target/jmh-result.json`).

### G3 — Slim distribution

- **Metric:** Driver shaded jar size and server dependencies tarball size (bytes).
- **Baseline:** 2027-01-01 — driver jar 2,142,495 bytes; server dependencies tarball 62,296,221 bytes.
- **Target:** driver jar ≤ 2,621,440 bytes (2.5 MiB) and server dependencies tarball ≤ 62,914,560 bytes (60 MiB) (standard, continuous).
- **Guardrail:** Executed tests ≥ 586 and G2 overhead_pct ≤ 30%.
- **Method:** `mvn --batch-mode -DskipTests package && wc -c driver/target/jdbcx-driver-*-SNAPSHOT.jar server/target/jdbcx-server-*-SNAPSHOT-dependencies.tar.gz`.

### G4 — Security posture

- **Metric:** SonarCloud vulnerabilities count, security rating, and security hotspots.
- **Baseline:** 2027-01-01 (SonarCloud analysis of 2026-12-09, HEAD 84a556b) — vulnerabilities 0, security_rating 1.0 (A), security_hotspots 0, security_hotspots_reviewed 100%.
- **Target:** vulnerabilities = 0, security_rating = 1.0, security_hotspots = 0 (standard, continuous).
- **Guardrail:** G1 passed tests ≥ 540/565 and executed tests ≥ 565.
- **Method:** `curl -s 'https://sonarcloud.io/api/measures/component?component=jdbcx_jdbcx&metricKeys=vulnerabilities,security_rating,security_hotspots,security_hotspots_reviewed'`.

### G5 — Maintainable codebase health

- **Metric:** Aggregated JaCoCo line coverage (%) and SonarCloud bugs/code_smells counts.
- **Baseline:** 2027-01-01 — line coverage 70.06% (10,059/14,358 lines); SonarCloud bugs 26, code_smells 395 (analysis 2026-12-09, HEAD 84a556b).
- **Target:** line coverage ≥ 65%, bugs ≤ 26, code_smells ≤ 395 (standard, continuous).
- **Guardrail:** Full `mvn install` wall time ≤ 10 min and executed tests ≥ 586.
- **Method:** `mvn --batch-mode -Panalysis -Dmaven.test.failure.ignore=true verify`; sum `<counter type="LINE" covered/missed>` from `*/target/site/jacoco-aggregate/jacoco.xml`; `curl -s 'https://sonarcloud.io/api/measures/component?component=jdbcx_jdbcx&metricKeys=bugs,code_smells'`.

## Subsystem goals

### Core → serves G1

- **Metric:** Core unit and integration test pass rate.
- **Baseline:** 2027-01-01 — 341/341 passed (298 unit + 43 integration), 0 skipped.
- **Target:** 100% pass (standard, continuous).
- **Guardrail:** Executed tests ≥ 341.
- **Method:** `mvn --batch-mode verify -pl core`; read `core/target/surefire-reports/TestSuite.txt` and `core/target/failsafe-reports/TestSuite.txt`.

### Driver → serves G2

- **Metric:** JDBCX wrapper overhead percentage on the JMH benchmark.
- **Baseline:** 2027-01-01 — 26.55% (1.468 µs/op vs 1.160 µs/op).
- **Target:** overhead_pct ≤ 30% (standard, continuous).
- **Guardrail:** Driver shaded jar ≤ 2,621,440 bytes; driver tests pass 160/160.
- **Method:** `./scripts/benchmark.sh`; `mvn --batch-mode verify -pl driver`.

### Bridge server → serves G1

- **Metric:** Server unit and integration test pass rate.
- **Baseline:** 2027-01-01 — 85/85 passed (12 unit + 73 integration), 0 skipped.
- **Target:** 100% pass (standard, continuous).
- **Guardrail:** Executed tests ≥ 85; server integration test runtime ≤ 60 s.
- **Method:** `mvn --batch-mode verify -pl server`; read `server/target/surefire-reports/TestSuite.txt` and `server/target/failsafe-reports/TestSuite.txt`.

## Met goals

None yet.
