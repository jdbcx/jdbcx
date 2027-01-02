# Research: Fix all open SonarCloud RELIABILITY issues

- **Date:** 2027-01-02
- **Verdict:** adopt
- **Ask from:** User request to fix OPEN/CONFIRMED RELIABILITY issues on SonarCloud for `jdbcx_jdbcx`
- **Outcome:** pending — local builds pass; SonarCloud re-analysis required after CI scan

## Claim

Applying minimal, Java 8-compatible fixes to all 31 OPEN RELIABILITY issues (21 bugs, 10 code smells) at HEAD `93196cf` will reduce SonarCloud `bugs` from 21 to 0 and RELIABILITY issues from 31 to 0, reduce `code_smells` from 552 to about 542, while keeping the local unit suite at 100% pass (baseline 400/400 on JDK 17 with `-DskipITs`) and preserving the G4 security metrics (0 vulnerabilities, rating 1.0).

## Principles check

- P8 — Java 8 compatibility: fixes use only Java 8 APIs (`Objects.requireNonNull`, `Integer.compare`, Bash `[[`); no newer language or API features.
- P9 — Downward module dependencies only: no new module dependencies; changes stay in existing modules.
- P1 — Performance on the hot path: `Result.rows()` adds one reference check per call; streaming and data structures are unchanged and `Collections.emptyList()` is a shared singleton.
- P5 — Severity-based error handling: `ConfigManager.loadKey` fails fast with `IllegalArgumentException` for a missing secret file instead of an unexpected NPE; no error is swallowed.
- P2, P3, P4, P6, P7: unaffected. No new configuration knob, runtime dependency, compatibility break, or query-transparency change; SSL random reuse preserves explicit `sslMode` behavior.

## Goals check

- Goal served, by ID (G5): SonarCloud baseline retrieved on 2027-01-02 (analysis of 2027-01-01, revision `93196cf`): `bugs` 21, `code_smells` 552, coverage 67.9%, 31 RELIABILITY issues (21 BUG + 10 CODE_SMELL). Expected movement: `bugs` 21 to 0 (target <= 26), `code_smells` 552 to about 542 (target <= 395 is already missed by existing unrelated debt and is not claimed as closed by this task).
- Guardrails at risk: G1 test pass rate and executed tests; G4 security rating and hotspots; G3 distribution size (unchanged, no dependency added). Baseline local unit run: 400/400 passed (298 core, 90 driver, 12 server), 0 failures, 0 skipped.
- G1 verification after edits uses the same local unit command; integration tests requiring Docker services are left to CI's full build, while the existing unit suite must not regress.

## Cheapest falsifying check

- Rung 1 (look it up): queried SonarCloud `api/issues/search` with `impactSoftwareQualities=RELIABILITY&issueStatuses=OPEN,CONFIRMED` and `api/measures/component`, then matched the reported files and lines against source at HEAD `93196cf` on 2027-01-02.
- Rung 2 (measure what exists): ran `mvn --batch-mode -DskipITs install` at HEAD `93196cf`; parsed surefire XML to count 400 tests, 0 failures, 0 errors, 0 skipped; recorded the SonarCloud baseline measures above.
- Thresholds decided in advance: adopt if all 31 issues map to clean minimal fixes with no new dependencies or Java 8 violations and the unit suite stays at 400/400 with 0 failures; reject or adapt if any fix requires a behavior change or breaks tests. Post-fix verification is the same Maven command plus `python3 .../elemental.py check .`; SonarCloud re-analysis is required to confirm issue counts drop to 0.

## Evidence

- SonarCloud issues query returned `total: 31`, types: 21 BUG and 10 CODE_SMELL. All 21 Sonar bugs correspond to these 21 reliability BUG issues; the 10 code smells are 3 shell condition issues and 7 non-final field issues.
- Reported line locations matched current source: 16 nullable-dereference findings (1 ConfigManager, 1 ReadOnlyResultSet, 6 Serdes, 2 AbstractValue, 4 value constructors/paths, 1 DefaultResource, 1 ValueFactory-backed path), 2 SecureRandom findings, 3 shell findings, 3 comparator-overflow findings, and 7 final-field findings.
- Baseline build: `mvn --batch-mode -DskipITs install` at `93196cf` finished with BUILD SUCCESS; surefire totals were core 298/298, driver 90/90, server 12/12 (400 passed, 0 failed, 0 skipped).
- SonarCloud baseline measures: `bugs=21`, `code_smells=552`, `coverage=67.9`, `security_rating=1.0`, `vulnerabilities=0`, `security_hotspots=0` (analysis `2027-01-01T23:33:54+0000`, revision `93196cf`). Observation: the 21 bugs are exactly the target set. Interpretation: the code_smells target in GOALS.md is stale relative to the current analysis and remains outside this change's scope.
- Post-fix local verification on 2027-01-02: `mvn --batch-mode -DskipITs install` under JDK 17 succeeded; surefire totals were core 300/300, driver 90/90, server 12/12 (402 passed, 0 failed, 0 skipped, including 2 new null-factory tests). `JAVA_HOME=/Library/Java/JavaVirtualMachines/zulu-8.jdk/Contents/Home mvn --batch-mode -Dj8 -DskipITs install` also succeeded. `bash -n docker/entrypoint.sh` exited 0 and `git diff --check` reported no issues. SonarCloud issue counts remain unverified until the next analysis.

## Verdict and next step

**Adopt.** Every issue maps to a small, reversible, Java 8-compatible fix consistent with P1, P5, P8, and P9, with no guardrail violation in the baseline. Proceed with the planned implementation, add focused unit assertions for `Result.rows()` non-null behavior and null-factory fallbacks, rerun the unit suite, then let the CI SonarCloud scan confirm `bugs` 21 to 0 and RELIABILITY issues 31 to 0. Update Outcome after that scan.
