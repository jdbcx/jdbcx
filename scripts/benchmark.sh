#!/usr/bin/env bash
#
# Copyright 2022-2026, Zhichun Wu
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Reproducible JMH benchmark comparing JDBCX wrapper overhead against the native
# SQLite JDBC driver. Extra arguments are passed through to JMH.
#
# Usage: ./scripts/benchmark.sh [jmh options...]
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULT_FILE="$ROOT_DIR/driver/target/jmh-result.json"
CLASSPATH_FILE="$ROOT_DIR/driver/target/benchmark-classpath.txt"

cd "$ROOT_DIR"

mvn -q -pl driver -am -DskipTests install
mvn -q -pl driver -Pbenchmark -DskipTests clean test-compile
mvn -q -pl driver dependency:build-classpath -DincludeScope=test -Dmdep.outputFile="$CLASSPATH_FILE"

CP="$ROOT_DIR/driver/target/test-classes:$ROOT_DIR/driver/target/classes:$(cat "$CLASSPATH_FILE")"
java -cp "$CP" org.openjdk.jmh.Main \
    'io\.github\.jdbcx\.benchmark\.QueryOverheadBenchmark' \
    -rf json -rff "$RESULT_FILE" "$@"

python3 - "$RESULT_FILE" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as f:
    results = json.load(f)

scores = {}
for item in results:
    url = item.get("params", {}).get("url")
    if url is not None:
        # primaryMetric score is in the benchmark's @OutputTimeUnit (us/op)
        scores[url] = item["primaryMetric"]["score"]

native_url = "jdbc:sqlite::memory:"
jdbcx_url = "jdbcx:sqlite::memory:"
if native_url not in scores or jdbcx_url not in scores:
    sys.exit("missing benchmark results: " + ", ".join(sorted(scores)))

native_us = scores[native_url]
jdbcx_us = scores[jdbcx_url]
overhead = (jdbcx_us - native_us) / native_us * 100.0

print(f"native_ms={native_us / 1000.0:.6f}")
print(f"jdbcx_ms={jdbcx_us / 1000.0:.6f}")
print(f"overhead_pct={overhead:.2f}")
PY
