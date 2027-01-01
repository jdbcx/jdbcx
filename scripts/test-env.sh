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
# Starts or stops a shared integration test environment and writes the
# test.properties file consumed by tests when JDBCX_TEST_PROPERTIES is set.
#
# Usage: ./scripts/test-env.sh up|down
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_BASE="$ROOT_DIR/core/src/test/resources/docker-compose.yml"
COMPOSE_SHARED="$ROOT_DIR/docker/docker-compose.shared.yml"
PROJECT_NAME="${JDBCX_TEST_ENV_PROJECT:-jdbcx-test}"
PROPS_FILE="$ROOT_DIR/.test-env.properties"

start() {
    stop
    docker compose -f "$COMPOSE_BASE" -f "$COMPOSE_SHARED" -p "$PROJECT_NAME" up -d --wait --wait-timeout 180
    cat > "$PROPS_FILE" <<EOF
clickhouse.server=localhost:18123
flightsql.server=localhost:31337
mariadb.server=localhost:13306
mysql.server=localhost:13307
neo4j.server=localhost:17687
postgresql.server=localhost:15432
toxiproxy.server=localhost:18474
toxiproxy.proxy=localhost:18124
toxiproxy.target=clickhouse:8123
EOF
    echo "Test environment ready: $PROPS_FILE"
}

stop() {
    docker compose -f "$COMPOSE_BASE" -f "$COMPOSE_SHARED" -p "$PROJECT_NAME" down -v --remove-orphans >/dev/null 2>&1 || true
    rm -f "$PROPS_FILE"
}

case "${1:-up}" in
    up|start)
        start
        ;;
    down|stop)
        stop
        ;;
    *)
        echo "Usage: $0 up|down" >&2
        exit 2
        ;;
esac
