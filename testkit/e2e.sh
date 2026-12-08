#!/usr/bin/env bash
# End-to-end test kit: build the CLI, start the databases, run the replication tests.
set -euo pipefail
cd "$(dirname "$0")/.."
mvn -B -DskipTests install
docker compose -f testkit/docker-compose.yml up -d --wait
mvn -B -pl testkit test -De2e=true "$@"
