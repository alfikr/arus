#!/usr/bin/env bash
# End-to-end test kit: build the CLI, start the databases and a Flink cluster, run the end-to-end tests.
set -euo pipefail
cd "$(dirname "$0")/.."
mvn -B -DskipTests install
# checkpoints of the cluster's jobs; the Flink containers run as another user
mkdir -p /tmp/arus-flink && chmod 777 /tmp/arus-flink
docker compose -f testkit/docker-compose.yml --profile cluster up -d --wait
mvn -B -pl testkit test -De2e=true "$@"
