#!/usr/bin/env bash
# Arus spike demo: one Flink job, route revisions published to Kafka while it runs (no restart).
set -euo pipefail
cd "$(dirname "$0")"
source ./lib.sh
OUT=out; mkdir -p "$OUT"
COUNT=3500

infra_up
reset_route_topic
make_bad_release

publish '{"route":"fraud-route","revision":1,"target":"fraud-iforest-v1"}'
echo "== start job ($COUNT txn @ 100/s, parallelism 2)"
run_job "$OUT/job" --source datagen --count $COUNT --rate 100
JOB=$JOB_PID

sleep 10; publish '{"route":"fraud-route","revision":2,"target":"fraud-iforest-v1","shadow":"fraud-iforest-v2"}'
sleep 10; publish '{"route":"fraud-route","revision":3,"target":"fraud-iforest-v2"}'
sleep 6;  publish '{"route":"fraud-route","revision":4,"target":"fraud-iforest-bad"}'
sleep 4;  publish '{"route":"fraud-route","revision":5,"target":"fraud-iforest-v2","thresholds":{"ANOMALY":{"uncertain":0.9,"active":0.995}}}'

wait_for_seqs $COUNT 60 "$OUT/job.log"
kill "$JOB"; wait "$JOB" 2>/dev/null || true   # unbounded job: it would keep listening for routes
echo "== job stopped (pid $JOB, single run)"
python3 analyze.py "$OUT/job.log"
