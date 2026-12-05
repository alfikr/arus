#!/usr/bin/env bash
# Kafka route topic + checkpoint/restore test.
#   job A: datagen + checkpoints; route rev 1 -> 2 -> 3 via Kafka; killed with SIGKILL mid-stream
#   while down: rev 4 (tampered, must be rejected) and rev 5 (stricter thresholds) are published
#   job B: restored from A's latest checkpoint; must continue the stream with keyed state,
#          broadcast state and Kafka offsets intact
set -euo pipefail
cd "$(dirname "$0")"
source ./lib.sh
OUT=out/restore; rm -rf "$OUT"; mkdir -p "$OUT"
COUNT=3500

infra_up
reset_route_topic
make_bad_release

publish '{"route":"fraud-route","revision":1,"target":"fraud-iforest-v1"}'
echo "== job A (checkpoint every 2 s)"
run_job "$OUT/a" --source datagen --count $COUNT --rate 100 --checkpoints "$OUT/checkpoints"
A=$JOB_PID
sleep 8;  publish '{"route":"fraud-route","revision":2,"target":"fraud-iforest-v1","shadow":"fraud-iforest-v2"}'
sleep 5;  publish '{"route":"fraud-route","revision":3,"target":"fraud-iforest-v2"}'
sleep 5
echo "$(date +%T) kill -9 job A after $(records "$OUT/a.log") records"
kill -9 "$A"; wait "$A" 2>/dev/null || true

echo "== job down: publish rev 4 (tampered) and rev 5"
publish '{"route":"fraud-route","revision":4,"target":"fraud-iforest-bad"}'
publish '{"route":"fraud-route","revision":5,"target":"fraud-iforest-v2","thresholds":{"ANOMALY":{"uncertain":0.9,"active":0.995}}}'
sleep 3

CHK=$(ls -d "$OUT"/checkpoints/*/chk-* | sort -t- -k2 -n | tail -1)
[[ -f "$CHK/_metadata" ]] || { echo "no complete checkpoint in $CHK"; exit 1; }
echo "== job B restored from $CHK"
run_job "$OUT/b" --source datagen --count $COUNT --rate 100 --checkpoints "$OUT/checkpoints" --restore "$CHK"
B=$JOB_PID
wait_for_seqs $COUNT 90 "$OUT/a.log" "$OUT/b.log"
kill "$B"; wait "$B" 2>/dev/null || true

python3 analyze_restore.py "$OUT/a.log" "$OUT/b.log" "$CHK"
