#!/usr/bin/env bash
# Snapshot ordering test (Arus spec appendix D.10): what does an account's history look like to
# the scorer when the CDC snapshot is read in chunks and new rows arrive while it runs?
#   rows 0..5999     exist before the job starts  -> initial snapshot, 24 chunks of 250 rows
#   rows 6000..6999  inserted DURING the snapshot ("D")
# The decoder is throttled to 300 rows/s so the snapshot takes ~20 s and D lands inside it.
# Variants (VARIANTS="..." runs a subset):
#   ordered-score       PK = seq (key order = time order), snapshot rows scored
#   shuffled-score      PK scattered (like a UUID), snapshot rows scored
#   shuffled-bootstrap  PK scattered, op=r rows only fill keyed state
#   shuffled-eventtime  PK scattered, records held per account until snapshot end + WAL catch-up,
#                       released in event-time order; rows older than the snapshot start
#                       (cutoff = max ts before the job starts) only fill state
set -euo pipefail
cd "$(dirname "$0")"
source ./lib.sh
OUT=out/snapshot; mkdir -p "$OUT"
SNAP=6000; LIVE=1000; TOTAL=$((SNAP + LIVE))

psql_q() { docker exec -i $PG psql -q -v ON_ERROR_STOP=1 -U arus -d arus "$@"; }
seed() { java -cp $JAR arus.spike.SeedSql "$@" | psql_q >/dev/null; }

infra_up
reset_route_topic
publish '{"route":"fraud-route","revision":1,"target":"fraud-iforest-v2"}'

variant() {  # variant NAME PK MODE
  local name=$1 pk=$2 mode=$3
  echo; echo "==== $name (pk=$pk, snapshot-mode=$mode)"
  psql_q <<'SQL'
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'arus_spike';
DROP PUBLICATION IF EXISTS dbz_publication;
DROP TABLE IF EXISTS transactions;
CREATE TABLE transactions (
  id         bigint PRIMARY KEY,       -- chunk key of the incremental snapshot
  seq        bigint NOT NULL UNIQUE,   -- time order (record_id)
  account_id bigint NOT NULL,
  amount     double precision NOT NULL,
  ts         bigint NOT NULL,
  injected   text
);
SQL
  seed 0 $SNAP 1000 0 "$pk"
  local cutoff
  cutoff=$(psql_q -Atc "SELECT max(ts) + 1 FROM transactions")
  run_job "$OUT/$name" --source cdc --cdc-split-size 250 --cdc-throttle 300 \
    --snapshot-mode "$mode" --snapshot-cutoff-ts "$cutoff" --checkpoints "$OUT/checkpoints-$name"
  local job=$JOB_PID
  # Start D once the decoder has passed 1000 snapshot rows (eventtime emits nothing while it holds).
  for _ in $(seq 120); do grep -q '^\[cdc\] snapshot rows=1000$' "$OUT/$name.log" 2>/dev/null && break; sleep 0.5; done
  echo "$(date +%T) snapshot running ($(records "$OUT/$name.log") rows out), inserting $SNAP..$((TOTAL-1))"
  seed $SNAP $TOTAL 20 0.2 "$pk"   # ~100 rows/s
  echo "$(date +%T) inserts committed after $(records "$OUT/$name.log") rows out"
  wait_for_seqs $TOTAL 120 "$OUT/$name.log"
  kill "$job"; wait "$job" 2>/dev/null || true
  grep -h '^\[cdc\] first\|^\[snapshot\]' "$OUT/$name.log" || true
}

VARIANTS=${VARIANTS:-"ordered-score shuffled-score shuffled-bootstrap shuffled-eventtime"}
logs=()
for v in $VARIANTS; do
  variant "$v" "${v%%-*}" "${v#*-}"
  logs+=("$OUT/$v.log")
done
python3 analyze_snapshot.py $SNAP "${logs[@]}"
