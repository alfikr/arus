#!/usr/bin/env bash
# Snapshot end marker + restore in the middle of a snapshot (spec appendix D.10), eventtime mode.
#   idle-nomarker   6000 rows, no inserts, marker only from the first WAL insert (old behaviour):
#                   the marker never comes, so held rows are never released
#   idle-heartbeat  same table, marker from the first stream-phase heartbeat (ArusPostgresSource),
#                   heartbeats kept alive by upserts into the uncaptured table arus_heartbeat
#   idle-message    same, but kept alive by pg_logical_emit_message (expected to break the snapshot)
#   restore         PK scattered, 1000 inserts during the snapshot, job A killed with SIGKILL
#                   halfway through the snapshot, inserts go on while it is down, job B restores
#                   from A's last checkpoint (taken mid-snapshot) and must finish with every row,
#                   once, in event-time order per account
#   restore-idle    same kill -9 + restore, but no inserts at all: after the restore the marker
#                   can only come from a heartbeat
# VARIANTS="..." runs a subset.
set -euo pipefail
cd "$(dirname "$0")"
source ./lib.sh
OUT=out/snapshot-end; mkdir -p "$OUT"
SNAP=6000; LIVE=1000; TOTAL=$((SNAP + LIVE)); HB=1000

psql_q() { docker exec -i $PG psql -q -v ON_ERROR_STOP=1 -U arus -d arus "$@"; }
seed() { java -cp $JAR arus.spike.SeedSql "$@" | psql_q >/dev/null; }

reset_table() {
  psql_q <<'SQL'
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'arus_spike';
DROP PUBLICATION IF EXISTS dbz_publication;
DROP TABLE IF EXISTS transactions;
CREATE TABLE transactions (
  id bigint PRIMARY KEY, seq bigint NOT NULL UNIQUE, account_id bigint NOT NULL,
  amount double precision NOT NULL, ts bigint NOT NULL, injected text);
CREATE TABLE IF NOT EXISTS arus_heartbeat (id int PRIMARY KEY, at timestamptz NOT NULL);
SQL
  seed 0 $SNAP 1000 0 shuffled
  CUTOFF=$(psql_q -Atc "SELECT max(ts) + 1 FROM transactions")
}

wait_log() {  # wait_log PATTERN FILE TIMEOUT_S
  for _ in $(seq $(($3 * 2))); do grep -q "$1" "$2" 2>/dev/null && return 0; sleep 0.5; done
  echo "$(date +%T) timeout waiting for '$1' in $2"; return 1
}

latest_checkpoint() { ls -d "$1"/*/chk-* 2>/dev/null | sort -t- -k2 -n | tail -1; }

idle() {  # idle NAME [extra job args]
  local name=$1; shift
  echo; echo "==== $name"
  reset_table
  rm -rf "$OUT/checkpoints-$name"
  local t0; t0=$(date +%s%3N)
  run_job "$OUT/$name" --source cdc --cdc-split-size 250 --snapshot-mode eventtime \
    --snapshot-cutoff-ts "$CUTOFF" --checkpoints "$OUT/checkpoints-$name" "$@"
  local job=$JOB_PID
  wait_for_seqs $SNAP 45 "$OUT/$name.log" || true
  kill "$job"; wait "$job" 2>/dev/null || true
  echo "$t0" > "$OUT/$name.start"
  grep -h '^\[cdc\] snapshot rows=6000\|^\[cdc\] snapshot_end\|^\[snapshot\]\|^\[route\].*restored' "$OUT/$name.log" || true
  echo "fetch failures (NPE in chunk backfill): $(grep -c 'primaryKeyColumns()' "$OUT/$name.err" || true)"
}

restore() {  # restore NAME INSERTS(yes|no)
  local name=$1 inserts=$2
  echo; echo "==== $name"
  reset_table
  rm -rf "$OUT/checkpoints-$name"
  run_job "$OUT/$name-a" --source cdc --cdc-split-size 250 --cdc-throttle 300 --cdc-heartbeat-ms $HB \
    --snapshot-mode eventtime --snapshot-cutoff-ts "$CUTOFF" --checkpoints "$OUT/checkpoints-$name"
  local a=$JOB_PID
  wait_log '^\[cdc\] snapshot rows=1000$' "$OUT/$name-a.log" 90
  local seeder=""
  if [[ $inserts == yes ]]; then
    echo "$(date +%T) snapshot running, inserting $SNAP..$((TOTAL-1)) (~100 rows/s)"
    seed $SNAP $TOTAL 20 0.2 shuffled &
    seeder=$!
  fi
  wait_log '^\[cdc\] snapshot rows=3000$' "$OUT/$name-a.log" 60
  echo "$(date +%T) kill -9 job A at 3000 snapshot rows; records out so far: $(records "$OUT/$name-a.log")"
  kill -9 "$a"; wait "$a" 2>/dev/null || true
  local chk; chk=$(latest_checkpoint "$OUT/checkpoints-$name")
  [[ -f "$chk/_metadata" ]] || { echo "no complete checkpoint"; exit 1; }
  sleep 3
  echo "== job B restored from $chk"
  echo "$chk" > "$OUT/$name.chk"
  run_job "$OUT/$name-b" --source cdc --cdc-split-size 250 --cdc-throttle 300 --cdc-heartbeat-ms $HB \
    --snapshot-mode eventtime --snapshot-cutoff-ts "$CUTOFF" --checkpoints "$OUT/checkpoints-$name" \
    --restore "$chk"
  local b=$JOB_PID
  local want=$SNAP
  if [[ -n $seeder ]]; then wait "$seeder"; echo "$(date +%T) all inserts committed"; want=$TOTAL; fi
  wait_for_seqs $want 150 "$OUT/$name-b.log" || true
  kill "$b"; wait "$b" 2>/dev/null || true
  grep -h '^\[cdc\] snapshot rows=\|^\[cdc\] snapshot_end\|^\[snapshot\]\|^\[job\]' "$OUT/$name-a.log" "$OUT/$name-b.log" \
    | awk '!/snapshot rows=/ || /rows=(1000|3000|6000)$/ || /rows=[0-9]+$/' | tail -20
}

infra_up
reset_route_topic
publish '{"route":"fraud-route","revision":1,"target":"fraud-iforest-v2"}'

VARIANTS=${VARIANTS:-"idle-nomarker idle-heartbeat idle-message restore restore-idle"}
for v in $VARIANTS; do
  case $v in
    idle-nomarker)  idle idle-nomarker ;;
    idle-heartbeat) idle idle-heartbeat --cdc-heartbeat-ms $HB --cdc-wal-ping table ;;
    idle-message)   idle idle-message --cdc-heartbeat-ms $HB --cdc-wal-ping message ;;
    restore)        restore restore yes ;;
    restore-idle)   restore restore-idle no ;;
  esac
done
python3 analyze_snapshot_end.py "$OUT" $SNAP $TOTAL $VARIANTS
