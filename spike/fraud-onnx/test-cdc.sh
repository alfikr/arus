#!/usr/bin/env bash
# PostgreSQL CDC source test (Flink CDC, pgoutput) + route via Kafka + restore mid-stream.
#   rows 0..999      inserted before the job starts   -> read by the initial snapshot (op=r)
#   rows 1000..2999  inserted while the job runs       -> read from the WAL (op=c)
#   job A is killed with SIGKILL during streaming; inserts go on while it is down;
#   job B restores from A's checkpoint and must resume from the checkpointed WAL position.
#   An UPDATE and a DELETE at the end show how non-insert changes are handled.
set -euo pipefail
cd "$(dirname "$0")"
source ./lib.sh
OUT=out/cdc; rm -rf "$OUT"; mkdir -p "$OUT"
TOTAL=3000

psql_q() { docker exec -i $PG psql -q -v ON_ERROR_STOP=1 -U arus -d arus "$@"; }
seed() { java -cp $JAR arus.spike.SeedSql "$@" | psql_q >/dev/null; }

infra_up
reset_route_topic
publish '{"route":"fraud-route","revision":1,"target":"fraud-iforest-v2"}'

echo "== reset table, publication and replication slot"
psql_q <<'SQL'
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'arus_spike';
DROP PUBLICATION IF EXISTS dbz_publication;
DROP TABLE IF EXISTS transactions;
CREATE TABLE transactions (
  seq        bigint PRIMARY KEY,
  account_id bigint NOT NULL,
  amount     double precision NOT NULL,
  ts         bigint NOT NULL,          -- event time, epoch millis
  injected   text                      -- spike-only ground truth
);
SQL
seed 0 1000 500 0
echo "$(date +%T) seeded rows 0..999 (snapshot phase)"

echo "== job A (CDC source, checkpoint every 2 s)"
run_job "$OUT/a" --source cdc --checkpoints "$OUT/checkpoints"
A=$JOB_PID
wait_for_seqs 1000 90 "$OUT/a.log"

seed 1000 3000 50 0.5 &   # ~100 rows/s from the WAL, keeps going while A dies and B starts
SEEDER=$!
sleep 8
echo "$(date +%T) kill -9 job A after $(records "$OUT/a.log") records"
kill -9 "$A"; wait "$A" 2>/dev/null || true
sleep 4

CHK=$(ls -d "$OUT"/checkpoints/*/chk-* | sort -t- -k2 -n | tail -1)
[[ -f "$CHK/_metadata" ]] || { echo "no complete checkpoint in $CHK"; exit 1; }
echo "== job B restored from $CHK"
run_job "$OUT/b" --source cdc --checkpoints "$OUT/checkpoints" --restore "$CHK"
B=$JOB_PID
wait "$SEEDER"; echo "$(date +%T) all inserts committed"
wait_for_seqs $TOTAL 90 "$OUT/a.log" "$OUT/b.log"

echo "== update + delete (not scored, only counted)"
psql_q -c "UPDATE transactions SET amount = amount * 2 WHERE seq = 10; DELETE FROM transactions WHERE seq = 11;"
sleep 4
kill "$B"; wait "$B" 2>/dev/null || true

grep -h '^\[cdc\]' "$OUT/a.log" "$OUT/b.log" || true
docker exec $PG psql -U arus -d arus -Atc \
  "SELECT 'slot ' || slot_name || ' active=' || active || ' confirmed_flush_lsn=' || confirmed_flush_lsn FROM pg_replication_slots"
python3 analyze_restore.py "$OUT/a.log" "$OUT/b.log" "$CHK"
