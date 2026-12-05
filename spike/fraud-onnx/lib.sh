# Shared helpers for run.sh, test-restore.sh and test-cdc.sh.
JAR=runtime/target/fraud-onnx-spike.jar
KAFKA=arus-spike-kafka
PG=arus-spike-postgres
TOPIC=arus.route.changed
OPENS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED
 --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED
 --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
 --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED
 --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED"

build_if_needed() {
  if [[ ! -f releases/fraud-iforest-v2.json ]]; then
    echo "== train releases"
    (cd trainer && { [[ -d .venv ]] || uv venv -q --python 3.12 .venv; } \
       && uv pip install -q --python .venv/bin/python -r requirements.txt \
       && .venv/bin/python train.py --out ../releases)
  fi
  [[ -f $JAR ]] || (cd runtime && mvn -q -DskipTests package)
}

infra_up() {
  build_if_needed
  docker compose up -d --wait >/dev/null 2>&1 || docker compose up -d >/dev/null
  for _ in $(seq 30); do
    docker exec $KAFKA /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list >/dev/null 2>&1 \
      && docker exec $PG pg_isready -U arus -q && return 0
    sleep 1
  done
  echo "infra not ready"; return 1
}

reset_route_topic() {  # fresh compacted topic, so each test starts from revision 1
  docker exec $KAFKA /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
    --delete --if-exists --topic $TOPIC >/dev/null 2>&1 || true
  for _ in $(seq 20); do
    docker exec $KAFKA /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create \
      --topic $TOPIC --partitions 1 --replication-factor 1 --config cleanup.policy=compact >/dev/null 2>&1 && return 0
    sleep 1   # deletion is asynchronous
  done
  echo "cannot recreate $TOPIC"; return 1
}

publish() {  # key = route name (compaction keeps the latest revision per route)
  printf 'fraud-route|%s\n' "$1" | docker exec -i $KAFKA /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:29092 --topic $TOPIC --property parse.key=true --property 'key.separator=|' \
    >/dev/null 2>&1
  echo "$(date +%T) route -> $1"
}

make_bad_release() {  # tampered manifest (wrong sha256) to prove the gate rejects it
  python3 - <<'PY'
import json; m=json.load(open("releases/fraud-iforest-v2.json"))
m["release_id"]="fraud-iforest-bad"; m["sha256"]="0"*64
json.dump(m, open("releases/fraud-iforest-bad.json","w"), indent=2)
PY
}

run_job() {  # run_job OUTPREFIX ARGS... ; sets JOB_PID
  local out=$1; shift
  # shellcheck disable=SC2086
  java $OPENS -jar $JAR --releases releases --parallelism 2 "$@" > "$out.log" 2> "$out.err" &
  JOB_PID=$!
}

records() { grep -cE '^[0-9]+> \{' "$1" 2>/dev/null || true; }

wait_for_seqs() {  # wait_for_seqs COUNT TIMEOUT_S LOG... : until COUNT distinct records seen
  local count=$1 timeout=$2; shift 2
  for _ in $(seq "$timeout"); do
    local n
    n=$(cat "$@" 2>/dev/null | { grep -oE '"record_id":"txn-[0-9]+"' || true; } | sort -u | wc -l)
    [[ $n -ge $count ]] && { echo "$(date +%T) all $count records seen"; sleep 2; return 0; }
    sleep 1
  done
  echo "$(date +%T) timeout: only $n of $count records"
}
