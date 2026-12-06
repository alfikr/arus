package arus.spike;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.util.Collector;

/**
 * Debezium change event (JSON) for public.transactions → Transaction.
 *
 * Only row creations are scored: op "r" (initial snapshot) and "c" (insert). Updates and
 * deletes are counted and dropped; what Arus should do with them is an open question
 * (re-evaluate on update? emit a retraction on delete?).
 *
 * Snapshot end: Flink CDC sends no marker, but it emits the first WAL row only after the last
 * snapshot row (verified in test-snapshot.sh). On that first WAL row this decoder sends one
 * OP_SNAPSHOT_END control record to every scorer subtask, keyed with a sentinel account that
 * hashes to that subtask. The keyed channel is FIFO, so each subtask sees the marker after all
 * of its snapshot rows.
 *
 * Two triggers, whichever comes first: the first streamed insert, or the first heartbeat from the
 * stream phase (ArusPostgresSource, --cdc-heartbeat-ms). Without heartbeats an idle table never
 * gets a marker. Nothing here is checkpointed: after a restore the marker is sent again on the
 * next trigger, and a second marker is harmless.
 */
public class CdcToTransaction extends RichFlatMapFunction<String, Transaction> {
    private transient ObjectMapper json;
    private transient long snapshot, inserts, skipped, arrival, lastSnapshotArrival, heartbeats, lastSnapshotAt;
    private transient boolean streamSeen;
    private transient double throttle;   // records/s, 0 = unthrottled (test knob: stretches the snapshot)
    private transient long nextAt, walProgressTs, lastProgressSent;
    static final long PROGRESS_EVERY_MS = 200;
    private final double throttlePerSec;
    private final int scorerParallelism, maxParallelism;

    public CdcToTransaction() { this(0, 1, 128); }

    public CdcToTransaction(double throttlePerSec, int scorerParallelism, int maxParallelism) {
        this.throttlePerSec = throttlePerSec;
        this.scorerParallelism = scorerParallelism;
        this.maxParallelism = maxParallelism;
    }

    private void emitSnapshotEnd(Collector<Transaction> out) { emitControl(Transaction.OP_SNAPSHOT_END, out); }

    /** One negative account id per scorer subtask, chosen so keyBy routes it to that subtask. */
    private void emitControl(String op, Collector<Transaction> out) {
        boolean[] covered = new boolean[scorerParallelism];
        int left = scorerParallelism;
        for (long k = -1; left > 0; k--) {
            int sub = KeyGroupRangeAssignment.assignKeyToParallelOperator(k, maxParallelism, scorerParallelism);
            if (covered[sub]) continue;
            covered[sub] = true;
            left--;
            Transaction m = new Transaction(-1, k, 0, 0, null);
            m.op = op;
            m.arrival = arrival;
            m.walProgressTs = walProgressTs;
            out.collect(m);
        }
    }

    @Override
    public void open(OpenContext ctx) {
        json = new ObjectMapper();
        throttle = throttlePerSec;
        nextAt = System.nanoTime();
        walProgressTs = Long.MIN_VALUE;
    }

    private void pace() throws InterruptedException {
        if (throttle <= 0) return;
        nextAt += (long) (1e9 / throttle);
        long wait = nextAt - System.nanoTime();
        if (wait > 0) Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
        else if (wait < -1e9) nextAt = System.nanoTime();   // do not burst after a stall
    }

    @Override
    public void flatMap(String event, Collector<Transaction> out) throws Exception {
        if (event.startsWith(ArusPostgresSource.CONTROL_PREFIX)) {
            heartbeats++;
            if (!streamSeen) {
                streamSeen = true;
                long now = System.currentTimeMillis();
                System.out.printf("[cdc] snapshot_end on heartbeat #%d at %d (snapshot rows=%d, last at arrival=%d,"
                        + " %d ms after the last snapshot row) -> %d scorer subtasks%n", heartbeats, now, snapshot,
                        lastSnapshotArrival, lastSnapshotAt == 0 ? -1 : now - lastSnapshotAt, scorerParallelism);
                emitSnapshotEnd(out);
            }
            emitControl(Transaction.OP_CAUGHT_UP, out);
            return;
        }
        JsonNode e = json.readTree(event);
        String op = e.path("op").asText();
        if (!op.equals("r") && !op.equals("c")) {
            skipped++;
            System.out.printf("[cdc] skipped op=%s (total skipped=%d)%n", op, skipped);
            return;
        }
        pace();
        arrival++;
        if (op.equals("r")) {
            lastSnapshotArrival = arrival;
            lastSnapshotAt = System.currentTimeMillis();
            if (++snapshot % 500 == 0) System.out.printf("[cdc] snapshot rows=%d%n", snapshot);
        }
        if (op.equals("c")) {
            if (!streamSeen) {
                streamSeen = true;
                System.out.printf("[cdc] snapshot_end on first streamed insert at arrival=%d (last snapshot row at"
                        + " arrival=%d) -> %d scorer subtasks%n", arrival, lastSnapshotArrival, scorerParallelism);
                emitSnapshotEnd(out);
            }
            if (++inserts % 500 == 0) System.out.printf("[cdc] streamed inserts=%d%n", inserts);
        }
        JsonNode a = e.path("after");
        Transaction t = new Transaction(a.path("seq").asLong(), a.path("account_id").asLong(),
                a.path("amount").asDouble(), a.path("ts").asLong(),
                a.path("injected").isNull() ? null : a.path("injected").asText());
        t.op = op;
        t.arrival = arrival;
        if (op.equals("c")) walProgressTs = Math.max(walProgressTs, t.ts);
        t.walProgressTs = walProgressTs;
        out.collect(t);
        // A subtask only sees progress in the records routed to it; broadcast it so every subtask
        // knows how far the WAL has got (what a source watermark would do).
        if (streamSeen && op.equals("c") && System.currentTimeMillis() - lastProgressSent >= PROGRESS_EVERY_MS) {
            lastProgressSent = System.currentTimeMillis();
            emitControl(Transaction.OP_PROGRESS, out);
        }
    }
}
