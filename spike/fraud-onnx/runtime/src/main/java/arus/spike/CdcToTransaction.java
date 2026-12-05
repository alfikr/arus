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
 * of its snapshot rows. Limitation: with no WAL traffic the marker never comes.
 */
public class CdcToTransaction extends RichFlatMapFunction<String, Transaction> {
    private transient ObjectMapper json;
    private transient long snapshot, inserts, skipped, arrival, lastSnapshotArrival;
    private transient boolean streamSeen;
    private transient double throttle;   // records/s, 0 = unthrottled (test knob: stretches the snapshot)
    private transient long nextAt, walProgressTs;
    private final double throttlePerSec;
    private final int scorerParallelism, maxParallelism;

    public CdcToTransaction() { this(0, 1, 128); }

    public CdcToTransaction(double throttlePerSec, int scorerParallelism, int maxParallelism) {
        this.throttlePerSec = throttlePerSec;
        this.scorerParallelism = scorerParallelism;
        this.maxParallelism = maxParallelism;
    }

    /** One negative account id per scorer subtask, chosen so keyBy routes it to that subtask. */
    private void emitSnapshotEnd(Collector<Transaction> out) {
        boolean[] covered = new boolean[scorerParallelism];
        int left = scorerParallelism;
        for (long k = -1; left > 0; k--) {
            int sub = KeyGroupRangeAssignment.assignKeyToParallelOperator(k, maxParallelism, scorerParallelism);
            if (covered[sub]) continue;
            covered[sub] = true;
            left--;
            Transaction m = new Transaction(-1, k, 0, 0, null);
            m.op = Transaction.OP_SNAPSHOT_END;
            m.arrival = arrival;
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
            if (++snapshot % 500 == 0) System.out.printf("[cdc] snapshot rows=%d%n", snapshot);
        }
        if (op.equals("c")) {
            if (!streamSeen) {
                streamSeen = true;
                System.out.printf("[cdc] first streamed insert at arrival=%d (last snapshot row at arrival=%d)"
                        + " -> snapshot_end to %d scorer subtasks%n", arrival, lastSnapshotArrival, scorerParallelism);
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
    }
}
