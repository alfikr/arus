package arus.spike;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;

/**
 * Debezium change event (JSON) for public.transactions → Transaction.
 *
 * Only row creations are scored: op "r" (initial snapshot) and "c" (insert). Updates and
 * deletes are counted and dropped; what Arus should do with them is an open question
 * (re-evaluate on update? emit a retraction on delete?).
 */
public class CdcToTransaction extends RichFlatMapFunction<String, Transaction> {
    private transient ObjectMapper json;
    private transient long snapshot, inserts, skipped, arrival, lastSnapshotArrival;
    private transient boolean streamSeen;
    private transient double throttle;   // records/s, 0 = unthrottled (test knob: stretches the snapshot)
    private transient long nextAt;
    private final double throttlePerSec;

    public CdcToTransaction() { this(0); }

    public CdcToTransaction(double throttlePerSec) { this.throttlePerSec = throttlePerSec; }

    @Override
    public void open(OpenContext ctx) {
        json = new ObjectMapper();
        throttle = throttlePerSec;
        nextAt = System.nanoTime();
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
                System.out.printf("[cdc] first streamed insert at arrival=%d (last snapshot row at arrival=%d)%n",
                        arrival, lastSnapshotArrival);
            }
            if (++inserts % 500 == 0) System.out.printf("[cdc] streamed inserts=%d%n", inserts);
        }
        JsonNode a = e.path("after");
        Transaction t = new Transaction(a.path("seq").asLong(), a.path("account_id").asLong(),
                a.path("amount").asDouble(), a.path("ts").asLong(),
                a.path("injected").isNull() ? null : a.path("injected").asText());
        t.op = op;
        t.arrival = arrival;
        out.collect(t);
    }
}
