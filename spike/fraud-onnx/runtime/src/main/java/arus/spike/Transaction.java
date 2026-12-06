package arus.spike;

/** Flink POJO (public fields + no-arg constructor → PojoSerializer, no Kryo). */
public class Transaction {
    public long seq;
    public long accountId;
    public double amount;
    public long ts;              // event time, epoch millis
    /** Spike-only ground truth for measuring detection; never used as a feature. */
    public String injected;      // null | "small_then_large" | "outlier"
    /** CDC only: Debezium op ("r" snapshot read, "c" insert) and arrival index at the decoder. */
    public String op;
    public long arrival;
    /** CDC only: highest event time of any WAL insert emitted so far (in-band progress). */
    public long walProgressTs = Long.MIN_VALUE;
    /** Wall clock when the scorer started holding this record (0 = never held). */
    public long heldAt;

    /** Control record, not a transaction: the snapshot is over (one per scorer subtask). */
    public static final String OP_SNAPSHOT_END = "snapshot_end";
    /** Control record: WAL progress (walProgressTs), sent to every scorer subtask like a watermark. */
    public static final String OP_PROGRESS = "progress";
    /** Control record: a stream-phase heartbeat, i.e. the WAL reader had nothing pending. Every WAL
     *  row committed before it has been delivered ahead of it (FIFO per channel). */
    public static final String OP_CAUGHT_UP = "caught_up";

    public Transaction() {}

    public Transaction(long seq, long accountId, double amount, long ts, String injected) {
        this.seq = seq;
        this.accountId = accountId;
        this.amount = amount;
        this.ts = ts;
        this.injected = injected;
    }

    public long getAccountId() { return accountId; }
}
