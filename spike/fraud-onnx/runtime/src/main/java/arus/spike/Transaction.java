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
