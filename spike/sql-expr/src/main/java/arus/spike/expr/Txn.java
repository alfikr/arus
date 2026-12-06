package arus.spike.expr;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.Locale;
import java.util.SplittableRandom;
import org.apache.calcite.avatica.util.ByteString;

/** Flink POJO with deterministic synthetic values, including nulls and messy strings. */
public class Txn {
    public long seq, accountId, ts;
    public double amount;
    public String status, merchant, note, cardNumber, nik, nikRef;

    public Txn() {}

    static final String[] STATUS = {"PAID", "PENDING", "FAILED"};
    static final String[] MERCHANT = {" tokoku ", "Warung Bu Sri", "  e-mart", "Grab", null};

    public static Txn of(long seq) {
        SplittableRandom r = new SplittableRandom(seq * 0x9E3779B97F4A7C15L + 7);
        Txn t = new Txn();
        t.seq = seq;
        t.accountId = r.nextInt(1000);
        t.amount = Math.round(Math.exp(3.5 + 1.2 * r.nextGaussian()) * 1000) / 1000.0;
        t.status = STATUS[r.nextInt(3)];
        t.merchant = MERCHANT[r.nextInt(MERCHANT.length)];
        t.note = r.nextInt(4) == 0 ? null : "n" + r.nextInt(50);
        t.ts = 1_764_806_400_000L + seq * 7_919L;
        t.cardNumber = r.nextInt(10) == 0 ? null : String.format(Locale.ROOT, "%016d", r.nextLong(1_000_000_000_000_000L));
        t.nik = String.format(Locale.ROOT, "32%014d", r.nextLong(100_000_000_000_000L));
        t.nikRef = r.nextInt(10) == 0 ? t.nik : (r.nextInt(5) == 0 ? null : String.format(Locale.ROOT, "32%014d", r.nextLong(100_000_000_000_000L)));
        return t;
    }

    /** Row in schema order. Outside DERIVE, protected fields arrive as ciphertext (§5.10). */
    public Object[] row(SqlExpr.Use use) {
        boolean plain = use == SqlExpr.Use.DERIVE;
        return new Object[] {
            seq, accountId, amount, status, merchant, note, ts,
            plain ? cardNumber : randomized(cardNumber),
            plain ? nik : deterministic(nik),
            plain ? nikRef : deterministic(nikRef)
        };
    }

    public static ExprSchema schema() {
        return new ExprSchema()
                .field("seq", ExprSchema.Type.BIGINT, false)
                .field("account_id", ExprSchema.Type.BIGINT, false)
                .field("amount", ExprSchema.Type.DOUBLE, false)
                .field("status", ExprSchema.Type.VARCHAR, false)
                .field("merchant", ExprSchema.Type.VARCHAR, true)
                .field("note", ExprSchema.Type.VARCHAR, true)
                .field("ts", ExprSchema.Type.TIMESTAMP, false)
                .protectedField("card_number", ExprSchema.Type.VARCHAR, true, ExprSchema.Protection.RANDOMIZED)
                .protectedField("nik", ExprSchema.Type.VARCHAR, false, ExprSchema.Protection.DETERMINISTIC)
                .protectedField("nik_ref", ExprSchema.Type.VARCHAR, true, ExprSchema.Protection.DETERMINISTIC);
    }

    // Stand-ins for real ciphertext: the spike tests the compiler, not the crypto (§5.10 spike is separate).
    private static final SplittableRandom NOISE = new SplittableRandom(1);

    static ByteString randomized(String v) {
        if (v == null) return null;
        byte[] b = new byte[28];
        synchronized (NOISE) { for (int i = 0; i < b.length; i++) b[i] = (byte) NOISE.nextInt(256); }
        return new ByteString(b);
    }

    static ByteString deterministic(String v) {
        if (v == null) return null;
        try {
            return new ByteString(MessageDigest.getInstance("SHA-256").digest(("k1|" + v).getBytes()));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    static long unused(ByteBuffer b) { return b.remaining(); }
}
