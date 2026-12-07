package arus.spike.protect;

/** Synthetic transaction with three sensitive fields. Flink POJO. */
public class Txn {
    public static final int SUBJECTS = 50_000;
    public long seq, account;
    public String nik, card, email;
    public double amount;

    public Txn() {}

    public static Txn of(long seq) {
        Txn t = new Txn();
        t.seq = seq;
        t.account = seq % SUBJECTS;
        t.nik = nik(t.account);
        t.card = card(t.account);
        t.email = email(t.account);
        t.amount = (seq * 37 % 100_000) / 100.0;
        return t;
    }

    public static String nik(long a) { return String.format("3201%012d", (a * 7919L + 13) % 1_000_000_000_000L); }
    public static String card(long a) { return String.format("4%015d", (a * 104_729L + 7) % 1_000_000_000_000_000L); }
    public static String email(long a) { return "user" + a + "@mail.example"; }
}
