package dev.arus.connector.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.arus.connector.jdbc.TargetCatalog.Constraints;
import dev.arus.connector.jdbc.TargetCatalog.ForeignKey;
import dev.arus.connector.jdbc.TargetCatalog.Referrer;
import dev.arus.connector.jdbc.TargetCatalog.Unique;
import dev.arus.spi.Problem;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class TargetConstraintsTest {
    static final Set<String> TARGETS = Set.of("public.accounts", "public.ledger");

    static List<Problem> check(Constraints k, int parallelism, String onDelete, Dialect d) {
        return TargetConstraints.check("sink.table_mapping.public.ledger", "public.ledger", k, TARGETS, parallelism, false, false, onDelete, d);
    }

    @Test
    void ignoredForeignKeysAreNotReported() {
        Constraints k = new Constraints(List.of(), List.of(new ForeignKey("ledger_account_fkey", List.of("account"), "public.accounts", false),
                new ForeignKey("ledger_cur_fkey", List.of("cur"), "public.currencies", false)),
                List.of(new Referrer("audit_ledger_fkey", "public.audit", false)));
        assertEquals(3, check(k, 1, "delete", Dialect.POSTGRES).size());
        assertEquals(List.of(), TargetConstraints.check("at", "public.ledger", k, TARGETS, 4, false, true, "delete", Dialect.POSTGRES));
    }

    @Test
    void orderedModeLeavesOnlyTheSnapshotRisk() {
        Unique immediate = new Unique("ledger_ref_key", List.of("ref"), false), deferred = new Unique("ledger_ref_key", List.of("ref"), true);
        List<Problem> p = TargetConstraints.check("at", "public.ledger", uniques(immediate), TARGETS, 1, true, false, "delete", Dialect.MYSQL);
        assertTrue(p.size() == 1 && p.get(0).severity() == Problem.Severity.WARNING
                && p.get(0).message().contains("write_mode ordered applies changes in source order")
                && p.get(0).message().contains("snapshot"), p.toString());
        assertEquals(List.of(), TargetConstraints.check("at", "public.ledger", uniques(deferred), TARGETS, 1, true, false, "delete",
                Dialect.POSTGRES));
        // upsert mode points to ordered
        p = check(uniques(immediate), 1, "delete", Dialect.MYSQL);
        assertTrue(p.get(0).message().contains("or use write_mode ordered"), p.toString());
    }

    static Constraints uniques(Unique... u) { return new Constraints(List.of(u), List.of(), List.of()); }

    static Constraints fks(ForeignKey... f) { return new Constraints(List.of(), List.of(f), List.of()); }

    @Test
    void uniqueConstraints() {
        Unique immediate = new Unique("ledger_ref_key", List.of("ref"), false), deferred = new Unique("ledger_ref_key", List.of("ref"), true);

        List<Problem> p = check(uniques(immediate), 1, "delete", Dialect.POSTGRES);
        assertEquals(1, p.size());
        assertEquals(Problem.Severity.WARNING, p.get(0).severity());
        assertTrue(p.get(0).message().contains("unique ledger_ref_key [ref] on public.ledger: it is checked row by row")
                && p.get(0).message().contains("DEFERRABLE INITIALLY DEFERRED with sink parallelism 1"), p.toString());

        // checked at commit, one transaction per checkpoint: fine
        assertEquals(List.of(), check(uniques(deferred), 1, "delete", Dialect.POSTGRES));
        // checked at commit, but rows of different subtasks commit separately
        p = check(uniques(deferred), 3, "delete", Dialect.POSTGRES);
        assertTrue(p.size() == 1 && p.get(0).message().contains("with sink parallelism 3 rows that hash"), p.toString());

        // MySQL cannot defer: the advice is to drop it
        p = check(uniques(immediate), 1, "delete", Dialect.MYSQL);
        assertTrue(p.get(0).message().contains("drop it on the replica, or use write_mode ordered")
                && !p.get(0).message().contains("DEFERRABLE"), p.toString());
    }

    @Test
    void foreignKeysBetweenReplicatedTables() {
        ForeignKey toAccounts = new ForeignKey("ledger_account_fkey", List.of("account"), "public.accounts", false);
        List<Problem> p = check(fks(toAccounts), 2, "delete", Dialect.POSTGRES);
        assertEquals(1, p.size());
        assertEquals(Problem.Severity.ERROR, p.get(0).severity());
        assertTrue(p.get(0).message().contains("both tables are replicated, and with sink parallelism 2"), p.toString());

        p = check(fks(toAccounts), 1, "delete", Dialect.POSTGRES);
        assertEquals(Problem.Severity.WARNING, p.get(0).severity());
        assertTrue(p.get(0).message().contains("chunk by chunk"), p.toString());
    }

    @Test
    void foreignKeysToAndFromTablesOutsideThePipeline() {
        ForeignKey toCurrencies = new ForeignKey("ledger_currency_fkey", List.of("currency"), "public.currencies", false);
        List<Problem> p = check(fks(toCurrencies), 4, "delete", Dialect.POSTGRES);
        assertTrue(p.size() == 1 && p.get(0).severity() == Problem.Severity.WARNING
                && p.get(0).message().contains("public.currencies is not written by this pipeline"), p.toString());

        Constraints referred = new Constraints(List.of(), List.of(), List.of(
                new Referrer("audit_ledger_fkey", "public.audit", false),
                new Referrer("notes_ledger_fkey", "public.notes", true),           // ON DELETE CASCADE
                new Referrer("accounts_last_fkey", "public.accounts", false)));    // replicated: its own check covers it
        p = check(referred, 1, "delete", Dialect.POSTGRES);
        assertEquals(1, p.size(), p.toString());
        assertTrue(p.get(0).message().contains("foreign key audit_ledger_fkey of public.audit refers to public.ledger"), p.toString());
        // deletes are not written: nothing to refuse
        assertEquals(List.of(), check(referred, 1, "soft_delete", Dialect.POSTGRES));
    }
}
