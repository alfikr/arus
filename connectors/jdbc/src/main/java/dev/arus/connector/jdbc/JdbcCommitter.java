package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.LogicalType;
import dev.arus.spi.PipelineStop;
import dev.arus.spi.RecordDecryptor;
import dev.arus.spi.Secrets;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;

/**
 * Applies the changes of a completed checkpoint to the target, one transaction per committable.
 *
 * Commit runs only after the checkpoint that holds the changes has completed, so the target never holds a change
 * the restored job does not know about. That matters for snapshots read in chunks: a chunk that was not finished
 * at the restored checkpoint is read again, and a row deleted meanwhile is simply absent from the new read; had
 * the old read already reached the target, nothing would ever delete it. Upsert and delete are idempotent, so a
 * committable that is committed again after a failure between commit and acknowledgement does no harm.
 */
final class JdbcCommitter implements Committer<Changes> {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(JdbcCommitter.class);
    private final Map<String, Object> connection;
    private final Map<String, TablePlan> plans = new HashMap<>();
    private final int batchSize;
    private final RecordDecryptor decryptor;
    /** {@code write_mode: ordered}; null under {@code upsert}. */
    private final CommitMarks marks;
    private final String sessionSetup;
    private final MetricGroup metrics;
    private final Counter upserts, deletes, transactions;
    /** Upserts written with COPY ({@code arus_sink_copied_rows_total}). */
    final Counter copied;
    /** Staging tables made in the session of {@link #conn}. */
    private final java.util.Set<String> stages = new java.util.HashSet<>();
    /** Rows written per source operation: snapshot, insert, update, delete (spec §5.8 "Pemantauan"). */
    private final Map<ArusRecord.Op, Counter> rows = new java.util.EnumMap<>(ArusRecord.Op.class);
    private final Map<String, Counter> rejected = new HashMap<>();
    /** Tries again in the committer, by reason ({@code arus_sink_retries_total}). */
    private final Map<String, Counter> retried = new HashMap<>();
    /** Replication lag of the last transaction: commit time minus the source commit time of its oldest change. */
    private volatile long lagMs = -1;
    private final Counter skipped;
    private Connection conn;
    private long nextPurge, nextSpillPurge;
    /** null: nothing is spilled ({@code max_buffered_rows: 0}). */
    private final Spill spill;
    private final Changes.Serializer serializer;

    JdbcCommitter(Map<String, Object> connection, List<TablePlan> plans, int batchSize, RecordDecryptor decryptor,
                  CommitMarks marks, String sessionSetup, MetricGroup metrics) {
        this(connection, plans, batchSize, decryptor, marks, sessionSetup, metrics, null, null);
    }

    JdbcCommitter(Map<String, Object> connection, List<TablePlan> plans, int batchSize, RecordDecryptor decryptor,
                  CommitMarks marks, String sessionSetup, MetricGroup metrics, Spill spill, Changes.Serializer serializer) {
        this.spill = spill;
        this.serializer = serializer;
        this.connection = connection;
        this.marks = marks;
        this.sessionSetup = sessionSetup;
        this.decryptor = decryptor;
        for (TablePlan p : plans) this.plans.put(p.source(), p);
        this.batchSize = batchSize;
        this.metrics = metrics;
        this.upserts = metrics.counter("arus_sink_upserts_total");
        this.deletes = metrics.counter("arus_sink_deletes_total");
        this.transactions = metrics.counter("arus_sink_transactions_total");
        this.copied = metrics.counter("arus_sink_copied_rows_total");
        this.skipped = metrics.counter("arus_sink_committables_skipped_total");
        for (ArusRecord.Op op : ArusRecord.Op.values())
            rows.put(op, metrics.addGroup("op", opName(op)).counter("arus_sink_rows_total"));
        metrics.gauge("arus_replication_lag_ms", (Gauge<Long>) () -> lagMs);
    }

    static String opName(ArusRecord.Op op) {
        return switch (op) {
            case NONE -> "none";
            case READ -> "snapshot";
            case CREATE -> "insert";
            case UPDATE -> "update";
            case DELETE -> "delete";
            case TRUNCATE -> "truncate";
        };
    }

    @Override
    public void commit(Collection<CommitRequest<Changes>> requests) throws IOException, InterruptedException {
        for (CommitRequest<Changes> r : requests) {
            applyRetrying(r.getCommittable());
        }
    }

    /** Tries after a transient failure, before the job is failed over: waits 1, 2, 4, 8, 16 s (31 s in all). */
    static final int TRANSIENT_RETRIES = 5;
    /**
     * Tries after the target refused data, before the pipeline stops with REJECTED: waits 1, 2, 4, 8, 16 s, as long as
     * the committer of another sink subtask may spend on its own transient retries before it commits what this one
     * waits for (a UNIQUE value it frees, a parent row).
     */
    static final int DATA_RETRIES = 5;
    /** First wait in millis; tests make it shorter. */
    long retryBackoffMs = 1000;

    /**
     * {@link #apply} until it passes, retrying in this task what a moment can fix; each try is a new transaction, and
     * a try after a commit whose outcome is unknown finds what the commit did (see {@link #apply}).
     * <ul>
     * <li>transient (connection, lock, deadlock, failover): {@value #TRANSIENT_RETRIES} more tries, then the job fails
     *     over and Flink restarts it (its restarts start over once it runs long enough without failing);
     * <li>data refused by the target: {@value #DATA_RETRIES} more tries (a UNIQUE value or a parent row that another
     *     sink subtask commits may pass on a later try), then {@link PipelineStop.Status#REJECTED}: a restart would fail the same
     *     way. The changes stay in the checkpoint for a restore once the target is fixed;
     * <li>anything else: the job fails over at once, as before.
     * </ul>
     * The task thread waits meanwhile, so no later checkpoint completes before the committable is written.
     */
    void applyRetrying(Changes changes) throws IOException, InterruptedException {
        retrying(() -> apply(changes), retryBackoffMs, (f, wait, attempt, allowed) -> {
            retried.computeIfAbsent(f.reason, x -> metrics.addGroup("reason", x).counter("arus_sink_retries_total")).inc();
            LOG.warn("{}; trying again in {} ms ({} of {})", f.getMessage(), wait, attempt, allowed);
        }, f -> rejected.computeIfAbsent(f.reason, x -> metrics.addGroup("reason", x).counter("arus_sink_rejected_total")).inc());
    }

    interface Write { void run() throws IOException; }

    interface OnRetry { void retrying(WriteFailed f, long waitMs, int attempt, int allowed); }

    static void retrying(Write write, long backoffMs, OnRetry onRetry) throws IOException, InterruptedException {
        retrying(write, backoffMs, onRetry, f -> {});
    }

    /** {@code onGiveUp}: the failure that ends the tries ({@code arus_sink_rejected_total}); a retried one is not counted. */
    static void retrying(Write write, long backoffMs, OnRetry onRetry, java.util.function.Consumer<WriteFailed> onGiveUp)
            throws IOException, InterruptedException {
        for (int attempt = 0; ; attempt++) {
            try {
                write.run();
                return;
            } catch (WriteFailed f) {
                int allowed = switch (f.kind) {
                    case TRANSIENT -> TRANSIENT_RETRIES;
                    case DATA -> DATA_RETRIES;
                    case OTHER -> 0;
                };
                if (attempt >= allowed) {
                    onGiveUp.accept(f);
                    if (f.kind == SqlErrors.Kind.DATA) throw new PipelineStop(PipelineStop.Status.REJECTED, null, f.getMessage()
                            + (attempt > 0 ? " (" + (attempt + 1) + " tries)" : ""));
                    throw f;
                }
                long wait = backoffMs << attempt;
                onRetry.retrying(f, wait, attempt + 1, allowed);
                Thread.sleep(wait);
            }
        }
    }

    /** A failed {@link #apply}, with what trying again may do. The message names no values. */
    static final class WriteFailed extends IOException {
        private static final long serialVersionUID = 1L;
        final SqlErrors.Kind kind;
        final String reason;

        WriteFailed(String message, SqlErrors.Kind kind, String reason) {
            super(message);
            this.kind = kind;
            this.reason = reason;
        }
    }

    /**
     * Under {@code upsert} one row has one change in each part of a committable (each spilled batch, then the
     * records), so statements are batched per statement text in any order within a part, and every batch runs at the
     * end of a part. Under {@code ordered} they run in the committable's order: consecutive changes with the same
     * statement form a batch, and a batch runs before a change with another statement is added.
     *
     * Spilled batches are deleted in the same transaction. A committable whose batches are all gone was therefore
     * applied before a restore and is skipped; one with some of them gone, or a batch short of rows, fails.
     */
    void apply(Changes changes) throws IOException {
        if (changes.size() == 0) return;
        boolean ordered = changes.id() != null;
        // a committable of write_mode ordered restored by a sink now in upsert: applied in order, without the marks
        boolean marked = ordered && marks != null;
        try {
            Connection c = connection();
            Part part = new Part(c, ordered);
            try {
                if (marked && applied(c, changes.id()) || spilledAlreadyApplied(c, changes)) {
                    c.rollback();
                    skipped.inc();
                    LOG.info("committable {} ({} changes) was applied before the restore; skipped",
                            changes.id() == null ? "" : changes.id(), changes.size());
                    return;
                }
                decryptor.open();
                for (Spill.Batch b : changes.spilled()) {
                    int read = 0;
                    try (PreparedStatement ps = c.prepareStatement(spill.select())) {
                        while (read < b.rows()) {
                            ps.setString(1, b.id());
                            ps.setInt(2, read);
                            ps.setInt(3, SPILL_PAGE);
                            int page = 0;
                            try (ResultSet rs = ps.executeQuery()) {
                                while (rs.next()) {
                                    if (rs.getInt(1) != read) throw new IOException("spilled batch " + b.id() + " misses change " + read);
                                    part.add(serializer.read(rs.getBytes(2), changes.written()));
                                    read++;
                                    page++;
                                }
                            }
                            if (page == 0) throw new IOException("spilled batch " + b.id() + " holds " + read + " of " + b.rows() + " changes");
                        }
                    }
                    part.end();
                    try (PreparedStatement ps = c.prepareStatement(spill.delete())) {
                        ps.setString(1, b.id());
                        ps.executeUpdate();
                    }
                }
                for (ArusRecord wire : changes.records()) part.add(wire);
                part.end();
                if (marked) mark(c, changes.id());
                if (spill != null) purgeSpill(c);
                c.commit();
                transactions.inc();
                if (part.oldestChange != Long.MAX_VALUE) lagMs = Math.max(0, System.currentTimeMillis() - part.oldestChange);
            } finally {
                part.close();
            }
        } catch (Exception e) {
            rollbackQuietly();
            java.sql.SQLException root = SqlErrors.root(e);
            String reason = SqlErrors.reason(root);
            // Retried by applyRetrying; else the job fails over, and the committable is restored with the checkpoint
            // and committed again (spec §5.5).
            // Not chained to e: database messages quote row values, which may be decrypted fields (spec §5.10).
            IOException io = new WriteFailed("writing " + changes.size() + " changes failed: " + SqlErrors.describe(e),
                    SqlErrors.kind(root), reason);
            io.setStackTrace(e.getStackTrace());
            throw io;
        }
    }

    static final int SPILL_PAGE = 1000;
    /** {@code bulk_write: copy}: fewer upserts than this go row by row; a COPY, an INSERT and a TRUNCATE cost more. */
    static final int COPY_MIN = 200;
    /** Upserts of a table that go in one COPY at most: they wait decrypted in memory. */
    static final int COPY_ROWS = 5000;

    /** True when every spilled batch of the committable is gone: a commit before the restore applied and deleted them. */
    private boolean spilledAlreadyApplied(Connection c, Changes changes) throws SQLException, IOException {
        if (changes.spilled().isEmpty()) return false;
        if (spill == null) throw new IOException("a committable names spilled batches, and the sink has no spill table "
                + "(max_buffered_rows is 0)");
        int gone = 0;
        try (PreparedStatement ps = c.prepareStatement(spill.count())) {
            for (Spill.Batch b : changes.spilled()) {
                ps.setString(1, b.id());
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    long n = rs.getLong(1);
                    if (n == 0) gone++;
                    else if (n != b.rows()) throw new IOException("spilled batch " + b.id() + " holds " + n + " of " + b.rows() + " changes");
                }
            }
        }
        if (gone == 0) return false;
        if (gone == changes.spilled().size()) return true;
        throw new IOException(gone + " of the " + changes.spilled().size() + " spilled batches of a committable are gone "
                + "(purged after " + Spill.RETENTION_DAYS + " days, or deleted by hand)");
    }

    private void purgeSpill(Connection c) throws SQLException {
        long now = System.currentTimeMillis();
        if (now < nextSpillPurge) return;
        try (PreparedStatement ps = c.prepareStatement(spill.purge())) {
            ps.setLong(1, now - java.util.concurrent.TimeUnit.DAYS.toMillis(Spill.RETENTION_DAYS));
            int n = ps.executeUpdate();
            if (n > 0) LOG.info("purged {} spilled changes older than {} days: their checkpoints never completed", n, Spill.RETENTION_DAYS);
        }
        nextSpillPurge = now + java.util.concurrent.TimeUnit.HOURS.toMillis(1);
    }

    /** The statements of one transaction, fed one change at a time. */
    private final class Part implements AutoCloseable {
        final Connection c;
        final boolean ordered;
        final Map<String, PreparedStatement> stmts = new HashMap<>();
        /** Upserts waiting for COPY, per source table ({@code bulk_write: copy}). */
        final Map<String, Staged> staged = new HashMap<>();
        /** Under {@code ordered}: the statement or staging of the pending batch. */
        Object last;
        int n;
        long oldestChange = Long.MAX_VALUE;

        Part(Connection c, boolean ordered) {
            this.c = c;
            this.ordered = ordered;
        }

        void add(ArusRecord wire) throws IOException, SQLException {
            // decrypt fields listed in decrypt only now, right before the write (spec §5.10)
            ArusRecord r = decryptor.decrypt(wire);
            TablePlan p = plans.get(r.table());
            if (p == null) throw new IOException("no target for table " + r.table());
            // rows written, per source operation; a delete under on_delete: ignore writes nothing
            if (r.op() != ArusRecord.Op.DELETE || p.deleteSql() != null || p.softDeleteSql() != null) rows.get(r.op()).inc();
            // snapshot rows carry the time they were read, not a commit time: no replication lag
            if (!r.snapshot() && r.committedAt() != ArusRecord.NO_TIME) oldestChange = Math.min(oldestChange, r.committedAt());
            if (r.op() == ArusRecord.Op.TRUNCATE) {
                // every change before it runs first, then the truncate, then the rest
                if (p.truncateSql() == null) return;
                for (PreparedStatement ps : stmts.values()) ps.executeBatch();
                for (Staged st : staged.values()) st.write();
                try (PreparedStatement ps = c.prepareStatement(p.truncateSql())) {
                    if (p.softDeleteSql() != null) ps.setObject(1, OffsetDateTime.ofInstant(r.committedAt() == ArusRecord.NO_TIME
                            ? Instant.now() : Instant.ofEpochMilli(r.committedAt()), ZoneOffset.UTC));
                    ps.executeUpdate();
                }
                last = null;
                return;
            }
            if (r.op() == ArusRecord.Op.DELETE) {
                if (p.deleteSql() != null) {
                    PreparedStatement ps = stmts.computeIfAbsent(p.deleteSql(), s -> prepare(c, s));
                    last = runBefore(ordered, last, ps);
                    bindKey(ps, p, r, 1);
                    ps.addBatch();
                    deletes.inc();
                } else if (p.softDeleteSql() != null) {
                    PreparedStatement ps = stmts.computeIfAbsent(p.softDeleteSql(), s -> prepare(c, s));
                    last = runBefore(ordered, last, ps);
                    Instant at = r.committedAt() == ArusRecord.NO_TIME ? Instant.now() : Instant.ofEpochMilli(r.committedAt());
                    ps.setObject(1, OffsetDateTime.ofInstant(at, ZoneOffset.UTC));
                    bindKey(ps, p, r, 2);
                    ps.addBatch();
                    deletes.inc();
                }
            } else if (p.copy() != null) {
                Staged st = staged.computeIfAbsent(p.source(), x -> new Staged(p));
                last = runBefore(ordered, last, st);
                st.rows.add(r);
                upserts.inc();
                if (st.rows.size() >= COPY_ROWS) st.write();
            } else {
                PreparedStatement ps = stmts.computeIfAbsent(p.upsertSql(), s -> prepare(c, s));
                last = runBefore(ordered, last, ps);
                bindRow(ps, p, r);
                ps.addBatch();
                upserts.inc();
            }
            if (++n % batchSize == 0) run();
        }

        /** Every batch_size changes: the statement batches run; staged upserts wait for COPY_ROWS or the end. */
        private void run() throws SQLException {
            if (ordered) { if (last instanceof PreparedStatement ps) ps.executeBatch(); }
            else for (PreparedStatement ps : stmts.values()) ps.executeBatch();
        }

        /** The end of a spilled batch or of the records: what is batched or staged runs. */
        void end() throws SQLException {
            if (ordered) { if (last != null) flush(last); }
            else {
                for (PreparedStatement ps : stmts.values()) ps.executeBatch();
                for (Staged st : staged.values()) st.write();
            }
        }

        /** Upserts of one table, written with COPY through its staging table, or row by row when they are few. */
        final class Staged {
            final TablePlan p;
            final List<ArusRecord> rows = new java.util.ArrayList<>();

            Staged(TablePlan p) { this.p = p; }

            void write() throws SQLException {
                if (rows.isEmpty()) return;
                if (rows.size() < COPY_MIN) {
                    PreparedStatement ps = stmts.computeIfAbsent(p.upsertSql(), s -> prepare(c, s));
                    for (ArusRecord r : rows) {
                        bindRow(ps, p, r);
                        ps.addBatch();
                    }
                    ps.executeBatch();
                } else {
                    copy(c, p, rows);
                    copied.inc(rows.size());
                }
                rows.clear();
            }
        }

        @Override
        public void close() throws SQLException {
            for (PreparedStatement ps : stmts.values()) ps.close();
        }
    }

    /** Under {@code ordered}: runs the pending batch of the previous statement when the next change uses another one. */
    private static Object runBefore(boolean ordered, Object last, Object next) throws SQLException {
        if (ordered && last != null && last != next) flush(last);
        return next;
    }

    private static void flush(Object pending) throws SQLException {
        if (pending instanceof PreparedStatement ps) ps.executeBatch();
        else ((Part.Staged) pending).write();
    }

    private static void bindRow(PreparedStatement ps, TablePlan p, ArusRecord r) throws SQLException {
        Object[] v = r.values();
        for (int i = 0; i < v.length; i++) bind(ps, i + 1, p.types()[i], v[i]);
    }

    /** COPY into the staging table of {@code p}, then into the target, and the staging table is emptied. */
    private void copy(Connection c, TablePlan p, List<ArusRecord> rows) throws SQLException {
        PgCopy.Plan cp = p.copy();
        try (var st = c.createStatement()) {
            if (stages.add(cp.stage())) st.execute(cp.create());
        }
        org.postgresql.copy.CopyIn in = c.unwrap(org.postgresql.PGConnection.class).getCopyAPI().copyIn(cp.copy());
        try {
            StringBuilder b = new StringBuilder(1 << 16);
            long seq = 0;
            for (ArusRecord r : rows) {
                PgCopy.row(b, p.types(), r.values(), seq++);
                if (b.length() >= 1 << 20) send(in, b);
            }
            send(in, b);
            in.endCopy();
        } finally {
            if (in.isActive()) in.cancelCopy();
        }
        try (var st = c.createStatement()) {
            st.executeUpdate(cp.insert());
            st.execute(cp.clear());
        }
    }

    private static void send(org.postgresql.copy.CopyIn in, StringBuilder b) throws SQLException {
        byte[] bytes = b.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        in.writeToCopy(bytes, 0, bytes.length);
        b.setLength(0);
    }

    private boolean applied(Connection c, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(marks.select())) {
            ps.setString(1, id);
            try (var rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private void mark(Connection c, String id) throws SQLException {
        long now = System.currentTimeMillis();
        try (PreparedStatement ps = c.prepareStatement(marks.insert())) {
            ps.setString(1, id);
            ps.setLong(2, now);
            ps.executeUpdate();
        }
        if (now >= nextPurge) {
            try (PreparedStatement ps = c.prepareStatement(marks.purge())) {
                ps.setLong(1, now - java.util.concurrent.TimeUnit.DAYS.toMillis(CommitMarks.RETENTION_DAYS));
                ps.executeUpdate();
            }
            nextPurge = now + java.util.concurrent.TimeUnit.HOURS.toMillis(1);
        }
    }

    private PreparedStatement prepare(Connection c, String sql) {
        try {
            return c.prepareStatement(sql);
        } catch (SQLException e) {
            // chained so that SqlErrors finds the SQLState; apply does not pass the chain on
            throw new IllegalStateException(SqlErrors.describe(e), e);
        }
    }

    private static void bindKey(PreparedStatement ps, TablePlan p, ArusRecord r, int first) throws SQLException {
        int k = first;
        for (int i : p.key()) bind(ps, k++, p.types()[i], r.value(i));
    }

    static void bind(PreparedStatement ps, int i, LogicalType t, Object v) throws SQLException {
        if (v == null) {
            ps.setNull(i, sqlType(t));
            return;
        }
        switch (t.kind()) {
            case BOOLEAN -> ps.setBoolean(i, (Boolean) v);
            case INT -> ps.setInt(i, (Integer) v);
            case BIGINT -> ps.setLong(i, (Long) v);
            case FLOAT -> ps.setFloat(i, (Float) v);
            case DOUBLE -> ps.setDouble(i, (Double) v);
            case DECIMAL -> ps.setBigDecimal(i, (BigDecimal) v);
            case STRING, JSON -> ps.setString(i, (String) v);
            case BYTES -> ps.setBytes(i, (byte[]) v);
            case DATE -> ps.setObject(i, (LocalDate) v);
            case TIME -> ps.setObject(i, (LocalTime) v);
            case TIMESTAMP -> ps.setObject(i, (LocalDateTime) v);
            case TIMESTAMP_LTZ -> ps.setObject(i, OffsetDateTime.ofInstant((Instant) v, ZoneOffset.UTC));
        }
    }

    private static int sqlType(LogicalType t) {
        return switch (t.kind()) {
            case BOOLEAN -> Types.BOOLEAN;
            case INT -> Types.INTEGER;
            case BIGINT -> Types.BIGINT;
            case FLOAT -> Types.REAL;
            case DOUBLE -> Types.DOUBLE;
            case DECIMAL -> Types.DECIMAL;
            case STRING, JSON -> Types.VARCHAR;
            case BYTES -> Types.BINARY;
            case DATE -> Types.DATE;
            case TIME -> Types.TIME;
            case TIMESTAMP -> Types.TIMESTAMP;
            case TIMESTAMP_LTZ -> Types.TIMESTAMP_WITH_TIMEZONE;
        };
    }

    private Connection connection() throws SQLException {
        if (conn == null || conn.isClosed()) {
            Secrets secrets = Secrets.system();
            conn = Dialect.connect(secrets.resolve("sink.url", (String) connection.get("url")),
                    secrets.resolve("sink.username", (String) connection.get("username")),
                    secrets.resolve("sink.password", (String) connection.get("password")));
            if (sessionSetup != null) try (var st = conn.createStatement()) {
                st.execute(sessionSetup);
            }
            conn.setAutoCommit(false);
            stages.clear();
        }
        return conn;
    }

    private void rollbackQuietly() {
        try {
            if (conn != null && !conn.isClosed()) conn.rollback();
        } catch (SQLException ignored) {
            // the connection is broken; the next flush opens a new one
        }
        try {
            if (conn != null) conn.close();
        } catch (SQLException ignored) {
        }
        conn = null;
    }

    @Override
    public void close() throws Exception {
        if (conn != null) conn.close();
    }
}
