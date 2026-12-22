package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.LogicalType;
import dev.arus.spi.RecordDecryptor;
import dev.arus.spi.Secrets;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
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
    /** Rows written per source operation: snapshot, insert, update, delete (spec §5.8 "Pemantauan"). */
    private final Map<ArusRecord.Op, Counter> rows = new java.util.EnumMap<>(ArusRecord.Op.class);
    private final Map<String, Counter> rejected = new HashMap<>();
    /** Replication lag of the last transaction: commit time minus the source commit time of its oldest change. */
    private volatile long lagMs = -1;
    private final Counter skipped;
    private Connection conn;
    private long nextPurge;

    JdbcCommitter(Map<String, Object> connection, List<TablePlan> plans, int batchSize, RecordDecryptor decryptor,
                  CommitMarks marks, String sessionSetup, MetricGroup metrics) {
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
    public void commit(Collection<CommitRequest<Changes>> requests) throws IOException {
        for (CommitRequest<Changes> r : requests) {
            apply(r.getCommittable());
        }
    }

    /**
     * Under {@code upsert} one row has one change in a committable, so statements are batched per statement text in
     * any order. Under {@code ordered} they run in the committable's order: consecutive changes with the same
     * statement form a batch, and a batch runs before a change with another statement is added.
     */
    void apply(Changes changes) throws IOException {
        List<ArusRecord> records = changes.records();
        if (records.isEmpty()) return;
        boolean ordered = changes.id() != null;
        // a committable of write_mode ordered restored by a sink now in upsert: applied in order, without the marks
        boolean marked = ordered && marks != null;
        try {
            Connection c = connection();
            Map<String, PreparedStatement> stmts = new HashMap<>();
            try {
                if (marked && applied(c, changes.id())) {
                    c.rollback();
                    skipped.inc();
                    LOG.info("committable {} ({} changes) was applied before the restore; skipped", changes.id(), records.size());
                    return;
                }
                PreparedStatement last = null;
                int n = 0;
                long oldestChange = Long.MAX_VALUE;
                decryptor.open();
                for (ArusRecord wire : records) {
                    // decrypt fields listed in decrypt only now, right before the write (spec §5.10)
                    ArusRecord r = decryptor.decrypt(wire);
                    TablePlan p = plans.get(r.table());
                    if (p == null) throw new IOException("no target for table " + r.table());
                    // rows written, per source operation; a delete under on_delete: ignore writes nothing
                    if (r.op() != ArusRecord.Op.DELETE || p.deleteSql() != null || p.softDeleteSql() != null) rows.get(r.op()).inc();
                    // snapshot rows carry the time they were read, not a commit time: no replication lag
                    if (!r.snapshot() && r.committedAt() != ArusRecord.NO_TIME) oldestChange = Math.min(oldestChange, r.committedAt());
                    if (r.op() == ArusRecord.Op.TRUNCATE) {
                        // every change before it in the committable runs first, then the truncate, then the rest
                        if (p.truncateSql() == null) continue;
                        for (PreparedStatement ps : stmts.values()) ps.executeBatch();
                        try (PreparedStatement ps = c.prepareStatement(p.truncateSql())) {
                            if (p.softDeleteSql() != null) ps.setObject(1, OffsetDateTime.ofInstant(r.committedAt() == ArusRecord.NO_TIME
                                    ? Instant.now() : Instant.ofEpochMilli(r.committedAt()), ZoneOffset.UTC));
                            ps.executeUpdate();
                        }
                        last = null;
                        continue;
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
                    } else {
                        PreparedStatement ps = stmts.computeIfAbsent(p.upsertSql(), s -> prepare(c, s));
                        last = runBefore(ordered, last, ps);
                        Object[] v = r.values();
                        for (int i = 0; i < v.length; i++) bind(ps, i + 1, p.types()[i], v[i]);
                        ps.addBatch();
                        upserts.inc();
                    }
                    if (++n % batchSize == 0) {
                        if (ordered) { if (last != null) last.executeBatch(); }
                        else for (PreparedStatement ps : stmts.values()) ps.executeBatch();
                    }
                }
                if (ordered) { if (last != null) last.executeBatch(); }
                else for (PreparedStatement ps : stmts.values()) ps.executeBatch();
                if (marked) mark(c, changes.id());
                c.commit();
                transactions.inc();
                if (oldestChange != Long.MAX_VALUE) lagMs = Math.max(0, System.currentTimeMillis() - oldestChange);
            } finally {
                for (PreparedStatement ps : stmts.values()) ps.close();
            }
        } catch (Exception e) {
            rollbackQuietly();
            String reason = SqlErrors.reason(SqlErrors.root(e));
            rejected.computeIfAbsent(reason, x -> metrics.addGroup("reason", x).counter("arus_sink_rejected_total")).inc();
            // The job fails over; the committable is restored with the checkpoint and committed again (spec §5.5).
            // Not chained to e: database messages quote row values, which may be decrypted fields (spec §5.10).
            IOException io = new IOException("writing " + records.size() + " changes failed: " + SqlErrors.describe(e));
            io.setStackTrace(e.getStackTrace());
            throw io;
        }
    }

    /** Under {@code ordered}: runs the pending batch of the previous statement when the next change uses another one. */
    private static PreparedStatement runBefore(boolean ordered, PreparedStatement last, PreparedStatement next) throws SQLException {
        if (ordered && last != null && last != next) last.executeBatch();
        return next;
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
            throw new IllegalStateException(SqlErrors.describe(e));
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
