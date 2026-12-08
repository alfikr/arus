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
    private final Map<String, Object> connection;
    private final Map<String, TablePlan> plans = new HashMap<>();
    private final int batchSize;
    private final RecordDecryptor decryptor;
    private final Counter upserts, deletes, transactions;
    private Connection conn;

    JdbcCommitter(Map<String, Object> connection, List<TablePlan> plans, int batchSize, RecordDecryptor decryptor,
                  MetricGroup metrics) {
        this.connection = connection;
        this.decryptor = decryptor;
        for (TablePlan p : plans) this.plans.put(p.source(), p);
        this.batchSize = batchSize;
        this.upserts = metrics.counter("arus_sink_upserts_total");
        this.deletes = metrics.counter("arus_sink_deletes_total");
        this.transactions = metrics.counter("arus_sink_transactions_total");
    }

    @Override
    public void commit(Collection<CommitRequest<Changes>> requests) throws IOException {
        for (CommitRequest<Changes> r : requests) {
            apply(r.getCommittable().records());
        }
    }

    private void apply(List<ArusRecord> records) throws IOException {
        if (records.isEmpty()) return;
        try {
            Connection c = connection();
            Map<String, PreparedStatement> stmts = new HashMap<>();
            try {
                int n = 0;
                decryptor.open();
                for (ArusRecord wire : records) {
                    // decrypt fields listed in decrypt only now, right before the write (spec §5.10)
                    ArusRecord r = decryptor.decrypt(wire);
                    TablePlan p = plans.get(r.table());
                    if (p == null) throw new IOException("no target for table " + r.table());
                    if (r.op() == ArusRecord.Op.DELETE) {
                        if (p.deleteSql() != null) {
                            PreparedStatement ps = stmts.computeIfAbsent(p.deleteSql(), s -> prepare(c, s));
                            bindKey(ps, p, r, 1);
                            ps.addBatch();
                            deletes.inc();
                        } else if (p.softDeleteSql() != null) {
                            PreparedStatement ps = stmts.computeIfAbsent(p.softDeleteSql(), s -> prepare(c, s));
                            Instant at = r.committedAt() == ArusRecord.NO_TIME ? Instant.now() : Instant.ofEpochMilli(r.committedAt());
                            ps.setObject(1, OffsetDateTime.ofInstant(at, ZoneOffset.UTC));
                            bindKey(ps, p, r, 2);
                            ps.addBatch();
                            deletes.inc();
                        }
                    } else {
                        PreparedStatement ps = stmts.computeIfAbsent(p.upsertSql(), s -> prepare(c, s));
                        Object[] v = r.values();
                        for (int i = 0; i < v.length; i++) bind(ps, i + 1, p.types()[i], v[i]);
                        ps.addBatch();
                        upserts.inc();
                    }
                    // one row has one change in a committable, so the order of statements across rows is free
                    if (++n % batchSize == 0) for (PreparedStatement ps : stmts.values()) ps.executeBatch();
                }
                for (PreparedStatement ps : stmts.values()) ps.executeBatch();
                c.commit();
                transactions.inc();
            } finally {
                for (PreparedStatement ps : stmts.values()) ps.close();
            }
        } catch (Exception e) {
            rollbackQuietly();
            // The job fails over; the committable is restored with the checkpoint and committed again (spec §5.5).
            throw new IOException("writing " + records.size() + " changes failed: " + rootMessage(e), e);
        }
    }

    private PreparedStatement prepare(Connection c, String sql) {
        try {
            return c.prepareStatement(sql);
        } catch (SQLException e) {
            throw new IllegalStateException(e.getMessage(), e);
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

    private static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) {
            if (t instanceof SQLException s && s.getNextException() != null) return s.getNextException().getMessage();
            t = t.getCause();
        }
        if (t instanceof SQLException s && s.getNextException() != null) return s.getNextException().getMessage();
        return t.getMessage();
    }

    @Override
    public void close() throws Exception {
        if (conn != null) conn.close();
    }
}
