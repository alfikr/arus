package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.Secrets;
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Writes a full buffer of {@link JdbcWriter} to the {@link Spill} table as one batch, committed before it returns. */
interface SpillWriter extends AutoCloseable {

    Spill.Batch spill(List<ArusRecord> changes) throws IOException;

    @Override default void close() {}

    /** Over JDBC, on a connection of its own, opened at the first spill. */
    final class Jdbc implements SpillWriter {
        private final Map<String, Object> connection;
        private final Spill spill;
        private final int batchSize;
        private final Changes.Serializer serializer;
        private Connection conn;

        Jdbc(Map<String, Object> connection, Spill spill, int batchSize, Changes.Serializer serializer) {
            this.connection = connection;
            this.spill = spill;
            this.batchSize = batchSize;
            this.serializer = serializer;
        }

        @Override
        public Spill.Batch spill(List<ArusRecord> changes) throws IOException {
            String id = UUID.randomUUID().toString();
            long now = System.currentTimeMillis();
            try {
                Connection c = connection();
                try (PreparedStatement ps = c.prepareStatement(spill.insert())) {
                    int seq = 0;
                    for (ArusRecord r : changes) {
                        ps.setString(1, id);
                        ps.setInt(2, seq++);
                        ps.setLong(3, now);
                        ps.setBytes(4, serializer.write(r));
                        ps.addBatch();
                        if (seq % batchSize == 0) ps.executeBatch();
                    }
                    ps.executeBatch();
                }
                c.commit();
                return new Spill.Batch(id, changes.size());
            } catch (SQLException e) {
                closeQuietly();
                // not chained: database messages may quote values (spec §5.10); the rows here are still protected,
                // but the message is the same either way
                IOException io = new IOException("spilling " + changes.size() + " changes to " + spill.table() + " failed: "
                        + SqlErrors.describe(e));
                io.setStackTrace(e.getStackTrace());
                throw io;
            }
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

        private void closeQuietly() {
            try {
                if (conn != null) {
                    conn.rollback();
                    conn.close();
                }
            } catch (SQLException ignored) {
                // broken; the next spill opens a new one
            }
            conn = null;
        }

        @Override
        public void close() {
            try {
                if (conn != null) conn.close();
            } catch (SQLException ignored) {
            }
        }
    }
}
