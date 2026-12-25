package dev.arus.connector.cdc.sqlserver;

import static org.junit.jupiter.api.Assertions.*;

import dev.arus.spi.Config;
import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.Problem;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;

class SqlServerCdcPluginTest {
    static Struct source(String commit, String change, Long serial) {
        org.apache.kafka.connect.data.Schema s = SchemaBuilder.struct()
                .field("commit_lsn", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA)
                .field("change_lsn", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA)
                .field("event_serial_no", org.apache.kafka.connect.data.Schema.OPTIONAL_INT64_SCHEMA).build();
        return new Struct(s).put("commit_lsn", commit).put("change_lsn", change).put("event_serial_no", serial);
    }

    @Test
    void positionsOrderByCommitThenChange() {
        SqlServerCdcPlugin.LsnPositions p = new SqlServerCdcPlugin.LsnPositions();
        String a = p.of(source("0000002b:00000730:001d", "0000002b:00000700:0002", 1L));
        String b = p.of(source("0000002b:00000730:001d", "0000002b:00000710:0002", 2L));
        String c = p.of(source("0000002c:00000010:0001", "0000002b:00000600:0002", 1L));
        assertEquals("0000002B00000730001D" + "0000002B000007000002" + "0000000000000001", a);
        assertTrue(a.compareTo(b) < 0 && b.compareTo(c) < 0);
        assertNull(p.of(source(null, null, null)));
        // the build position is a commit LSN alone: an event of that transaction is not older
        assertTrue(a.compareTo("0000002B00000730001D") > 0);
        assertTrue(a.compareTo("0000002C000000000000") < 0);
    }

    static Config config(Map<String, Object> extra) {
        Map<String, Object> m = new java.util.HashMap<>(Map.of("hostname", "h", "database", "shop", "username", "u",
                "tables", List.of("dbo.orders")));
        m.putAll(extra);
        return new Config("source", m);
    }

    @Test
    void validate() {
        assertEquals(List.of(), new SqlServerCdcPlugin().validate(config(Map.of())));
        List<Problem> p = new SqlServerCdcPlugin().validate(config(Map.of("operations", List.of("snapshot", "truncate"),
                "tables", List.of("orders"), "capture", Map.of("warn_lag_s", 100, "critical_lag_s", 10))));
        String all = p.toString();
        assertTrue(all.contains("truncate: SQL Server refuses TRUNCATE TABLE"), all);
        assertTrue(all.contains("orders must be schema.table"), all);
        assertTrue(all.contains("must not be above critical_lag_s"), all);
        assertTrue(new SqlServerCdcPlugin().validate(config(Map.of("encrypt", false))).toString().contains("not encrypted"));
    }

    @Test
    void catalogTypes() {
        assertEquals(LogicalType.string(20), MsCatalog.map("nvarchar", null, null, null, 20));
        assertEquals(LogicalType.of(Kind.STRING), MsCatalog.map("nvarchar", null, null, null, -1));
        assertEquals(LogicalType.temporal(Kind.TIMESTAMP, 3), MsCatalog.map("datetime", null, null, 3, null));
        assertEquals(LogicalType.temporal(Kind.TIMESTAMP_LTZ, 7), MsCatalog.map("datetimeoffset", null, null, 7, null));
        assertEquals(LogicalType.decimal(19, 4), MsCatalog.map("money", 19, 4, null, null));
        assertNull(MsCatalog.map("xml", null, null, null, null));
        assertNull(MsCatalog.map("geography", null, null, null, null));
        assertEquals("[dbo].[a]]b]", MsCatalog.quoted("dbo.a]b"));
        assertNull(MsCatalog.hex(new byte[10]));
        assertEquals("0000002B00000730001D", MsCatalog.hex(new byte[]{0, 0, 0, 0x2b, 0, 0, 7, 0x30, 0, 0x1d}));
    }
}
