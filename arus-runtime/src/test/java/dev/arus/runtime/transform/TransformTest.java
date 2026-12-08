package dev.arus.runtime.transform;

import static org.junit.jupiter.api.Assertions.*;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.ArusRecord.Op;
import dev.arus.spi.ArusRecordTypeInfo;
import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.Problem;
import dev.arus.spi.Protection;
import dev.arus.spi.Schema;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

class TransformTest {
    static final LogicalType STR = LogicalType.of(Kind.STRING), INT = LogicalType.of(Kind.INT);
    static final Schema IN = new Schema(List.of(
            new Schema.Table("orders", List.of(
                    new Schema.Field("id", INT, false),
                    new Schema.Field("status", STR, true),
                    new Schema.Field("amount", LogicalType.decimal(12, 2), true),
                    new Schema.Field("qty", INT, true),
                    new Schema.Field("email", LogicalType.of(Kind.BYTES), true, new Protection(Protection.Mode.RANDOMIZED, STR))),
                    List.of("id")),
            new Schema.Table("logs", List.of(new Schema.Field("id", INT, false), new Schema.Field("msg", STR, true)), List.of("id"))));

    static Map<String, Object> node(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }

    static TransformNode ok(Map<String, Object> raw) {
        TransformNode.Result r = TransformNode.plan("nodes." + raw.get("id"), IN, raw);
        assertNotNull(r.node(), () -> r.problems().toString());
        return r.node();
    }

    static String errors(Map<String, Object> raw) {
        TransformNode.Result r = TransformNode.plan("nodes." + raw.get("id"), IN, raw);
        List<Problem> p = new ArrayList<>(r.problems());
        p.addAll(TransformNode.unknownCasts("nodes." + raw.get("id"), IN, raw));
        assertTrue(p.stream().anyMatch(x -> x.severity() == Problem.Severity.ERROR), "expected an error for " + raw);
        return p.toString();
    }

    @Test
    void mapTypesAndShapesTheTable() {
        TransformNode n = ok(node("id", "shape", "type", "map", "tables", List.of("orders"),
                "set", node("total", "amount * qty", "status", "UPPER(status)"), "drop", List.of("qty")));
        Schema.Table o = n.output().table("orders");
        assertEquals(List.of("id", "status", "amount", "email", "total"), o.fields().stream().map(Schema.Field::name).toList());
        assertEquals(LogicalType.decimal(23, 2), o.field("total").type());
        assertTrue(o.field("email").isProtected(), "protected field passes on with its mark");
        assertEquals(IN.table("logs"), n.output().table("logs"));
    }

    @Test
    void planRefusesWhatWouldBreakKeysOrProtection() {
        assertTrue(errors(node("id", "m", "type", "map", "tables", List.of("orders"), "drop", List.of("id"))).contains("primary key"));
        assertTrue(errors(node("id", "m", "type", "map", "tables", List.of("orders"), "set", node("id", "id + 1"))).contains("primary key"));
        assertTrue(errors(node("id", "m", "type", "map", "tables", List.of("orders"), "set", node("e2", "email"))).contains("bound to the column name"));
        assertTrue(errors(node("id", "m", "type", "map", "tables", List.of("orders"), "set", node("e", "UPPER(email)"))).contains("protected field email"));
        assertTrue(errors(node("id", "m", "type", "map", "set", node("t", "amount * 2"))).contains("limit the node with tables:"));
        assertTrue(errors(node("id", "f", "type", "filter", "tables", List.of("nope"), "where", "TRUE")).contains("unknown table nope"));
        assertTrue(errors(node("id", "f", "type", "filter", "where", "id + 1")).contains("BOOLEAN"));
        assertTrue(errors(node("id", "c", "type", "schema_cast", "casts", node("email", "STRING"))).contains("cannot be cast"));
        assertTrue(errors(node("id", "c", "type", "schema_cast", "casts", node("amount", "DECIMAL(5,1)); DROP"))).contains("not a type"));
        assertTrue(errors(node("id", "c", "type", "schema_cast", "casts", node("nope", "INT"))).contains("unknown field nope"));
        assertTrue(errors(node("id", "x", "type", "map", "parallelism", 4, "drop", List.of("msg"))).contains("source's parallelism"));
        assertTrue(errors(node("id", "x", "type", "join")).contains("unknown node type"));
    }

    @Test
    void schemaCastFollowsFlink() {
        TransformNode n = ok(node("id", "fit", "type", "schema_cast", "casts", node("amount", "DECIMAL(5, 1)")));
        assertEquals(LogicalType.decimal(5, 1), n.output().table("orders").field("amount").type());
        List<ArusRecord> out = run(n, rec(Op.CREATE, 1, "a", "12.35", 1), rec(Op.CREATE, 2, "a", "123456.00", 1));
        assertEquals(new BigDecimal("12.4"), out.get(0).value(2), "HALF_UP");
        assertNull(out.get(1).value(2), "does not fit DECIMAL(5, 1) → NULL");
    }

    @Test
    void filterKeepsTheChangeLogMeaning() {
        TransformNode n = ok(node("id", "active", "type", "filter", "tables", List.of("orders"), "where", "status <> 'gone'"));
        List<ArusRecord> out = run(n,
                rec(Op.READ, 1, "ok", "1", 1),
                rec(Op.CREATE, 2, "gone", "1", 1),          // dropped
                rec(Op.UPDATE, 3, "gone", "1", 1),          // leaves the result → DELETE
                rec(Op.DELETE, 4, "gone", "1", 1),          // passes without evaluation
                rec(Op.CREATE, 5, null, "1", 1),            // NULL is not TRUE → dropped
                new ArusRecord("logs", Op.CREATE, new Object[] {9, "gone"}, null, "9", ArusRecord.NO_TIME, null, ArusRecord.NO_TIME, false));
        assertEquals(List.of("1r", "3d", "4d", "9c"), out.stream().map(r -> r.recordId() + r.op().code).toList());
    }

    @Test
    void mapErrorsBecomeNull() {
        TransformNode n = ok(node("id", "m", "type", "map", "tables", List.of("orders"), "set", node("unit", "amount / qty")));
        List<ArusRecord> out = run(n, rec(Op.CREATE, 1, "a", "10.00", 4), rec(Op.CREATE, 2, "a", "10.00", 0));
        int unit = n.output().table("orders").indexOf("unit");
        assertEquals(0, new BigDecimal("2.5").compareTo((BigDecimal) out.get(0).value(unit)));
        assertNull(out.get(1).value(unit), "division by zero → NULL, counted");
        assertEquals("1", out.get(0).recordId());
    }

    static ArusRecord rec(Op op, int id, String status, String amount, int qty) {
        Object[] v = {id, status, new BigDecimal(amount), qty, new byte[] {1}};
        return new ArusRecord("orders", op, v, op == Op.UPDATE ? v.clone() : null, String.valueOf(id),
                ArusRecord.NO_TIME, null, ArusRecord.NO_TIME, false);
    }

    static List<ArusRecord> run(TransformNode n, ArusRecord... in) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<ArusRecord> s = env.fromData(new ArusRecordTypeInfo(IN), in);
        List<ArusRecord> out = new ArrayList<>();
        try (CloseableIterator<ArusRecord> it = s.flatMap(new TransformFunction(n), new ArusRecordTypeInfo(n.output())).executeAndCollect()) {
            it.forEachRemaining(out::add);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return out;
    }
}
