package dev.arus.spi;

import static org.junit.jupiter.api.Assertions.*;

import dev.arus.spi.LogicalType.Kind;
import java.io.IOException;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.Test;

class LogicalTypeTest {
    @Test
    void textLength() {
        LogicalType text = LogicalType.of(Kind.STRING), v20 = LogicalType.string(20), v200 = LogicalType.string(200);
        assertTrue(v20.fitsInto(v200));
        assertTrue(v20.fitsInto(text));
        assertFalse(text.fitsInto(v200), "unbounded text into varchar(200) can lose characters");
        assertFalse(v200.fitsInto(v20));
        assertFalse(LogicalType.of(Kind.JSON).fitsInto(v200));
        assertTrue(LogicalType.of(Kind.JSON).fitsInto(text));
        assertEquals("STRING(20)", v20.toString());
        assertEquals(text, LogicalType.string(-1));
    }

    @Test
    void schemaRoundTripKeepsLengths() throws IOException {
        Schema s = Schema.builder().table("t").field("a", LogicalType.string(20), true)
                .field("b", LogicalType.of(Kind.STRING), true).build();
        DataOutputSerializer out = new DataOutputSerializer(64);
        SchemaIO.write(s, out);
        assertEquals(s, SchemaIO.read(new DataInputDeserializer(out.getCopyOfBuffer())));
    }
}
