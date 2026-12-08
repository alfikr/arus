package dev.arus.runtime.protect;

import dev.arus.spi.LogicalType;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

/**
 * Plaintext bytes of a value of a known logical type, the input to encryption. Text is plain UTF-8, so equal strings
 * give equal bytes; the type is not encoded because the schema keeps it ({@link dev.arus.spi.Protection#plainType}).
 */
final class PlainCodec {
    private PlainCodec() {}

    static byte[] encode(LogicalType t, Object v) {
        if (t.kind() == LogicalType.Kind.STRING || t.kind() == LogicalType.Kind.JSON)
            return ((String) v).getBytes(StandardCharsets.UTF_8);
        if (t.kind() == LogicalType.Kind.BYTES) return (byte[]) v;
        ByteArrayOutputStream bo = new ByteArrayOutputStream(16);
        try (DataOutputStream out = new DataOutputStream(bo)) {
            switch (t.kind()) {
                case BOOLEAN -> out.writeBoolean((Boolean) v);
                case INT -> out.writeInt((Integer) v);
                case BIGINT -> out.writeLong((Long) v);
                case FLOAT -> out.writeFloat((Float) v);
                case DOUBLE -> out.writeDouble((Double) v);
                case DECIMAL -> {
                    BigDecimal d = (BigDecimal) v;
                    out.writeInt(d.scale());
                    out.write(d.unscaledValue().toByteArray());
                }
                case DATE -> out.writeLong(((LocalDate) v).toEpochDay());
                case TIME -> out.writeLong(((LocalTime) v).toNanoOfDay());
                case TIMESTAMP -> {
                    LocalDateTime x = (LocalDateTime) v;
                    out.writeLong(x.toLocalDate().toEpochDay());
                    out.writeLong(x.toLocalTime().toNanoOfDay());
                }
                case TIMESTAMP_LTZ -> {
                    Instant x = (Instant) v;
                    out.writeLong(x.getEpochSecond());
                    out.writeInt(x.getNano());
                }
                default -> throw new IllegalStateException(t.toString());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bo.toByteArray();
    }

    static Object decode(LogicalType t, byte[] b) {
        if (t.kind() == LogicalType.Kind.STRING || t.kind() == LogicalType.Kind.JSON)
            return new String(b, StandardCharsets.UTF_8);
        if (t.kind() == LogicalType.Kind.BYTES) return b;
        try (DataInputStream in = new DataInputStream(new java.io.ByteArrayInputStream(b))) {
            return switch (t.kind()) {
                case BOOLEAN -> in.readBoolean();
                case INT -> in.readInt();
                case BIGINT -> in.readLong();
                case FLOAT -> in.readFloat();
                case DOUBLE -> in.readDouble();
                case DECIMAL -> {
                    int scale = in.readInt();
                    yield new BigDecimal(new BigInteger(in.readAllBytes()), scale);
                }
                case DATE -> LocalDate.ofEpochDay(in.readLong());
                case TIME -> LocalTime.ofNanoOfDay(in.readLong());
                case TIMESTAMP -> LocalDateTime.of(LocalDate.ofEpochDay(in.readLong()), LocalTime.ofNanoOfDay(in.readLong()));
                case TIMESTAMP_LTZ -> Instant.ofEpochSecond(in.readLong(), in.readInt());
                default -> throw new IllegalStateException(t.toString());
            };
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
