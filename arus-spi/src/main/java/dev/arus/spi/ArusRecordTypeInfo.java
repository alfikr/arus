package dev.arus.spi;

import org.apache.flink.api.common.serialization.SerializerConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;

/** Flink type information for the records of one port; the compiler attaches it from the port schema. */
public final class ArusRecordTypeInfo extends TypeInformation<ArusRecord> {
    private static final long serialVersionUID = 1L;

    private final Schema schema;

    public ArusRecordTypeInfo(Schema schema) { this.schema = schema; }

    public Schema schema() { return schema; }

    @Override public boolean isBasicType() { return false; }
    @Override public boolean isTupleType() { return false; }
    @Override public int getArity() { return 1; }
    @Override public int getTotalFields() { return 1; }
    @Override public Class<ArusRecord> getTypeClass() { return ArusRecord.class; }
    @Override public boolean isKeyType() { return false; }

    @Override
    public TypeSerializer<ArusRecord> createSerializer(SerializerConfig config) { return new ArusRecordSerializer(schema); }

    /** Still abstract in Flink 1.20; deprecated in favour of the SerializerConfig variant. */
    @Override
    @SuppressWarnings("deprecation")
    public TypeSerializer<ArusRecord> createSerializer(org.apache.flink.api.common.ExecutionConfig config) {
        return new ArusRecordSerializer(schema);
    }

    @Override public String toString() { return "ArusRecord" + schema.tables().stream().map(Schema.Table::name).toList(); }
    @Override public boolean equals(Object o) { return o instanceof ArusRecordTypeInfo t && t.schema.equals(schema); }
    @Override public int hashCode() { return schema.hashCode(); }
    @Override public boolean canEqual(Object o) { return o instanceof ArusRecordTypeInfo; }
}
