package dev.arus.compiler;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Map;

/**
 * {@code arus-plugin.yaml} (spec §5.7). Capabilities are promises the compiler checks, not documentation.
 */
@JsonIgnoreProperties(ignoreUnknown = false)
public record Descriptor(
        String id,
        String version,
        Kind kind,
        /** Pipeline node type this plugin implements, e.g. {@code cdc} or {@code jdbc}. */
        @JsonProperty("node_type") String nodeType,
        String spi,
        String flink,
        @JsonProperty("config_schema") Map<String, Object> configSchema,
        Capabilities capabilities,
        List<String> monitors,
        List<String> resources,
        @JsonProperty("state_version") Integer stateVersion,
        @JsonProperty("restore_from_state") Boolean restoreFromState) {

    public enum Kind {
        @JsonProperty("source") SOURCE,
        @JsonProperty("sink") SINK
    }

    public String ref() { return id + "@" + version; }

    @JsonIgnoreProperties(ignoreUnknown = false)
    public record Capabilities(
            // source
            String boundedness,
            String resume,
            Ordering ordering,
            Parallelism parallelism,
            @JsonProperty("record_id") String recordId,
            @JsonProperty("event_time") Map<String, Object> eventTime,
            List<String> operations,
            Snapshot snapshot,
            @JsonProperty("max_record_bytes") Long maxRecordBytes,
            /** {@code detect}: the source notices schema changes and follows {@code schema_change} (spec §5.8). */
            @JsonProperty("schema_change") String schemaChange,
            // sink
            String delivery,
            @JsonProperty("upsert_key") Boolean upsertKey,
            @JsonProperty("schema_evolution") String schemaEvolution,
            /** The sink decrypts fields listed in decrypt itself, right before writing (spec §5.10). */
            Boolean decrypt) {

        public int maxParallelism() {
            return parallelism == null || parallelism.max() == null ? Integer.MAX_VALUE : parallelism.max();
        }

        public List<String> operationsOrEmpty() { return operations == null ? List.of() : operations; }
    }

    public record Ordering(String scope, String key) {}

    public record Parallelism(Integer max) {}

    public record Snapshot(String order, @JsonProperty("end_marker") Boolean endMarker) {}
}
