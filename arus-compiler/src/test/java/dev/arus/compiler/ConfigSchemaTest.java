package dev.arus.compiler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.arus.spi.Problem;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ConfigSchemaTest {
    static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());

    static Map<String, Object> yaml(String s) throws Exception {
        return YAML.readValue(s, new TypeReference<java.util.LinkedHashMap<String, Object>>() {});
    }

    static final String SCHEMA = """
            required: [hostname, slot]
            additionalProperties: false
            properties:
              hostname: { type: string }
              port: { type: integer, minimum: 1 }
              tables: { type: array }
              chunk_size: { type: integer, minimum: 1 }
              max_buffered_rows: { type: integer, minimum: 0 }
              snapshot:
                type: object
                additionalProperties: false
                properties:
                  mode: { type: string, enum: [initial, never] }
              slot:
                type: object
                required: [name]
                additionalProperties: false
                properties:
                  name: { type: string }
                  warn_lag_mb: { type: integer, minimum: 0 }
            """;

    static List<String> check(String config) throws Exception {
        return ConfigSchema.check(yaml(SCHEMA), yaml(config), "source").stream().map(Problem::toString).toList();
    }

    @Test
    void aValidConfigHasNoProblemsAndStringNumbersCount() throws Exception {
        assertEquals(List.of(), check("""
                hostname: db
                port: "5432"
                tables: [public.a]
                snapshot: { mode: initial }
                slot: { name: s, warn_lag_mb: 10 }
                """));
    }

    @Test
    void unknownKeysAreErrorsWithAHint() throws Exception {
        assertEquals(List.of(
                "ERROR source.max_bufferd_rows: unknown key; did you mean max_buffered_rows?",
                "ERROR source.snapshot.chunk_size: unknown key; chunk_size belongs one level up, at source.chunk_size",
                "ERROR source.slot.lag: unknown key; known keys: name, warn_lag_mb"), check("""
                hostname: db
                max_bufferd_rows: 10
                snapshot: { mode: initial, chunk_size: 2000 }
                slot: { name: s, lag: 1 }
                """));
    }

    @Test
    void requiredTypesMinimumsAndEnums() throws Exception {
        assertEquals(List.of(
                "ERROR source.slot: is required",
                "ERROR source.port: must be an integer",
                "ERROR source.chunk_size: must be at least 1",
                "ERROR source.snapshot.mode: must be one of [initial, never]"), check("""
                port: lima
                chunk_size: 0
                hostname: db
                snapshot: { mode: sometimes }
                """).stream().sorted((a, b) -> a.contains("required") ? -1 : b.contains("required") ? 1 : 0).toList());
    }

    @Test
    void openSchemasLetUnlistedKeysPass() throws Exception {
        assertEquals(List.of(), ConfigSchema.check(yaml("required: [a]"), yaml("a: 1\nanything: 2"), "sink"));
        assertEquals(List.of(), ConfigSchema.check(null, yaml("a: 1"), "sink"));
    }

    @Test
    void stringsFromPropertiesTakeTheSchemaType() throws Exception {
        Map<String, Object> s = yaml(SCHEMA);
        assertEquals(20000L, ConfigSchema.coerce(ConfigSchema.at(s, List.of("chunk_size")), "20000"));
        assertEquals(List.of("public.a", "public.b"), ConfigSchema.coerce(ConfigSchema.at(s, List.of("tables")), "public.a, public.b"));
        assertEquals(10L, ConfigSchema.coerce(ConfigSchema.at(s, List.of("slot", "warn_lag_mb")), "10"));
        assertTrue(ConfigSchema.at(s, List.of("slot", "nope")) == null);
    }
}
