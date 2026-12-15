package dev.arus.testkit.conformance;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * What a sink plugin's conformance test provides: the plugin, a target system (a container) and a way to read it.
 * The records come from {@code arus.testkit-generate}: table {@code gen.items} with {@code id BIGINT} (key),
 * {@code v BIGINT}, {@code s STRING(40)}, {@code amount DECIMAL(12, 2)}, {@code note STRING}; inserts, updates
 * and deletes (also of keys that are not there).
 */
public interface SinkFixture {
    Path pluginJar();

    /** The sink node without {@code id}, one {@code key: value} per line; it writes table gen.items. */
    String sink();

    default Map<String, String> env() { return Map.of(); }

    default List<String> secrets() { return List.copyOf(env().values()); }

    /** Creates the empty target for gen.items. */
    void prepareTarget() throws Exception;

    /** id → column → value as text (amount with two decimals, null as null), for the columns id, v, s, amount, note. */
    Map<Long, Map<String, String>> readTarget() throws Exception;

    record Wrong(String sink, String expected) {}

    List<Wrong> wrongConfigs();

    Wrong unmetPrerequisite() throws Exception;

    default void cleanUp() throws Exception {}
}
