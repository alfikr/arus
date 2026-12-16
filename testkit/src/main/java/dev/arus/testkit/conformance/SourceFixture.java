package dev.arus.testkit.conformance;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * What a source plugin's conformance test provides (spec §5.7 "Uji kesesuaian"): the plugin, a test system it reads
 * (a container), changes to make there, and the rows the source should add up to.
 */
public interface SourceFixture {
    /** The plugin JAR under test, as built by the plugin template. */
    Path pluginJar();

    /** The source node without {@code id}, one {@code key: value} per line, e.g. {@code connector: acme.x@1.0.0}. */
    String source();

    /** Environment of the arus processes: secrets the source references as {@code ${env:NAME}}. */
    default Map<String, String> env() { return Map.of(); }

    /** Values that must appear in no log and no metric: the secrets in {@link #env()}. */
    default List<String> secrets() { return List.copyOf(env().values()); }

    /** Empties the test system and loads the initial data (the snapshot, for a CDC source). */
    void prepare() throws Exception;

    /** Starts changes in the background, lasting several checkpoint intervals; the test kills the job meanwhile. */
    void startChanges() throws Exception;

    /** Waits until the changes started by {@link #startChanges()} are done. */
    void awaitChanges() throws Exception;

    /** table → primary key values → column → value as text (numbers plain, temporals ISO-8601, null as null). */
    Map<String, Map<List<String>, Map<String, String>>> expectedState() throws Exception;

    /** A source node {@code validate} must refuse, and a phrase its message contains. */
    record Wrong(String source, String expected) {}

    List<Wrong> wrongConfigs();

    /** A source node whose prerequisite is missing in the test system, and a phrase of probe's FAIL line. */
    Wrong unmetPrerequisite() throws Exception;

    /**
     * Order of positions, for the order of changes per key; null when the source's positions do not order its
     * changes. Default: positions of equal length compare as text.
     */
    default java.util.Comparator<String> positions() { return java.util.Comparator.naturalOrder(); }

    default void cleanUp() throws Exception {}
}
