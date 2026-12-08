package dev.arus.spi;

import java.util.List;

/**
 * A connector plugin (spec §5.7). Implementations are found with {@link java.util.ServiceLoader}; the
 * plugin JAR also carries {@code arus-plugin.yaml}, whose {@code id} must equal {@link #id()}.
 */
public interface ConnectorPlugin {
    /** Namespaced plugin id, e.g. {@code arus.cdc-postgres}. */
    String id();

    /** Static checks of the config; called when a pipeline is saved and before deploy. Never connects. */
    List<Problem> validate(Config config);

    /** Connects and checks prerequisites (connection, privileges, server settings). */
    ProbeResult probe(Config config);
}
