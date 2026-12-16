package dev.arus.testkit.plugins;

import dev.arus.testkit.conformance.SinkConformance;
import dev.arus.testkit.conformance.SinkFixture;

/**
 * The test kit's sink conformance tests (spec §5.7) on {@code arus.jdbc} with PostgreSQL as the target, the way a
 * third-party plugin would run them: the generator's inserts, updates and deletes, kill -9, restore with sink
 * parallelism 2 → 3; the target must end exactly as generated.
 */
class JdbcPostgresSinkConformanceTest extends SinkConformance {
    @Override protected SinkFixture fixture() { return new JdbcTargets.PostgresTarget(); }
}
