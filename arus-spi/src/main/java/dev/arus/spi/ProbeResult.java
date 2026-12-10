package dev.arus.spi;

import java.util.List;

/**
 * Result of {@code probe}: one check per prerequisite (connection, privileges, {@code wal_level}, …). A
 * {@link Status#WARN} check does not block a deploy; it names a setting the operator should look at.
 */
public record ProbeResult(List<Check> checks) {
    public enum Status { OK, WARN, FAIL }

    /** {@code detail} must not hold secrets or row values. */
    public record Check(String name, Status status, String detail) {
        public Check(String name, boolean ok, String detail) { this(name, ok ? Status.OK : Status.FAIL, detail); }

        public static Check warn(String name, String detail) { return new Check(name, Status.WARN, detail); }

        public boolean ok() { return status != Status.FAIL; }
    }

    public boolean ok() { return checks.stream().allMatch(Check::ok); }
}
