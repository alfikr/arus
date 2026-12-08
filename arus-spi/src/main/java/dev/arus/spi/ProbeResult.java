package dev.arus.spi;

import java.util.List;

/** Result of {@code probe}: one check per prerequisite (connection, privileges, {@code wal_level}, …). */
public record ProbeResult(List<Check> checks) {
    public record Check(String name, boolean ok, String detail) {}

    public boolean ok() { return checks.stream().allMatch(Check::ok); }
}
