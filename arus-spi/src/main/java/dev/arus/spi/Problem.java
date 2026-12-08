package dev.arus.spi;

import java.io.Serializable;

/** A finding of validation: {@code path} points into the pipeline or connector config, e.g. {@code sink.upsert_key}. */
public record Problem(Severity severity, String path, String message) implements Serializable {
    public enum Severity { ERROR, WARNING }

    public static Problem error(String path, String message) { return new Problem(Severity.ERROR, path, message); }

    public static Problem warning(String path, String message) { return new Problem(Severity.WARNING, path, message); }

    @Override public String toString() { return severity + " " + path + ": " + message; }
}
