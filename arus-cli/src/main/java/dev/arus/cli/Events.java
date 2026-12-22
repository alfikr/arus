package dev.arus.cli;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Events of the control plane (spec §11.2), for now the CLI: one line {@code arus: event <type> <detail>} on stdout,
 * and with {@code --events FILE} also one JSON object per line in that file, in the spec's envelope
 * {@code id, type, source, time, subject, contract_version, data}. A listener follows the file (e.g. {@code tail -F}).
 * The file is appended to and flushed per event, so it survives a restart of the run.
 */
final class Events implements AutoCloseable {
    static final String CONTRACT_VERSION = "1";
    private static final ObjectMapper JSON = new ObjectMapper();

    private final String subject;
    private final Writer out;

    /** @param file null for stdout only */
    Events(String subject, Path file) throws IOException {
        this.subject = subject;
        if (file == null) {
            out = null;
        } else {
            if (file.toAbsolutePath().getParent() != null) Files.createDirectories(file.toAbsolutePath().getParent());
            out = Files.newBufferedWriter(file, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
    }

    /** {@code data} must not hold secrets or row values; it is written as given, in order. */
    synchronized void emit(String type, String detail, Map<String, ?> data) {
        System.out.println("arus: event " + type + " " + detail + " " + data);
        if (out == null) return;
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("id", UUID.randomUUID().toString());
        e.put("type", type);
        e.put("source", "arus-cli");
        e.put("time", Instant.now().toString());
        e.put("subject", subject);
        e.put("contract_version", CONTRACT_VERSION);
        e.put("data", data);
        try {
            out.write(JSON.writeValueAsString(e));
            out.write('\n');
            out.flush();
        } catch (IOException ex) {
            System.err.println("arus: cannot write event " + type + ": " + ex.getMessage());
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (out != null) out.close();
    }
}
