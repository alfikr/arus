package dev.arus.testkit.capture;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.Config;
import dev.arus.spi.ConnectorContext;
import dev.arus.spi.ProbeResult;
import dev.arus.spi.Problem;
import dev.arus.spi.Schema;
import dev.arus.spi.SinkPlugin;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;

/**
 * {@code arus.testkit-capture}: records every record it receives, replays included, for the conformance tests of
 * sources. {@code sink: { id: sink, type: capture, connector: arus.testkit-capture@0.1.0, dir: /path }}
 *
 * Each writer instance (one per subtask and attempt) appends to its own file, {@code <start millis>-<subtask>-<random>.jsonl},
 * one JSON object per record: {@code seq} (per file), {@code table}, {@code op}, {@code id} (record id),
 * {@code pos} (position), {@code snap}, {@code key} (primary key values), {@code row} (column → value as text).
 * At every checkpoint the writer hands the committer the file and its last {@code seq}; once the checkpoint is
 * complete, the committer appends that to {@code committed.jsonl}. Lines up to there are covered by a completed
 * checkpoint; the rest of a file is what a restore may replay. Values are written in plain text: test data only.
 */
public final class CapturePlugin implements SinkPlugin {
    @Override public String id() { return "arus.testkit-capture"; }

    @Override
    public List<Problem> validate(Config c) {
        List<Problem> p = new ArrayList<>();
        if (!c.has("dir")) p.add(Problem.error(c.path() + ".dir", "is required"));
        for (String k : c.asMap().keySet())
            if (!k.equals("dir")) p.add(Problem.error(c.path() + "." + k, "unknown key"));
        return p;
    }

    @Override
    public ProbeResult probe(Config c) {
        Path d = Path.of(c.string("dir"));
        return new ProbeResult(List.of(new ProbeResult.Check("dir", Files.isDirectory(d) && Files.isWritable(d),
                Files.isDirectory(d) ? d + " is a writable directory" : d + " is not a directory")));
    }

    @Override public List<Problem> acceptsSchema(Config c, Schema schema) { return List.of(); }

    @Override
    public Sink<ArusRecord> createSink(ConnectorContext ctx) { return new CaptureSink(ctx.config().string("dir"), ctx.schema()); }
}
