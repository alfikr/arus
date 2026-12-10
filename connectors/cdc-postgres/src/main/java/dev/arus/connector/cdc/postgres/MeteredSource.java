package dev.arus.connector.cdc.postgres;

import dev.arus.spi.ArusRecord;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.core.io.SimpleVersionedSerializer;

/**
 * The Flink CDC source, unchanged, plus one thing it lacks: Flink CDC's deserializer has no {@code open}, so it never
 * sees a metric group. This wrapper hands the reader's group to {@link RecordConverter} before the reader starts.
 * The wrapper and the source are serialized together, so on the task both refer to the same converter. Splits,
 * enumerator state and their serializers are the source's own, so checkpoints are the same as without the wrapper.
 */
final class MeteredSource<S extends SourceSplit, E> implements Source<ArusRecord, S, E>, ResultTypeQueryable<ArusRecord> {
    private static final long serialVersionUID = 1L;

    private final Source<ArusRecord, S, E> source;
    private final RecordConverter converter;

    private MeteredSource(Source<ArusRecord, S, E> source, RecordConverter converter) {
        this.source = source;
        this.converter = converter;
    }

    static <S extends SourceSplit, E> MeteredSource<S, E> wrap(Source<ArusRecord, S, E> source, RecordConverter converter) {
        return new MeteredSource<>(source, converter);
    }

    @Override public Boundedness getBoundedness() { return source.getBoundedness(); }

    @Override
    public SourceReader<ArusRecord, S> createReader(SourceReaderContext context) throws Exception {
        converter.open(context.metricGroup());
        return source.createReader(context);
    }

    @Override
    public SplitEnumerator<S, E> createEnumerator(SplitEnumeratorContext<S> context) throws Exception {
        return source.createEnumerator(context);
    }

    @Override
    public SplitEnumerator<S, E> restoreEnumerator(SplitEnumeratorContext<S> context, E checkpoint) throws Exception {
        return source.restoreEnumerator(context, checkpoint);
    }

    @Override public SimpleVersionedSerializer<S> getSplitSerializer() { return source.getSplitSerializer(); }

    @Override
    public SimpleVersionedSerializer<E> getEnumeratorCheckpointSerializer() { return source.getEnumeratorCheckpointSerializer(); }

    @Override public TypeInformation<ArusRecord> getProducedType() { return converter.getProducedType(); }
}
