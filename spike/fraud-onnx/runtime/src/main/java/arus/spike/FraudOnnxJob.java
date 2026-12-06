package arus.spike;

import java.nio.file.Path;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.cdc.connectors.postgres.source.PostgresSourceBuilder;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * The Flink fraud-detection walkthrough, Arus style:
 * transactions → keyBy(account) → OnnxScorer (ONNX model chosen by a Route) → signals.
 *
 * Transactions come from a generator (--source datagen) or from PostgreSQL via Flink CDC
 * (--source cdc). Route revisions come from the compacted Kafka topic arus.route.changed.
 * Checkpoints are written to --checkpoints and kept after the job dies; --restore resumes
 * from one. The job is unbounded (it keeps listening for route changes): stop it externally.
 *
 * Args: --releases DIR [--source datagen|cdc] [--count 3500] [--rate 100] [--parallelism 2]
 *       [--kafka localhost:59092] [--route-topic arus.route.changed]
 *       [--checkpoints DIR] [--checkpoint-interval-ms 2000] [--restore CHECKPOINT_DIR]
 *       [--pg-host localhost] [--pg-port 55499] [--pg-db arus] [--pg-user arus]
 *       [--pg-password arus] [--pg-slot arus_spike]
 *       [--cdc-split-size 8096] [--cdc-throttle 0] [--snapshot-mode score|bootstrap|eventtime]
 *       [--snapshot-cutoff-ts EPOCH_MS]  (eventtime: rows older than this only fill state)
 *       [--cdc-heartbeat-ms MS] [--cdc-wal-ping table|message|none]  (snapshot end marker, ArusPostgresSource)
 */
public class FraudOnnxJob {
    public static void main(String[] args) throws Exception {
        ParameterTool p = ParameterTool.fromArgs(args);
        String releases = p.getRequired("releases");
        String source = p.get("source", "datagen");
        int parallelism = p.getInt("parallelism", 2);

        Configuration conf = new Configuration();
        if (p.has("checkpoints")) {
            conf.set(StateBackendOptions.STATE_BACKEND, "hashmap");
            conf.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
            conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                    Path.of(p.get("checkpoints")).toAbsolutePath().toUri().toString());
            conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 3);
        }
        if (p.has("restore")) {
            conf.set(StateRecoveryOptions.SAVEPOINT_PATH, Path.of(p.get("restore")).toAbsolutePath().toString());
            System.out.println("[job] restoring from " + p.get("restore"));
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(parallelism);
        env.setMaxParallelism(128);   // fixed: the CDC decoder computes sentinel keys per subtask
        if (p.has("checkpoints")) {
            env.enableCheckpointing(p.getLong("checkpoint-interval-ms", 2000), CheckpointingMode.EXACTLY_ONCE);
            env.getCheckpointConfig().setExternalizedCheckpointRetention(
                    org.apache.flink.configuration.ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        }

        DataStream<Transaction> transactions = switch (source) {
            case "datagen" -> {
                long count = p.getLong("count", 3500);
                double rate = p.getDouble("rate", 100);
                yield env.fromSource(
                                new DataGeneratorSource<>(new TransactionGenerator(), count,
                                        RateLimiterStrategy.perSecond(rate), TypeInformation.of(Transaction.class)),
                                WatermarkStrategy.noWatermarks(), "transactions")
                        // One reader keeps per-account event order, as a Kafka topic keyed by account does.
                        // With 2 readers the generator splits idx into 0.. and 1750.., and an account's
                        // transactions arrive from two points in time: gaps of hours or negative.
                        .setParallelism(1)
                        .uid("src-transactions");
            }
            case "cdc" -> {
                PostgresSourceBuilder.PostgresIncrementalSource<String> cdc =
                        PostgresSourceBuilder.PostgresIncrementalSource.<String>builder()
                                .hostname(p.get("pg-host", "localhost"))
                                .port(p.getInt("pg-port", 55499))
                                .database(p.get("pg-db", "arus"))
                                .schemaList("public")
                                .tableList("public.transactions")
                                .username(p.get("pg-user", "arus"))
                                .password(p.get("pg-password", "arus"))
                                .slotName(p.get("pg-slot", "arus_spike"))
                                .decodingPluginName("pgoutput")
                                .splitSize(p.getInt("cdc-split-size", 8096))   // rows per snapshot chunk
                                .deserializer(new JsonDebeziumDeserializationSchema())
                                .heartbeatInterval(java.time.Duration.ofMillis(Math.max(1, p.getLong("cdc-heartbeat-ms", 30_000))))
                                .build();
                // --cdc-heartbeat-ms N: forward stream-phase heartbeats as the snapshot end marker.
                if (p.has("cdc-heartbeat-ms")) cdc = new ArusPostgresSource(cdc, p.getLong("cdc-heartbeat-ms"), p.get("cdc-wal-ping", "table"));
                yield env.fromSource(cdc, WatermarkStrategy.noWatermarks(), "cdc-transactions")
                        .setParallelism(1)   // one WAL reader: commit order = per-account order
                        .uid("src-cdc")
                        .flatMap(new CdcToTransaction(p.getDouble("cdc-throttle", 0), parallelism, 128))
                        .setParallelism(1)
                        .uid("cdc-decode")
                        .name("cdc-decode");
            }
            default -> throw new IllegalArgumentException("--source must be datagen or cdc");
        };

        // Route revisions: compacted topic keyed by route name, so a fresh job (or a restored one
        // past its checkpointed offset) sees the latest revision of every route.
        KafkaSource<String> routeTopic = KafkaSource.<String>builder()
                .setBootstrapServers(p.get("kafka", "localhost:59092"))
                .setTopics(p.get("route-topic", "arus.route.changed"))
                .setGroupId("arus-spike-onnx-infer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        BroadcastStream<String> routes = env
                .fromSource(routeTopic, WatermarkStrategy.noWatermarks(), "route-revisions")
                .setParallelism(1)
                .uid("src-route")
                .broadcast(OnnxScorer.ROUTE_STATE);

        transactions
                .keyBy(Transaction::getAccountId)
                .connect(routes)
                .process(new OnnxScorer(releases, p.get("snapshot-mode", "score"),
                        p.getLong("snapshot-cutoff-ts", Long.MIN_VALUE)))
                .uid("onnx-infer")       // node_id = operator UID (spec §5.1): keeps state across restore
                .name("onnx-infer")
                .print()
                .uid("sink-print")
                .name("signals");

        env.execute("Arus spike: fraud detection with ONNX Runtime (" + source + ")");
    }
}
