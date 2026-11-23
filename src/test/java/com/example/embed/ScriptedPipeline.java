package com.example.embed;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

/**
 * Runs {@code EMBED_IN_BATCHES} from SQL on the test MiniCluster, fed by a script of edits and
 * watermarks, so the watermark is exactly where each test puts it.
 *
 * <p>The source never finishes: once the script is used up it emits empty ticks that are filtered
 * out. That keeps Flink from sending its end-of-input watermark (which would fire every timer) and
 * lets a test take a savepoint. The source, the sink and the tests share static queues, which works
 * because the MiniCluster runs in the test JVM.
 */
final class ScriptedPipeline {

    static final String QUERY =
            """
            SELECT *
            FROM EMBED_IN_BATCHES(
              input   => TABLE articles PARTITION BY tenant_id,
              on_time => DESCRIPTOR(updated_at)
            )
            """;

    /** What a test sees for each output row. */
    record Output(
            String tenantId,
            String docId,
            LocalDateTime updatedAt,
            String title,
            float[] embedding,
            LocalDateTime rowtime) {}

    private static final Queue<Row> SCRIPT = new ConcurrentLinkedQueue<>();
    private static final AtomicLong POLLS = new AtomicLong();
    static final List<Output> OUTPUT = new CopyOnWriteArrayList<>();

    private static final int TICKS_PER_SECOND = 500;
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    // tenant_id, doc_id, title, body, updated_at, and a watermark for marker rows.
    private static final TypeInformation<Row> SCRIPT_TYPE =
            Types.ROW_NAMED(
                    new String[] {"tenant_id", "doc_id", "title", "body", "updated_at", "wm"},
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.LOCAL_DATE_TIME,
                    Types.LOCAL_DATE_TIME);

    private static final int UPDATED_AT = 4;
    private static final int WM = 5;

    private static final TypeInformation<Row> ARTICLE_TYPE =
            Types.ROW_NAMED(
                    new String[] {"tenant_id", "doc_id", "title", "body", "updated_at"},
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.LOCAL_DATE_TIME);

    private ScriptedPipeline() {}

    static void reset() {
        SCRIPT.clear();
        OUTPUT.clear();
        FakeEmbedder.REQUESTS.clear();
    }

    static void edit(String tenantId, String docId, String title, String body, LocalDateTime at) {
        SCRIPT.add(Row.of(tenantId, docId, title, body, at, null));
    }

    static void watermark(LocalDateTime at) {
        SCRIPT.add(Row.of(null, null, null, null, null, at));
    }

    /** Starts the query; with {@code savepoint} set, restores from it. */
    static JobClient start(String savepoint) throws Exception {
        Configuration conf = new Configuration();
        if (savepoint != null) {
            conf.setString("execution.state-recovery.path", savepoint);
        }
        conf.setString("restart-strategy.type", "none");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(1);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        DataStream<Row> articles =
                env.fromSource(
                                new DataGeneratorSource<>(
                                        ScriptedPipeline::next,
                                        Long.MAX_VALUE,
                                        RateLimiterStrategy.perSecond(TICKS_PER_SECOND),
                                        SCRIPT_TYPE),
                                WatermarkStrategy.<Row>forGenerator(c -> new ScriptedWatermarks())
                                        .withTimestampAssigner(
                                                (row, previous) ->
                                                        row.getField(UPDATED_AT) == null
                                                                ? previous
                                                                : millis(row.getFieldAs(UPDATED_AT))),
                                "script")
                        .filter(row -> row.getField(UPDATED_AT) != null)
                        .map(
                                row ->
                                        Row.of(
                                                row.getField(0),
                                                row.getField(1),
                                                row.getField(2),
                                                row.getField(3),
                                                row.getField(UPDATED_AT)))
                        .returns(ARTICLE_TYPE);

        tEnv.createTemporaryView(
                "articles",
                tEnv.fromDataStream(
                        articles,
                        Schema.newBuilder()
                                .column("tenant_id", DataTypes.STRING())
                                .column("doc_id", DataTypes.STRING())
                                .column("title", DataTypes.STRING())
                                .column("body", DataTypes.STRING())
                                .column("updated_at", DataTypes.TIMESTAMP(3))
                                .watermark("updated_at", "SOURCE_WATERMARK()")
                                .build()));
        tEnv.createTemporarySystemFunction("EMBED_IN_BATCHES", EmbedInBatches.class);

        Table result = tEnv.sqlQuery(QUERY);
        tEnv.toDataStream(result).sinkTo(new CollectingSink());
        return env.executeAsync("embed-in-batches-test");
    }

    /**
     * Waits until the source has emitted everything in the script and then a few ticks more, so
     * every scripted row is downstream of the source (and ahead of any savepoint barrier).
     */
    static void awaitScriptConsumed() throws InterruptedException {
        await("script consumed", SCRIPT::isEmpty);
        long polls = POLLS.get();
        await("source moved on", () -> POLLS.get() > polls + 2);
    }

    static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for: " + what + "; output: " + OUTPUT);
            }
            Thread.sleep(20);
        }
    }

    static long millis(LocalDateTime time) {
        return time.toInstant(ZoneOffset.UTC).toEpochMilli();
    }

    private static Row next(Long index) {
        POLLS.incrementAndGet();
        Row row = SCRIPT.poll();
        return row != null ? row : Row.of(null, null, null, null, null, null);
    }

    /** Emits a watermark when the script says so, and at no other time. */
    private static final class ScriptedWatermarks implements WatermarkGenerator<Row> {
        @Override
        public void onEvent(Row row, long timestamp, WatermarkOutput output) {
            LocalDateTime wm = row.getFieldAs(WM);
            if (wm != null) {
                output.emitWatermark(new Watermark(millis(wm)));
            }
        }

        @Override
        public void onPeriodicEmit(WatermarkOutput output) {}
    }

    /** Adds every output row to {@link #OUTPUT}. */
    private static final class CollectingSink implements Sink<Row> {
        @Override
        public SinkWriter<Row> createWriter(WriterInitContext context) {
            return new SinkWriter<>() {
                @Override
                public void write(Row row, Context context) {
                    OUTPUT.add(
                            new Output(
                                    row.getFieldAs("tenant_id"),
                                    row.getFieldAs("doc_id"),
                                    row.getFieldAs("updated_at"),
                                    row.getFieldAs("title"),
                                    toFloats(row.getField("embedding")),
                                    row.getFieldAs("rowtime")));
                }

                @Override
                public void flush(boolean endOfInput) {}

                @Override
                public void close() {}
            };
        }

        private static float[] toFloats(Object array) {
            if (array instanceof float[] floats) {
                return floats;
            }
            Float[] boxed = (Float[]) array;
            float[] floats = new float[boxed.length];
            for (int i = 0; i < boxed.length; i++) {
                floats[i] = boxed[i];
            }
            return floats;
        }
    }
}
