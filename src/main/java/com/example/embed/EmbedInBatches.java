package com.example.embed;

import static org.apache.flink.table.annotation.ArgumentTrait.REQUIRE_ON_TIME;
import static org.apache.flink.table.annotation.ArgumentTrait.SET_SEMANTIC_TABLE;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.flink.metrics.Counter;
import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;

/**
 * Buffers article edits per partition (tenant) and sends them to an embedding API in batches of
 * {@link #BATCH_SIZE}, emitting one row per article.
 *
 * <pre>{@code
 * SELECT *
 * FROM EMBED_IN_BATCHES(
 *   input   => TABLE articles PARTITION BY tenant_id,
 *   on_time => DESCRIPTOR(updated_at)
 * );
 * }</pre>
 *
 * <p>Requires Flink 2.3 or later: earlier versions drop late rows before {@code eval} sees them.
 */
@DataTypeHint(
        "ROW<doc_id STRING, updated_at TIMESTAMP(3), title STRING, embedding ARRAY<FLOAT NOT NULL>>")
public class EmbedInBatches extends ProcessTableFunction<Row> {

    static final int BATCH_SIZE = 50;
    static final Duration MAX_WAIT = Duration.ofSeconds(30);
    static final String BATCH_TIMER = "batch";
    static final String PENDING_TYPE =
            "MAP<STRING, ROW<updated_at TIMESTAMP(3), title STRING, body STRING,"
                    + " waiting_since TIMESTAMP(3)>>";

    private transient Embedder embedder;
    private transient Counter lateEdits;

    @Override
    public void open(FunctionContext context) {
        embedder = Embedder.connect(context);
        lateEdits = context.getMetricGroup().counter("lateEdits");
    }

    /** Bookkeeping kept per tenant. Flink reads and writes the whole object on every call. */
    public static class Progress {
        public int pendingCount;
        public LocalDateTime nextTimer;
        public LocalDateTime watermark;
    }

    public void eval(
            Context ctx,
            @StateHint(name = "progress", ttl = "7 d") Progress progress,
            @StateHint(name = "pending", ttl = "7 d", type = @DataTypeHint(PENDING_TYPE))
                    MapView<String, Row> pending,
            @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row input)
            throws Exception {
        TimeContext<LocalDateTime> time = ctx.timeContext(LocalDateTime.class);
        LocalDateTime ts = time.time();
        LocalDateTime watermark = advanceWatermark(progress, time.currentWatermark());

        if (watermark != null && !ts.isAfter(watermark)) {
            lateEdits.inc();
            return;
        }

        String docId = input.getFieldAs("doc_id");
        Row waiting = pending.get(docId);
        if (waiting != null && !ts.isAfter(waiting.getFieldAs(0))) {
            return; // a newer edit of this article is already waiting
        }
        // A replaced edit keeps its place in the queue, so MAX_WAIT counts from the first edit.
        LocalDateTime since = waiting == null ? ts : waiting.getFieldAs(3);
        pending.put(docId, Row.of(ts, input.getFieldAs("title"), input.getFieldAs("body"), since));
        if (waiting == null) {
            progress.pendingCount++;
        }

        // Wake up when this edit completes a batch, or when it has waited MAX_WAIT.
        LocalDateTime wakeUp = progress.pendingCount >= BATCH_SIZE ? ts : ts.plus(MAX_WAIT);
        if (progress.nextTimer == null || wakeUp.isBefore(progress.nextTimer)) {
            progress.nextTimer = wakeUp;
            time.registerOnTime(BATCH_TIMER, wakeUp);
        }
    }

    record Waiting(
            String docId,
            LocalDateTime updatedAt,
            String title,
            String body,
            LocalDateTime waitingSince) {

        /** When this article may need sending: once it has waited MAX_WAIT and is safe. */
        LocalDateTime due() {
            return latest(waitingSince.plus(MAX_WAIT), updatedAt);
        }
    }

    public void onTimer(OnTimerContext ctx, Progress progress, MapView<String, Row> pending)
            throws Exception {
        TimeContext<LocalDateTime> time = ctx.timeContext(LocalDateTime.class);
        LocalDateTime watermark = advanceWatermark(progress, time.currentWatermark());

        // Everything waiting, oldest first.
        List<Waiting> waiting = new ArrayList<>();
        for (Map.Entry<String, Row> e : pending.entries()) {
            Row row = e.getValue();
            waiting.add(
                    new Waiting(
                            e.getKey(),
                            row.getFieldAs(0),
                            row.getFieldAs(1),
                            row.getFieldAs(2),
                            row.getFieldAs(3)));
        }
        waiting.sort(Comparator.comparing(Waiting::updatedAt));

        // The watermark decides what's safe to send: the edits it has passed.
        int safe = 0;
        while (safe < waiting.size() && !waiting.get(safe).updatedAt().isAfter(watermark)) {
            safe++;
        }

        // Send every full batch of safe edits.
        int sent = 0;
        while (safe - sent >= BATCH_SIZE) {
            embedAndEmit(waiting.subList(sent, sent + BATCH_SIZE), pending);
            sent += BATCH_SIZE;
        }

        // Send the safe leftovers too, if any has waited MAX_WAIT.
        if (sent < safe && !earliestDue(waiting.subList(sent, safe)).isAfter(watermark)) {
            embedAndEmit(waiting.subList(sent, safe), pending);
            sent = safe;
        }

        // Wake up for the next full batch or the next deadline, whichever comes first.
        List<Waiting> left = waiting.subList(sent, waiting.size());
        progress.pendingCount = left.size();
        LocalDateTime fullBatch =
                left.size() >= BATCH_SIZE ? left.get(BATCH_SIZE - 1).updatedAt() : null;
        LocalDateTime deadline = left.isEmpty() ? null : earliestDue(left);
        progress.nextTimer = earliest(fullBatch, deadline);
        if (progress.nextTimer == null) {
            time.clearTimer(BATCH_TIMER);
        } else {
            time.registerOnTime(BATCH_TIMER, progress.nextTimer);
        }
    }

    private void embedAndEmit(List<Waiting> batch, MapView<String, Row> pending) throws Exception {
        List<String> texts = new ArrayList<>();
        for (Waiting w : batch) {
            texts.add(w.title() + "\n\n" + w.body());
        }
        List<float[]> vectors = embedder.embed(texts);
        for (int i = 0; i < batch.size(); i++) {
            Waiting w = batch.get(i);
            collect(Row.of(w.docId(), w.updatedAt(), w.title(), boxed(vectors.get(i))));
            pending.remove(w.docId());
        }
    }

    /**
     * Keeps the highest watermark seen in state. Watermarks aren't saved in checkpoints, so after a
     * restore {@code currentWatermark()} is null until a new one arrives; state is restored.
     */
    static LocalDateTime advanceWatermark(Progress progress, LocalDateTime current) {
        if (current != null && (progress.watermark == null || current.isAfter(progress.watermark))) {
            progress.watermark = current;
        }
        return progress.watermark;
    }

    /**
     * Inside a ROW, {@code ARRAY<FLOAT NOT NULL>} is converted from {@code Float[]}; emitting a
     * {@code float[]} fails at runtime with a ClassCastException.
     */
    static Float[] boxed(float[] vector) {
        Float[] boxed = new Float[vector.length];
        for (int i = 0; i < vector.length; i++) {
            boxed[i] = vector[i];
        }
        return boxed;
    }

    /** The first time any of these articles is due. */
    static LocalDateTime earliestDue(List<Waiting> articles) {
        LocalDateTime first = null;
        for (Waiting w : articles) {
            first = earliest(first, w.due());
        }
        return first;
    }

    static LocalDateTime latest(LocalDateTime a, LocalDateTime b) {
        return a.isAfter(b) ? a : b;
    }

    /** The earlier of two times, ignoring nulls. */
    static LocalDateTime earliest(LocalDateTime a, LocalDateTime b) {
        if (a == null) {
            return b;
        }
        if (b == null) {
            return a;
        }
        return a.isBefore(b) ? a : b;
    }
}
