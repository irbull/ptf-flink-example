package com.example.embed;

import static com.example.embed.ScriptedPipeline.OUTPUT;
import static com.example.embed.ScriptedPipeline.await;
import static com.example.embed.ScriptedPipeline.edit;
import static com.example.embed.ScriptedPipeline.watermark;
import static org.assertj.core.api.Assertions.assertThat;

import com.example.embed.ScriptedPipeline.Output;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.testutils.InMemoryReporter;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs the function from SQL on a MiniCluster with a scripted watermark. Covers the "Testing it"
 * list from the post, plus the restore test.
 */
class EmbedInBatchesITCase {

    private static final InMemoryReporter REPORTER = InMemoryReporter.createWithRetainedMetrics();

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setConfiguration(REPORTER.addToConfiguration(new Configuration()))
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(1)
                            .build());

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 11, 15, 10, 0, 0);

    /** A tenant whose late edit tells a test that everything before it has been emitted. */
    private static final String SENTINEL = "zz-sentinel";

    private JobClient job;

    @BeforeEach
    void reset() {
        ScriptedPipeline.reset();
    }

    @AfterEach
    void cancel() throws Exception {
        if (job != null) {
            job.cancel().get();
        }
    }

    @Test
    void fiftyReadyArticlesMakeOneRequestAndFiftyRows() throws Exception {
        for (int i = 0; i < EmbedInBatches.BATCH_SIZE; i++) {
            edit("acme", "doc-" + i, "Title " + i, "Body " + i, T0.plusNanos(i * 100_000_000L));
        }
        LocalDateTime fiftieth = T0.plusNanos(49 * 100_000_000L);
        // Past the fiftieth edit, well before the first one's 30-second deadline.
        watermark(T0.plusSeconds(10));
        job = ScriptedPipeline.start(null);

        await("fifty rows", () -> OUTPUT.size() == EmbedInBatches.BATCH_SIZE);

        assertThat(FakeEmbedder.REQUESTS).containsExactly(EmbedInBatches.BATCH_SIZE);
        assertThat(OUTPUT)
                .extracting(Output::docId)
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, EmbedInBatches.BATCH_SIZE)
                                .mapToObj(i -> "doc-" + i)
                                .toList());
        for (Output out : OUTPUT) {
            int i = Integer.parseInt(out.docId().substring("doc-".length()));
            assertThat(out.tenantId()).isEqualTo("acme");
            assertThat(out.title()).isEqualTo("Title " + i);
            assertThat(out.updatedAt()).isEqualTo(T0.plusNanos(i * 100_000_000L));
            assertThat(out.embedding())
                    .containsExactly(FakeEmbedder.vectorFor("Title " + i + "\n\nBody " + i));
            // The batch went when it was full, not at the deadline.
            assertThat(out.rowtime()).isEqualTo(fiftieth);
        }
    }

    @Test
    void articleEditedTwiceIsEmbeddedOnceForTheNewerVersion() throws Exception {
        // Article 42: the newer edit arrives first.
        edit("acme", "42", "Resetting a password", "Fixed typo", T0.plusSeconds(3));
        edit("acme", "42", "Resetting a pasword", "Original", T0);
        // Article 17: edits arrive in order.
        edit("acme", "17", "Exporting invoice", "Original", T0.plusSeconds(1));
        edit("acme", "17", "Exporting invoices", "Fixed typo", T0.plusSeconds(2));
        watermark(T0.plusSeconds(60));
        job = ScriptedPipeline.start(null);

        await("two rows", () -> OUTPUT.size() == 2);
        sentinel(T0.plusSeconds(90));

        assertThat(FakeEmbedder.REQUESTS).containsExactly(2, 1);
        assertThat(rowsFor("acme"))
                .extracting(Output::docId, Output::updatedAt, Output::title)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(
                                "17", T0.plusSeconds(2), "Exporting invoices"),
                        org.assertj.core.groups.Tuple.tuple(
                                "42", T0.plusSeconds(3), "Resetting a password"));
        assertThat(rowsFor("acme").get(1).embedding())
                .containsExactly(FakeEmbedder.vectorFor("Resetting a password\n\nFixed typo"));
    }

    @Test
    void quietTenantIsFlushedWhenOtherTenantsMoveTheWatermark() throws Exception {
        edit("globex", "8", "Inviting your team", "...", T0.plusSeconds(1));
        // Only acme keeps editing; each edit moves the (shared) watermark.
        for (int s = 2; s <= 45; s++) {
            edit("acme", "doc-" + s, "Title " + s, "Body " + s, T0.plusSeconds(s));
            watermark(T0.plusSeconds(s - 5));
        }
        job = ScriptedPipeline.start(null);

        await("globex flushed", () -> !rowsFor("globex").isEmpty());

        assertThat(rowsFor("globex"))
                .singleElement()
                .satisfies(
                        out -> {
                            assertThat(out.docId()).isEqualTo("8");
                            // Sent at its deadline: 10:00:01 + MAX_WAIT.
                            assertThat(out.rowtime())
                                    .isEqualTo(T0.plusSeconds(1).plus(EmbedInBatches.MAX_WAIT));
                        });
    }

    @Test
    void articlesEditedOverAndOverStillGoAtTheirDeadline() throws Exception {
        // Five articles, edited round-robin every two seconds: each one is re-edited every ten
        // seconds, so its newest edit is never 30 seconds old. The batch never fills either.
        for (int s = 0; s <= 90; s += 2) {
            String docId = String.valueOf(s / 2 % 5);
            edit("globex", docId, "Article " + docId, "Edit at " + s, T0.plusSeconds(s));
            watermark(T0.plusSeconds(s - 5));
        }
        job = ScriptedPipeline.start(null);

        await("globex rows", () -> !rowsFor("globex").isEmpty());

        // Article 0 started waiting at 10:00:00, so the first batch goes at 10:00:30.
        assertThat(rowsFor("globex").get(0).rowtime())
                .isEqualTo(T0.plus(EmbedInBatches.MAX_WAIT));
    }

    @Test
    void lateEditIsDroppedAndCounted() throws Exception {
        edit("acme", "42", "Resetting a password", "Fixed typo", T0.plusSeconds(3));
        watermark(T0.plusSeconds(40));
        job = ScriptedPipeline.start(null);
        await("first version", () -> OUTPUT.size() == 1);

        // The older version turns up after the newer one has gone out.
        edit("acme", "42", "Resetting a pasword", "Original", T0);
        sentinel(T0.plusSeconds(60));

        assertThat(rowsFor("acme"))
                .singleElement()
                .extracting(Output::updatedAt)
                .isEqualTo(T0.plusSeconds(3));
        assertThat(lateEdits(job.getJobID())).isEqualTo(1);
    }

    @Test
    void storedWatermarkDropsStaleEditAfterRestore(@TempDir Path savepoints) throws Exception {
        edit("acme", "42", "Resetting a password", "Fixed typo", T0.plusSeconds(3));
        watermark(T0.plusSeconds(40));
        edit("acme", "17", "Exporting invoices", "...", T0.plusSeconds(50)); // still waiting
        job = ScriptedPipeline.start(null);
        await("first version", () -> OUTPUT.size() == 1);
        ScriptedPipeline.awaitScriptConsumed();

        String savepoint =
                job.stopWithSavepoint(
                                false, savepoints.toUri().toString(), SavepointFormatType.CANONICAL)
                        .get();
        job = null;
        ScriptedPipeline.reset();

        // After the restore there is no watermark until the source sends one. The stale version
        // of article 42 arrives first.
        edit("acme", "42", "Resetting a pasword", "Original", T0);
        watermark(T0.plusSeconds(90));
        job = ScriptedPipeline.start(savepoint);
        await("article 17", () -> !rowsFor("acme").isEmpty());
        sentinel(T0.plusSeconds(120));

        // 17 was restored from the savepoint and sent; 42's stale version was dropped.
        assertThat(rowsFor("acme")).extracting(Output::docId).containsExactly("17");
        assertThat(lateEdits(job.getJobID())).isEqualTo(1);
    }

    /** Sends an edit for another tenant and waits for it, so all earlier timers have fired. */
    private static void sentinel(LocalDateTime at) throws InterruptedException {
        edit(SENTINEL, "s", "Sentinel", "...", at);
        watermark(at.plus(EmbedInBatches.MAX_WAIT));
        await("sentinel", () -> !rowsFor(SENTINEL).isEmpty());
    }

    private static List<Output> rowsFor(String tenantId) {
        return OUTPUT.stream().filter(out -> out.tenantId().equals(tenantId)).toList();
    }

    private static long lateEdits(JobID jobId) {
        return REPORTER.findMetrics(jobId, ".*lateEdits").values().stream()
                .mapToLong(metric -> ((Counter) metric).getCount())
                .sum();
    }
}
