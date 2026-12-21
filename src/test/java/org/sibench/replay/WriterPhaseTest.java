package org.sibench.replay;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.*;
import org.sibench.adapters.proto.*;
import org.sibench.config.Digests;
import org.sibench.trace.IndexEntry;

public class WriterPhaseTest {
    @Rule public TemporaryFolder folder = new TemporaryFolder();

    private final WriterPhase phase = new WriterPhase(UUID.randomUUID(), 8, 1000, 0, 4);

    @Test
    public void observedEvidenceRejectsDiagnosticTransitionsBeforeOpeningInput() throws Exception {
        var root = folder.getRoot().toPath();
        var report = root.resolve("report.json");
        var limit = java.util.Optional.of(new ReplayConfig.WorkloadLimit(1, 5));
        var config = new ReplayConfig(false, 0, 0, 0, 0, 1, 2, 5, 1, 1 << 20, limit);
        var target = new ServiceTarget("127.0.0.1:1", ValueKind.ROW_ID);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ServiceReplay.run(
                                root,
                                config,
                                target,
                                report,
                                java.util.Optional.of(UUID.randomUUID()),
                                null,
                                phase));
        assertFalse(Files.exists(report));
    }

    private static List<WriterConfirmation> replies(WriterPhase plan) {
        var replies = new ArrayList<WriterConfirmation>();
        for (int i = 0; i < plan.writers(); i++)
            replies.add(
                    WriterConfirmation.newBuilder()
                            .setWriterId("writer-" + i)
                            .setPreviousWaitUs(plan.loadWaitUs())
                            .setEffectiveWaitUs(plan.replayWaitUs())
                            .setTargetRequests(plan.targetRequests())
                            .setAsyncBatchRows(plan.asyncBatchRows())
                            .build());
        return replies;
    }

    @Test
    public void aMissingZeroOrStaleReceiptCannotStandForAnEffectiveSwitch() throws Exception {
        var request = phase.request("trace", "a".repeat(64));
        var ready =
                WorkloadReady.newBuilder()
                        .setRequest(request)
                        .setAdmission("workload")
                        .addAllConfirmations(replies(phase))
                        .build();
        assertEquals(8, WriterPhase.verify(request, ready).size());
        var last = ready.getConfirmations(7);
        for (var invalid :
                List.of(
                        ready.toBuilder().clearAdmission(),
                        ready.toBuilder().setRequest(phase.request("trace", "b".repeat(64))),
                        ready.toBuilder().setRequest(request.toBuilder().setAttempt("different")),
                        ready.toBuilder().removeConfirmations(7),
                        ready.toBuilder().setConfirmations(7, ready.getConfirmations(6)),
                        ready.toBuilder()
                                .setConfirmations(7, last.toBuilder().clearEffectiveWaitUs()),
                        ready.toBuilder()
                                .setConfirmations(7, last.toBuilder().setPreviousWaitUs(0)),
                        ready.toBuilder()
                                .setConfirmations(7, last.toBuilder().setEffectiveWaitUs(1000)),
                        ready.toBuilder()
                                .setConfirmations(7, last.toBuilder().setTargetRequests(2))))
            assertThrows(IOException.class, () -> WriterPhase.verify(request, invalid.build()));
    }

    private static class Backend implements IndexTestSupport.BlockingBackend {
        final AtomicInteger writes = new AtomicInteger();
        final AtomicInteger reads = new AtomicInteger();
        final AtomicInteger switches = new AtomicInteger();

        public IndexDescription describe() {
            return new IndexDescription(
                    "test",
                    ValueKind.ROW_ID,
                    Acknowledgement.ACK_MEMORY,
                    false,
                    "local memory",
                    "fixture");
        }

        public void write(Mutation row) throws IOException {
            writes.incrementAndGet();
        }

        public List<WriterConfirmation> beginWorkload(WriterPhase plan) throws IOException {
            switches.incrementAndGet();
            return replies(plan);
        }

        public ByteString get(GetRequest request) {
            reads.incrementAndGet();
            return IndexEntry.rowId(1);
        }

        public void scan(ScanRequest request, ValueSink sink) {
            throw new AssertionError();
        }

        public void bind(String binding) {}

        public void flush() {}

        public void close() {}
    }

    private static void await(CountDownLatch latch) throws IOException {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) throw new IOException("Missing test signal");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    private void replay(Path input, IndexServer server, WriterPhase plan, int timeout)
            throws IOException {
        ServiceReplay.run(
                input,
                new ReplayConfig(false, 0, 0, 0, 0, 1, 2, timeout, 1, 1 << 20),
                new ServiceTarget("127.0.0.1:" + server.port(), ValueKind.ROW_ID),
                input.resolve("report.json"),
                null,
                plan);
    }

    @Test(timeout = 30000)
    public void lastBaselineAckAndEveryWriterPrecedeFirstAdmission() throws Exception {
        var input = IndexTestSupport.trace(folder.newFolder().toPath());
        var sidecar = input.resolve("report.json.baseline.json");
        var last = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var transitioning = new CountDownLatch(1);
        var eighth = new CountDownLatch(1);
        var backend =
                new Backend() {
                    public void write(Mutation row) throws IOException {
                        if (writes.incrementAndGet() == 2) {
                            last.countDown();
                            await(release);
                        }
                    }

                    public List<WriterConfirmation> beginWorkload(WriterPhase plan)
                            throws IOException {
                        var result = super.beginWorkload(plan);
                        transitioning.countDown();
                        await(eighth);
                        return result;
                    }
                };
        var pool = Executors.newSingleThreadExecutor();
        try (var server = IndexServer.start(0, backend, IndexTestSupport.execution(), phase)) {
            var result =
                    pool.submit(
                            () -> {
                                replay(input, server, phase, 10);
                                return true;
                            });
            try {
                await(last);
                assertFalse(Files.exists(sidecar));
                assertEquals(0, backend.switches.get());
                release.countDown();
                await(transitioning);
                assertTrue(Files.isRegularFile(sidecar));
                assertEquals(0, backend.reads.get());
                eighth.countDown();
                assertTrue(result.get(10, TimeUnit.SECONDS));
                assertEquals(1, backend.reads.get());
                var report = Files.readString(input.resolve("report.json"));
                assertTrue(report.contains(Digests.sha256(sidecar)));
                assertTrue(report.contains(phase.attempt().toString()));
                var events =
                        Files.readAllLines(input.resolve("report.json.events.jsonl")).stream()
                                .map(
                                        line ->
                                                com.google.gson.JsonParser.parseString(line)
                                                        .getAsJsonObject())
                                .map(event -> event.get("event").getAsString())
                                .filter(event -> !event.equals("sample"))
                                .toList();
                assertEquals(
                        List.of(
                                "phase_end",
                                "writer_transition_started",
                                "writers_confirmed",
                                "phase_start"),
                        events.subList(3, 7));
            } finally {
                release.countDown();
                eighth.countDown();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test(timeout = 30000)
    public void failedTransitionNeverReleasesWorkOrRetries() throws Exception {
        for (String fault :
                List.of(
                        "partial",
                        "duplicate",
                        "failure",
                        "deadline",
                        "wrong-attempt",
                        "no-control")) {
            var input = IndexTestSupport.trace(folder.newFolder().toPath());
            var unblock = new CountDownLatch(1);
            var backend =
                    new Backend() {
                        public List<WriterConfirmation> beginWorkload(WriterPhase plan)
                                throws IOException {
                            var result = super.beginWorkload(plan);
                            switch (fault) {
                                case "partial" -> result.remove(7);
                                case "duplicate" -> result.set(7, result.get(6));
                                case "failure" -> throw new IOException("Writer rejected switch");
                                case "deadline" -> await(unblock);
                                default -> throw new IOException("Unexpected transition");
                            }
                            return result;
                        }
                    };
            WriterPhase selected =
                    switch (fault) {
                        case "wrong-attempt" -> new WriterPhase(UUID.randomUUID(), 8, 1000, 0, 4);
                        case "no-control" -> null;
                        default -> phase;
                    };
            try (var server =
                    IndexServer.start(0, backend, IndexTestSupport.execution(), selected)) {
                try {
                    var error =
                            assertThrows(
                                    IOException.class,
                                    () ->
                                            replay(
                                                    input,
                                                    server,
                                                    phase,
                                                    fault.equals("deadline") ? 1 : 5));
                    if (fault.equals("deadline"))
                        assertTrue(
                                error.toString(), error.toString().contains("DEADLINE_EXCEEDED"));
                    assertFalse(Files.exists(input.resolve("report.json")));
                    assertFalse(
                            Files.readString(input.resolve("report.json.events.jsonl"))
                                    .contains("writers_confirmed"));
                    assertEquals(selected == phase ? 1 : 0, backend.switches.get());
                    assertEquals(0, backend.reads.get());
                } finally {
                    unblock.countDown();
                }
            }
        }
    }
}
