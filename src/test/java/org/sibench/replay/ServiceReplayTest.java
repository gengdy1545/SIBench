package org.sibench.replay;

import static org.junit.Assert.*;
import static org.sibench.adapters.IndexTestSupport.trace;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.Acknowledgement;
import org.sibench.adapters.IndexDescription;
import org.sibench.adapters.IndexTestSupport;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.proto.*;

public class ServiceReplayTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void deploymentDescriptionRejectsWrongValueModeAndMissingEvidence() throws Exception {
        var description =
                new IndexDescription(
                        "fixture",
                        ValueKind.ROW_ID,
                        Acknowledgement.ACK_MEMORY,
                        false,
                        "async persistence",
                        "fixture");
        description.require(ValueKind.ROW_ID);
        assertThrows(IOException.class, () -> description.require(ValueKind.LOCATOR));
        assertThrows(
                IOException.class,
                () ->
                        new IndexDescription(
                                        "fixture",
                                        ValueKind.ROW_ID,
                                        null,
                                        false,
                                        "async persistence",
                                        "fixture")
                                .require(ValueKind.ROW_ID));
        assertThrows(IOException.class, () -> description.require(null));
        var json = new com.google.gson.Gson();
        assertEquals(description, json.fromJson(json.toJson(description), IndexDescription.class));
        for (String field : java.util.List.of("valueKind", "writeAck")) {
            var metadata = json.toJsonTree(description).getAsJsonObject();
            metadata.addProperty(field, "UNKNOWN");
            assertThrows(
                    IOException.class,
                    () ->
                            json.fromJson(metadata, IndexDescription.class)
                                    .require(ValueKind.ROW_ID));
            metadata.remove(field);
            assertThrows(
                    IOException.class,
                    () ->
                            json.fromJson(metadata, IndexDescription.class)
                                    .require(ValueKind.ROW_ID));
        }
    }

    /** Nothing listens on port 1: a supply failure must surface before any service call. */
    private static final ServiceTarget UNREACHABLE =
            new ServiceTarget("127.0.0.1:1", ValueKind.ROW_ID);

    @Test
    public void missingTraceFailsBeforeContactingTheService() {
        Path root = temporary.getRoot().toPath();
        Path report = root.resolve("report.json");
        var error =
                assertThrows(
                        IOException.class,
                        () ->
                                ServiceReplay.run(
                                        root.resolve("missing-trace"),
                                        ReplayTestSupport.fullReplay(true),
                                        UNREACHABLE,
                                        report,
                                        Optional.empty()));
        assertTrue(error.getMessage().contains("Incomplete Trace"));
        assertFalse(Files.exists(report));
        assertEquals(0, temporary.getRoot().list().length);
    }

    @Test
    public void completedBaselineSurvivesWorkloadFailureWithoutClaimingFullReplay()
            throws Exception {
        for (String outcome : List.of("passed", "wrong-result", "failed-write")) {
            var backend =
                    new IndexTestSupport.BlockingBackend() {
                        // Independent baseline writes can run on different service threads.
                        final AtomicInteger writes = new AtomicInteger();

                        public IndexDescription describe() {
                            return new IndexDescription(
                                    "test",
                                    ValueKind.ROW_ID,
                                    Acknowledgement.ACK_MEMORY,
                                    false,
                                    "test memory",
                                    "test");
                        }

                        public void write(Mutation mutation) throws IOException {
                            if (writes.incrementAndGet() == 2 && outcome.equals("failed-write"))
                                throw new IOException("Injected write failure");
                        }

                        public ByteString get(GetRequest request) {
                            return outcome.equals("wrong-result")
                                    ? null
                                    : org.sibench.trace.IndexEntry.rowId(1);
                        }

                        public void scan(ScanRequest request, ValueSink sink) {
                            throw new AssertionError("Unexpected Scan");
                        }

                        public void bind(String binding) {}

                        public void flush() {}

                        public void close() {}
                    };
            Path input = trace(temporary.newFolder().toPath()),
                    report = input.resolve("replay.json");
            try (var server = IndexTestSupport.start(0, backend)) {
                var service = new ServiceTarget("127.0.0.1:" + server.port(), ValueKind.ROW_ID);
                var config =
                        new ReplayConfig(false, 0, 0, 0, 0, 1, 2, 5, 1, 1 << 20, Optional.empty());
                if (outcome.equals("passed"))
                    assertEquals(
                            "passed",
                            ServiceReplay.run(input, config, service, report, Optional.empty())
                                    .get("status"));
                else
                    assertThrows(
                            IOException.class,
                            () ->
                                    ServiceReplay.run(
                                            input, config, service, report, Optional.empty()));
            }
            Path completed = input.resolve("replay.json.baseline.json");
            assertEquals(!outcome.equals("failed-write"), Files.exists(completed));
            assertEquals(outcome.equals("passed"), Files.exists(report));
            Path indexManifest = input.resolve("replay.json.index-manifest.json");
            assertEquals(outcome.equals("passed"), Files.exists(indexManifest));
            if (outcome.equals("passed")) {
                var manifest =
                        com.google.gson.JsonParser.parseString(Files.readString(indexManifest))
                                .getAsJsonObject();
                assertEquals("standalone", manifest.get("execution").getAsString());
                assertFalse(manifest.has("observation_id"));
                assertEquals(
                        org.sibench.config.Digests.sha256(indexManifest),
                        com.google.gson.JsonParser.parseString(Files.readString(report))
                                .getAsJsonObject()
                                .get("index_manifest_sha256")
                                .getAsString());
            }
            if (Files.exists(completed)) {
                var saved =
                        com.google.gson.JsonParser.parseString(Files.readString(completed))
                                .getAsJsonObject();
                assertEquals("baseline_passed", saved.get("status").getAsString());
                assertEquals(2, saved.getAsJsonObject("result").get("operations").getAsInt());
                assertEquals(
                        2,
                        saved.getAsJsonObject("result")
                                .getAsJsonObject("dispatch")
                                .get("completed_operations")
                                .getAsInt());
                assertTrue(saved.get("scope").getAsString().contains("not certified"));
                var trace =
                        com.google.gson.JsonParser.parseString(
                                        Files.readString(input.resolve("manifest.json")))
                                .getAsJsonObject();
                assertEquals(
                        "workload="
                                + trace.get("workload_trace_sha256").getAsString()
                                + " baseline="
                                + trace.get("baseline_trace_sha256").getAsString()
                                + " secondary=false",
                        saved.get("index_binding").getAsString());
                assertEquals(
                        "trace_integrity_and_supply_valid",
                        saved.getAsJsonObject("preflight").get("status").getAsString());
            }
        }
    }

    @Test(timeout = 20000)
    public void slowBaselineDoesNotConsumeWorkloadWindowAndSidecarRecordsOnlyDrainedPrefix()
            throws Exception {
        var operations = new java.util.ArrayList<org.sibench.trace.IndexOperationTrace.Operation>();
        for (int version = 1; version <= 2; version++) {
            operations.add(
                    org.sibench.trace.IndexOperationTrace.transaction(
                            version, 6, version, version, 0));
            operations.add(
                    org.sibench.trace.IndexOperationTrace.search(
                                    version,
                                    1,
                                    0,
                                    org.sibench.trace.IndexOperationTrace.Range.equal(
                                            org.sibench.trace.IndexKey.ofInt(1)),
                                    version - 1,
                                    1,
                                    0)
                            .withTransaction(version, 0)
                            .withWorkUnitId(version));
            operations.add(
                    org.sibench.trace.IndexOperationTrace.write(
                                    version,
                                    3,
                                    1,
                                    0,
                                    org.sibench.trace.IndexKey.ofInt(1),
                                    version,
                                    0,
                                    0,
                                    1)
                            .withTransaction(version, 1)
                            .withWorkUnitId(version)
                            .withExpansion(0, 1));
            operations.add(
                    org.sibench.trace.IndexOperationTrace.transaction(
                            version, 7, version, version, 1));
        }
        Path input = IndexTestSupport.trace(temporary.newFolder().toPath(), 2, 2, operations);
        Path report = input.resolve("timed.json");
        var backend =
                new IndexTestSupport.BlockingBackend() {
                    int writes;

                    public IndexDescription describe() {
                        return new IndexDescription(
                                "test",
                                ValueKind.ROW_ID,
                                Acknowledgement.ACK_MEMORY,
                                false,
                                "test memory",
                                "test");
                    }

                    private void delay(long millis) throws IOException {
                        try {
                            Thread.sleep(millis);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                    }

                    public void write(Mutation mutation) throws IOException {
                        if (++writes <= 2) delay(600);
                    }

                    public ByteString get(GetRequest request) throws IOException {
                        delay(1100);
                        return org.sibench.trace.IndexEntry.rowId(1);
                    }

                    public void scan(ScanRequest request, ValueSink sink) {
                        throw new AssertionError();
                    }

                    public void bind(String binding) {}

                    public void flush() {}

                    public void close() {}
                };
        var observationId = java.util.UUID.randomUUID();
        try (var server = IndexTestSupport.start(0, backend)) {
            var config =
                    new ReplayConfig(
                            false,
                            0,
                            0,
                            0,
                            0,
                            1,
                            1,
                            5,
                            1,
                            1 << 20,
                            Optional.of(new ReplayConfig.WorkloadLimit(1, 5)));
            var observed = new java.util.ArrayList<WriteProbes.Observation>();
            var probes =
                    new WriteProbes.Plan(
                            42,
                            1,
                            2,
                            5,
                            (key, version) ->
                                    new WriteProbes.Answer(
                                            key, 1, org.sibench.trace.IndexEntry.rowId(1), false),
                            observed::add);
            ServiceReplay.run(
                    input,
                    config,
                    new ServiceTarget("127.0.0.1:" + server.port(), ValueKind.ROW_ID),
                    report,
                    Optional.of(observationId),
                    probes,
                    null);
            assertEquals(1, observed.size());
            assertEquals(1, observed.get(0).version());
            assertTrue(observed.get(0).correct());
        }
        var saved =
                com.google.gson.JsonParser.parseString(Files.readString(report)).getAsJsonObject();
        var baseline = saved.getAsJsonObject("result").getAsJsonObject("baseline");
        assertEquals(2, baseline.get("operations").getAsInt());
        assertTrue(baseline.get("seconds").getAsDouble() >= 1.2);
        assertFalse(baseline.has("write_probes"));
        var workload = saved.getAsJsonObject("result").getAsJsonObject("workload");
        assertEquals(1, workload.getAsJsonObject("write_probes").get("confirmed").getAsInt());
        var dispatch = workload.getAsJsonObject("dispatch");
        assertEquals(1, dispatch.get("last_resolved_version").getAsInt());
        assertEquals(2, dispatch.get("completed_operations").getAsInt());
        assertEquals(
                "duration_limit",
                dispatch.getAsJsonObject("workload_window").get("stop_reason").getAsString());
        assertEquals(0.0, workload.get("operations_per_second").getAsDouble(), 0);
        var events =
                Files.readAllLines(report.resolveSibling(report.getFileName() + ".events.jsonl"))
                        .stream()
                        .map(line -> com.google.gson.JsonParser.parseString(line).getAsJsonObject())
                        .toList();
        assertEquals("replay_complete", events.get(events.size() - 1).get("event").getAsString());
        long previous = -1;
        int phaseEnds = 0;
        for (var event : events) {
            assertTrue(event.get("sequence").getAsLong() > previous);
            previous = event.get("sequence").getAsLong();
            if (event.get("event").getAsString().equals("phase_end")) {
                phaseEnds++;
                assertEquals(
                        2, event.getAsJsonObject("client").get("completed_operations").getAsInt());
            }
        }
        assertEquals(2, phaseEnds);
        assertEquals(1, dispatch.getAsJsonObject("search_latency").get("count").getAsInt());
        var manifest =
                com.google.gson.JsonParser.parseString(
                                Files.readString(input.resolve("timed.json.index-manifest.json")))
                        .getAsJsonObject();
        assertEquals("observed", manifest.get("execution").getAsString());
        assertEquals(observationId.toString(), manifest.get("observation_id").getAsString());
        assertEquals(
                org.sibench.config.Digests.sha256(input.resolve("timed.json.baseline.json")),
                saved.get("baseline_sha256").getAsString());
        assertEquals(1, manifest.get("last_source_version").getAsInt());
        assertEquals(
                2,
                saved.getAsJsonObject("preflight")
                        .getAsJsonObject("workload")
                        .get("last_resolved_version")
                        .getAsInt());
    }

    @Test(timeout = 5000)
    public void queuedSampleCannotFollowCompletion() throws Exception {
        Path report = temporary.getRoot().toPath().resolve("queued.json");
        try (var telemetry = new ReplayTelemetry(report)) {
            var ready = new java.util.concurrent.CountDownLatch(1);
            var sample =
                    new java.util.concurrent.FutureTask<Void>(
                            () -> {
                                ready.countDown();
                                telemetry.sample();
                                return null;
                            });
            synchronized (telemetry) {
                new Thread(sample).start();
                ready.await();
                telemetry.complete();
            }
            sample.get();
        }
        var events = Files.readAllLines(report.resolveSibling("queued.json.events.jsonl"));
        assertEquals(2, events.size());
        assertTrue(events.get(1).contains("replay_complete"));
    }

    @Test
    public void existingBaselineReportRejectsReplayBeforeReadingTheTrace() throws Exception {
        Path root = temporary.getRoot().toPath(), report = root.resolve("replay.json");
        Path completed = root.resolve("replay.json.baseline.json");
        Files.writeString(completed, "retained evidence");
        var error =
                assertThrows(
                        IOException.class,
                        () ->
                                ServiceReplay.run(
                                        root.resolve("missing"),
                                        new ReplayConfig(
                                                false,
                                                0,
                                                0,
                                                0,
                                                0,
                                                1,
                                                2,
                                                5,
                                                1,
                                                1 << 20,
                                                Optional.empty()),
                                        UNREACHABLE,
                                        report,
                                        Optional.empty()));
        assertTrue(error.getMessage().contains("Baseline report already exists"));
        assertEquals("retained evidence", Files.readString(completed));
    }
}
