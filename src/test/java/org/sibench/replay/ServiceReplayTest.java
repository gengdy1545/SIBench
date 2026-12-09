package org.sibench.replay;

import static org.junit.Assert.*;
import static org.sibench.adapters.IndexTestSupport.trace;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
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
                                        new ReplayConfig(true, 0, 0, 0, 0, 1, 4096, 60, 1, 1 << 20),
                                        UNREACHABLE,
                                        report));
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

                        public void write(Mutation mutation) throws IOException {
                            if (++writes == 2 && outcome.equals("failed-write"))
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
                var config = new ReplayConfig(false, 0, 0, 0, 0, 1, 2, 5, 1, 1 << 20);
                if (outcome.equals("passed"))
                    assertEquals(
                            "passed",
                            ServiceReplay.run(input, config, service, report).get("status"));
                else
                    assertThrows(
                            IOException.class,
                            () -> ServiceReplay.run(input, config, service, report));
            }
            Path completed = input.resolve("replay.json.baseline.json");
            assertEquals(!outcome.equals("failed-write"), Files.exists(completed));
            assertEquals(outcome.equals("passed"), Files.exists(report));
            Path indexManifest = input.resolve("replay.json.index-manifest.json");
            assertEquals(outcome.equals("passed"), Files.exists(indexManifest));
            if (outcome.equals("passed"))
                assertEquals(
                        org.sibench.config.Digests.sha256(indexManifest),
                        com.google.gson.JsonParser.parseString(Files.readString(report))
                                .getAsJsonObject()
                                .get("index_manifest_sha256")
                                .getAsString());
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
                                        new ReplayConfig(false, 0, 0, 0, 0, 1, 2, 5, 1, 1 << 20),
                                        UNREACHABLE,
                                        report));
        assertTrue(error.getMessage().contains("Baseline report already exists"));
        assertEquals("retained evidence", Files.readString(completed));
    }
}
