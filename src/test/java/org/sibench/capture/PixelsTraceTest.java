package org.sibench.capture;

import static org.junit.Assert.*;
import static org.sibench.trace.IndexOperationTrace.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.schema.SourceSchema;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.ProtoTrace;
import org.sibench.trace.WorkUnits;

public class PixelsTraceTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private static final long TABLE = 7, INDEX = 9, MARKER = 8;

    private PixelsTrace trace() throws IOException {
        var source =
                SourceSchema.of("sysbench", Path.of("benchmark/sysbench"), Map.of("tables", 1L));
        var trace = new PixelsTrace(temporary.newFolder().toPath().resolve("trace"), source, null);
        trace.register(
                Map.of(
                        TABLE,
                        new PixelsTrace.Table("sbtest1", 1, INDEX, "int"),
                        MARKER,
                        new PixelsTrace.Table("sibench_marker", 0, 10, "bigint")));
        return trace;
    }

    private static PixelsTrace.Fact fact(int kind, long timestamp, int key, long rowId) {
        return new PixelsTrace.Fact(
                kind,
                TABLE,
                INDEX,
                timestamp,
                ByteBuffer.allocate(4).putInt(key).array(),
                rowId,
                kind == PixelsTrace.PUT || kind == PixelsTrace.UPDATE ? 40 + key : 0,
                2,
                5);
    }

    private static List<Operation> workload(Map<String, Object> manifest) throws IOException {
        @SuppressWarnings("unchecked")
        var file =
                (Map<String, Object>)
                        ((Map<String, Object>) manifest.get("proto_files")).get("workload");
        var operations = new ArrayList<Operation>();
        ProtoTrace.read(
                Path.of((String) manifest.get("trace_directory")).resolve("workload.pb.zst"),
                (String) file.get("sha256"),
                (String) file.get("logical_sha256"),
                operations::add);
        return operations;
    }

    @Test
    public void zeroRowBaselineStillRequiresARegisteredTable() throws Exception {
        try (var trace = trace()) {
            trace.finishBaseline(Map.of("sbtest1", 0L));
            trace.finish();
        }
        try (var trace = trace()) {
            assertThrows(
                    IOException.class, () -> trace.finishBaseline(Map.of("missing_table", 0L)));
        }
    }

    @Test
    public void emptyAppliedTransactionsKeepDistinctSourceEventsAndVersions() throws Exception {
        Path directory = temporary.newFolder().toPath().resolve("trace");
        var source =
                SourceSchema.of("sysbench", Path.of("benchmark/sysbench"), Map.of("tables", 1L));
        try (var trace = new PixelsTrace(directory, source, null)) {
            trace.register(Map.of(TABLE, new PixelsTrace.Table("sbtest1", 1, INDEX, "int")));
            trace.fact(fact(PixelsTrace.PUT, 3, 1, 100));
            trace.finishBaseline(Map.of("sbtest1", 1L));
            for (long timestamp : List.of(10L, 11L, 12L, 13L)) {
                trace.begin(timestamp);
                if (timestamp == 12) {
                    trace.fact(fact(PixelsTrace.LOOKUP, timestamp, 1, 100));
                    trace.fact(fact(PixelsTrace.UPDATE, timestamp, 1, 101));
                }
                trace.commit(timestamp);
                trace.covered(trace.committedSnapshot());
            }
            trace.finish();
            var manifest = new java.util.LinkedHashMap<>(trace.publish(Map.of(), 2));
            manifest.put("trace_directory", directory.toString());
            assertEquals(4L, manifest.get("source_work_units"));
            assertEquals(4L, manifest.get("committed_transactions"));
            assertEquals(2L, manifest.get("workload_operations"));
            var catalog = WorkUnits.read(directory);
            assertArrayEquals(
                    new long[] {1, 2, 3, 5},
                    java.util.stream.LongStream.rangeClosed(1, 4)
                            .map(catalog::firstEvent)
                            .toArray());
            var requests =
                    workload(manifest).stream()
                            .filter(o -> o.kind() == SEARCH || isMutation(o))
                            .toList();
            assertEquals(List.of(3L, 4L), requests.stream().map(Operation::sourceEvent).toList());
            assertEquals(List.of(3L, 3L), requests.stream().map(Operation::workUnitId).toList());
            assertEquals(
                    "passed",
                    org.sibench.replay.ReferenceReplay.run(
                                    directory,
                                    new org.sibench.replay.ReplayConfig(
                                            false, 0, 0, 0, 0, 1, 4096, 60, 1, 1 << 20),
                                    directory.resolve("reference.json"))
                            .get("status"));
        }
    }

    @Test
    public void minimumCountsOnlyExportedRequestsAndGatesPublicationWithoutTruncating()
            throws Exception {
        for (long minimum : new long[] {1, 3, 4}) {
            Path parent = temporary.newFolder().toPath(), directory = parent.resolve("trace");
            var source =
                    SourceSchema.of(
                            "sysbench", Path.of("benchmark/sysbench"), Map.of("tables", 1L));
            try (var trace = new PixelsTrace(directory, source, null)) {
                trace.register(
                        Map.of(
                                TABLE,
                                new PixelsTrace.Table("sbtest1", 1, INDEX, "int"),
                                MARKER,
                                new PixelsTrace.Table("sibench_marker", 0, 10, "bigint")));
                trace.fact(fact(PixelsTrace.PUT, 3, 1, 100));
                trace.finishBaseline(Map.of("sbtest1", 1L));
                trace.begin(10);
                trace.fact(fact(PixelsTrace.PUT, 10, 2, 200));
                trace.fact(
                        fact(PixelsTrace.UPDATE, 10, 2, 201)); // One exported Put after coalescing.
                trace.commit(10);
                trace.covered(trace.committedSnapshot());
                trace.begin(12);
                trace.fact(fact(PixelsTrace.LOOKUP, 12, 1, 100));
                trace.fact(fact(PixelsTrace.UPDATE, 12, 1, 101));
                trace.commit(12);
                trace.covered(trace.committedSnapshot());
                trace.begin(13);
                trace.fact(
                        new PixelsTrace.Fact(
                                PixelsTrace.PUT,
                                MARKER,
                                10,
                                13,
                                ByteBuffer.allocate(8).putLong(1).array(),
                                1,
                                1,
                                0,
                                0));
                trace.commit(13);
                trace.covered(trace.committedSnapshot());
                trace.finish();
                if (minimum > 3) {
                    // The failure reports the exported and required request counts.
                    var shortfall =
                            assertThrows(IOException.class, () -> trace.publish(Map.of(), minimum))
                                    .getMessage();
                    assertTrue(
                            shortfall,
                            shortfall.contains("minimum") && shortfall.contains("3 / 4"));
                    assertFalse(java.nio.file.Files.exists(directory.resolve("manifest.json")));
                    assertTrue(java.nio.file.Files.exists(directory.resolve("INCOMPLETE")));
                } else {
                    var manifest = trace.publish(Map.of(), minimum);
                    assertEquals(3L, manifest.get("workload_operations"));
                    assertEquals(2L, manifest.get("committed_transactions"));
                    assertEquals(
                            Map.of("minimum_requests", minimum, "effective_requests", 3L),
                            ((Map<?, ?>) manifest.get("source_evidence")).get("request_minimum"));
                    assertEquals(
                            "passed",
                            org.sibench.replay.ReferenceReplay.run(
                                            directory,
                                            new org.sibench.replay.ReplayConfig(
                                                    false, 0, 0, 0, 0, 1, 4096, 60, 1, 1 << 20),
                                            parent.resolve("reference.json"))
                                    .get("status"));
                }
            }
        }
    }

    @Test
    public void emptyTraceTablesRequireAnExplicitValidDeclaration() throws Exception {
        try (var trace = trace()) {
            trace.finishBaseline(Map.of("sbtest1", 0L));
            trace.finish();
            trace.publish(Map.of(), 0);
        }
        Path directory =
                temporary
                        .getRoot()
                        .toPath()
                        .resolve(temporary.getRoot().list()[0])
                        .resolve("trace");
        var config =
                new org.sibench.replay.ReplayConfig(false, 0, 0, 0, 0, 1, 4096, 60, 1, 1 << 20);
        org.sibench.replay.ReplayInput.check(directory, config);
        var document = org.sibench.trace.TraceManifest.read(directory);
        for (String declaration :
                List.of("[]", "[\"unknown\"]", "[\"sbtest1\",\"sbtest1\"]", "123")) {
            var changed = document.deepCopy();
            changed.add(
                    "empty_baseline_tables", com.google.gson.JsonParser.parseString(declaration));
            java.nio.file.Files.writeString(directory.resolve("manifest.json"), changed.toString());
            assertThrows(
                    IOException.class,
                    () -> org.sibench.replay.ReplayInput.check(directory, config));
        }
        document.remove("empty_baseline_tables");
        java.nio.file.Files.writeString(directory.resolve("manifest.json"), document.toString());
        assertThrows(
                IOException.class, () -> org.sibench.replay.ReplayInput.check(directory, config));
    }

    @Test
    public void exportsInBeginOrderWithSnapshotReadsLocatorsAndCoalescedWrites() throws Exception {
        var trace = trace();
        Path directory =
                temporary
                        .getRoot()
                        .toPath()
                        .resolve(temporary.getRoot().list()[0])
                        .resolve("trace");
        // LOAD: two baseline rows at the LOAD timestamp; the count must match the source exactly.
        trace.fact(fact(PixelsTrace.PUT, 3, 1, 100));
        trace.fact(fact(PixelsTrace.PUT, 3, 2, 101));
        trace.finishBaseline(Map.of("sbtest1", 2L));
        trace.begin(10);
        trace.begin(11);
        trace.begin(12);
        trace.begin(13);
        // The later transaction's facts and commit arrive first, but it waits for its predecessor.
        trace.fact(fact(PixelsTrace.PUT, 11, 5, 200));
        trace.commit(11);
        trace.covered(trace.committedSnapshot());
        assertEquals(0, trace.version());
        trace.fact(fact(PixelsTrace.LOOKUP, 10, 1, 100));
        trace.fact(fact(PixelsTrace.UPDATE, 10, 1, 201));
        // Multiple writes of one key keep its final committed identity.
        trace.fact(fact(PixelsTrace.PUT, 12, 7, 300));
        trace.fact(fact(PixelsTrace.UPDATE, 12, 7, 301));
        trace.fact(
                new PixelsTrace.Fact(
                        PixelsTrace.PUT,
                        MARKER,
                        10,
                        13,
                        ByteBuffer.allocate(8).putLong(4).array(),
                        1,
                        1,
                        0,
                        0));
        for (long timestamp : List.of(10L, 12L, 13L)) trace.commit(timestamp);
        trace.covered(trace.committedSnapshot());
        assertEquals(3, trace.version());
        trace.finish();
        var manifest = new java.util.LinkedHashMap<>(trace.publish(Map.of(), 0));
        assertEquals(1L, ((Number) manifest.get("window_markers")).longValue());
        manifest.put("trace_directory", directory.toString());
        assertEquals(List.of("row_id", "locator"), manifest.get("value_kinds"));
        assertEquals(3L, manifest.get("last_resolved_version"));

        var operations = workload(manifest);
        var kinds =
                operations.stream()
                        .map(operation -> kindName(operation.kind()) + "@" + operation.version())
                        .toList();
        // Version 1 is source timestamp 10: the snapshot read of key 1 sees the baseline (read
        // point 0).
        assertEquals(
                List.of(
                        "transaction_begin@1",
                        "search@0",
                        "upsert@1",
                        "transaction_commit@1",
                        "transaction_begin@2",
                        "upsert@2",
                        "transaction_commit@2",
                        "transaction_begin@3",
                        "upsert@3",
                        "transaction_commit@3"),
                kinds);
        Operation read = operations.get(1);
        assertEquals(0, read.readTimestamp());
        assertEquals(1, read.expectedCount());
        assertEquals(IndexKey.ofInt(1), read.lower());
        Operation update = operations.get(2);
        assertEquals(201, update.rowId());
        assertEquals(41, update.file());
        assertEquals((2L << 32) | 5, update.position());
        assertEquals(IndexKey.ofInt(5), operations.get(5).key());
        // The intermediate insert of key 7 is coalesced into its update.
        assertEquals(301, operations.get(8).rowId());
        @SuppressWarnings("unchecked")
        var projection =
                (Map<String, Object>)
                        ((Map<String, Object>)
                                        ((Map<String, Object>)
                                                        ((Map<String, Object>)
                                                                        manifest.get("proto_files"))
                                                                .get("workload"))
                                                .get("statistics"))
                                .get("source_projection");
        assertEquals(1L, projection.get("coalesced_writes"));
    }

    @Test
    public void aReadOfAnEarlierLocalWriteRetainsItsIntermediateIdentity() throws Exception {
        var trace = trace();
        trace.fact(fact(PixelsTrace.PUT, 3, 1, 100));
        trace.finishBaseline(Map.of("sbtest1", 1L));
        trace.begin(10);
        trace.fact(fact(PixelsTrace.PUT, 10, 7, 300));
        trace.fact(fact(PixelsTrace.LOOKUP, 10, 7, 300));
        trace.fact(fact(PixelsTrace.UPDATE, 10, 7, 301));
        trace.commit(10);
        trace.covered(trace.committedSnapshot());
        trace.finish();
        var manifest = new java.util.LinkedHashMap<>(trace.publish(Map.of(), 0));
        Path directory =
                temporary
                        .getRoot()
                        .toPath()
                        .resolve(temporary.getRoot().list()[0])
                        .resolve("trace");
        manifest.put("trace_directory", directory.toString());
        var operations = workload(manifest);
        var read = operations.stream().filter(o -> o.kind() == SEARCH).findFirst().orElseThrow();
        assertEquals(300, read.localWrites().get(0).rowId());
        assertEquals(
                301,
                operations.stream()
                        .filter(IndexOperationTrace::isMutation)
                        .findFirst()
                        .orElseThrow()
                        .rowId());
        assertEquals(
                "passed",
                org.sibench.replay.ReferenceReplay.run(
                                directory,
                                new org.sibench.replay.ReplayConfig(
                                        false, 0, 0, 0, 0, 1, 4096, 60, 1, 1 << 20),
                                directory.resolve("reference.json"))
                        .get("status"));
    }

    @Test
    public void rejectsIncompleteBaselineUnsupportedCallsAndUnresolvedTransactions()
            throws Exception {
        var trace = trace();
        trace.fact(fact(PixelsTrace.PUT, 3, 1, 100));
        assertThrows(IOException.class, () -> trace.finishBaseline(Map.of("sbtest1", 2L)));
        assertThrows(IOException.class, () -> trace.fact(fact(PixelsTrace.LOOKUP, 3, 1, 100)));
        assertThrows(
                IOException.class,
                () ->
                        trace.fact(
                                new PixelsTrace.Fact(
                                        PixelsTrace.UNSUPPORTED,
                                        0,
                                        0,
                                        0,
                                        "purgeEntries"
                                                .getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                        -1,
                                        0,
                                        0,
                                        0)));

        var workload = trace();
        workload.finishBaseline(Map.of("sbtest1", 0L));
        workload.begin(5);
        assertThrows(IOException.class, () -> workload.begin(5));
        assertThrows(IOException.class, () -> workload.commit(6));
        assertThrows(IOException.class, workload::finish);
        workload.commit(5);
        workload.covered(Set.of(5L));
        workload.close();
    }

    /**
     * A source change Pixels could not resolve, or a resolution without its change, diverges from
     * the source.
     */
    @Test
    public void keyResolutionMustMatchTheAppliedChange() throws Exception {
        List<List<PixelsTrace.Fact>> divergent =
                List.of(
                        List.of(fact(PixelsTrace.LOOKUP, 10, 1, -1)),
                        List.of(fact(PixelsTrace.LOOKUP, 10, 1, 100)),
                        List.of(
                                fact(PixelsTrace.LOOKUP, 10, 1, -1),
                                fact(PixelsTrace.UPDATE, 10, 1, 201)),
                        List.of(
                                fact(PixelsTrace.LOOKUP, 10, 1, 100),
                                fact(PixelsTrace.PUT, 10, 1, 201)),
                        List.of(
                                fact(PixelsTrace.LOOKUP, 10, 1, 100),
                                fact(PixelsTrace.LOOKUP, 10, 1, 100),
                                fact(PixelsTrace.DELETE, 10, 1, 100)));
        for (var facts : divergent) {
            var trace = trace();
            trace.fact(fact(PixelsTrace.PUT, 3, 1, 100));
            trace.finishBaseline(Map.of("sbtest1", 1L));
            trace.begin(10);
            for (var fact : facts) trace.fact(fact);
            trace.commit(10);
            assertThrows(
                    facts.toString(),
                    IOException.class,
                    () -> trace.covered(trace.committedSnapshot()));
            // The failed export leaves its transaction open; closing then reports it as incomplete.
            assertThrows(IOException.class, trace::close);
        }
    }

    @Test
    public void mixedMarkerTransactionIsRejected() throws Exception {
        var trace = trace();
        trace.finishBaseline(Map.of("sbtest1", 0L));
        trace.begin(4);
        trace.fact(fact(PixelsTrace.PUT, 4, 1, 10));
        trace.fact(
                new PixelsTrace.Fact(
                        PixelsTrace.PUT,
                        MARKER,
                        10,
                        4,
                        ByteBuffer.allocate(8).putLong(1).array(),
                        1,
                        1,
                        0,
                        0));
        trace.commit(4);
        assertThrows(IOException.class, () -> trace.covered(trace.committedSnapshot()));
        trace.close();
    }

    @Test
    public void deleteAndReinsertKeepTheTombstoneAndNewRowIdentityInBothValueModes()
            throws Exception {
        var trace = trace();
        trace.fact(fact(PixelsTrace.PUT, 3, 1, 0));
        trace.finishBaseline(Map.of("sbtest1", 1L));
        trace.begin(10);
        trace.fact(fact(PixelsTrace.LOOKUP, 10, 1, 0));
        trace.fact(fact(PixelsTrace.DELETE, 10, 1, 0));
        trace.commit(10);
        trace.covered(trace.committedSnapshot());
        trace.begin(11);
        trace.fact(fact(PixelsTrace.LOOKUP, 11, 1, -1));
        trace.fact(fact(PixelsTrace.PUT, 11, 1, 7));
        trace.commit(11);
        trace.covered(trace.committedSnapshot());
        trace.finish();
        Path directory =
                temporary
                        .getRoot()
                        .toPath()
                        .resolve(temporary.getRoot().list()[0])
                        .resolve("trace");
        var manifest = new java.util.LinkedHashMap<>(trace.publish(Map.of(), 0));
        manifest.put("trace_directory", directory.toString());
        var operations = workload(manifest);
        assertEquals(LOGICAL_DELETE, operations.get(2).kind());
        assertEquals(0, operations.get(2).rowId());
        assertEquals(0, operations.get(5).expectedCount());
        assertEquals(1, operations.get(5).readTimestamp());
        assertEquals(7, operations.get(6).rowId());
        assertEquals(2, operations.get(6).version());
        var report =
                org.sibench.replay.ReferenceReplay.run(
                        directory,
                        new org.sibench.replay.ReplayConfig(
                                false, 0, 0, 0, 0, 1, 4096, 60, 1, 1 << 20),
                        temporary.newFolder().toPath().resolve("report.json"));
        assertEquals("passed", report.get("status"));
        assertEquals(2, ((List<?>) report.get("results")).size());
    }
}
