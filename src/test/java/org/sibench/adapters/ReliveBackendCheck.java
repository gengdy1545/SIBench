package org.sibench.adapters;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.proto.*;
import org.sibench.replay.GrpcService;
import org.sibench.replay.TraceRequests;
import org.sibench.trace.IndexEntry;
import org.sibench.trace.IndexKey;

/**
 * Explicit check of the embedded Relive backend on a mounted CFS directory and a
 * DynamoDB-compatible endpoint: -Dsibench.relive.cfs=DIR -Dsibench.relive.dynamodb=URL, with AWS
 * signing variables set.
 */
public class ReliveBackendCheck {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private Path clientConfig() throws IOException {
        return clientConfig("");
    }

    /** {@code extra}: further top-level settings, such as a small segment size. */
    private Path clientConfig(String extra) throws IOException {
        Path cfs =
                Files.createDirectories(
                        Path.of(required("sibench.relive.cfs"))
                                .resolve(UUID.randomUUID().toString()));
        Path config = Files.createTempFile(temporary.getRoot().toPath(), "relive-client", ".yaml");
        Files.writeString(
                config,
                """
                cfs_root: %s
                index: check
                shards: [default]
                metastore:
                  backend: dynamodb
                  endpoint: %s
                  region: us-east-1
                  table: relive_sibench_check
                  namespace: %s
                  access_key_env: AWS_ACCESS_KEY_ID
                  secret_key_env: AWS_SECRET_ACCESS_KEY
                %s"""
                        .formatted(
                                cfs,
                                required("sibench.relive.dynamodb"),
                                UUID.randomUUID(),
                                extra));
        return config;
    }

    private static String required(String name) {
        String value = System.getProperty(name);
        if (value == null || value.isBlank())
            throw new IllegalArgumentException("Required property: " + name);
        return value;
    }

    @Test
    public void closePreservesCountersFromAllClients() throws Exception {
        var backend = new ReliveBackend(clientConfig(), 2, ValueKind.ROW_ID);
        try (backend) {
            assertTrue(backend.closedStatistics().isEmpty());
        }
        var after = backend.closedStatistics();
        assertEquals(2, after.get("clients"));
        assertEquals(0L, after.get("seal_failures"));
        assertTrue((long) after.get("metadata_requests") > 0);
        backend.close();
        assertSame(after, backend.closedStatistics());
    }

    @Test(timeout = 120_000)
    public void onlyTheConfirmedWorkloadUsesTheQueue() throws Exception {
        var plan = new WriterPhase(UUID.randomUUID(), 2, 1000, 0, 4, 8);
        var config = clientConfig("group_commit: {max_wait_us: 1000, target_requests: 4}\n");
        var backend = ReliveBackend.phased(config, 2, ValueKind.ROW_ID, plan);
        try (backend) {
            backend.bind("trace");
            backend.writeAsync(put(1, 1, 10)).join();
            backend.writeAsync(put(2, 1, 20)).join();
            assertEquals(0, backend.statistics().get("async_batch_rows"));
            var request = plan.request("trace", "a".repeat(64));
            var ready =
                    WorkloadReady.newBuilder()
                            .setRequest(request)
                            .setAdmission("workload")
                            .addAllConfirmations(backend.beginWorkload(plan))
                            .build();
            assertEquals(2, WriterPhase.verify(request, ready).size());
            assertEquals(8, backend.statistics().get("async_batch_rows"));
            backend.writeAsync(put(1, 2, 11)).join();
            assertEquals(IndexEntry.rowId(10), backend.get(get(1, 1)));
            assertEquals(IndexEntry.rowId(11), backend.get(get(1, 2)));
            assertThrows(IOException.class, () -> backend.beginWorkload(plan));
        }
        assertEquals(8, backend.closedStatistics().get("async_batch_rows"));
    }

    @Test(timeout = 120_000)
    public void mismatchedQueuePlanPoisonsTheAttemptWithoutSynchronousFallback() throws Exception {
        var attempt = UUID.randomUUID();
        var plan = new WriterPhase(attempt, 1, 0, 0, 4, 8);
        var wrong = new WriterPhase(attempt, 1, 0, 0, 4);
        try (var backend = ReliveBackend.phased(clientConfig(), 1, ValueKind.ROW_ID, plan)) {
            backend.writeAsync(put(1, 1, 10)).join();
            assertThrows(IOException.class, () -> backend.beginWorkload(wrong));
            assertThrows(IOException.class, () -> backend.beginWorkload(plan));
            assertThrows(IOException.class, () -> backend.writeAsync(put(2, 2, 20)));
            assertThrows(IOException.class, () -> backend.get(get(1, 1)));
            assertEquals(0, backend.statistics().get("async_batch_rows"));
            assertEquals(1L, backend.statistics().get("write_parts"));
        }
    }

    @Test(timeout = 120_000)
    public void historyBindingAndPrivateWritesAcrossIndependentClients() throws Exception {
        Path config = clientConfig();
        try (var backend = new ReliveBackend(config, 4, ValueKind.ROW_ID)) {
            // Every RPC binds; the first calls arrive concurrently.
            var pool = java.util.concurrent.Executors.newFixedThreadPool(16);
            try {
                var calls = new java.util.ArrayList<java.util.concurrent.Future<?>>();
                for (int i = 0; i < 64; i++)
                    calls.add(
                            pool.submit(
                                    () -> {
                                        backend.bind("trace-a");
                                        return null;
                                    }));
                for (var call : calls) call.get(30, TimeUnit.SECONDS);
            } finally {
                pool.shutdownNow();
            }

            var key = ByteString.copyFrom(IndexKey.ofInt(9).bytes());
            var put =
                    Mutation.newBuilder()
                            .setPut(
                                    PutRequest.newBuilder()
                                            .setKey(key)
                                            .setTs(10)
                                            .setValue(IndexEntry.rowId(90)))
                            .build();
            backend.writeAsync(put).join();
            var local =
                    Mutation.newBuilder().setDelete(DeleteRequest.newBuilder().setKey(key)).build();
            assertNull(
                    backend.get(
                            GetRequest.newBuilder()
                                    .setKey(key)
                                    .setReadTs(10)
                                    .addLocalWrites(local)
                                    .build()));
            assertEquals(
                    IndexEntry.rowId(90),
                    backend.get(GetRequest.newBuilder().setKey(key).setReadTs(10).build()));
            assertNull(backend.get(GetRequest.newBuilder().setKey(key).setReadTs(9).build()));
            var empty = ByteString.EMPTY;
            backend.writeAsync(
                            Mutation.newBuilder()
                                    .setPut(
                                            PutRequest.newBuilder()
                                                    .setKey(empty)
                                                    .setTs(1)
                                                    .setValue(ByteString.EMPTY))
                                    .build())
                    .join();
            assertEquals(
                    ByteString.EMPTY,
                    backend.get(GetRequest.newBuilder().setKey(empty).setReadTs(1).build()));
            assertEquals(
                    List.of(IndexEntry.rowId(90)),
                    IndexTestSupport.scan(
                            backend,
                            ScanRequest.newBuilder()
                                    .setStartKey(key)
                                    .setReadTs(20)
                                    .setLimit(1)
                                    .build()));
        }
        try (var reopened = new ReliveBackend(config, 1, ValueKind.ROW_ID);
                var foreign = new ReliveBackend(config, 1, ValueKind.ROW_ID)) {
            reopened.bind("trace-a");
            assertThrows(IOException.class, () -> foreign.bind("trace-b"));
        }
    }

    @Test(timeout = 180_000)
    public void grpcPreservesValuesAcrossIndependentBackendsAndReopening() throws Exception {
        Path config = clientConfig();
        try (var writerBackend = new ReliveBackend(config, 2, ValueKind.ROW_ID);
                var readerBackend = new ReliveBackend(config, 2, ValueKind.ROW_ID);
                var writerServer = IndexTestSupport.start(0, writerBackend);
                var readerServer = IndexTestSupport.start(0, readerBackend)) {
            var writerChannel = IndexTestSupport.channel(writerServer.port());
            var readerChannel = IndexTestSupport.channel(readerServer.port());
            try {
                var writer =
                        IndexServiceCheck.bound(writerChannel, "trace-grpc", ValueKind.ROW_ID)
                                .withDeadlineAfter(30, TimeUnit.SECONDS);
                var reader =
                        IndexServiceCheck.bound(readerChannel, "trace-grpc", ValueKind.ROW_ID)
                                .withDeadlineAfter(30, TimeUnit.SECONDS);
                IndexServiceCheck.check(writer, reader);
                for (var rejected :
                        List.of(
                                IndexServiceCheck.bound(writerChannel, "foreign", ValueKind.ROW_ID),
                                IndexServiceCheck.bound(
                                        writerChannel, "trace-grpc", ValueKind.LOCATOR))) {
                    var error =
                            assertThrows(
                                    StatusRuntimeException.class,
                                    () ->
                                            rejected.withDeadlineAfter(30, TimeUnit.SECONDS)
                                                    .put(
                                                            IndexServiceCheck.put(
                                                                            "rejected",
                                                                            1,
                                                                            "must-not-exist")
                                                                    .getPut()));
                    assertEquals(Status.Code.FAILED_PRECONDITION, error.getStatus().getCode());
                }
                assertFalse(reader.get(IndexServiceCheck.get("rejected", 45)).hasValue());
            } finally {
                writerChannel.shutdownNow();
                readerChannel.shutdownNow();
            }
        }
        try (var backend = new ReliveBackend(config, 1, ValueKind.ROW_ID);
                var server = IndexTestSupport.start(0, backend)) {
            var channel = IndexTestSupport.channel(server.port());
            try {
                var reader =
                        IndexServiceCheck.bound(channel, "trace-grpc", ValueKind.ROW_ID)
                                .withDeadlineAfter(30, TimeUnit.SECONDS);
                IndexServiceCheck.history(reader);
                assertTrue(reader.get(IndexServiceCheck.get("empty", 45)).hasValue());
                assertEquals(
                        ByteString.EMPTY,
                        reader.get(IndexServiceCheck.get("empty", 45)).getValue());
                assertFalse(reader.get(IndexServiceCheck.get("ab", 45)).hasValue());
                var error =
                        assertThrows(
                                StatusRuntimeException.class,
                                () ->
                                        IndexServiceCheck.bound(
                                                        channel, "foreign", ValueKind.ROW_ID)
                                                .withDeadlineAfter(30, TimeUnit.SECONDS)
                                                .get(IndexServiceCheck.get("a", 45)));
                assertEquals(Status.Code.FAILED_PRECONDITION, error.getStatus().getCode());
            } finally {
                channel.shutdownNow();
            }
        }
    }

    private static ByteString key(int number) {
        return ByteString.copyFrom(IndexKey.ofInt(number).bytes());
    }

    private static Mutation put(int key, long ts, long row) {
        return Mutation.newBuilder()
                .setPut(
                        PutRequest.newBuilder()
                                .setKey(key(key))
                                .setTs(ts)
                                .setValue(IndexEntry.rowId(row)))
                .build();
    }

    private static Mutation delete(int key, long ts) {
        return Mutation.newBuilder()
                .setDelete(DeleteRequest.newBuilder().setKey(key(key)).setTs(ts))
                .build();
    }

    private static GetRequest get(int key, long ts) {
        return GetRequest.newBuilder().setKey(key(key)).setReadTs(ts).build();
    }

    /**
     * ACKed writes remain visible through rotations and independent clients, at the requested
     * version.
     */
    @Test(timeout = 300_000)
    public void acknowledgedWritesKeepHistoryAcrossRotationsAndClients() throws Exception {
        Path config = clientConfig("segment_bytes: 65536\nmax_record_bytes: 65536\n");
        try (var backend = new ReliveBackend(config, 4, ValueKind.ROW_ID);
                var reader = new ReliveBackend(config, 2, ValueKind.ROW_ID)) {
            backend.bind("trace-visibility");
            reader.bind("trace-visibility");
            for (int version = 0; version <= 3; version++)
                backend.writeAsync(
                                version == 2 ? delete(7, version) : put(7, version, 70 + version))
                        .join();
            for (var read : List.of(backend, reader)) {
                for (int ts = 0; ts <= 5; ts++) {
                    var value = read.get(get(7, ts));
                    if (ts == 2) assertNull("a deletion stays visible", value);
                    else assertEquals(IndexEntry.rowId(ts < 2 ? 70 + ts : 73), value);
                }
                var hidden =
                        get(7, 5).toBuilder()
                                .addLocalWrites(
                                        Mutation.newBuilder()
                                                .setDelete(
                                                        DeleteRequest.newBuilder().setKey(key(7))))
                                .build();
                assertNull(read.get(hidden));
                assertEquals(
                        List.of(IndexEntry.rowId(73)),
                        IndexTestSupport.scan(read, ScanRequest.newBuilder().setReadTs(5).build()));
            }
            // Record limits split a batch; later reads must see every acknowledged part.
            var rows = new java.util.ArrayList<Mutation>();
            for (int i = 0; i < 3_000; i++) rows.add(put(1_000 + i, 10, i));
            long parts = (long) backend.statistics().get("write_parts");
            long rotations = (long) backend.statistics().get("rotations");
            backend.writeBatchAsync(rows).join();
            assertTrue((long) backend.statistics().get("write_parts") - parts > 1);
            assertTrue((long) backend.statistics().get("rotations") > rotations);
            for (int i = 0; i < 3_000; i += 97)
                assertEquals(IndexEntry.rowId(i), reader.get(get(1_000 + i, 10)));
            assertEquals(
                    3_000,
                    IndexTestSupport.scan(
                                    reader,
                                    ScanRequest.newBuilder()
                                            .setStartKey(key(1_000))
                                            .setEndKey(key(4_000))
                                            .setReadTs(10)
                                            .build())
                            .size());
            // Private deletions are merged before a limit, in either direction.
            for (boolean reverse : new boolean[] {false, true}) {
                int removed = reverse ? 3_999 : 1_000;
                var scan =
                        ScanRequest.newBuilder()
                                .setStartKey(key(1_000))
                                .setEndKey(key(4_000))
                                .setReadTs(10)
                                .setReverse(reverse)
                                .setLimit(1)
                                .addLocalWrites(delete(removed, 0))
                                .build();
                assertEquals(
                        List.of(IndexEntry.rowId(reverse ? 2_998 : 1)),
                        IndexTestSupport.scan(reader, scan));
            }
            for (int i = 0; i < 60; i++) {
                backend.writeAsync(put(5_000 + i, 11, i)).join();
                assertEquals(IndexEntry.rowId(i), reader.get(get(5_000 + i, 11)));
            }
            @SuppressWarnings("unchecked")
            var layouts =
                    (List<Map<String, Object>>)
                            ((Map<String, Object>) reader.statistics().get("process"))
                                    .get("layouts");
            assertFalse(layouts.isEmpty());
        }
    }

    @Test(timeout = 120_000)
    public void aSingleLargeRowCanExceedTheBatchEstimateButFitTheRecord() throws Exception {
        Path config = clientConfig("max_record_bytes: 65536\n");
        try (var backend = new ReliveBackend(config, 1, ValueKind.ROW_ID)) {
            backend.bind("trace-large-key");
            // 40 KiB of key bytes fit a 64 KiB record, but their hex estimate exceeds the 56 KiB
            // batching target.
            var largeKey = ByteString.copyFrom(new byte[40 * 1024]);
            var large =
                    Mutation.newBuilder()
                            .setPut(
                                    PutRequest.newBuilder()
                                            .setKey(largeKey)
                                            .setTs(1)
                                            .setValue(IndexEntry.rowId(42)))
                            .build();
            backend.writeBatchAsync(List.of(large, put(9, 1, 90))).join();
            assertEquals(2L, backend.statistics().get("write_parts"));
            assertEquals(
                    IndexEntry.rowId(42),
                    backend.get(GetRequest.newBuilder().setKey(largeKey).setReadTs(1).build()));
            assertEquals(IndexEntry.rowId(90), backend.get(get(9, 1)));
        }
    }

    /**
     * A later invalid part must fail the batch even when earlier parts have already been applied.
     */
    @Test(timeout = 120_000)
    public void partialBatchFailureNeverAcknowledgesTheWholeBatch() throws Exception {
        Path config = clientConfig("max_record_bytes: 65536\n");
        try (var backend = new ReliveBackend(config, 1, ValueKind.ROW_ID)) {
            backend.bind("trace-parts");
            var rows = new java.util.ArrayList<Mutation>();
            for (int i = 0; i < 2_000; i++) rows.add(put(i, 1, i));
            rows.add(
                    Mutation.newBuilder()
                            .setPut(
                                    PutRequest.newBuilder()
                                            .setKey(ByteString.copyFrom(new byte[65_536]))
                                            .setTs(1)
                                            .setValue(IndexEntry.rowId(2_000)))
                            .build());
            var failed =
                    IndexTestSupport.execute(
                            backend, WriteBatchRequest.newBuilder().addAllMutations(rows).build());
            assertEquals(IndexStatus.INVALID, failed.status());
            assertTrue((long) backend.statistics().get("write_parts") > 0);
            assertEquals(
                    "an earlier part was applied", IndexEntry.rowId(0), backend.get(get(0, 1)));
            rows.remove(rows.size() - 1);
            assertEquals(
                    IndexStatus.OK,
                    IndexTestSupport.execute(
                                    backend,
                                    WriteBatchRequest.newBuilder().addAllMutations(rows).build())
                            .status());
            assertEquals(IndexEntry.rowId(1_999), backend.get(get(1_999, 1)));
        }
    }

    /** The replay transport reads each write only after receiving its acknowledgement. */
    @Test(timeout = 120_000)
    public void replayTransportReadsAcknowledgedWrites() throws Exception {
        Path config = clientConfig();
        try (var backend = new ReliveBackend(config, 2, ValueKind.ROW_ID);
                var server = IndexTestSupport.start(0, backend);
                var grpc =
                        new GrpcService(
                                "127.0.0.1:" + server.port(),
                                new TraceRequests(ValueKind.ROW_ID),
                                "trace-transport",
                                60)) {
            var client = grpc.factory().open(0);
            for (int i = 1; i <= 20; i++) {
                var write =
                        org.sibench.trace.IndexOperationTrace.write(
                                        i,
                                        org.sibench.trace.IndexOperationTrace.UPSERT,
                                        3,
                                        0,
                                        IndexKey.ofInt(i),
                                        i,
                                        1,
                                        i,
                                        i)
                                .withWorkUnitId(1);
                IndexTestSupport.send(client, 2L * i, write)
                        .response()
                        .toCompletableFuture()
                        .get(60, TimeUnit.SECONDS);
                var read =
                        org.sibench.trace.IndexOperationTrace.search(
                                        i,
                                        3,
                                        0,
                                        org.sibench.trace.IndexOperationTrace.Range.equal(
                                                IndexKey.ofInt(i)),
                                        i,
                                        1,
                                        0)
                                .withWorkUnitId(1);
                IndexTestSupport.send(client, 2L * i + 1, read)
                        .response()
                        .toCompletableFuture()
                        .get(60, TimeUnit.SECONDS);
            }
            assertEquals(20L, backend.statistics().get("queries"));
        }
    }
}
