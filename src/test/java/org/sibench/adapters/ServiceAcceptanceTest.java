package org.sibench.adapters;

import static org.junit.Assert.*;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.proto.*;
import org.sibench.replay.GrpcIndexBackend;
import org.sibench.replay.ServiceTarget;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;

/** Exercises the public acceptance commands against configured gRPC services. */
public class ServiceAcceptanceTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private Path config(Path root, int port, Path trace, ValueKind kind) throws Exception {
        Path config = root.resolve("runtime.yaml");
        Files.writeString(
                config,
                new com.google.gson.Gson()
                        .toJson(
                                Map.of(
                                        "schema_version",
                                        1,
                                        "purpose",
                                        "sibench",
                                        "target",
                                        Map.of(
                                                "secondary_indexes",
                                                Map.of("enabled", false),
                                                "service",
                                                Map.of(
                                                        "endpoint",
                                                        "127.0.0.1:" + port,
                                                        "value",
                                                        kind == ValueKind.ROW_ID
                                                                ? "row_id"
                                                                : "locator")),
                                        "replay",
                                        Map.of(
                                                "client_count",
                                                1,
                                                "max_in_flight",
                                                4,
                                                "request_timeout_seconds",
                                                5,
                                                "write_batch_bytes",
                                                1048576,
                                                "write_batch_operations",
                                                2),
                                        "benchmarks",
                                        Map.of(
                                                "case",
                                                Map.of(
                                                        "config",
                                                        "unused.yaml",
                                                        "engine",
                                                        "postgres",
                                                        "workloads",
                                                        java.util.List.of("tp"),
                                                        "trace",
                                                        Map.of(
                                                                "generate",
                                                                false,
                                                                "directory",
                                                                trace.toString(),
                                                                "upload",
                                                                Map.of("enabled", false)))))));
        return config;
    }

    private static JsonObject read(Path report) throws IOException {
        return JsonParser.parseString(Files.readString(report)).getAsJsonObject();
    }

    @Test(timeout = 30000)
    public void commonOracleUsesConfiguredEndpointForBothValueModes() throws Exception {
        for (var kind : ValueKind.values()) {
            Path root = temporary.newFolder().toPath();
            try (var backend = VersionedIndexBackend.create(root.resolve("index"), kind);
                    var server = IndexTestSupport.start(0, backend)) {
                Path config = config(root, server.port(), root.resolve("unused-trace"), kind);
                Path report = root.resolve("protocol.json");
                IndexServiceCheck.main(new String[] {config.toString(), report.toString()});
                var result = read(report);
                assertEquals("passed", result.get("status").getAsString());
                assertEquals("127.0.0.1:" + server.port(), result.get("endpoint").getAsString());
                assertEquals(
                        backend.describe().name(),
                        result.getAsJsonObject("service").get("name").getAsString());
                assertThrows(
                        IOException.class,
                        () ->
                                IndexServiceCheck.main(
                                        new String[] {config.toString(), report.toString()}));
            }
        }
    }

    @Test(timeout = 30000)
    public void fullValueCommandReusesReplayAndRejectsWrongOrMissingValues() throws Exception {
        for (String answer : java.util.List.of("correct", "wrong", "missing")) {
            boolean wrong = !answer.equals("correct");
            Path root = temporary.newFolder().toPath();
            Path trace = IndexTestSupport.trace(Files.createDirectory(root.resolve("trace")));
            try (var store =
                    VersionedIndexBackend.create(root.resolve("index"), ValueKind.ROW_ID)) {
                var backend =
                        new IndexBackend() {
                            public IndexDescription describe() {
                                return store.describe();
                            }

                            public java.util.concurrent.CompletableFuture<Void> writeAsync(
                                    Mutation mutation) throws IOException {
                                return store.writeAsync(mutation);
                            }

                            public java.util.concurrent.CompletableFuture<Void> writeBatchAsync(
                                    java.util.List<Mutation> writes) throws IOException {
                                return store.writeBatchAsync(writes);
                            }

                            public ByteString get(GetRequest get) throws IOException {
                                return answer.equals("missing")
                                        ? null
                                        : wrong
                                                ? org.sibench.trace.IndexEntry.rowId(999)
                                                : store.get(get);
                            }

                            public void scan(ScanRequest scan, ValueSink sink) throws IOException {
                                store.scan(scan, sink);
                            }

                            public void bind(String binding) throws IOException {
                                store.bind(binding);
                            }

                            public void flush() throws IOException {
                                store.flush();
                            }

                            public void close() {}
                        };
                try (var server = IndexTestSupport.start(0, backend)) {
                    Path config = config(root, server.port(), trace, ValueKind.ROW_ID);
                    Path report = root.resolve("replay.json");
                    String[] args = {
                        config.toString(),
                        "case",
                        root.resolve("reference").toString(),
                        report.toString()
                    };
                    if (wrong) assertThrows(IOException.class, () -> ServiceValueCheck.main(args));
                    else ServiceValueCheck.main(args);
                    var result = read(root.resolve("replay.json.values.json"));
                    assertEquals(wrong ? "failed" : "passed", result.get("status").getAsString());
                    assertEquals(
                            wrong ? 0 : 1,
                            result.getAsJsonObject("values").get("verified_gets").getAsInt());
                    assertEquals(
                            2,
                            result.getAsJsonObject("values")
                                    .get("successful_mutations")
                                    .getAsInt());
                    assertEquals(!wrong, Files.exists(report));
                    assertTrue(Files.exists(root.resolve("replay.json.baseline.json")));
                    if (wrong)
                        assertTrue(result.toString().contains("Get value differs from reference"));
                    byte[] retained = Files.readAllBytes(root.resolve("replay.json.values.json"));
                    assertThrows(IOException.class, () -> ServiceValueCheck.main(args));
                    assertArrayEquals(
                            retained, Files.readAllBytes(root.resolve("replay.json.values.json")));
                }
            }
        }
    }

    @Test(timeout = 15000)
    public void acceptanceTransportRejectsMissingMetadataWithoutWriting() throws Exception {
        var raw =
                io.grpc.ServerBuilder.forPort(0)
                        .addService(
                                new IndexServiceGrpc.IndexServiceImplBase() {
                                    @Override
                                    public void scan(
                                            ScanRequest request,
                                            io.grpc.stub.StreamObserver<ScanResponse> out) {
                                        out.onCompleted();
                                    }
                                })
                        .build()
                        .start();
        try {
            var config = new ServiceTarget("127.0.0.1:" + raw.getPort(), ValueKind.ROW_ID);
            assertThrows(IOException.class, () -> new GrpcIndexBackend(config, "test", 5));
        } finally {
            raw.shutdownNow();
        }
    }

    @Test(timeout = 30000)
    public void fullValueCommandAdmitsConfiguredConcurrentWriters() throws Exception {
        Path root = temporary.newFolder().toPath();
        Path trace = IndexTestSupport.trace(Files.createDirectory(root.resolve("trace")), 3, 4);
        var writers = new java.util.concurrent.CountDownLatch(3);
        try (var store = VersionedIndexBackend.create(root.resolve("index"), ValueKind.ROW_ID)) {
            var backend =
                    new IndexTestSupport.BlockingBackend() {
                        public IndexDescription describe() {
                            return store.describe();
                        }

                        public void write(Mutation mutation) throws IOException {
                            writers.countDown();
                            try {
                                if (!writers.await(3, java.util.concurrent.TimeUnit.SECONDS))
                                    throw new IOException(
                                            "Three independent writes must reach the backend concurrently");
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new IOException(interrupted);
                            }
                            IndexTestSupport.awaitWrite(store.writeAsync(mutation));
                        }

                        public ByteString get(GetRequest request) throws IOException {
                            return store.get(request);
                        }

                        public void scan(ScanRequest request, ValueSink sink) throws IOException {
                            store.scan(request, sink);
                        }

                        public void bind(String binding) throws IOException {
                            store.bind(binding);
                        }

                        public void flush() throws IOException {
                            store.flush();
                        }

                        public void close() {}
                    };
            try (var server = IndexServer.start(0, backend, IndexTestSupport.execution(4, 4))) {
                Path config = config(root, server.port(), trace, ValueKind.ROW_ID);
                var runtime = read(config);
                runtime.getAsJsonObject("replay").addProperty("client_count", 4);
                runtime.getAsJsonObject("replay").addProperty("write_batch_operations", 1);
                Files.writeString(config, runtime.toString());
                Path report = root.resolve("replay.json");
                ServiceValueCheck.main(
                        new String[] {
                            config.toString(),
                            "case",
                            root.resolve("reference").toString(),
                            report.toString()
                        });
                var values = read(root.resolve("replay.json.values.json"));
                assertEquals("passed", values.get("status").getAsString());
                assertEquals(
                        3, values.getAsJsonObject("values").get("successful_mutations").getAsInt());
                assertEquals(4, values.getAsJsonObject("values").get("verified_gets").getAsInt());
            }
        }
    }

    @Test(timeout = 45000)
    public void workloadBatchesSpanClientsAndPreserveHistoricalValuesThroughGrpc()
            throws Exception {
        for (var kind : ValueKind.values()) {
            Path root = temporary.newFolder().toPath();
            var operations = new java.util.ArrayList<IndexOperationTrace.Operation>();
            operations.add(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_BEGIN, 10, 10, 0));
            for (int key = 1; key <= 4; key++)
                operations.add(
                        mutation(
                                key,
                                key,
                                key == 2
                                        ? IndexOperationTrace.LOGICAL_DELETE
                                        : IndexOperationTrace.UPSERT,
                                10,
                                100 + key,
                                key));
            operations.add(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_COMMIT, 10, 10, 4));
            operations.add(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_BEGIN, 20, 20, 0));
            operations.add(lookup(5, 1, 10, 1).withTransaction(20, 0));
            operations.add(lookup(6, 2, 10, 0).withTransaction(20, 0));
            operations.add(mutation(7, 1, IndexOperationTrace.UPSERT, 20, 201, 1));
            operations.add(mutation(8, 2, IndexOperationTrace.UPSERT, 20, 202, 2));
            operations.add(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_COMMIT, 20, 20, 2));
            operations.add(lookup(9, 1, 10, 1));
            operations.add(lookup(10, 1, 20, 1));
            operations.add(
                    IndexOperationTrace.search(
                                    11,
                                    1,
                                    0,
                                    new IndexOperationTrace.Range(
                                            IndexKey.ofInt(1),
                                            true,
                                            IndexKey.ofInt(5),
                                            false,
                                            false,
                                            0),
                                    20,
                                    4,
                                    IndexOperationTrace.SNAPSHOT_SEARCH)
                            .withWorkUnitId(11));
            Path trace =
                    IndexTestSupport.trace(
                            Files.createDirectory(root.resolve("trace")), 4, 11, operations);
            var simultaneousBatches = new java.util.concurrent.CountDownLatch(2);
            var batches = new java.util.concurrent.atomic.AtomicInteger();
            try (var store = VersionedIndexBackend.create(root.resolve("index"), kind)) {
                var backend =
                        new IndexBackend() {
                            public IndexDescription describe() {
                                return store.describe();
                            }

                            public java.util.concurrent.CompletableFuture<Void> writeAsync(
                                    Mutation mutation) throws IOException {
                                return store.writeAsync(mutation);
                            }

                            public java.util.concurrent.CompletableFuture<Void> writeBatchAsync(
                                    java.util.List<Mutation> writes) throws IOException {
                                long version =
                                        writes.get(0).hasPut()
                                                ? writes.get(0).getPut().getTs()
                                                : writes.get(0).getDelete().getTs();
                                if (version > 0) {
                                    assertEquals(2, writes.size());
                                    batches.incrementAndGet();
                                }
                                if (version == 10) {
                                    simultaneousBatches.countDown();
                                    try {
                                        if (!simultaneousBatches.await(
                                                3, java.util.concurrent.TimeUnit.SECONDS))
                                            throw new IOException(
                                                    "Transaction batches did not overlap across clients");
                                    } catch (InterruptedException error) {
                                        Thread.currentThread().interrupt();
                                        throw new IOException(error);
                                    }
                                }
                                return store.writeBatchAsync(writes);
                            }

                            public ByteString get(GetRequest request) throws IOException {
                                return store.get(request);
                            }

                            public void scan(ScanRequest request, ValueSink sink)
                                    throws IOException {
                                store.scan(request, sink);
                            }

                            public void bind(String binding) throws IOException {
                                store.bind(binding);
                            }

                            public void flush() throws IOException {
                                store.flush();
                            }

                            public void close() {}
                        };
                try (var server = IndexTestSupport.start(0, backend)) {
                    Path config = config(root, server.port(), trace, kind);
                    var runtime = read(config);
                    runtime.getAsJsonObject("replay").addProperty("client_count", 3);
                    runtime.getAsJsonObject("replay").addProperty("max_in_flight", 8);
                    Files.writeString(config, runtime.toString());
                    Path report = root.resolve("replay.json");
                    ServiceValueCheck.main(
                            new String[] {
                                config.toString(),
                                "case",
                                root.resolve("reference").toString(),
                                report.toString()
                            });
                    var result = read(report).getAsJsonObject("result").getAsJsonObject("workload");
                    assertEquals(11, result.get("operations").getAsInt());
                    assertEquals(8, result.get("rpc_requests").getAsInt());
                    assertEquals(3, batches.get());
                    var dispatch = result.getAsJsonObject("dispatch");
                    assertEquals(3, dispatch.get("used_clients").getAsInt());
                    assertEquals(
                            3, dispatch.getAsJsonObject("write_latency").get("count").getAsInt());
                    assertEquals(
                            2,
                            dispatch.getAsJsonObject("transactions").get("completed").getAsInt());
                    assertEquals(
                            "passed",
                            read(root.resolve("replay.json.values.json"))
                                    .get("status")
                                    .getAsString());
                }
            }
        }
    }

    private static IndexOperationTrace.Operation mutation(
            long event, long key, int action, long version, long row, long ordinal) {
        return IndexOperationTrace.write(
                        event, action, 1, 0, IndexKey.ofInt(key), version, version, key, row)
                .withTransaction(version, ordinal)
                .withWorkUnitId(event)
                .withExpansion(0, 1);
    }

    private static IndexOperationTrace.Operation lookup(
            long event, long key, long version, long count) {
        return IndexOperationTrace.search(
                        event,
                        1,
                        0,
                        IndexOperationTrace.Range.equal(IndexKey.ofInt(key)),
                        version,
                        count,
                        IndexOperationTrace.SNAPSHOT_SEARCH)
                .withWorkUnitId(event);
    }
}
