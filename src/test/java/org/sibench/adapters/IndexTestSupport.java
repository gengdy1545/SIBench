package org.sibench.adapters;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.sibench.adapters.proto.*;
import org.sibench.replay.ServiceReplay;
import org.sibench.replay.ServiceTarget;
import org.sibench.trace.IndexEntry;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.OperationRequests;
import org.sibench.trace.ProtoTrace;

/** Collection and replay helpers for tests; production execution stays streaming. */
public final class IndexTestSupport {
    private IndexTestSupport() {}

    /** Supplies the current Trace payload to transport tests using hand-specified operations. */
    public static TraceOperation stored(Operation operation) throws IOException {
        var request = OperationRequests.request(operation, ValueKind.ROW_ID);
        var stored =
                TraceOperation.newBuilder()
                        .addAllLocalLocators(OperationRequests.localLocators(operation));
        if (request instanceof GetRequest get) stored.setGet(get);
        else if (request instanceof ScanRequest scan) stored.setScan(scan);
        else if (request instanceof PutRequest put) stored.setPut(put);
        else if (request instanceof DeleteRequest delete) stored.setDelete(delete);
        else throw new AssertionError("Unexpected data request");
        return stored.build();
    }

    public static org.sibench.replay.ReplayTarget.SendHandle send(
            org.sibench.replay.ReplayTarget client, long sequence, Operation operation)
            throws IOException {
        return client.send(sequence, operation, stored(operation));
    }

    public static ByteString key(int pk) {
        return new IndexEntry(1, 0, null, IndexKey.ofInt(pk)).bytes();
    }

    public static PutRequest put(int pk, long ts, long row) {
        return PutRequest.newBuilder()
                .setKey(key(pk))
                .setTs(ts)
                .setValue(IndexEntry.rowId(row))
                .build();
    }

    public static GetRequest get(int pk, long ts) {
        return GetRequest.newBuilder().setKey(key(pk)).setReadTs(ts).build();
    }

    public static ManagedChannel channel(int port) {
        return ManagedChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
    }

    public static IndexServiceGrpc.IndexServiceBlockingStub stub(ManagedChannel channel) {
        return IndexServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    public static Path trace(Path directory) throws Exception {
        return trace(directory, 2, 1);
    }

    public static Path trace(Path directory, int baselineRows, int workUnits) throws Exception {
        var operations = new java.util.ArrayList<IndexOperationTrace.Operation>();
        for (int unit = 1; unit <= workUnits; unit++)
            operations.add(
                    IndexOperationTrace.search(
                                    unit,
                                    1,
                                    0,
                                    IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                    0,
                                    1,
                                    IndexOperationTrace.SNAPSHOT_SEARCH)
                            .withWorkUnitId(unit));
        return trace(directory, baselineRows, workUnits, operations);
    }

    public static Path trace(
            Path directory,
            int baselineRows,
            int workUnits,
            List<IndexOperationTrace.Operation> operations)
            throws Exception {
        var baseline = new ProtoTrace.Writer(directory.resolve("baseline.pb.zst"), false);
        try (baseline) {
            for (int key = 1; key <= baselineRows; key++)
                baseline.accept(
                        IndexOperationTrace.write(
                                        0,
                                        IndexOperationTrace.INSERT,
                                        1,
                                        0,
                                        IndexKey.ofInt(key),
                                        0,
                                        0,
                                        0,
                                        key)
                                .withWorkUnitId(1)
                                .withExpansion(0, 1));
        }
        var workload = new ProtoTrace.Writer(directory.resolve("workload.pb.zst"), false);
        try (workload) {
            for (var operation : operations) workload.accept(operation);
        }
        var unitLines = new StringBuilder();
        for (int unit = 1; unit <= workUnits; unit++)
            unitLines
                    .append("{\"work_unit_id\":")
                    .append(unit)
                    .append(",\"source_event\":")
                    .append(unit)
                    .append("}\n");
        byte[] units = unitLines.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        Files.write(
                directory.resolve("work-units.jsonl.zst"),
                com.github.luben.zstd.Zstd.compress(units));
        var schema =
                org.sibench.schema.SourceSchema.of(
                        "sysbench", Path.of("benchmark/sysbench"), Map.of("tables", 1));
        var manifest = org.sibench.trace.IndexCatalog.fromSchema(schema).provenance();
        manifest.put("secondary_index_coverage", "primary_only");
        manifest.put("output", "proto");
        manifest.put("value_kinds", List.of("row_id", "locator"));
        manifest.put("baseline_rows", baselineRows);
        manifest.put("source_work_units", workUnits);
        manifest.put(
                "work_units_sha256",
                java.util.HexFormat.of()
                        .formatHex(
                                java.security.MessageDigest.getInstance("SHA-256").digest(units)));
        manifest.put("baseline_operations", baseline.count());
        manifest.put("workload_operations", workload.count());
        manifest.put(
                "last_resolved_version",
                operations.stream()
                        .filter(IndexOperationTrace::isControl)
                        .mapToLong(IndexOperationTrace.Operation::version)
                        .max()
                        .orElse(0));
        var gson = new com.google.gson.Gson();
        manifest.put(
                "proto_files",
                Map.of(
                        "baseline",
                        ProtoTrace.file(baseline),
                        "workload",
                        ProtoTrace.file(workload)));
        manifest.put(
                "baseline_trace_sha256",
                ProtoTrace.identity(baseline.logicalSha256(), baseline.count()));
        manifest.put(
                "workload_trace_sha256",
                ProtoTrace.identity(workload.logicalSha256(), workload.count()));
        Files.writeString(directory.resolve("manifest.json"), gson.toJson(manifest));
        return directory;
    }

    public static ServiceConfig.Execution execution(int readThreads, int writeThreads)
            throws IOException {
        var directory = java.nio.file.Files.createTempDirectory("sibench-service-test-");
        var statistics = directory.resolve("statistics.jsonl");
        directory.toFile().deleteOnExit();
        statistics.toFile().deleteOnExit();
        return new ServiceConfig.Execution(readThreads, writeThreads, statistics);
    }

    public static ServiceConfig.Execution execution() throws IOException {
        return execution(4, 2);
    }

    public static IndexServer start(int port, IndexBackend backend) throws IOException {
        return IndexServer.start(port, backend, execution());
    }

    public static IndexExecutor executor(IndexBackend backend) throws IOException {
        return new IndexExecutor(backend, execution());
    }

    public static List<ByteString> scan(IndexBackend backend, ScanRequest request)
            throws IOException {
        var results = new ArrayList<ByteString>();
        backend.scan(request, results::add);
        return results;
    }

    /** The ordinary gRPC replay against a fresh local RocksDB index served in this process. */
    public static java.util.Map<String, Object> replay(
            java.nio.file.Path trace,
            org.sibench.replay.ReplayConfig config,
            java.nio.file.Path index,
            ValueKind value,
            java.nio.file.Path report)
            throws IOException {
        try (var backend = VersionedIndexBackend.create(index, value);
                var server = start(0, backend)) {
            return ServiceReplay.run(
                    trace,
                    config,
                    new ServiceTarget("127.0.0.1:" + server.port(), value),
                    report,
                    Optional.empty());
        }
    }

    public static IndexResponse execute(IndexBackend backend, Message request) {
        return execute(
                backend,
                request,
                chunk -> {
                    throw new IllegalStateException("Unexpected partial response");
                });
    }

    public static IndexResponse execute(
            IndexBackend backend, Message request, Consumer<IndexResponse> partial) {
        return IndexExecution.executeAsync(backend, request, partial).join();
    }

    public static void awaitWrite(CompletableFuture<Void> result) throws IOException {
        try {
            result.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException(
                    "Index call interrupted; write outcome may be unknown", interrupted);
        } catch (ExecutionException error) {
            Throwable cause = error.getCause();
            while (cause instanceof CompletionException && cause.getCause() != null)
                cause = cause.getCause();
            if (cause instanceof IOException io) throw io;
            if (cause instanceof RuntimeException runtime) throw runtime;
            throw new IOException(cause);
        }
    }

    public interface BlockingBackend extends IndexBackend {
        void write(Mutation write) throws IOException;

        default void writeBatch(List<Mutation> writes) throws IOException {
            for (var write : writes) write(write);
        }

        @Override
        default CompletableFuture<Void> writeAsync(Mutation write) throws IOException {
            write(write);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        default CompletableFuture<Void> writeBatchAsync(List<Mutation> writes) throws IOException {
            writeBatch(writes);
            return CompletableFuture.completedFuture(null);
        }
    }
}
