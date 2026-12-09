package org.sibench.adapters;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.sibench.adapters.proto.*;

/**
 * Validates and executes opaque versioned KV requests: the service trust boundary, ahead of every
 * backend.
 */
public final class IndexExecution {
    static final int CHUNK_RESULTS = 16_384;
    public static final int MAX_MESSAGE_BYTES = 32 * 1024 * 1024;

    /** Entries one request's private read context may hold (docs/index-service.md). */
    public static final int MAX_PRIVATE_WRITES = 1_000_000;

    private IndexExecution() {}

    static CompletableFuture<IndexResponse> executeAsync(
            IndexBackend backend,
            Message request,
            java.util.function.Consumer<IndexResponse> partial) {
        try {
            if (request instanceof PutRequest put) {
                var mutation = Mutation.newBuilder().setPut(put).build();
                validateMutation(mutation);
                return write(backend, mutation, null);
            } else if (request instanceof DeleteRequest delete) {
                var mutation = Mutation.newBuilder().setDelete(delete).build();
                validateMutation(mutation);
                return write(backend, mutation, null);
            } else if (request instanceof WriteBatchRequest batch) {
                known(batch);
                if (batch.getMutationsCount() == 0)
                    throw new IllegalArgumentException("Empty write batch");
                for (var mutation : batch.getMutationsList()) validateMutation(mutation);
                return write(backend, null, batch.getMutationsList());
            } else if (request instanceof GetRequest get) {
                validateGet(get);
                var result = backend.get(get);
                return CompletableFuture.completedFuture(
                        IndexResponse.ok(result == null ? List.of() : List.of(result)));
            } else if (request instanceof ScanRequest scan) {
                validateScan(scan);
                return CompletableFuture.completedFuture(scan(backend, scan, partial));
            } else throw new IllegalArgumentException("Expected an individual data operation");
        } catch (IOException | RuntimeException error) {
            return CompletableFuture.completedFuture(failed(error));
        }
    }

    private static CompletableFuture<IndexResponse> write(
            IndexBackend backend, Mutation single, List<Mutation> batch) throws IOException {
        var written = single != null ? backend.writeAsync(single) : backend.writeBatchAsync(batch);
        return written.handle(
                (ignored, error) -> error == null ? IndexResponse.ok(List.of()) : failed(error));
    }

    private static IndexResponse failed(Throwable error) {
        while (error instanceof CompletionException && error.getCause() != null)
            error = error.getCause();
        return error instanceof IllegalArgumentException
                ? IndexResponse.error(IndexStatus.INVALID, String.valueOf(error.getMessage()))
                : IndexResponse.error(IndexStatus.UNAVAILABLE, String.valueOf(error));
    }

    public static void known(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty())
            throw new IllegalArgumentException("Unsupported fields");
    }

    public static void validateMutation(Mutation mutation) {
        known(mutation);
        if (mutation.hasPut()) {
            known(mutation.getPut());
            ts(mutation.getPut().getTs());
        } else if (mutation.hasDelete()) {
            known(mutation.getDelete());
            ts(mutation.getDelete().getTs());
        } else throw new IllegalArgumentException("Missing mutation");
    }

    public static void validateGet(GetRequest get) {
        known(get);
        ts(get.getReadTs());
        validateLocalWrites(get.getLocalWritesList(), get.getKey(), null, true);
    }

    public static void validateScan(ScanRequest scan) {
        known(scan);
        ts(scan.getReadTs());
        if (scan.getLimit() < 0) throw new IllegalArgumentException("Limit exceeds int64");
        validateLocalWrites(
                scan.getLocalWritesList(),
                scan.hasStartKey() ? scan.getStartKey() : null,
                scan.hasEndKey() ? scan.getEndKey() : null,
                false);
    }

    private static void validateLocalWrites(
            List<Mutation> writes, ByteString start, ByteString end, boolean point) {
        if (writes.size() > MAX_PRIVATE_WRITES)
            throw new IllegalArgumentException("Private write context exceeds operation limit");
        var order = ByteString.unsignedLexicographicalComparator();
        ByteString previous = null;
        for (var write : writes) {
            validateMutation(write);
            var key = write.hasPut() ? write.getPut().getKey() : write.getDelete().getKey();
            long timestamp = write.hasPut() ? write.getPut().getTs() : write.getDelete().getTs();
            if (timestamp != 0 || previous != null && order.compare(previous, key) >= 0)
                throw new IllegalArgumentException(
                        "Private writes require timestamp zero and unique ordered keys");
            if (point
                    ? !key.equals(start)
                    : start != null && order.compare(key, start) < 0
                            || end != null && order.compare(key, end) >= 0)
                throw new IllegalArgumentException("Private write outside read bounds");
            previous = key;
        }
    }

    private static void ts(long ts) {
        if (ts < 0) throw new IllegalArgumentException("Timestamp exceeds int64");
    }

    private static IndexResponse scan(
            IndexBackend backend,
            ScanRequest scan,
            java.util.function.Consumer<IndexResponse> partial)
            throws IOException {
        var chunk = new ArrayList<ByteString>();
        int[] bytes = {0};
        backend.scan(
                scan,
                result -> {
                    int size = result.size() + 10;
                    if (size > MAX_MESSAGE_BYTES - 64)
                        throw new IOException("One index result exceeds the RPC message limit");
                    if (!chunk.isEmpty() && bytes[0] + size > 1024 * 1024) {
                        partial.accept(new IndexResponse(IndexStatus.OK, "", chunk, true));
                        chunk.clear();
                        bytes[0] = 0;
                    }
                    chunk.add(result);
                    bytes[0] += size;
                    if (chunk.size() == CHUNK_RESULTS) {
                        partial.accept(new IndexResponse(IndexStatus.OK, "", chunk, true));
                        chunk.clear();
                        bytes[0] = 0;
                    }
                });
        return IndexResponse.ok(chunk);
    }
}
