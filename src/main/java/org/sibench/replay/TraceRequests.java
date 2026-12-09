package org.sibench.replay;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.sibench.adapters.IndexResponse;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.proto.*;
import org.sibench.trace.IndexEntry;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.OperationRequests;

/**
 * Forwards stored Trace requests in the selected value encoding, checks responses against native
 * counts and counts RPCs.
 */
public final class TraceRequests {
    private final ValueKind valueKind;
    private final AtomicLong results = new AtomicLong(), queries = new AtomicLong();
    private final AtomicLong requestBytes = new AtomicLong(), resultBytes = new AtomicLong();
    private final AtomicLong returnedResults = new AtomicLong();
    private final AtomicLong rpcRequests = new AtomicLong();
    private final java.util.concurrent.ConcurrentHashMap<String, AtomicLong> rpcKinds =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final AtomicLong maxResults = new AtomicLong(), maxGroupMembers = new AtomicLong();

    public TraceRequests(ValueKind valueKind) {
        this.valueKind = valueKind;
    }

    public ValueKind valueKind() {
        return valueKind;
    }

    /**
     * Stored operations already contain the data RPC payload; only the selected value encoding
     * changes. {@code stored} must have passed ProtoTrace validation, and {@code operation} must be
     * its decoded view. The immutable payload retains the validated shape and private locators.
     */
    public Message forward(TraceOperation stored, Operation operation) throws IOException {
        return switch (stored.getRequestCase()) {
            case GET, SCAN ->
                    forwardRead(
                            stored.hasGet() ? stored.getGet() : stored.getScan(),
                            stored.getLocalLocatorsList());
            case DELETE -> stored.getDelete();
            case PUT ->
                    valueKind == ValueKind.LOCATOR
                            ? stored.getPut().toBuilder()
                                    .setValue(OperationRequests.value(operation, valueKind))
                                    .build()
                            : stored.getPut();
            default -> throw new IOException("Expected a stored data operation");
        };
    }

    public void checkBatch(IndexResponse response) throws IOException {
        if (response.more() || !response.values().isEmpty())
            throw new IOException("Invalid write batch response");
    }

    /** Conservative wire size of a batch member, valid for either supported value encoding. */
    public static int writeBatchMemberBytes(Operation operation, TraceOperation stored)
            throws IOException {
        Message request =
                stored == null
                        ? OperationRequests.request(operation, ValueKind.LOCATOR)
                        : stored.hasPut()
                                ? stored.getPut()
                                : stored.hasDelete() ? stored.getDelete() : null;
        int requestBytes;
        if (request instanceof PutRequest put) {
            // Replace only the value field's encoded size, retaining keys, timestamps and
            // envelopes.
            // A Locator is always 16 bytes; both enclosing length prefixes can grow at varint
            // boundaries.
            requestBytes = put.getSerializedSize();
            if (!put.getValue().isEmpty())
                requestBytes -=
                        com.google.protobuf.CodedOutputStream.computeBytesSize(3, put.getValue());
            requestBytes += com.google.protobuf.CodedOutputStream.computeTagSize(3) + 1 + 16;
        } else if (request instanceof DeleteRequest delete)
            requestBytes = delete.getSerializedSize();
        else throw new IOException("Expected a write for batching");
        // Put and Delete use one-byte tags in Mutation, which uses field 1 in WriteBatchRequest.
        int mutationBytes =
                1
                        + com.google.protobuf.CodedOutputStream.computeUInt32SizeNoTag(requestBytes)
                        + requestBytes;
        return 1
                + com.google.protobuf.CodedOutputStream.computeUInt32SizeNoTag(mutationBytes)
                + mutationBytes;
    }

    Message forwardRead(ReadRequest read) throws IOException {
        return forwardRead(OperationRequests.read(read), read.getLocalLocatorsList());
    }

    private Message forwardRead(Message request, List<ByteString> locators) {
        // ProtoTrace validated locator count and encoding before admitting this immutable payload.
        var writes =
                request instanceof GetRequest get
                        ? get.getLocalWritesList()
                        : ((ScanRequest) request).getLocalWritesList();
        if (valueKind != ValueKind.LOCATOR || writes.isEmpty()) return request;
        var converted = new java.util.ArrayList<Mutation>(writes.size());
        for (int i = 0; i < writes.size(); i++) {
            var write = writes.get(i);
            if (write.hasPut()) {
                var locator =
                        locators.get(i).isEmpty() ? IndexEntry.locator(0, 0) : locators.get(i);
                write =
                        write.toBuilder()
                                .setPut(write.getPut().toBuilder().setValue(locator))
                                .build();
            }
            converted.add(write);
        }
        return request instanceof GetRequest get
                ? get.toBuilder().clearLocalWrites().addAllLocalWrites(converted).build()
                : ((ScanRequest) request)
                        .toBuilder().clearLocalWrites().addAllLocalWrites(converted).build();
    }

    /**
     * At one table/snapshot, complete index maintenance gives each row the same value in every
     * member. ProtoTrace admits only groups of at least two members at one table and read point.
     */
    public static List<ByteString> combine(ReadGroup group, List<List<ByteString>> answers) {
        boolean intersect = group.getCombineMode() == ReadGroup.CombineMode.INTERSECTION;
        var combined = new java.util.LinkedHashSet<ByteString>();
        for (int i = 0; i < answers.size(); i++) {
            if (i == 0 || !intersect) combined.addAll(answers.get(i));
            else combined.retainAll(new java.util.HashSet<>(answers.get(i)));
        }
        return List.copyOf(combined);
    }

    /** Checks one complete response against its Trace operation. */
    public void check(Operation operation, IndexResponse response) throws IOException {
        receive(operation, operation.sourceEvent()).finish(response);
    }

    /** The response to request {@code id}, received as one or more chunks. */
    public Received receive(Operation operation, long id) {
        return new Received(operation, id);
    }

    /** Counts streamed results without retaining a complete query result. */
    public final class Received {
        private final Operation operation;
        private final long id;
        private long count;
        private IOException failure;

        private Received(Operation operation, long id) {
            this.operation = operation;
            this.id = id;
        }

        /** Chunks as a transport delivers them; a failure is reported by {@link #finish}. */
        public java.util.function.Consumer<IndexResponse> partial() {
            return chunk -> {
                if (failure != null) return;
                try {
                    add(chunk);
                } catch (IOException error) {
                    failure = error;
                }
            };
        }

        /** A chunk with {@code more = true}: results only. */
        public void add(IndexResponse chunk) throws IOException {
            if (!chunk.more()) throw new IOException("Invalid partial response for request " + id);
            if (operation.kind() != IndexOperationTrace.SEARCH)
                throw new IOException("Partial response to a write");
            accept(chunk);
        }

        private void accept(IndexResponse chunk) throws IOException {
            count += chunk.values().size();
            if (count > operation.expectedCount())
                throw new IOException(
                        "Search count mismatch at source event "
                                + operation.sourceEvent()
                                + ": expected "
                                + operation.expectedCount()
                                + ", found more");
        }

        /** The final response (more = false): status, the remaining results and every check. */
        public void finish(IndexResponse response) throws IOException {
            if (failure != null) throw failure;
            if (response.more()) throw new IOException("Final response marked partial");
            if (operation.kind() != IndexOperationTrace.SEARCH) {
                if (count + response.values().size() != 0)
                    throw new IOException("Write returned results");
                return;
            }
            accept(response);
            if (count != operation.expectedCount())
                throw new IOException(
                        "Search count mismatch at source event "
                                + operation.sourceEvent()
                                + ": expected "
                                + operation.expectedCount()
                                + ", found "
                                + count);
            results.addAndGet(count);
            queries.incrementAndGet();
            maxResults.accumulateAndGet(count, Math::max);
        }
    }

    public long checkedResults() {
        return results.get();
    }

    public long queries() {
        return queries.get();
    }

    public long requestBytes() {
        return requestBytes.get();
    }

    public long resultBytes() {
        return resultBytes.get();
    }

    public long maxResults() {
        return maxResults.get();
    }

    void recordReadGroup(int requests) {
        maxGroupMembers.accumulateAndGet(requests, Math::max);
    }

    public long maxGroupMembers() {
        return maxGroupMembers.get();
    }

    void rpcRequest(com.google.protobuf.MessageLite request, String kind) {
        rpcRequests.incrementAndGet();
        requestBytes.addAndGet(request.getSerializedSize());
        rpcKinds.computeIfAbsent(kind, key -> new AtomicLong()).incrementAndGet();
    }

    void rpcResults(List<ByteString> items) {
        returnedResults.addAndGet(items.size());
        for (var item : items) resultBytes.addAndGet(item.size());
    }

    public long returnedResults() {
        return returnedResults.get();
    }

    public java.util.Map<String, Long> rpcKinds() {
        var result = new java.util.TreeMap<String, Long>();
        rpcKinds.forEach((kind, count) -> result.put(kind, count.get()));
        return result;
    }

    /** Actual data RPC calls, including one call per batch or search-group member. */
    public long rpcRequests() {
        return rpcRequests.get();
    }
}
