package org.sibench.replay;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;
import org.sibench.adapters.IndexResponse;
import org.sibench.adapters.proto.DeleteRequest;
import org.sibench.adapters.proto.Mutation;
import org.sibench.adapters.proto.PutRequest;
import org.sibench.adapters.proto.TraceOperation;
import org.sibench.adapters.proto.WriteBatchRequest;
import org.sibench.trace.IndexOperationTrace.Operation;

/**
 * Forwards stored Trace requests. Read-group calls retain individual business completion times;
 * their combined validation gates completion. Write batches arrive complete from the global sender.
 */
abstract class ServiceClient implements ReplayTarget {
    private final TraceRequests requests;
    private final List<CompletableFuture<List<ByteString>>> groupResults = new ArrayList<>();
    private TraceOperation groupRequest;
    private CompletableFuture<Void> groupResponse;
    private static final Consumer<IndexResponse> NO_CHUNKS =
            chunk -> {
                throw new IllegalStateException("Chunked response to a request without results");
            };

    ServiceClient(TraceRequests requests) {
        this.requests = requests;
    }

    /** Delivers every partial chunk before completing with the final response. */
    abstract CompletableFuture<IndexResponse> transmit(
            Message request, Consumer<IndexResponse> partial) throws IOException;

    /** The last request reached its local transport. */
    abstract CompletableFuture<Void> localSend();

    /** Group completion can combine large result sets and must stay off transport threads. */
    final boolean hasReadGroup() {
        return groupRequest != null;
    }

    @Override
    public final SendHandle sendBatch(
            long dispatchSequence, List<Operation> operations, List<TraceOperation> stored)
            throws IOException {
        if (groupRequest != null) throw new IOException("Read group interrupted on its client");
        if (operations.size() < 2 || operations.size() != stored.size())
            throw new IOException("Invalid write batch");
        var batch = WriteBatchRequest.newBuilder();
        for (int i = 0; i < operations.size(); i++) {
            if (stored.get(i) == null)
                throw new IOException("Service replay requires a stored Trace operation");
            var request = requests.forward(stored.get(i), operations.get(i));
            var mutation = Mutation.newBuilder();
            if (request instanceof PutRequest put) mutation.setPut(put);
            else if (request instanceof DeleteRequest delete) mutation.setDelete(delete);
            else throw new IOException("Only writes may enter a write batch");
            batch.addMutations(mutation);
        }
        var answer = transmit(batch.build(), NO_CHUNKS);
        var response =
                answer.thenApply(
                        result -> {
                            try {
                                requests.checkBatch(result);
                                return (Void) null;
                            } catch (IOException error) {
                                throw new CompletionException(error);
                            }
                        });
        return new SendHandle(localSend(), response);
    }

    @Override
    public final SendHandle send(long dispatchSequence, Operation operation, TraceOperation stored)
            throws IOException {
        if (stored == null)
            throw new IOException("Service replay requires a stored Trace operation");
        if (operation.grouped()) {
            return sendGroup(operation, stored);
        }
        if (groupRequest != null) throw new IOException("Read group interrupted on its client");
        var request = requests.forward(stored, operation);
        var received = requests.receive(operation, dispatchSequence);
        var answer = transmit(request, received.partial());
        CompletableFuture<Void> response =
                answer.thenApply(
                        result -> {
                            try {
                                received.finish(result);
                                return null;
                            } catch (IOException mismatch) {
                                throw new CompletionException(mismatch);
                            }
                        });
        return new SendHandle(localSend(), response);
    }

    private SendHandle sendGroup(Operation operation, TraceOperation stored) throws IOException {
        // ProtoTrace decodes the group whole from one stored record; ReplayDispatcher sends its
        // members contiguously.
        if (groupRequest == null) {
            groupRequest = stored;
            groupResponse = new CompletableFuture<>();
        }
        var checked = groupResponse;
        var request =
                requests.forwardRead(
                        stored.getReadGroup().getRequests(operation.expansionPosition()));
        var items = new ArrayList<ByteString>();
        var answer =
                transmit(request, chunk -> items.addAll(chunk.values()))
                        .thenApply(
                                result -> {
                                    items.addAll(result.values());
                                    return List.copyOf(items);
                                });
        answer.whenComplete(
                (result, error) -> {
                    if (error != null) checked.completeExceptionally(error);
                });
        groupResults.add(answer);
        var sent = localSend();
        if (groupResults.size() == operation.expansionSize()) {
            var answers = List.copyOf(groupResults);
            var source = groupRequest.getReadGroup();
            requests.recordReadGroup(source.getRequestsCount());
            groupResults.clear();
            groupRequest = null;
            groupResponse = null;
            CompletableFuture.allOf(answers.toArray(CompletableFuture[]::new))
                    .whenComplete(
                            (unused, error) -> {
                                try {
                                    if (error != null) {
                                        checked.completeExceptionally(error);
                                        return;
                                    }
                                    var results =
                                            TraceRequests.combine(
                                                    source,
                                                    answers.stream()
                                                            .map(CompletableFuture::join)
                                                            .toList());
                                    requests.check(operation, IndexResponse.ok(results));
                                    checked.complete(null);
                                } catch (IOException | RuntimeException failure) {
                                    checked.completeExceptionally(failure);
                                }
                            });
        }
        return new SendHandle(sent, checked, answer.thenApply(result -> null));
    }
}
