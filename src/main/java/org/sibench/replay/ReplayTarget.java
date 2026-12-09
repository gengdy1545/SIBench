package org.sibench.replay;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.sibench.adapters.proto.TraceOperation;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.IndexOperationTrace.Operation;

/** A client separates local transport completion from the eventual service response. */
@FunctionalInterface
public interface ReplayTarget extends AutoCloseable {
    /**
     * sent completes at the adapter transport callback (gRPC outboundMessageSent), not at the send
     * API return. This is not a peer acknowledgement. response completes after matching and
     * validating the response against this operation; mismatches complete exceptionally. The
     * adapter owns transport cancellation on close and must not reorder local sends. Service
     * clients require the stored Trace payload; logical reference targets may consume the operation
     * view alone.
     */
    SendHandle send(long dispatchSequence, Operation operation, TraceOperation stored)
            throws IOException;

    /** A complete write batch, assembled by the global sender. Clients must not buffer it. */
    default SendHandle sendBatch(
            long dispatchSequence,
            java.util.List<Operation> operations,
            java.util.List<TraceOperation> stored)
            throws IOException {
        throw new IOException("Target does not support write batches");
    }

    /**
     * response includes source-group validation; businessResponse ends this operation's latency.
     */
    record SendHandle(
            CompletionStage<Void> sent,
            CompletionStage<Void> response,
            CompletionStage<Void> businessResponse) {
        public SendHandle(CompletionStage<Void> sent, CompletionStage<Void> response) {
            this(sent, response, response);
        }

        public SendHandle {
            Objects.requireNonNull(sent);
            Objects.requireNonNull(response);
            Objects.requireNonNull(businessResponse);
        }

        public static SendHandle completed() {
            return new SendHandle(
                    CompletableFuture.completedFuture(null),
                    CompletableFuture.completedFuture(null));
        }
    }

    @FunctionalInterface
    interface Factory {
        ReplayTarget open(int clientId) throws IOException;
    }

    /** In-process references execute immediately; they do not claim network send semantics. */
    static Factory immediate(IndexOperationTrace.Consumer consumer) {
        return clientId ->
                new ReplayTarget() {
                    @Override
                    public SendHandle send(
                            long sequence, Operation operation, TraceOperation stored)
                            throws IOException {
                        consumer.accept(operation);
                        return SendHandle.completed();
                    }

                    @Override
                    public SendHandle sendBatch(
                            long sequence,
                            java.util.List<Operation> operations,
                            java.util.List<TraceOperation> stored)
                            throws IOException {
                        for (var operation : operations) consumer.accept(operation);
                        return SendHandle.completed();
                    }
                };
    }

    @Override
    default void close() throws IOException {}
}
