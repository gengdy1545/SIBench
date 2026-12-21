package org.sibench.replay;

import com.google.protobuf.Message;
import com.google.protobuf.MessageLite;
import io.grpc.*;
import io.grpc.stub.*;
import java.io.IOException;
import java.util.Set;
import java.util.concurrent.*;
import java.util.function.Consumer;
import org.sibench.adapters.IndexDescription;
import org.sibench.adapters.IndexExecution;
import org.sibench.adapters.IndexResponse;
import org.sibench.adapters.IndexServer;
import org.sibench.adapters.IndexStatus;
import org.sibench.adapters.WriterPhase;
import org.sibench.adapters.proto.*;

/** Concurrent data RPCs; logical clients share a bounded pool of persistent channels. */
public final class GrpcService implements AutoCloseable {
    private final String endpoint, binding;
    private final TraceRequests requests;
    private final long timeoutSeconds;
    // Streaming consumers and potentially large ReadGroup validation stay off transport threads.
    private final ExecutorService responses =
            Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
    private final Set<Client> clients = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<Integer, ManagedChannel> channels = new ConcurrentHashMap<>();
    private final int channelLimit = Runtime.getRuntime().availableProcessors();
    private boolean closed;
    private volatile IndexDescription description;
    private volatile byte[] descriptionBytes;
    private String admission;

    public GrpcService(
            String endpoint, TraceRequests requests, String binding, long timeoutSeconds) {
        this(endpoint, requests, binding, timeoutSeconds, null);
    }

    GrpcService(
            String endpoint,
            TraceRequests requests,
            String binding,
            long timeoutSeconds,
            WriterPhase phase) {
        if (phase != null) admission = phase.attempt().toString();
        if (binding == null || binding.isBlank())
            throw new IllegalArgumentException("A replay needs its trace binding");
        this.endpoint = endpoint;
        this.requests = requests;
        this.binding = binding;
        this.timeoutSeconds = timeoutSeconds;
    }

    /** The baseline sender has drained. Reuse its channel with retries disabled. */
    java.util.Map<String, Object> beginWorkload(WriterPhase phase, String baselineSha256)
            throws IOException {
        var input = phase.request(binding, baselineSha256);
        var channel = channels.get(0);
        if (channel == null || description == null || !input.getAttempt().equals(admission))
            throw new IOException("Missing baseline session");
        long start = System.nanoTime();
        try {
            var ready =
                    ReplayControlGrpc.newBlockingStub(channel)
                            .withDeadlineAfter(timeoutSeconds, TimeUnit.SECONDS)
                            .beginWorkload(input);
            var writers = WriterPhase.verify(input, ready);
            long elapsed = System.nanoTime() - start;
            if (elapsed >= TimeUnit.SECONDS.toNanos(timeoutSeconds))
                throw new IOException("Writer confirmation missed its deadline");
            admission = ready.getAdmission();
            return java.util.Map.of(
                    "attempt", input.getAttempt(),
                    "baseline_sha256", baselineSha256,
                    "async_batch_rows", input.getAsyncBatchRows(),
                    "writers", writers,
                    "elapsed_ns", elapsed);
        } catch (StatusRuntimeException failed) {
            throw new IOException("Writer transition failed: " + failed.getStatus(), failed);
        }
    }

    /** Description returned by the harness on actual data calls; no extra RPC or probe read. */
    public IndexDescription description() throws IOException {
        var found = description;
        if (found == null)
            throw new IOException("No index service deployment description was received");
        return found;
    }

    public java.util.Map<String, Object> transport() {
        return java.util.Map.of(
                "opened_channels",
                channels.size(),
                "channel_limit",
                channelLimit,
                "response_worker_limit",
                channelLimit,
                "unary_completion",
                "direct",
                "stream_and_group_completion",
                "executor");
    }

    public ReplayTarget.Factory factory() {
        return clientId -> {
            synchronized (GrpcService.this) {
                if (closed) throw new IOException("Index service session is closed");
                var client = new Client(clientId);
                clients.add(client);
                return client;
            }
        };
    }

    @Override
    public void close() {
        synchronized (this) {
            if (closed) return;
            closed = true;
        }
        clients.forEach(Client::close);
        channels.values().forEach(ManagedChannel::shutdownNow);
        boolean interrupted = false;
        // Let cancelled transports finish delivering callbacks before retiring their executor.
        for (var channel : channels.values()) {
            while (!channel.isTerminated()) {
                try {
                    channel.awaitTermination(1, TimeUnit.SECONDS);
                } catch (InterruptedException error) {
                    interrupted = true;
                }
            }
        }
        clients.clear();
        channels.clear();
        responses.shutdown();
        while (!responses.isTerminated()) {
            try {
                responses.awaitTermination(1, TimeUnit.SECONDS);
            } catch (InterruptedException error) {
                interrupted = true;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }

    private final class Client extends ServiceClient {
        final ManagedChannel channel;
        final ConcurrentHashMap<CompletableFuture<IndexResponse>, ClientCall<?, ?>> pending =
                new ConcurrentHashMap<>();
        private CompletableFuture<Void> lastSend = CompletableFuture.completedFuture(null);
        private volatile Throwable failure;

        Client(int clientId) {
            super(requests);
            channel =
                    channels.computeIfAbsent(
                            Math.floorMod(clientId, channelLimit),
                            ignored ->
                                    ManagedChannelBuilder.forTarget(endpoint)
                                            .usePlaintext()
                                            .disableRetry()
                                            .directExecutor()
                                            .maxInboundMessageSize(IndexExecution.MAX_MESSAGE_BYTES)
                                            .build());
        }

        private synchronized void fail(Throwable error) {
            if (failure != null) return;
            failure = error;
            pending.forEach(
                    (done, call) -> {
                        done.completeExceptionally(error);
                        call.cancel("Index client failed", error);
                    });
            pending.clear();
        }

        @Override
        synchronized CompletableFuture<IndexResponse> transmit(
                Message request, Consumer<IndexResponse> partial) throws IOException {
            if (failure != null) throw new IOException("Index client failed", failure);
            try {
                if (request instanceof PutRequest put)
                    return call(IndexServiceGrpc.getPutMethod(), put, partial, false);
                if (request instanceof DeleteRequest delete)
                    return call(IndexServiceGrpc.getDeleteMethod(), delete, partial, false);
                if (request instanceof GetRequest get)
                    return call(IndexServiceGrpc.getGetMethod(), get, partial, false);
                if (request instanceof ScanRequest scan)
                    return call(IndexServiceGrpc.getScanMethod(), scan, partial, true);
                if (request instanceof WriteBatchRequest batch)
                    return call(IndexServiceGrpc.getWriteBatchMethod(), batch, partial, false);
                throw new IOException("Only data operations reach the transport");
            } catch (IllegalArgumentException error) {
                throw new IOException("Unsupported index operation", error);
            }
        }

        private <Q extends MessageLite, S> CompletableFuture<IndexResponse> call(
                MethodDescriptor<Q, S> method,
                Q input,
                Consumer<IndexResponse> partial,
                boolean scan)
                throws IOException {
            if (input.getSerializedSize() > IndexExecution.MAX_MESSAGE_BYTES)
                throw new IOException("Index request exceeds the RPC message limit");
            var done = new CompletableFuture<IndexResponse>();
            var sent = new CompletableFuture<Void>();
            lastSend = sent;
            var options =
                    CallOptions.DEFAULT
                            .withDeadlineAfter(timeoutSeconds, TimeUnit.SECONDS)
                            .withStreamTracerFactory(
                                    new ClientStreamTracer.Factory() {
                                        @Override
                                        public ClientStreamTracer newClientStreamTracer(
                                                ClientStreamTracer.StreamInfo info,
                                                Metadata headers) {
                                            return new ClientStreamTracer() {
                                                @Override
                                                public void outboundMessageSent(
                                                        int sequence, long wire, long plain) {
                                                    sent.complete(null);
                                                }

                                                @Override
                                                public void streamClosed(io.grpc.Status status) {
                                                    if (!status.isOk())
                                                        sent.completeExceptionally(
                                                                status.asRuntimeException());
                                                }
                                            };
                                        }
                                    });
            // Ordinary unary completions only validate/count a bounded response and release ACK
            // dependencies. Avoid a thread-pool round trip on that critical path. Streaming and
            // grouped reads may run user sinks or combine unbounded results, so retain offloading.
            if (scan || hasReadGroup()) options = options.withExecutor(responses);
            var raw = channel.newCall(method, options);
            ClientCall<Q, S> call =
                    new ForwardingClientCall.SimpleForwardingClientCall<Q, S>(raw) {
                        @Override
                        public void start(Listener<S> listener, Metadata headers) {
                            headers.put(IndexServer.INDEX_BINDING, binding);
                            headers.put(IndexServer.VALUE_KIND, requests.valueKind().name());
                            if (admission != null) headers.put(WriterPhase.ADMISSION, admission);
                            super.start(
                                    new ForwardingClientCallListener
                                                    .SimpleForwardingClientCallListener<
                                            S>(listener) {
                                        private boolean described;

                                        @Override
                                        public void onHeaders(Metadata headers) {
                                            try {
                                                byte[] value = headers.get(IndexServer.DESCRIPTION);
                                                if (value == null)
                                                    throw new IOException(
                                                            "Missing index service deployment description");
                                                if (descriptionBytes == null)
                                                    synchronized (GrpcService.this) {
                                                        // The first description is parsed and
                                                        // checked; later ones must repeat its
                                                        // bytes.
                                                        if (descriptionBytes == null) {
                                                            var actual =
                                                                    new com.google.gson.Gson()
                                                                            .fromJson(
                                                                                    new String(
                                                                                            value,
                                                                                            java.nio
                                                                                                    .charset
                                                                                                    .StandardCharsets
                                                                                                    .UTF_8),
                                                                                    IndexDescription
                                                                                            .class);
                                                            if (actual == null)
                                                                throw new IOException(
                                                                        "Empty index service deployment description");
                                                            actual.require(requests.valueKind());
                                                            description = actual;
                                                            descriptionBytes = value;
                                                        }
                                                    }
                                                if (!java.util.Arrays.equals(
                                                        descriptionBytes, value))
                                                    throw new IOException(
                                                            "Index service description changed during replay");
                                                described = true;
                                                super.onHeaders(headers);
                                            } catch (IOException | RuntimeException error) {
                                                fail(error);
                                            }
                                        }

                                        @Override
                                        public void onClose(
                                                io.grpc.Status status, Metadata trailers) {
                                            if (status.isOk() && !described)
                                                fail(
                                                        new IOException(
                                                                "Missing index service deployment description"));
                                            super.onClose(status, trailers);
                                        }
                                    },
                                    headers);
                        }
                    };
            pending.put(done, call);
            requests.rpcRequest(input, method.getBareMethodName());
            var answer = new java.util.ArrayList<com.google.protobuf.ByteString>();
            StreamObserver<S> observer =
                    new StreamObserver<>() {
                        int messages;

                        @Override
                        public void onNext(S value) {
                            try {
                                if (!scan && messages++ != 0)
                                    throw new IOException(
                                            "Multiple responses to a unary index call");
                                if (value instanceof GetResponse get && get.hasValue()) {
                                    answer.add(get.getValue());
                                    requests.rpcResults(java.util.List.of(get.getValue()));
                                } else if (value instanceof ScanResponse chunk) {
                                    requests.rpcResults(chunk.getValuesList());
                                    partial.accept(
                                            new IndexResponse(
                                                    IndexStatus.OK,
                                                    "",
                                                    chunk.getValuesList(),
                                                    true));
                                }
                            } catch (IOException | RuntimeException error) {
                                fail(error);
                            }
                        }

                        @Override
                        public void onError(Throwable error) {
                            fail(error);
                        }

                        @Override
                        public void onCompleted() {
                            if (!scan && messages != 1) {
                                fail(new IOException("Missing unary index response"));
                                return;
                            }
                            pending.remove(done);
                            done.complete(new IndexResponse(IndexStatus.OK, "", answer, false));
                        }
                    };
            try {
                if (scan) ClientCalls.asyncServerStreamingCall(call, input, observer);
                else ClientCalls.asyncUnaryCall(call, input, observer);
            } catch (RuntimeException error) {
                fail(error);
                sent.completeExceptionally(error);
            }
            done.whenComplete(
                    (result, error) -> {
                        if (error != null) sent.completeExceptionally(error);
                    });
            return done;
        }

        @Override
        CompletableFuture<Void> localSend() {
            return lastSend;
        }

        @Override
        public void close() {
            fail(new IOException("Index client closed"));
        }
    }
}
