package org.sibench.adapters;

import com.google.protobuf.Message;
import io.grpc.*;
import io.grpc.stub.*;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.sibench.adapters.proto.*;

/** Five versioned data RPCs; persistence belongs to the service's internal executor. */
public final class IndexServer implements AutoCloseable {
    /**
     * Request headers binding a call to its Trace and value encoding; the response carries the
     * description.
     */
    public static final Metadata.Key<String> INDEX_BINDING =
            Metadata.Key.of("sibench-index-binding", Metadata.ASCII_STRING_MARSHALLER);

    public static final Metadata.Key<String> VALUE_KIND =
            Metadata.Key.of("sibench-value-kind", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<byte[]> DESCRIPTION =
            Metadata.Key.of("sibench-service-bin", Metadata.BINARY_BYTE_MARSHALLER);
    private final Server server;
    private final IndexExecutor executor;
    private final IndexBackend backend;
    private boolean backendClosed;

    private IndexServer(Server server, IndexExecutor executor, IndexBackend backend) {
        this.server = server;
        this.executor = executor;
        this.backend = backend;
    }

    public static IndexServer start(
            int port, IndexBackend backend, ServiceConfig.Execution execution) throws IOException {
        return start(port, backend, execution, null);
    }

    /** Enable a single writer transition only for a dedicated experiment. */
    public static IndexServer start(
            int port, IndexBackend backend, ServiceConfig.Execution execution, WriterPhase phase)
            throws IOException {
        var description = backend.describe();
        description.require(description.valueKind());
        byte[] metadata =
                new com.google.gson.Gson()
                        .toJson(description)
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        var executor = new IndexExecutor(backend, execution, phase);
        var service =
                new IndexServiceGrpc.IndexServiceImplBase() {
                    private <T> void submit(
                            Message request,
                            StreamObserver<T> out,
                            Function<IndexResponse, T> result) {
                        executor.submit(request)
                                .thenAccept(response -> finish(response, out, result));
                    }

                    // Validation failures arrive as INVALID responses; finish() maps them and
                    // callback errors to gRPC status.
                    @Override
                    public void put(PutRequest put, StreamObserver<PutResponse> out) {
                        submit(put, out, r -> PutResponse.getDefaultInstance());
                    }

                    @Override
                    public void delete(DeleteRequest delete, StreamObserver<DeleteResponse> out) {
                        submit(delete, out, r -> DeleteResponse.getDefaultInstance());
                    }

                    @Override
                    public void writeBatch(
                            WriteBatchRequest batch, StreamObserver<WriteBatchResponse> out) {
                        submit(batch, out, r -> WriteBatchResponse.getDefaultInstance());
                    }

                    @Override
                    public void get(GetRequest get, StreamObserver<GetResponse> out) {
                        submit(
                                get,
                                out,
                                response -> {
                                    if (response.values().size() > 1)
                                        throw new IllegalStateException(
                                                "Get returned multiple entries");
                                    var result = GetResponse.newBuilder();
                                    if (response.values().size() == 1)
                                        result.setValue(response.values().get(0));
                                    return result.build();
                                });
                    }

                    @Override
                    public void scan(ScanRequest scan, StreamObserver<ScanResponse> out) {
                        var call = (ServerCallStreamObserver<ScanResponse>) out;
                        var ready = new Object();
                        call.setOnReadyHandler(
                                () -> {
                                    synchronized (ready) {
                                        ready.notifyAll();
                                    }
                                });
                        java.util.function.Consumer<IndexResponse> send =
                                response -> {
                                    synchronized (ready) {
                                        while (!call.isReady() && !call.isCancelled()) {
                                            try {
                                                ready.wait(10);
                                            } catch (InterruptedException error) {
                                                Thread.currentThread().interrupt();
                                                throw new IllegalStateException(
                                                        "Scan interrupted", error);
                                            }
                                        }
                                    }
                                    if (call.isCancelled())
                                        throw new IllegalStateException("Scan cancelled");
                                    out.onNext(
                                            ScanResponse.newBuilder()
                                                    .addAllValues(response.values())
                                                    .build());
                                };
                        executor.submit(scan, send)
                                .thenAccept(
                                        response -> {
                                            if (response.status() != IndexStatus.OK) {
                                                failed(out, response);
                                                return;
                                            }
                                            try {
                                                if (!response.values().isEmpty())
                                                    send.accept(response);
                                                out.onCompleted();
                                            } catch (RuntimeException error) {
                                                out.onError(
                                                        io.grpc.Status.UNAVAILABLE
                                                                .withDescription(error.toString())
                                                                .asRuntimeException());
                                            }
                                        });
                    }
                };
        // The benchmark harness checks target identity before application, outside the data schema.
        var bound =
                ServerInterceptors.intercept(
                        service,
                        new ServerInterceptor() {
                            @Override
                            public <Q, S> ServerCall.Listener<Q> interceptCall(
                                    ServerCall<Q, S> call,
                                    Metadata headers,
                                    ServerCallHandler<Q, S> next) {
                                var described =
                                        new ForwardingServerCall.SimpleForwardingServerCall<Q, S>(
                                                call) {
                                            private boolean headersSent;

                                            @Override
                                            public void sendHeaders(Metadata responseHeaders) {
                                                responseHeaders.put(DESCRIPTION, metadata);
                                                headersSent = true;
                                                super.sendHeaders(responseHeaders);
                                            }

                                            @Override
                                            public void close(
                                                    io.grpc.Status status, Metadata trailers) {
                                                // Empty streams and rejected calls may close
                                                // without sending a message.
                                                if (!headersSent) sendHeaders(new Metadata());
                                                super.close(status, trailers);
                                            }
                                        };
                                try {
                                    executor.requireHealthy();
                                    String binding = headers.get(INDEX_BINDING);
                                    String kind = headers.get(VALUE_KIND);
                                    if ((headers.get(WriterPhase.ADMISSION) != null)
                                                    != (phase != null)
                                            || (phase != null && binding == null))
                                        throw new IOException(
                                                "Writer phase required on both endpoints");
                                    if (phase != null)
                                        executor.requireAdmission(
                                                headers.get(WriterPhase.ADMISSION));
                                    if (binding != null || kind != null) {
                                        if (!description.valueKind().name().equals(kind))
                                            throw new IOException(
                                                    "Service value mode differs from the client");
                                        backend.bind(binding);
                                    }
                                } catch (IOException | RuntimeException error) {
                                    described.close(
                                            io.grpc.Status.FAILED_PRECONDITION.withDescription(
                                                    error.getMessage()),
                                            new Metadata());
                                    return new ServerCall.Listener<>() {};
                                }
                                if (phase == null) return next.startCall(described, headers);
                                return Contexts.interceptCall(
                                        Context.current()
                                                .withValue(
                                                        WriterPhase.CALL,
                                                        headers.get(WriterPhase.ADMISSION)),
                                        described,
                                        headers,
                                        next);
                            }
                        });
        try {
            var builder = ServerBuilder.forPort(port).addService(bound);
            if (phase != null) builder.addService(phase.service(executor));
            return new IndexServer(
                    builder.maxInboundMessageSize(IndexExecution.MAX_MESSAGE_BYTES).build().start(),
                    executor,
                    backend);
        } catch (IOException | RuntimeException failure) {
            try {
                executor.close();
            } catch (IOException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    private static <T> void finish(
            IndexResponse response, StreamObserver<T> out, Function<IndexResponse, T> result) {
        if (response.status() != IndexStatus.OK) {
            failed(out, response);
            return;
        }
        try {
            out.onNext(result.apply(response));
            out.onCompleted();
        } catch (RuntimeException error) {
            out.onError(
                    io.grpc.Status.UNAVAILABLE
                            .withDescription(error.toString())
                            .asRuntimeException());
        }
    }

    private static void failed(StreamObserver<?> out, IndexResponse response) {
        var status =
                response.status() == IndexStatus.INVALID
                        ? io.grpc.Status.INVALID_ARGUMENT
                        : io.grpc.Status.UNAVAILABLE;
        out.onError(status.withDescription(response.message()).asRuntimeException());
    }

    public int port() {
        return server.getPort();
    }

    public void awaitTermination() throws InterruptedException {
        server.awaitTermination();
    }

    /**
     * Owner shutdown: release backend handles only after transport, storage and maintenance exit.
     */
    public synchronized void closeWithBackend() throws IOException {
        if (backendClosed) return;
        IOException failure = null;
        try {
            close();
        } catch (IOException error) {
            failure = error;
        }
        if (server.isTerminated() && executor.backendMayClose()) {
            backendClosed = true;
            try {
                executor.closeBackend();
            } catch (IOException | RuntimeException error) {
                if (failure == null) throw error;
                if (failure instanceof IndexExecutor.StatisticsFailure) {
                    error.addSuppressed(failure);
                    throw error;
                }
                failure.addSuppressed(error);
            }
        }
        if (failure != null) throw failure;
    }

    @Override
    public void close() throws IOException {
        server.shutdownNow();
        try {
            if (!server.awaitTermination(30, TimeUnit.SECONDS))
                throw new IOException("Index server shutdown timed out; backend must remain open");
            executor.close();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException(
                    "Index server shutdown interrupted; backend must remain open", error);
        }
    }
}
