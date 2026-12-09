package org.sibench.replay;

import static org.junit.Assert.*;
import static org.sibench.adapters.IndexTestSupport.*;

import io.grpc.*;
import io.grpc.stub.*;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import org.junit.*;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.*;
import org.sibench.adapters.proto.*;
import org.sibench.trace.IndexEntry;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;

/**
 * The replay client's gRPC transport: deployment description, deadlines, cancellation, channel
 * sharing and retries.
 */
public class GrpcServiceTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test(timeout = 10000)
    public void emptyScanStillReturnsAndValidatesTheDeploymentDescription() throws Exception {
        try (var backend =
                        VersionedIndexBackend.create(
                                temporary.getRoot().toPath().resolve("empty-scan"),
                                ValueKind.ROW_ID);
                var server = IndexTestSupport.start(0, backend);
                var grpc =
                        new GrpcService(
                                "127.0.0.1:" + server.port(),
                                new TraceRequests(ValueKind.ROW_ID),
                                "empty",
                                2)) {
            var query =
                    IndexOperationTrace.search(
                            1,
                            1,
                            0,
                            new IndexOperationTrace.Range(null, false, null, false, false, 0),
                            0,
                            0,
                            0);
            send(grpc.factory().open(0), 1, query)
                    .response()
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            assertEquals(backend.describe(), grpc.description());
        }
    }

    @Test(timeout = 10000)
    public void emptyScanCannotBypassAMissingDeploymentDescription() throws Exception {
        var server =
                ServerBuilder.forPort(0)
                        .addService(
                                new IndexServiceGrpc.IndexServiceImplBase() {
                                    @Override
                                    public void scan(
                                            ScanRequest request, StreamObserver<ScanResponse> out) {
                                        out.onCompleted();
                                    }
                                })
                        .build()
                        .start();
        try (var grpc =
                new GrpcService(
                        "127.0.0.1:" + server.getPort(),
                        new TraceRequests(ValueKind.ROW_ID),
                        "empty",
                        2)) {
            var query =
                    IndexOperationTrace.search(
                            1,
                            1,
                            0,
                            new IndexOperationTrace.Range(null, false, null, false, false, 0),
                            0,
                            0,
                            0);
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    send(grpc.factory().open(0), 1, query)
                                            .response()
                                            .toCompletableFuture()
                                            .get(3, TimeUnit.SECONDS));
            assertTrue(failure.getCause().getMessage().contains("deployment description"));
        } finally {
            server.shutdownNow();
        }
    }

    @Test(timeout = 10000)
    public void transportHandoffDoesNotWaitForResponseAndEveryCallHasADeadline() throws Exception {
        var service =
                new IndexServiceGrpc.IndexServiceImplBase() {
                    @Override
                    public void put(PutRequest request, StreamObserver<PutResponse> out) {
                        assertNotNull(Context.current().getDeadline());
                    }
                };
        var server = ServerBuilder.forPort(0).addService(service).build().start();
        try (var grpc =
                new GrpcService(
                        "127.0.0.1:" + server.getPort(),
                        new TraceRequests(ValueKind.ROW_ID),
                        "deadline",
                        1)) {
            var target = grpc.factory().open(0);
            var handle =
                    send(
                            target,
                            1,
                            IndexOperationTrace.write(
                                    1,
                                    IndexOperationTrace.UPSERT,
                                    1,
                                    0,
                                    IndexKey.ofInt(7),
                                    1,
                                    0,
                                    0,
                                    70));
            handle.sent().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertFalse(handle.response().toCompletableFuture().isDone());
            var error =
                    assertThrows(
                            ExecutionException.class,
                            () -> handle.response().toCompletableFuture().get(3, TimeUnit.SECONDS));
            assertEquals(
                    io.grpc.Status.Code.DEADLINE_EXCEEDED,
                    io.grpc.Status.fromThrowable(error.getCause()).getCode());
        } finally {
            server.shutdownNow();
        }
    }

    @Test(timeout = 10000)
    public void missingDescriptionFailsBeforeALaterTerminalCallbackCanReplaceTheError()
            throws Exception {
        var server =
                ServerBuilder.forPort(0)
                        .addService(
                                new IndexServiceGrpc.IndexServiceImplBase() {
                                    @Override
                                    public void put(
                                            PutRequest request, StreamObserver<PutResponse> out) {
                                        out.onNext(PutResponse.getDefaultInstance());
                                        out.onCompleted();
                                    }
                                })
                        .build()
                        .start();
        try (var grpc =
                new GrpcService(
                        "127.0.0.1:" + server.getPort(),
                        new TraceRequests(ValueKind.ROW_ID),
                        "identity",
                        2)) {
            var target = grpc.factory().open(0);
            var row =
                    IndexOperationTrace.write(
                            1, IndexOperationTrace.UPSERT, 1, 0, IndexKey.ofInt(7), 1, 0, 0, 70);
            var failed = send(target, 1, row).response().toCompletableFuture();
            var first =
                    assertThrows(ExecutionException.class, () -> failed.get(3, TimeUnit.SECONDS));
            assertTrue(first.getCause().getMessage().contains("deployment description"));
            var next = assertThrows(IOException.class, () -> send(target, 2, row));
            assertSame(first.getCause(), next.getCause());
        } finally {
            server.shutdownNow();
        }
    }

    @Test(timeout = 10000)
    public void aChangedDeploymentDescriptionFailsTheReplayClient() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var service =
                new IndexServiceGrpc.IndexServiceImplBase() {
                    @Override
                    public void put(PutRequest request, StreamObserver<PutResponse> out) {
                        out.onNext(PutResponse.getDefaultInstance());
                        out.onCompleted();
                    }
                };
        var described =
                ServerInterceptors.intercept(
                        service,
                        new ServerInterceptor() {
                            @Override
                            public <Q, S> ServerCall.Listener<Q> interceptCall(
                                    ServerCall<Q, S> call,
                                    Metadata headers,
                                    ServerCallHandler<Q, S> next) {
                                String location = calls.getAndIncrement() == 0 ? "first" : "second";
                                byte[] description =
                                        new com.google.gson.Gson()
                                                .toJson(
                                                        new IndexDescription(
                                                                "fixture",
                                                                ValueKind.ROW_ID,
                                                                Acknowledgement.ACK_MEMORY,
                                                                false,
                                                                "test",
                                                                location))
                                                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                                return next.startCall(
                                        new ForwardingServerCall.SimpleForwardingServerCall<Q, S>(
                                                call) {
                                            @Override
                                            public void sendHeaders(Metadata response) {
                                                response.put(IndexServer.DESCRIPTION, description);
                                                super.sendHeaders(response);
                                            }
                                        },
                                        headers);
                            }
                        });
        var server = ServerBuilder.forPort(0).addService(described).build().start();
        try (var grpc =
                new GrpcService(
                        "127.0.0.1:" + server.getPort(),
                        new TraceRequests(ValueKind.ROW_ID),
                        "changed",
                        2)) {
            var target = grpc.factory().open(0);
            var row =
                    IndexOperationTrace.write(
                            1, IndexOperationTrace.UPSERT, 1, 0, IndexKey.ofInt(7), 1, 0, 0, 70);
            send(target, 1, row).response().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals("first", grpc.description().location());
            var changed = send(target, 2, row).response().toCompletableFuture();
            var error =
                    assertThrows(ExecutionException.class, () -> changed.get(3, TimeUnit.SECONDS));
            assertTrue(error.getCause().getMessage().contains("changed during replay"));
        } finally {
            server.shutdownNow();
        }
    }

    @Test(timeout = 10000)
    public void closeCancelsAnUnresponsiveCall() throws Exception {
        var server =
                ServerBuilder.forPort(0)
                        .addService(
                                new IndexServiceGrpc.IndexServiceImplBase() {
                                    @Override
                                    public void put(
                                            PutRequest request, StreamObserver<PutResponse> out) {}
                                })
                        .build()
                        .start();
        try (var grpc =
                new GrpcService(
                        "127.0.0.1:" + server.getPort(),
                        new TraceRequests(ValueKind.ROW_ID),
                        "close",
                        60)) {
            var handle =
                    send(
                            grpc.factory().open(0),
                            1,
                            IndexOperationTrace.write(
                                    1,
                                    IndexOperationTrace.UPSERT,
                                    1,
                                    0,
                                    IndexKey.ofInt(7),
                                    1,
                                    0,
                                    0,
                                    70));
            handle.sent().toCompletableFuture().get(2, TimeUnit.SECONDS);
            grpc.close();
            assertThrows(
                    ExecutionException.class,
                    () -> handle.response().toCompletableFuture().get(2, TimeUnit.SECONDS));
        } finally {
            server.shutdownNow();
        }
    }

    @Test(timeout = 15000)
    public void aBlockedScanConsumerDoesNotBlockUnaryResponsesOnItsChannel() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var backend =
                        VersionedIndexBackend.create(
                                temporary.getRoot().toPath().resolve("slow-sink"),
                                ValueKind.ROW_ID);
                var server = IndexTestSupport.start(0, backend);
                var grpc =
                        new GrpcService(
                                "127.0.0.1:" + server.port(),
                                new TraceRequests(ValueKind.ROW_ID),
                                "slow-sink",
                                10)) {
            var client = (ServiceClient) grpc.factory().open(0);
            client.transmit(put(1, 0, 7), chunk -> fail()).get(3, TimeUnit.SECONDS);
            try {
                var scan =
                        client.transmit(
                                ScanRequest.getDefaultInstance(),
                                chunk -> {
                                    entered.countDown();
                                    try {
                                        assertTrue(release.await(5, TimeUnit.SECONDS));
                                    } catch (InterruptedException error) {
                                        throw new AssertionError(error);
                                    }
                                });
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                var get = client.transmit(get(1, 0), chunk -> fail()).get(3, TimeUnit.SECONDS);
                assertEquals(List.of(IndexEntry.rowId(7)), get.values());
                assertFalse(scan.isDone());
                release.countDown();
                scan.get(3, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
        }
    }

    @Test(timeout = 10000)
    public void closingOneLogicalClientLeavesSharedTransportUsable() throws Exception {
        try (var backend =
                        VersionedIndexBackend.create(
                                temporary.getRoot().toPath().resolve("shared-channel"),
                                ValueKind.ROW_ID);
                var server = IndexTestSupport.start(0, backend);
                var grpc =
                        new GrpcService(
                                "127.0.0.1:" + server.port(),
                                new TraceRequests(ValueKind.ROW_ID),
                                "shared",
                                5)) {
            var first = (ServiceClient) grpc.factory().open(0);
            var second =
                    (ServiceClient) grpc.factory().open(Runtime.getRuntime().availableProcessors());
            first.transmit(put(1, 0, 7), chunk -> fail()).get(3, TimeUnit.SECONDS);
            first.close();
            assertThrows(IOException.class, () -> first.transmit(get(1, 0), chunk -> fail()));
            assertEquals(
                    List.of(IndexEntry.rowId(7)),
                    second.transmit(get(1, 0), chunk -> fail()).get(3, TimeUnit.SECONDS).values());
            second.close();
            // Baseline and workload projections have separate logical clients in the same session.
            var workload = (ServiceClient) grpc.factory().open(0);
            assertEquals(
                    List.of(IndexEntry.rowId(7)),
                    workload.transmit(get(1, 0), chunk -> fail())
                            .get(3, TimeUnit.SECONDS)
                            .values());
            grpc.close();
            assertThrows(IOException.class, () -> grpc.factory().open(0));
        }
    }

    @Test(timeout = 10000)
    public void resolverRetryPolicyCannotRepeatAWriteWithAnUnknownOutcome() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var server =
                ServerBuilder.forPort(0)
                        .addService(
                                new IndexServiceGrpc.IndexServiceImplBase() {
                                    @Override
                                    public void put(
                                            PutRequest request, StreamObserver<PutResponse> out) {
                                        calls.incrementAndGet();
                                        out.onError(
                                                io.grpc.Status.UNAVAILABLE
                                                        .withDescription(
                                                                "Applied, but acknowledgement lost")
                                                        .asRuntimeException());
                                    }
                                })
                        .build()
                        .start();
        var provider =
                new NameResolverProvider() {
                    protected boolean isAvailable() {
                        return true;
                    }

                    protected int priority() {
                        return 5;
                    }

                    public String getDefaultScheme() {
                        return "audit-retry";
                    }

                    public NameResolver newNameResolver(java.net.URI uri, NameResolver.Args args) {
                        if (!getDefaultScheme().equals(uri.getScheme())) return null;
                        return new NameResolver() {
                            public String getServiceAuthority() {
                                return "localhost";
                            }

                            public void shutdown() {}

                            public void start(Listener2 listener) {
                                var retry =
                                        Map.of(
                                                "maxAttempts",
                                                2.0,
                                                "initialBackoff",
                                                "0.001s",
                                                "maxBackoff",
                                                "0.001s",
                                                "backoffMultiplier",
                                                1.0,
                                                "retryableStatusCodes",
                                                List.of("UNAVAILABLE"));
                                var config =
                                        Map.<String, Object>of(
                                                "methodConfig",
                                                List.of(
                                                        Map.of(
                                                                "name",
                                                                List.of(
                                                                        Map.of(
                                                                                "service",
                                                                                "sibench.index.IndexService",
                                                                                "method",
                                                                                "Put")),
                                                                "retryPolicy",
                                                                retry)));
                                listener.onResult(
                                        ResolutionResult.newBuilder()
                                                .setAddresses(
                                                        List.of(
                                                                new EquivalentAddressGroup(
                                                                        new java.net
                                                                                .InetSocketAddress(
                                                                                "127.0.0.1",
                                                                                server.getPort()))))
                                                .setServiceConfig(
                                                        args.getServiceConfigParser()
                                                                .parseServiceConfig(config))
                                                .build());
                            }
                        };
                    }
                };
        NameResolverRegistry.getDefaultRegistry().register(provider);
        try (var grpc =
                new GrpcService(
                        "audit-retry:///service",
                        new TraceRequests(ValueKind.ROW_ID),
                        "retry",
                        2)) {
            var operation =
                    IndexOperationTrace.write(
                            1, IndexOperationTrace.UPSERT, 1, 0, IndexKey.ofInt(7), 1, 0, 0, 70);
            assertThrows(
                    ExecutionException.class,
                    () ->
                            send(grpc.factory().open(0), 1, operation)
                                    .response()
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
            assertEquals("An unknown-outcome write must execute only once", 1, calls.get());
        } finally {
            NameResolverRegistry.getDefaultRegistry().deregister(provider);
            server.shutdownNow();
        }
    }
}
