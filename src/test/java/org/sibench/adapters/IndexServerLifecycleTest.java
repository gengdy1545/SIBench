package org.sibench.adapters;

import static org.junit.Assert.*;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;

/** Owner shutdown must distinguish completed cleanup failures from live native storage calls. */
public class IndexServerLifecycleTest {
    private static IndexBackend backend(
            AtomicInteger closes,
            CompletableFuture<Void> write,
            CountDownLatch entered,
            boolean statisticsFail,
            boolean flushFails,
            boolean closeFails) {
        return (IndexBackend)
                java.lang.reflect.Proxy.newProxyInstance(
                        IndexBackend.class.getClassLoader(),
                        new Class<?>[] {IndexBackend.class},
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "describe" ->
                                            new IndexDescription(
                                                    "fixture",
                                                    ValueKind.ROW_ID,
                                                    Acknowledgement.ACK_MEMORY,
                                                    false,
                                                    "test",
                                                    "fixture");
                                    case "statistics" -> {
                                        if (statisticsFail) throw new IOException("sample failed");
                                        yield Map.of();
                                    }
                                    case "closedStatistics" -> {
                                        assertEquals(
                                                "Post-close counters require a close attempt",
                                                1,
                                                closes.get());
                                        yield Map.of("close_attempts", closes.get());
                                    }
                                    case "writeAsync" -> {
                                        entered.countDown();
                                        yield write;
                                    }
                                    case "flush" -> {
                                        if (flushFails) throw new IOException("persistence failed");
                                        yield null;
                                    }
                                    case "close" -> {
                                        closes.incrementAndGet();
                                        if (closeFails)
                                            throw new IOException("backend close failed");
                                        yield null;
                                    }
                                    default -> throw new AssertionError(method.getName());
                                });
    }

    @Test(timeout = 10000)
    public void statisticsFailureDoesNotSkipBackendClose() throws Exception {
        var closes = new AtomicInteger();
        var backend =
                backend(
                        closes,
                        CompletableFuture.completedFuture(null),
                        new CountDownLatch(0),
                        true,
                        false,
                        false);
        var server = IndexTestSupport.start(0, backend);
        var error = assertThrows(IOException.class, server::closeWithBackend);
        assertEquals("sample failed", error.getCause().getMessage());
        assertEquals(1, closes.get());
        server.closeWithBackend();
        assertEquals("Owner cleanup is not repeated", 1, closes.get());
    }

    @Test(timeout = 10000)
    public void backendCloseFailureTakesPriorityOverStatistics() throws Exception {
        var closes = new AtomicInteger();
        var server =
                IndexTestSupport.start(
                        0,
                        backend(
                                closes,
                                CompletableFuture.completedFuture(null),
                                new CountDownLatch(0),
                                true,
                                false,
                                true));
        var error = assertThrows(IOException.class, server::closeWithBackend);
        assertEquals("backend close failed", error.getMessage());
        assertEquals("sample failed", error.getSuppressed()[0].getCause().getMessage());
        assertEquals(1, closes.get());
    }

    @Test(timeout = 10000)
    public void persistenceFailureStillReleasesDrainedBackend() throws Exception {
        var closes = new AtomicInteger();
        var server =
                IndexTestSupport.start(
                        0,
                        backend(
                                closes,
                                CompletableFuture.completedFuture(null),
                                new CountDownLatch(0),
                                true,
                                true,
                                true));
        var channel = IndexTestSupport.channel(server.port());
        try {
            IndexTestSupport.stub(channel).put(IndexTestSupport.put(1, 1, 1));
            var error = assertThrows(IOException.class, server::closeWithBackend);
            assertEquals("persistence failed", error.getCause().getMessage());
            assertTrue(
                    java.util.Arrays.stream(error.getSuppressed())
                            .anyMatch(e -> "backend close failed".equals(e.getMessage())));
            assertEquals(1, closes.get());
        } finally {
            channel.shutdownNow();
            channel.awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @Test(timeout = 15000)
    public void interruptedCloseRetainsHandlesUntilAsyncStorageDrains() throws Exception {
        var closes = new AtomicInteger();
        var write = new CompletableFuture<Void>();
        var entered = new CountDownLatch(1);
        var server =
                IndexTestSupport.start(0, backend(closes, write, entered, false, false, false));
        var channel = IndexTestSupport.channel(server.port());
        var failure = new AtomicReference<Throwable>();
        var closing = new CountDownLatch(1);
        var closer =
                new Thread(
                        () -> {
                            closing.countDown();
                            try {
                                server.closeWithBackend();
                            } catch (Throwable error) {
                                failure.set(error);
                            }
                        });
        try {
            org.sibench.adapters.proto.IndexServiceGrpc.newFutureStub(channel)
                    .put(IndexTestSupport.put(1, 1, 1));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            closer.start();
            assertTrue(closing.await(2, TimeUnit.SECONDS));
            closer.interrupt();
            closer.join(3000);
            assertFalse(closer.isAlive());
            assertTrue(failure.get() instanceof IOException);
            assertEquals("Active storage must retain its handles", 0, closes.get());
        } finally {
            write.complete(null);
            closer.join(3000);
            server.closeWithBackend();
            channel.shutdownNow();
            channel.awaitTermination(3, TimeUnit.SECONDS);
        }
        assertEquals(1, closes.get());
    }
}
