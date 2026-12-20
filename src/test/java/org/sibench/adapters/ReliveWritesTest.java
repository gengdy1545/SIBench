package org.sibench.adapters;

import static org.junit.Assert.*;
import static org.sibench.adapters.IndexTestSupport.*;

import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.Protocol;
import org.sibench.adapters.proto.DeleteRequest;
import org.sibench.adapters.proto.Mutation;

public class ReliveWritesTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private static Mutation insert(int key) {
        return Mutation.newBuilder().setPut(put(key, 3, 10)).build();
    }

    @Test
    public void sharedQueueRequiresExplicitValidOptIn() throws Exception {
        var root = temporary.getRoot().toPath();
        var config = root.resolve("service.yaml");
        var yaml =
                """
                schema_version: 1
                purpose: index_service
                execution: {read_threads: 1, write_threads: 2, statistics: stats.jsonl}
                service:
                  backend: relive
                  client: unused.yaml
                  clients: 2
                  port: 1234
                  value: row_id
                """;
        Files.writeString(config, yaml);
        assertEquals(0, ServiceConfig.ofServer(root, config, Map.of()).asyncBatchRows());
        Files.writeString(config, yaml + "  async_batch_rows: 8\n");
        assertEquals(8, ServiceConfig.ofServer(root, config, Map.of()).asyncBatchRows());
        for (String bad : List.of("0", "-1", "65", "2.5")) {
            Files.writeString(config, yaml + "  async_batch_rows: " + bad + "\n");
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ServiceConfig.ofServer(root, config, Map.of()));
        }
    }

    @Test
    public void finalAckCoversBothPutAndDelete() throws Exception {
        var ack = new CompletableFuture<Protocol.Ack>();
        var count = new LongAdder();
        var delete =
                Mutation.newBuilder()
                        .setDelete(DeleteRequest.newBuilder().setKey(key(1)).setTs(4))
                        .build();
        var rpc =
                ReliveBackend.writeParts(
                        List.of(insert(1), delete),
                        1000,
                        request -> {
                            var rows = request.rows();
                            assertEquals(2, rows.size());
                            assertEquals(rows.get(0).key(), rows.get(1).key());
                            assertNotNull(rows.get(0).value());
                            assertEquals(4, rows.get(1).ts());
                            assertNull(rows.get(1).value());
                            return ack;
                        },
                        count);
        assertFalse(rpc.isDone());
        assertEquals(0, count.sum());
        ack.complete(new Protocol.Ack(2));
        rpc.join();
        assertEquals(1, count.sum());
    }

    @Test(timeout = 10000)
    public void splitWaitsForEachPartAndPropagatesFinalFailure() throws Exception {
        var sent = new LinkedBlockingQueue<CompletableFuture<Protocol.Ack>>();
        var count = new LongAdder();
        var service = Executors.newSingleThreadExecutor();
        var first = new CompletableFuture<Protocol.Ack>();
        var second = new CompletableFuture<Protocol.Ack>();
        try {
            var parts = List.of(first, second).iterator();
            var submission =
                    service.submit(
                            () ->
                                    ReliveBackend.writeParts(
                                            List.of(insert(1), insert(2)),
                                            1,
                                            request -> {
                                                assertEquals(1, request.rows().size());
                                                var ack = parts.next();
                                                sent.add(ack);
                                                return ack;
                                            },
                                            count));
            assertSame(first, sent.poll(3, TimeUnit.SECONDS));
            assertNull(sent.poll(100, TimeUnit.MILLISECONDS));
            first.complete(new Protocol.Ack(1));
            assertSame(second, sent.poll(3, TimeUnit.SECONDS));
            var result = submission.get(3, TimeUnit.SECONDS);
            assertFalse(result.isDone());
            var error = new IOException("force");
            second.completeExceptionally(error);
            assertSame(error, assertThrows(CompletionException.class, result::join).getCause());
            assertEquals(1, count.sum());
            assertTrue(sent.isEmpty());
        } finally {
            first.completeExceptionally(new IOException());
            second.completeExceptionally(new IOException());
            service.shutdownNow();
        }
    }

    @Test
    public void partialAckStopsBeforeAnotherPart() {
        var calls = new AtomicInteger();
        var count = new LongAdder();
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                ReliveBackend.writeParts(
                                        List.of(insert(1), insert(2)),
                                        1,
                                        request -> {
                                            calls.incrementAndGet();
                                            return CompletableFuture.completedFuture(
                                                    new Protocol.Ack(0));
                                        },
                                        count));
        assertTrue(failure.getCause() instanceof IOException);
        assertEquals(1, calls.get());
        assertEquals(0, count.sum());
    }
}
