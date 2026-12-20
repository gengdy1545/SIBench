package org.sibench.replay;

import static org.junit.Assert.*;
import static org.sibench.trace.IndexOperationTrace.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Test;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;

public class ReplayWindowTest {
    @Test
    public void prefixLatencyIncludesEarlierStragglersAndExcludesIncompletePrefixes() {
        var p = new ReplayPrefixes();
        int step = ReplayPrefixes.STEP;
        p.sent(step, step + 1, 11, 20);
        p.sent(step * 2, step * 2 + 3, 22, 40);
        for (int i = 2; i <= step * 2; i++) p.completed(i, 50);
        assertTrue(p.describe().isEmpty());
        p.completed(1, 80);
        assertEquals(2, p.describe().size());
        assertEquals(80L, (long) p.describe().get(1).get("completed_nanos"));
        assertEquals(22L, (long) p.describe().get(1).get("operation_order_checksum"));
    }

    private static final long SECOND = 1_000_000_000L;
    private static final ReplayConfig CONFIG =
            new ReplayConfig(
                    false, 0, 0, 0, 0, 1, 16, 60, 1, 1 << 20, new ReplayConfig.WorkloadLimit(1, 5));

    private static Operation write(long version) {
        return IndexOperationTrace.write(
                        2, UPSERT, 1, 0, IndexKey.ofInt(version), version, 0, 0, version)
                .withTransaction(version, 1)
                .withWorkUnitId(1)
                .withExpansion(0, 1);
    }

    private static IndexOperationTrace.Source source(List<Operation> operations) {
        return consumer -> {
            for (var operation : operations) consumer.accept(operation);
            return operations.size();
        };
    }

    @Test(timeout = 5000)
    public void deadlinePreservesWholeGroupPrivateContextAndTransactionButStopsPrefetchedNext()
            throws Exception {
        var clock = new AtomicLong(SECOND);
        var window = new ReplayWindow(CONFIG.workloadLimit(), clock::get);
        var operations = new ArrayList<Operation>();
        operations.add(transaction(1, TRANSACTION_BEGIN, 1, 1, 0));
        var local =
                IndexOperationTrace.write(0, UPSERT, 1, 0, IndexKey.ofInt(1), 0, 0, 0, 99)
                        .withExpansion(0, 1);
        for (int member = 0; member < 2; member++)
            operations.add(
                    search(
                                    1,
                                    1,
                                    0,
                                    Range.equal(IndexKey.ofInt(1)),
                                    null,
                                    0,
                                    1,
                                    UNION_GROUP,
                                    member,
                                    2)
                            .withTransaction(1, 0)
                            .withWorkUnitId(1)
                            .withLocalWrites(List.of(local)));
        operations.add(write(1));
        operations.add(transaction(2, TRANSACTION_COMMIT, 1, 1, 1));
        operations.add(transaction(3, TRANSACTION_BEGIN, 2, 2, 0));
        operations.add(write(2));
        operations.add(transaction(4, TRANSACTION_COMMIT, 2, 2, 1));
        var received = new ArrayList<Operation>();
        var readerExited = new AtomicBoolean();
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        true,
                        ReplayTarget.immediate(
                                o -> {
                                    received.add(o);
                                    clock.set(
                                            3 * SECOND); // First RPC crosses the one-second window.
                                }),
                        false,
                        window)) {
            replay.read(
                    consumer -> {
                        try {
                            return source(operations).read(consumer);
                        } finally {
                            readerExited.set(true);
                        }
                    });
            replay.finish();
            assertTrue(readerExited.get());
            assertEquals(operations.subList(1, 4), received);
            var report = replay.describe();
            var transactions = (Map<?, ?>) report.get("transactions");
            var latency = (Map<?, ?>) transactions.get("latency");
            assertEquals(1L, latency.get("count"));
            assertEquals(2000.0, (Double) latency.get("mean_ms"), 0);
            assertEquals(1L, report.get("last_resolved_version"));
            assertEquals(1L, report.get("last_completed_transaction_id"));
            assertEquals(2L, report.get("private_context_reads"));
            var measured = (Map<?, ?>) report.get("workload_window");
            assertEquals("duration_limit", measured.get("stop_reason"));
            assertEquals(1.0, (Double) measured.get("window_seconds"), 0);
            assertEquals(1L, measured.get("sent_operations"));
            assertEquals(2L, measured.get("sent_after_window_operations"));
            assertEquals(0L, measured.get("completed_operations"));
            assertEquals(3L, measured.get("completed_after_window_operations"));
            assertEquals(1L, ((Map<?, ?>) report.get("search_latency")).get("count"));
            assertEquals(
                    2000.0, (Double) ((Map<?, ?>) report.get("search_latency")).get("mean_ms"), 0);
            assertEquals(1L, ((Map<?, ?>) measured.get("tail_search_latency")).get("count"));
        }
    }

    @Test(timeout = 5000)
    public void earlyEofHasItsOwnCutoffAndLateAckRemainsInLatency() throws Exception {
        var clock = new AtomicLong(SECOND);
        var window = new ReplayWindow(CONFIG.workloadLimit(), clock::get);
        var response = new CompletableFuture<Void>();
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        true,
                        id ->
                                (sequence, operation, stored) -> {
                                    clock.addAndGet(100_000_000L);
                                    return new ReplayTarget.SendHandle(
                                            CompletableFuture.completedFuture(null), response);
                                },
                        false,
                        window)) {
            replay.read(
                    source(
                            List.of(
                                    transaction(1, TRANSACTION_BEGIN, 1, 1, 0),
                                    write(1),
                                    transaction(2, TRANSACTION_COMMIT, 1, 1, 1))));
            assertEquals(0L, replay.describe().get("last_completed_transaction_id"));
            clock.addAndGet(100_000_000L);
            response.complete(null);
            replay.finish();
            var report = replay.describe();
            var measured = (Map<?, ?>) report.get("workload_window");
            assertEquals("input_exhausted", measured.get("stop_reason"));
            assertEquals(0.1, (Double) measured.get("window_seconds"), 1e-9);
            assertEquals(0.1, (Double) measured.get("tail_seconds"), 1e-9);
            assertEquals(0L, measured.get("completed_operations"));
            assertEquals(1L, measured.get("completed_after_window_operations"));
            assertEquals(
                    200.0, (Double) ((Map<?, ?>) report.get("write_latency")).get("mean_ms"), 0);
        }
    }

    @Test(timeout = 5000)
    public void tailDeadlineFailsEvenWithAnUnexpiredRpcTimeout() throws Exception {
        var clock = new AtomicLong(SECOND);
        var window = new ReplayWindow(CONFIG.workloadLimit(), clock::get);
        var response = new CompletableFuture<Void>();
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        true,
                        id ->
                                (sequence, operation, stored) ->
                                        new ReplayTarget.SendHandle(
                                                CompletableFuture.completedFuture(null), response),
                        false,
                        window)) {
            replay.read(
                    source(
                            List.of(
                                    transaction(1, TRANSACTION_BEGIN, 1, 1, 0),
                                    write(1),
                                    transaction(2, TRANSACTION_COMMIT, 1, 1, 1))));
            clock.addAndGet(5 * SECOND);
            var error = assertThrows(IOException.class, replay::finish);
            assertTrue(error.getMessage().contains("Workload drain timeout"));
        }
        assertTrue(response.isCancelled());
    }

    @Test(timeout = 5000)
    public void failedTailAckCannotBecomeSuccessfulTimedCompletion() throws Exception {
        var clock = new AtomicLong(SECOND);
        var window = new ReplayWindow(CONFIG.workloadLimit(), clock::get);
        var response = new CompletableFuture<Void>();
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        true,
                        id ->
                                (sequence, operation, stored) ->
                                        new ReplayTarget.SendHandle(
                                                CompletableFuture.completedFuture(null), response),
                        false,
                        window)) {
            replay.read(
                    source(
                            List.of(
                                    transaction(1, TRANSACTION_BEGIN, 1, 1, 0),
                                    write(1),
                                    transaction(2, TRANSACTION_COMMIT, 1, 1, 1))));
            clock.addAndGet(6 * SECOND);
            response.completeExceptionally(new IOException("tail write failed"));
            var error = assertThrows(IOException.class, replay::finish);
            assertTrue(error.getMessage().contains("Service response failed"));
            assertEquals(0L, replay.describe().get("last_completed_transaction_id"));
        }
    }

    @Test(timeout = 5000)
    public void windowCountsSuccessfulAcksAndTransactionsBeforeTheBoundary() throws Exception {
        var clock = new AtomicLong(SECOND);
        var window = new ReplayWindow(CONFIG.workloadLimit(), clock::get);
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        true,
                        ReplayTarget.immediate(o -> clock.addAndGet(100_000_000L)),
                        false,
                        window)) {
            replay.read(
                    source(
                            List.of(
                                    transaction(1, TRANSACTION_BEGIN, 1, 1, 0),
                                    write(1),
                                    transaction(2, TRANSACTION_COMMIT, 1, 1, 1))));
            replay.finish();
            var measured = (Map<?, ?>) replay.describe().get("workload_window");
            assertEquals(1L, measured.get("completed_operations"));
            assertEquals(1L, measured.get("completed_transactions"));
            assertEquals(0L, measured.get("completed_after_window_operations"));
            assertEquals(10.0, (Double) measured.get("operations_per_second"), 1e-9);
        }
    }
}
