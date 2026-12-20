package org.sibench.replay;

import static org.junit.Assert.*;
import static org.sibench.trace.IndexOperationTrace.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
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
                    false,
                    0,
                    0,
                    0,
                    0,
                    1,
                    16,
                    60,
                    1,
                    1 << 20,
                    Optional.of(new ReplayConfig.WorkloadLimit(1, 5)));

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

    @Test
    public void preflightAndSnapshotVerificationAlwaysReadTheWholeWorkload() throws Exception {
        var input =
                source(
                        List.of(
                                transaction(1, TRANSACTION_BEGIN, 1, 1, 0),
                                write(1),
                                transaction(2, TRANSACTION_COMMIT, 1, 1, 1),
                                transaction(3, TRANSACTION_BEGIN, 2, 2, 0),
                                write(2),
                                transaction(4, TRANSACTION_COMMIT, 2, 2, 1)));
        for (var phase :
                List.of(
                        ReplayProjection.Phase.PREFLIGHT,
                        ReplayProjection.Phase.SNAPSHOT_SEARCHES)) {
            var sent = new ArrayList<Operation>();
            try (var replay =
                    new ReplayProjection(
                            CONFIG,
                            phase,
                            ReplayTarget.immediate(sent::add),
                            () -> {
                                throw new AssertionError("Unexpected workload clock");
                            })) {
                replay.read(input);
                replay.finish();
                assertEquals(2L, replay.describe().get("last_resolved_version"));
                assertFalse(replay.describe().containsKey("workload_window"));
                assertEquals(
                        phase == ReplayProjection.Phase.PREFLIGHT
                                ? List.of(write(1), write(2))
                                : List.of(),
                        sent);
            }
        }
    }

    @Test
    public void admittedEmptyTransactionKeepsItsLatencyAcrossTheCutoff() throws Exception {
        var clock = new AtomicLong(SECOND);
        try (var dispatcher =
                new ReplayDispatcher(
                        CONFIG,
                        ReplayProjection.Phase.WORKLOAD,
                        ReplayTarget.immediate(o -> fail()),
                        clock::get)) {
            clock.set(2 * SECOND - 1);
            assertTrue(dispatcher.continueInput(true));
            clock.set(3 * SECOND);
            dispatcher.beginTransaction(1);
            dispatcher.endTransaction();
            assertFalse(dispatcher.continueInput(true));
            dispatcher.drain();
            var latency = (Map<?, ?>) dispatcher.telemetry().get("transaction_latency");
            assertEquals(1L, latency.get("count"));
            assertEquals(1000.000001, (double) latency.get("mean_ms"), 1e-9);
        }
    }

    @Test(timeout = 5000)
    public void stalledPrefetchCannotOutliveTheDrainAllowanceSilently() throws Exception {
        var blockedAt = new AtomicLong();
        java.util.function.LongSupplier clock =
                () -> {
                    long since = blockedAt.get();
                    return since == 0 ? SECOND : 6 * SECOND + (System.nanoTime() - since);
                };
        var release = new CountDownLatch(1);
        var reader = new AtomicReference<Thread>();
        IndexOperationTrace.Source stalled =
                consumer -> {
                    reader.set(Thread.currentThread());
                    // One second remains on the original drain deadline.
                    blockedAt.set(System.nanoTime());
                    try {
                        release.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException cancel) {
                        // Model a read that stays blocked even after cancellation.
                        try {
                            release.await(2, TimeUnit.SECONDS);
                        } catch (InterruptedException unexpected) {
                            throw new IOException(unexpected);
                        }
                    }
                    return 0;
                };
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        ReplayProjection.Phase.WORKLOAD,
                        ReplayTarget.immediate(o -> fail()),
                        clock)) {
            var failure = assertThrows(IOException.class, () -> replay.read(stalled));
            assertTrue(
                    failure.getMessage(), failure.getMessage().contains("Workload drain timeout"));
            assertTrue(reader.get().isAlive());
            assertTrue(reader.get().isDaemon());
        } finally {
            release.countDown();
            reader.get().join(1000);
            assertFalse(reader.get().isAlive());
        }
    }

    @Test(timeout = 5000)
    public void telemetryCountsOnlyAcceptedSendsAndClassifiesThemByStartTime() throws Exception {
        var clock = new AtomicLong(SECOND);
        var sent = new CompletableFuture<Void>();
        var response = new CompletableFuture<Void>();
        try (var dispatcher =
                new ReplayDispatcher(
                        CONFIG,
                        ReplayProjection.Phase.WORKLOAD,
                        id -> (seq, op, stored) -> new ReplayTarget.SendHandle(sent, response),
                        clock::get)) {
            var sender =
                    new FutureTask<Void>(
                            () -> {
                                assertTrue(dispatcher.continueInput(true));
                                dispatcher.beginTransaction(1);
                                dispatcher.send(write(1), null);
                                dispatcher.endTransaction();
                                dispatcher.drain();
                                return null;
                            });
            new Thread(sender).start();
            try {
                long deadline = System.nanoTime() + SECOND;
                while (response.getNumberOfDependents() == 0 && System.nanoTime() < deadline)
                    Thread.sleep(1);
                var sample = dispatcher.telemetry();
                assertEquals(1, sample.get("in_flight_rpcs"));
                var window = (Map<?, ?>) sample.get("workload_window");
                assertEquals(0L, window.get("sent_after_window_rpcs"));
                assertEquals(0L, window.get("sent_after_window_operations"));
                assertEquals(0L, window.get("sent_rpcs"));
                assertEquals(Map.of(), window.get("sent_by_kind"));
            } finally {
                clock.set(3 * SECOND);
                sent.complete(null);
                response.complete(null);
                sender.get(1, TimeUnit.SECONDS);
            }
            var window = (Map<?, ?>) dispatcher.telemetry().get("workload_window");
            assertEquals(1L, window.get("sent_rpcs"));
            assertEquals(1L, window.get("sent_operations"));
            assertEquals(0L, window.get("sent_after_window_rpcs"));
            assertEquals(1L, window.get("completed_after_window_rpcs"));
        }
    }

    @Test(timeout = 5000)
    public void deadlinePreservesWholeGroupPrivateContextAndTransactionButStopsPrefetchedNext()
            throws Exception {
        var clock = new AtomicLong(SECOND);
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
                        ReplayProjection.Phase.WORKLOAD,
                        ReplayTarget.immediate(
                                o -> {
                                    received.add(o);
                                    clock.set(
                                            3 * SECOND); // First RPC crosses the one-second window.
                                }),
                        clock::get)) {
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
        var response = new CompletableFuture<Void>();
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        ReplayProjection.Phase.WORKLOAD,
                        id ->
                                (sequence, operation, stored) -> {
                                    clock.addAndGet(100_000_000L);
                                    return new ReplayTarget.SendHandle(
                                            CompletableFuture.completedFuture(null), response);
                                },
                        clock::get)) {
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
        var response = new CompletableFuture<Void>();
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        ReplayProjection.Phase.WORKLOAD,
                        id ->
                                (sequence, operation, stored) ->
                                        new ReplayTarget.SendHandle(
                                                CompletableFuture.completedFuture(null), response),
                        clock::get)) {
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
        var response = new CompletableFuture<Void>();
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        ReplayProjection.Phase.WORKLOAD,
                        id ->
                                (sequence, operation, stored) ->
                                        new ReplayTarget.SendHandle(
                                                CompletableFuture.completedFuture(null), response),
                        clock::get)) {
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
        try (var replay =
                new ReplayProjection(
                        CONFIG,
                        ReplayProjection.Phase.WORKLOAD,
                        ReplayTarget.immediate(o -> clock.addAndGet(100_000_000L)),
                        clock::get)) {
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
