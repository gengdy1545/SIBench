package org.sibench.replay;

import static org.junit.Assert.*;

import com.google.gson.Gson;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.IndexOperationTrace.Range;

public class ReplayDispatcherTest {
    @Test
    public void oldestWriteSurvivesOutOfOrderAcksAndExcludesWarmupFromTails() throws Exception {
        var time = new AtomicLong(1);
        var acks = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
        try (var replay =
                new ReplayDispatcher(
                        config(2, 2, 1),
                        ReplayProjection.Phase.WORKLOAD,
                        id ->
                                (seq, op, stored) ->
                                        new ReplayTarget.SendHandle(
                                                CompletableFuture.completedFuture(null),
                                                acks.get(id)),
                        time::get)) {
            replay.send(baseline(1), null);
            time.addAndGet(100_000_000);
            replay.send(baseline(2), null);
            time.addAndGet(2_000_000);
            acks.get(1).complete(null);
            assertEquals(102.0, replay.telemetry().get("oldest_pending_write_ms"));
            acks.get(0).complete(null);
            replay.drain();
            var ack = (Map<?, ?>) replay.describe().get("write_offer_to_ack");
            assertEquals(1L, ack.get("count"));
            assertEquals(2.0, ack.get("max_ms"));
            assertEquals(0.0, replay.telemetry().get("oldest_pending_write_ms"));
        }
    }

    private static ReplayConfig config(int clients, int inFlight, long warmup) {
        return new ReplayConfig(
                true, 0, 0, warmup, 0, clients, inFlight, 2, 1, 1 << 20, Optional.empty());
    }

    private static final class ResponseTiming {
        final CompletableFuture<Void> response;
        long earliestStart = System.nanoTime(), latestStart, earliestEnd, latestEnd;

        ResponseTiming() {
            this(new CompletableFuture<>());
        }

        ResponseTiming(CompletableFuture<Void> response) {
            this.response = response;
        }

        ReplayTarget.SendHandle handle() {
            return handle(response);
        }

        ReplayTarget.SendHandle handle(CompletableFuture<Void> validated) {
            latestStart = System.nanoTime();
            return new ReplayTarget.SendHandle(
                    CompletableFuture.completedFuture(null), validated, response);
        }
    }

    private static void complete(ResponseTiming... samples) throws InterruptedException {
        for (var sample : samples) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (sample.response.getNumberOfDependents() == 0 && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertTrue(
                    "Dispatcher must observe the business response",
                    sample.response.getNumberOfDependents() > 0);
        }
        long before = System.nanoTime();
        for (var sample : samples) sample.earliestEnd = before;
        for (var sample : samples) sample.response.complete(null);
        long after = System.nanoTime();
        for (var sample : samples) sample.latestEnd = after;
    }

    private static void assertLatency(Map<?, ?> report, ResponseTiming... samples) {
        long minimumTotal = 0, maximumTotal = 0, minimumMax = 0, maximumMax = 0;
        for (var sample : samples) {
            long minimum = sample.earliestEnd - sample.latestStart;
            long maximum = sample.latestEnd - sample.earliestStart;
            minimumTotal += minimum;
            maximumTotal += maximum;
            minimumMax = Math.max(minimumMax, minimum);
            maximumMax = Math.max(maximumMax, maximum);
        }
        assertEquals((long) samples.length, report.get("count"));
        assertBetween(
                (double) report.get("mean_ms"),
                minimumTotal / 1e6 / samples.length,
                maximumTotal / 1e6 / samples.length);
        assertBetween((double) report.get("max_ms"), minimumMax / 1e6, maximumMax / 1e6);
    }

    private static void assertBetween(double actual, double minimum, double maximum) {
        assertTrue(
                actual + " outside [" + minimum + ", " + maximum + "]",
                actual >= minimum - 1e-9 && actual <= maximum + 1e-9);
    }

    private static Operation search(long unit) {
        return IndexOperationTrace.search(unit, 3, 0, Range.equal(IndexKey.ofInt(1)), 0, 0, 0)
                .withWorkUnitId(unit);
    }

    private static Operation baseline(long event) {
        return baseline(event, 0);
    }

    private static Operation baseline(long event, long version) {
        return IndexOperationTrace.write(
                        event,
                        IndexOperationTrace.INSERT,
                        3,
                        0,
                        IndexKey.ofInt(event),
                        version,
                        1,
                        event,
                        event)
                .withWorkUnitId(1);
    }

    private static Operation groupMember(int position, int size) {
        return IndexOperationTrace.search(
                        3,
                        3,
                        0,
                        Range.equal(IndexKey.ofInt(position)),
                        null,
                        0,
                        0,
                        IndexOperationTrace.UNION_GROUP,
                        position,
                        size)
                .withWorkUnitId(3);
    }

    @Test
    public void onlyTheFinalBusinessResponseCompletesLatency() throws Exception {
        var sample = new ResponseTiming();
        try (var dispatcher =
                new ReplayDispatcher(
                        config(1, 10, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) -> {
                                    var handle = sample.handle();
                                    // Delay inside the client so moving the latency start past
                                    // serialization is detectable.
                                    java.util.concurrent.locks.LockSupport.parkNanos(
                                            TimeUnit.MILLISECONDS.toNanos(20));
                                    return handle;
                                },
                        System::nanoTime)) {
            dispatcher.send(search(1), null);
            assertEquals(0L, dispatcher.describe().get("completed_operations"));
            assertEquals(
                    0L, ((Map<?, ?>) dispatcher.describe().get("search_latency")).get("count"));
            complete(sample);
            dispatcher.drain();
            assertLatency((Map<?, ?>) dispatcher.describe().get("search_latency"), sample);
        }
    }

    @Test
    public void admissionWaitIsSeparateFromClientCompletionLatency() throws Exception {
        var samples = List.of(new ResponseTiming(), new ResponseTiming());
        var firstSent = new CountDownLatch(1);
        var secondSent = new CountDownLatch(1);
        var error = new AtomicReference<Throwable>();
        try (var dispatcher =
                new ReplayDispatcher(
                        config(2, 1, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) -> {
                                    if (seq == 2) secondSent.countDown();
                                    return samples.get((int) seq - 1).handle();
                                },
                        System::nanoTime)) {
            var sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.send(search(1), null);
                                    firstSent.countDown();
                                    dispatcher.send(search(2), null);
                                    dispatcher.drain();
                                } catch (Throwable failure) {
                                    error.set(failure);
                                }
                            });
            sender.start();
            long waiting, release;
            try {
                assertTrue(firstSent.await(1, TimeUnit.SECONDS));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
                while (sender.getState() != Thread.State.TIMED_WAITING
                        && System.nanoTime() < deadline) Thread.sleep(1);
                assertEquals(Thread.State.TIMED_WAITING, sender.getState());
                assertEquals(1, secondSent.getCount());
                waiting = System.nanoTime();
                Thread.sleep(20);
                release = samples.get(1).earliestStart = System.nanoTime();
                complete(samples.get(0));
                assertTrue(secondSent.await(1, TimeUnit.SECONDS));
                complete(samples.get(1));
            } finally {
                samples.forEach(sample -> sample.response.complete(null));
                sender.join(3000);
            }
            assertNull(error.get());
            assertFalse(sender.isAlive());
            var report = dispatcher.describe();
            var sample = dispatcher.telemetry();
            var json = new Gson();
            var inclusive = "search_latency_including_replay_waits";
            assertEquals(
                    json.toJsonTree(report.get(inclusive)), json.toJsonTree(sample.get(inclusive)));
            assertTrue(
                    (double) ((Map<?, ?>) sample.get(inclusive)).get("max_ms")
                            >= (release - waiting) / 1e6);
            assertEquals(report.get("backpressure_seconds"), sample.get("backpressure_seconds"));
            assertEquals(
                    report.get("dependency_wait_seconds"), sample.get("dependency_wait_seconds"));
            assertEquals(0.0, report.get("dependency_wait_seconds"));
            assertEquals(0L, report.get("same_key_blocked_units"));
            assertEquals(0L, report.get("snapshot_blocked_units"));
            assertEquals(1L, report.get("peak_in_flight"));
            assertEquals(2, report.get("used_clients"));
            assertTrue((double) report.get("backpressure_seconds") >= (release - waiting) / 1e9);
            assertLatency(
                    (Map<?, ?>) report.get("search_latency"),
                    samples.toArray(ResponseTiming[]::new));
        }
    }

    @Test
    public void groupValidationWaitDoesNotReplaceIndividualBusinessResponseTimes()
            throws Exception {
        var validated = new CompletableFuture<Void>();
        var samples = List.of(new ResponseTiming(), new ResponseTiming());
        try (var dispatcher =
                new ReplayDispatcher(
                        config(1, 4, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (sequence, operation, stored) ->
                                        samples.get((int) sequence - 1).handle(validated),
                        System::nanoTime)) {
            dispatcher.send(groupMember(0, 2), null);
            dispatcher.send(groupMember(1, 2), null);
            complete(samples.get(0));
            complete(samples.get(1));
            assertEquals(0L, dispatcher.describe().get("completed_operations"));
            Thread.sleep(20);
            validated.complete(null);
            dispatcher.drain();
            assertLatency(
                    (Map<?, ?>) dispatcher.describe().get("search_latency"),
                    samples.toArray(ResponseTiming[]::new));
        }
    }

    @Test
    public void bufferedReadGroupWaitsForRoomBeforeItsFirstMember() throws Exception {
        var ordinary = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
        var grouped = List.of(new ResponseTiming(), new ResponseTiming(), new ResponseTiming());
        var ordinarySent = new CountDownLatch(1);
        var groupSent = new CountDownLatch(1);
        var groupCalls = new AtomicLong();
        var error = new AtomicReference<Throwable>();
        try (var dispatcher =
                new ReplayDispatcher(
                        config(1, 4, 2),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) -> {
                                    if (op.grouped()) {
                                        groupCalls.incrementAndGet();
                                        return grouped.get(op.expansionPosition()).handle();
                                    }
                                    return new ReplayTarget.SendHandle(
                                            CompletableFuture.completedFuture(null),
                                            ordinary.get((int) seq - 1));
                                },
                        System::nanoTime)) {
            var sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.send(search(1), null);
                                    dispatcher.send(search(2), null);
                                    ordinarySent.countDown();
                                    for (int i = 0; i < 3; i++)
                                        dispatcher.send(groupMember(i, 3), null);
                                    groupSent.countDown();
                                    dispatcher.drain();
                                } catch (Throwable failure) {
                                    error.set(failure);
                                }
                            });
            sender.start();
            long waiting, release;
            try {
                assertTrue(ordinarySent.await(1, TimeUnit.SECONDS));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
                while (sender.getState() != Thread.State.TIMED_WAITING
                        && System.nanoTime() < deadline) Thread.sleep(1);
                assertEquals(Thread.State.TIMED_WAITING, sender.getState());
                assertEquals(
                        "The first group member must wait for the whole group",
                        0,
                        groupCalls.get());
                waiting = System.nanoTime();
                Thread.sleep(20);
                release = System.nanoTime();
                for (var sample : grouped) sample.earliestStart = release;
                ordinary.get(0).complete(null);
                assertTrue(
                        "The group must reach its final member without a group response",
                        groupSent.await(1, TimeUnit.SECONDS));
                complete(grouped.toArray(ResponseTiming[]::new));
                ordinary.get(1).complete(null);
            } finally {
                ordinary.forEach(response -> response.complete(null));
                grouped.forEach(sample -> sample.response.complete(null));
                sender.join(3000);
                if (sender.isAlive()) {
                    sender.interrupt();
                    sender.join(1000);
                }
            }
            assertNull(error.get());
            assertFalse(sender.isAlive());
            var report = dispatcher.describe();
            assertEquals(5L, report.get("completed_operations"));
            assertTrue((double) report.get("backpressure_seconds") >= (release - waiting) / 1e9);
            assertLatency(
                    (Map<?, ?>) report.get("search_latency"),
                    grouped.toArray(ResponseTiming[]::new));
        }
    }

    @Test
    public void oversizedReadGroupFailsBeforeOpeningAClient() throws Exception {
        try (var dispatcher =
                new ReplayDispatcher(
                        config(1, 2, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client -> {
                            fail("An oversized group must be rejected before opening a client");
                            return null;
                        },
                        System::nanoTime)) {
            IOException error =
                    assertThrows(IOException.class, () -> dispatcher.send(groupMember(0, 3), null));
            assertTrue(error.getMessage().contains("3 members, exceeding max_in_flight=2"));
            assertEquals(0L, dispatcher.describe().get("basic_operations"));
            assertSame(error, assertThrows(IOException.class, dispatcher::drain));
        }
    }

    @Test
    public void snapshotWaitsOnlyForRequiredWritesAndExcludesDependencyTime() throws Exception {
        var oldWrite = new CompletableFuture<Void>();
        var newWrite = new CompletableFuture<Void>();
        var readResponse = new ResponseTiming();
        var independentReadSent = new CountDownLatch(1);
        var dependentReadSent = new CountDownLatch(1);
        var error = new AtomicReference<Throwable>();
        try (var dispatcher =
                new ReplayDispatcher(
                        config(2, 8, 3),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) -> {
                                    CompletableFuture<Void> response;
                                    if (op.kind() != IndexOperationTrace.SEARCH)
                                        response = op.version() == 1 ? oldWrite : newWrite;
                                    else if (op.readTimestamp() == 0) {
                                        independentReadSent.countDown();
                                        response = CompletableFuture.completedFuture(null);
                                    } else {
                                        var handle = readResponse.handle();
                                        dependentReadSent.countDown();
                                        return handle;
                                    }
                                    return new ReplayTarget.SendHandle(
                                            CompletableFuture.completedFuture(null), response);
                                },
                        System::nanoTime)) {
            var sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.send(baseline(1, 1).withWorkUnitId(1), null);
                                    dispatcher.send(baseline(2, 2).withWorkUnitId(2), null);
                                    dispatcher.send(
                                            search(3),
                                            null); // Timestamp zero is independent of both writes.
                                    dispatcher.send(
                                            IndexOperationTrace.search(
                                                            4,
                                                            3,
                                                            0,
                                                            Range.equal(IndexKey.ofInt(1)),
                                                            1,
                                                            0,
                                                            0)
                                                    .withWorkUnitId(4),
                                            null);
                                    dispatcher.drain();
                                } catch (Throwable failure) {
                                    error.set(failure);
                                }
                            });
            sender.start();
            long waiting, release;
            try {
                assertTrue(independentReadSent.await(1, TimeUnit.SECONDS));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
                while (sender.getState() != Thread.State.TIMED_WAITING
                        && System.nanoTime() < deadline) Thread.sleep(1);
                assertEquals(Thread.State.TIMED_WAITING, sender.getState());
                assertEquals(
                        "Snapshot must wait for its required write response",
                        1,
                        dependentReadSent.getCount());
                waiting = System.nanoTime();
                Thread.sleep(20);
                release = readResponse.earliestStart = System.nanoTime();
                oldWrite.complete(null);
                assertTrue(
                        "A newer pending write must not block the older snapshot",
                        dependentReadSent.await(1, TimeUnit.SECONDS));
                assertFalse(newWrite.isDone());
                complete(readResponse);
                newWrite.complete(null);
            } finally {
                oldWrite.complete(null);
                newWrite.complete(null);
                readResponse.response.complete(null);
                sender.join(3000);
                if (sender.isAlive()) {
                    sender.interrupt();
                    sender.join(1000);
                }
            }
            assertNull(error.get());
            assertFalse(sender.isAlive());
            var report = dispatcher.describe();
            assertTrue((double) report.get("dependency_wait_seconds") >= (release - waiting) / 1e9);
            assertEquals(0.0, (double) report.get("backpressure_seconds"), 0);
            assertLatency((Map<?, ?>) report.get("search_latency"), readResponse);
        }
    }

    private static Operation write(long unit, long version) {
        return baseline(unit, version).withWorkUnitId(unit);
    }

    private static Operation read(long unit, long readTimestamp) {
        return IndexOperationTrace.search(
                        unit, 3, 0, Range.equal(IndexKey.ofInt(1)), readTimestamp, 0, 0)
                .withWorkUnitId(unit);
    }

    private static Operation groupMember(long unit, long readTimestamp, int position, int size) {
        return IndexOperationTrace.search(
                        unit,
                        3,
                        0,
                        Range.equal(IndexKey.ofInt(position)),
                        null,
                        readTimestamp,
                        0,
                        IndexOperationTrace.UNION_GROUP,
                        position,
                        size)
                .withWorkUnitId(unit);
    }

    @Test
    public void delayedWarmupResponsesStayOutsideTheMeasuredWindow() throws Exception {
        for (boolean batch : new boolean[] {false, true}) {
            var response = new CompletableFuture<Void>();
            try (var dispatcher =
                    new ReplayDispatcher(
                            config(1, 10, 1),
                            ReplayProjection.Phase.WORKLOAD,
                            client ->
                                    (sequence, operation, stored) ->
                                            new ReplayTarget.SendHandle(
                                                    CompletableFuture.completedFuture(null),
                                                    response),
                            System::nanoTime)) {
                dispatcher.send(batch ? baseline(1) : search(1), null);
                dispatcher.send(batch ? baseline(2) : search(2), null);
                response.complete(null);
                dispatcher.drain();
                var report = dispatcher.describe();
                assertEquals(
                        1L,
                        ((Map<?, ?>) report.get(batch ? "write_latency" : "search_latency"))
                                .get("count"));
                var measurement = (Map<?, ?>) report.get("measurement");
                assertEquals(
                        1.0,
                        (double) measurement.get("completion_rate")
                                * (double) measurement.get("completion_seconds"),
                        1e-9);
            }
        }
    }

    @Test
    public void measuredWindowStartsAfterTheWarmupCalls() throws Exception {
        try (var dispatcher =
                new ReplayDispatcher(
                        config(1, 10, 2),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (sequence, operation, stored) ->
                                        ReplayTarget.SendHandle.completed(),
                        System::nanoTime)) {
            for (long unit = 1; unit <= 5; unit++) dispatcher.send(search(unit), null);
            dispatcher.drain();
            var report = dispatcher.describe();
            var measurement = (Map<?, ?>) report.get("measurement");
            assertEquals(2L, measurement.get("warmup_operations"));
            assertEquals(3L, measurement.get("measured_operations"));
            assertEquals("N/A", measurement.get("target_arrival_rate"));
            assertEquals(3L, ((Map<?, ?>) report.get("search_latency")).get("count"));
            assertEquals(5L, report.get("completed_responses"));
        }
    }

    @Test
    public void serializesLocalSendsWithoutWaitingForServiceResponses() throws Exception {
        List<Long> sends = new ArrayList<>();
        List<Integer> clients = new ArrayList<>();
        List<CompletableFuture<Void>> responses = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> firstSent = new CompletableFuture<>();
        CountDownLatch firstCall = new CountDownLatch(1), allSent = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (var dispatcher =
                new ReplayDispatcher(
                        config(3, 10, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (sequence, operation, stored) -> {
                                    synchronized (sends) {
                                        sends.add(sequence);
                                        clients.add(client);
                                        responses.add(new CompletableFuture<>());
                                    }
                                    if (sequence == 1) firstCall.countDown();
                                    if (sequence == 4) allSent.countDown();
                                    return new ReplayTarget.SendHandle(
                                            sequence == 1
                                                    ? firstSent
                                                    : CompletableFuture.completedFuture(null),
                                            responses.get((int) sequence - 1));
                                },
                        System::nanoTime)) {
            Thread sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.send(search(1), null);
                                    dispatcher.send(search(2), null);
                                    dispatcher.send(search(2), null);
                                    dispatcher.send(search(3), null);
                                    dispatcher.drain();
                                } catch (Throwable error) {
                                    failure.set(error);
                                }
                            });
            sender.start();
            try {
                assertTrue(firstCall.await(1, TimeUnit.SECONDS));
                synchronized (sends) {
                    assertEquals(List.of(1L), sends);
                }
                firstSent.complete(null);
                assertTrue(allSent.await(1, TimeUnit.SECONDS));
                assertEquals(List.of(1L, 2L, 3L, 4L), sends);
                assertEquals(List.of(0, 1, 2, 0), clients);
                for (int i = responses.size() - 1; i >= 0; i--) responses.get(i).complete(null);
            } finally {
                firstSent.complete(null);
                for (var response : responses) response.complete(null);
                sender.join(3000);
            }
            assertFalse(sender.isAlive());
            assertNull(failure.get());
            assertEquals(4L, dispatcher.describe().get("completed_responses"));
            assertEquals(3L, dispatcher.describe().get("work_units"));
            dispatcher.requireClientCoverage();
        }
    }

    @Test
    public void failuresStopSendingAndClientsAreClosed() throws Exception {
        CompletableFuture<Void> response = new CompletableFuture<>();
        List<Integer> closed = new ArrayList<>();
        var dispatcher =
                new ReplayDispatcher(
                        config(2, 10, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                new ReplayTarget() {
                                    @Override
                                    public SendHandle send(
                                            long seq,
                                            Operation op,
                                            org.sibench.adapters.proto.TraceOperation stored) {
                                        return new SendHandle(
                                                CompletableFuture.completedFuture(null), response);
                                    }

                                    @Override
                                    public void close() {
                                        closed.add(client);
                                    }
                                },
                        System::nanoTime);
        dispatcher.send(search(1), null);
        response.completeExceptionally(new IOException("Rejected"));
        assertThrows(IOException.class, () -> dispatcher.send(search(2), null));
        assertThrows(IOException.class, dispatcher::drain);
        dispatcher.close();
        assertEquals(List.of(0), closed);
        assertThrows(IOException.class, () -> dispatcher.send(search(1), null));
        try (var failedSend =
                new ReplayDispatcher(
                        config(1, 10, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) ->
                                        new ReplayTarget.SendHandle(
                                                CompletableFuture.failedFuture(
                                                        new IOException("send")),
                                                CompletableFuture.completedFuture(null)),
                        System::nanoTime)) {
            assertThrows(IOException.class, () -> failedSend.send(search(1), null));
            assertThrows(IOException.class, () -> failedSend.send(search(2), null));
        }
    }

    @Test
    public void supportsManyClientsAndRejectsMissingCoverage() throws Exception {
        // 128 is an experiment setting, not a limit: 256 clients work when units cover them.
        for (int clients : new int[] {128, 256}) {
            try (var dispatcher =
                    new ReplayDispatcher(
                            config(clients, 10, 0),
                            ReplayProjection.Phase.WORKLOAD,
                            ReplayTarget.immediate(op -> {}),
                            System::nanoTime)) {
                for (int i = 1; i <= clients; i++) dispatcher.send(search(i), null);
                dispatcher.drain();
                dispatcher.requireClientCoverage();
                assertEquals(clients, dispatcher.describe().get("used_clients"));
            }
        }
        try (var dispatcher =
                new ReplayDispatcher(
                        config(128, 10, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        ReplayTarget.immediate(op -> {}),
                        System::nanoTime)) {
            dispatcher.send(search(1), null);
            assertThrows(IOException.class, dispatcher::requireClientCoverage);
        }
    }

    @Test
    public void responseAndLocalSendTimeoutsStopReplayAndCancelOutstandingRequests()
            throws Exception {
        for (boolean localTimeout : new boolean[] {true, false}) {
            var sent =
                    localTimeout
                            ? new CompletableFuture<Void>()
                            : CompletableFuture.<Void>completedFuture(null);
            var response = new CompletableFuture<Void>();
            var dispatcher =
                    new ReplayDispatcher(
                            new ReplayConfig(
                                    true, 0, 0, 0, 0, 1, 1, 1, 1, 1 << 20, Optional.empty()),
                            ReplayProjection.Phase.WORKLOAD,
                            client ->
                                    (seq, op, stored) ->
                                            new ReplayTarget.SendHandle(sent, response),
                            System::nanoTime);
            try {
                if (localTimeout)
                    assertThrows(IOException.class, () -> dispatcher.send(search(1), null));
                else {
                    dispatcher.send(search(1), null);
                    var error = assertThrows(IOException.class, dispatcher::drain);
                    assertTrue(
                            error.getMessage(),
                            error.getMessage()
                                    .contains("source event 1, search, transaction 0, version 0"));
                }
                assertThrows(IOException.class, () -> dispatcher.send(search(2), null));
            } finally {
                dispatcher.close();
            }
            assertTrue(response.isCancelled());
            if (localTimeout) assertTrue(sent.isCancelled());
        }
    }

    @Test
    public void coverageIsCheckedAfterSecondaryFilteringWithoutRenumberingWorkUnits()
            throws Exception {
        var operations =
                List.of(
                        search(1),
                        IndexOperationTrace.search(
                                        2, 5, 1, Range.equal(IndexKey.ofInt(10)), 0, 0, 0)
                                .withWorkUnitId(2),
                        search(3));
        for (boolean secondary : new boolean[] {false, true}) {
            List<Integer> routes = new ArrayList<>();
            var config =
                    new ReplayConfig(secondary, 0, 0, 0, 0, 2, 10, 2, 1, 1 << 20, Optional.empty());
            try (var projection =
                    new ReplayProjection(
                            config,
                            ReplayProjection.Phase.BASELINE,
                            client ->
                                    (seq, op, stored) -> {
                                        routes.add(client);
                                        return ReplayTarget.SendHandle.completed();
                                    })) {
                for (var operation : operations) projection.accept(operation);
                projection.finish();
                assertEquals(secondary ? List.of(0, 1, 0) : List.of(0, 1), routes);
                projection.requireClientCoverage();
            }
        }
    }

    @Test
    public void interruptionPreservesFlagAndPendingResponseIsCancelledOnClose() throws Exception {
        CompletableFuture<Void> response = new CompletableFuture<>();
        CountDownLatch sent = new CountDownLatch(1);
        AtomicReference<Throwable> error = new AtomicReference<>();
        java.util.concurrent.atomic.AtomicBoolean interrupted =
                new java.util.concurrent.atomic.AtomicBoolean();
        try (var dispatcher =
                new ReplayDispatcher(
                        config(1, 10, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) -> {
                                    sent.countDown();
                                    return new ReplayTarget.SendHandle(
                                            CompletableFuture.completedFuture(null), response);
                                },
                        System::nanoTime)) {
            Thread sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.send(search(1), null);
                                    dispatcher.drain();
                                } catch (IOException failure) {
                                    error.set(failure);
                                    interrupted.set(Thread.currentThread().isInterrupted());
                                }
                            });
            sender.start();
            try {
                assertTrue(sent.await(1, TimeUnit.SECONDS));
                sender.interrupt();
            } finally {
                sender.join(3000);
                if (sender.isAlive()) {
                    response.complete(null);
                    sender.interrupt();
                    sender.join(3000);
                }
            }
            assertFalse(sender.isAlive());
            assertTrue(interrupted.get());
            assertTrue(error.get() instanceof IOException);
        }
        assertTrue(response.isCancelled());
    }

    @Test
    public void completedResponseCannotHideAnExpiredRequestOrUnfinishedLocalSend()
            throws Exception {
        var response = new CompletableFuture<Void>();
        try (var dispatcher =
                new ReplayDispatcher(
                        new ReplayConfig(true, 0, 0, 0, 0, 1, 10, 1, 1, 1 << 20, Optional.empty()),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) ->
                                        new ReplayTarget.SendHandle(
                                                CompletableFuture.completedFuture(null), response),
                        System::nanoTime)) {
            dispatcher.send(search(1), null);
            Thread.sleep(1100);
            response.complete(null);
            assertThrows(IOException.class, dispatcher::drain);
            assertEquals(1L, dispatcher.describe().get("timed_out_operations"));
            assertThrows(IOException.class, () -> dispatcher.send(search(2), null));
        }
        var localSend = new CompletableFuture<Void>();
        var dispatcher =
                new ReplayDispatcher(
                        new ReplayConfig(true, 0, 0, 0, 0, 1, 10, 1, 1, 1 << 20, Optional.empty()),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) ->
                                        new ReplayTarget.SendHandle(
                                                localSend, CompletableFuture.completedFuture(null)),
                        System::nanoTime);
        try {
            assertThrows(IOException.class, () -> dispatcher.send(search(1), null));
        } finally {
            dispatcher.close();
        }
        assertTrue(localSend.isCancelled());
    }

    private static ReplayConfig batching(int clients, int inFlight, int batchSize, long warmup) {
        return new ReplayConfig(
                true, 0, 0, warmup, 0, clients, inFlight, 3, batchSize, 1 << 20, Optional.empty());
    }

    private abstract static class BatchTarget implements ReplayTarget {
        abstract SendHandle call(List<Operation> operations) throws IOException;

        @Override
        public SendHandle send(
                long seq, Operation op, org.sibench.adapters.proto.TraceOperation stored)
                throws IOException {
            return call(List.of(op));
        }

        @Override
        public SendHandle sendBatch(
                long seq,
                List<Operation> ops,
                List<org.sibench.adapters.proto.TraceOperation> stored)
                throws IOException {
            return call(ops);
        }
    }

    private static void awaitWaiting(Thread sender) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (sender.getState() != Thread.State.TIMED_WAITING && System.nanoTime() < until)
            Thread.sleep(1);
        assertEquals(Thread.State.TIMED_WAITING, sender.getState());
    }

    @Test(timeout = 10000)
    public void aHeadReadBlocksLaterWritesAndKeepsWarmupInTraceOrder() throws Exception {
        var first = new CompletableFuture<Void>();
        var second = new CompletableFuture<Void>();
        var order = new CopyOnWriteArrayList<Long>();
        var error = new AtomicReference<Throwable>();
        try (var dispatcher =
                new ReplayDispatcher(
                        config(3, 8, 2),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) -> {
                                    order.add(op.sourceEvent());
                                    return new ReplayTarget.SendHandle(
                                            CompletableFuture.completedFuture(null),
                                            op.kind() == IndexOperationTrace.SEARCH
                                                    ? CompletableFuture.completedFuture(null)
                                                    : op.version() == 1 ? first : second);
                                },
                        System::nanoTime)) {
            var sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.send(write(1, 1), null);
                                    dispatcher.send(read(2, 1), null);
                                    dispatcher.send(write(3, 2), null);
                                    dispatcher.send(read(4, 2), null);
                                    dispatcher.drain();
                                } catch (Throwable failure) {
                                    error.set(failure);
                                }
                            });
            sender.start();
            try {
                awaitWaiting(sender);
                // Event 3 must not overtake event 2, which waits for event 1's write.
                assertEquals(List.of(1L), order);
                first.complete(null);
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
                while (order.size() < 3 && System.nanoTime() < until) Thread.sleep(1);
                assertEquals(List.of(1L, 2L, 3L), order);
                assertFalse(second.isDone());
                second.complete(null);
            } finally {
                first.complete(null);
                second.complete(null);
                sender.join(4000);
            }
            assertFalse(sender.isAlive());
            assertNull(error.get());
            assertEquals(List.of(1L, 2L, 3L, 4L), order);
            assertEquals(1L, ((Map<?, ?>) dispatcher.describe().get("write_latency")).get("count"));
            assertEquals(
                    1L, ((Map<?, ?>) dispatcher.describe().get("search_latency")).get("count"));
        }
    }

    @Test(timeout = 10000)
    public void sameKeyWaitsAcrossClientsWithoutLettingAnIndependentFollowerOvertake()
            throws Exception {
        var first = new CompletableFuture<Void>();
        var calls = new CopyOnWriteArrayList<Integer>();
        var error = new AtomicReference<Throwable>();
        try (var dispatcher =
                new ReplayDispatcher(
                        config(3, 8, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (seq, op, stored) -> {
                                    calls.add(client);
                                    return new ReplayTarget.SendHandle(
                                            CompletableFuture.completedFuture(null),
                                            seq == 1
                                                    ? first
                                                    : CompletableFuture.completedFuture(null));
                                },
                        System::nanoTime)) {
            var sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.send(write(1, 1), null);
                                    dispatcher.send(
                                            write(1, 2),
                                            null); // Same physical key, another version/client.
                                    dispatcher.send(write(3, 2), null);
                                    dispatcher.drain();
                                } catch (Throwable failure) {
                                    error.set(failure);
                                }
                            });
            sender.start();
            try {
                awaitWaiting(sender);
                assertEquals(List.of(0), calls);
            } finally {
                first.complete(null);
                sender.join(4000);
            }
            assertFalse(sender.isAlive());
            assertNull(error.get());
            assertEquals(List.of(0, 1, 2), calls);
        }
    }

    @Test(timeout = 10000)
    public void sameKeyAndSnapshotWaitsCountEachBlockedBatchAndReadGroupOnce() throws Exception {
        var time = new AtomicLong(1);
        var first = new CompletableFuture<Void>();
        var second = new CompletableFuture<Void>();
        var secondSent = new CountDownLatch(1);
        try (var dispatcher =
                new ReplayDispatcher(
                        batching(2, 4, 2, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                new BatchTarget() {
                                    @Override
                                    SendHandle call(List<Operation> ops) {
                                        if (ops.get(0).kind() == IndexOperationTrace.SEARCH)
                                            return SendHandle.completed();
                                        if (client == 1) secondSent.countDown();
                                        return new SendHandle(
                                                CompletableFuture.completedFuture(null),
                                                client == 0 ? first : second);
                                    }
                                },
                        time::get)) {
            var task =
                    new FutureTask<Void>(
                            () -> {
                                dispatcher.send(write(1, 1), null);
                                dispatcher.send(write(2, 1), null);
                                dispatcher.send(write(1, 2), null);
                                time.addAndGet(7_000_000); // Batch assembly before the wait.
                                dispatcher.send(write(2, 2), null);
                                dispatcher.send(groupMember(3, 2, 0, 2), null);
                                dispatcher.send(groupMember(3, 2, 1, 2), null);
                                dispatcher.drain();
                                return null;
                            });
            var sender = new Thread(task);
            sender.start();
            try {
                awaitWaiting(sender);
                time.addAndGet(11_000_000);
                assertEquals(0.0, dispatcher.telemetry().get("dependency_wait_seconds"));
                first.complete(null);
                assertTrue(secondSent.await(1, TimeUnit.SECONDS));
                awaitWaiting(sender);
                time.addAndGet(23_000_000);
                var sample = dispatcher.telemetry();
                assertEquals(0.011, sample.get("same_key_wait_seconds"));
                assertEquals(1L, sample.get("same_key_blocked_units"));
                assertEquals(0.0, sample.get("snapshot_wait_seconds"));
                assertEquals(0L, sample.get("snapshot_blocked_units"));
                assertEquals(0.011, sample.get("dependency_wait_seconds"));
            } finally {
                first.complete(null);
                second.complete(null);
                sender.join(4000);
            }
            assertFalse(sender.isAlive());
            task.get();
            for (var report : List.of(dispatcher.telemetry(), dispatcher.describe())) {
                assertEquals(0.011, report.get("same_key_wait_seconds"));
                assertEquals(0.023, report.get("snapshot_wait_seconds"));
                assertEquals(0.034, report.get("dependency_wait_seconds"));
                assertEquals(1L, report.get("same_key_blocked_units"));
                assertEquals(1L, report.get("snapshot_blocked_units"));
                assertEquals(0.0, report.get("backpressure_seconds"));
            }
        }
    }

    @Test(timeout = 10000)
    public void snapshotTracksEveryPendingBatchAtVersionZeroRegardlessOfSendOrder()
            throws Exception {
        var responses =
                List.of(
                        new CompletableFuture<Void>(),
                        new CompletableFuture<Void>(),
                        new CompletableFuture<Void>());
        var sent = new CountDownLatch(1);
        var readSent = new CountDownLatch(1);
        var error = new AtomicReference<Throwable>();
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        try (var dispatcher =
                new ReplayDispatcher(
                        config(3, 8, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                (sequence, operation, stored) -> {
                                    if (operation.kind() == IndexOperationTrace.SEARCH) {
                                        readSent.countDown();
                                        return ReplayTarget.SendHandle.completed();
                                    }
                                    return new ReplayTarget.SendHandle(
                                            CompletableFuture.completedFuture(null),
                                            responses.get(calls.getAndIncrement()));
                                },
                        System::nanoTime)) {
            var sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.send(write(1, 20), null);
                                    dispatcher.send(write(2, 0), null);
                                    dispatcher.send(write(3, 0), null);
                                    sent.countDown();
                                    dispatcher.send(read(4, 0), null);
                                    dispatcher.drain();
                                } catch (Throwable failure) {
                                    error.set(failure);
                                }
                            });
            sender.start();
            try {
                assertTrue(sent.await(1, TimeUnit.SECONDS));
                responses.get(2).complete(null);
                assertFalse(
                        "One ACK must not remove another batch at the same version",
                        readSent.await(30, TimeUnit.MILLISECONDS));
                responses.get(1).complete(null);
                assertTrue(readSent.await(1, TimeUnit.SECONDS));
                assertFalse(
                        "A newer write sent first must not block snapshot zero",
                        responses.get(0).isDone());
            } finally {
                responses.forEach(response -> response.complete(null));
                sender.join(4000);
            }
            assertFalse(sender.isAlive());
            assertNull(error.get());
        }
    }

    @Test(timeout = 10000)
    public void transactionsSpanClientsAndOverlapUntilTheirSnapshotNeedsAllBatchAcks()
            throws Exception {
        var responses =
                List.of(
                        new CompletableFuture<Void>(),
                        new CompletableFuture<Void>(),
                        new CompletableFuture<Void>());
        var routes = new CopyOnWriteArrayList<Integer>();
        var batches = new CopyOnWriteArrayList<List<Long>>();
        var sent = new CountDownLatch(1);
        var readSent = new CountDownLatch(1);
        var error = new AtomicReference<Throwable>();
        try (var dispatcher =
                new ReplayDispatcher(
                        batching(2, 8, 2, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                new BatchTarget() {
                                    @Override
                                    SendHandle call(List<Operation> ops) {
                                        if (ops.get(0).kind() == IndexOperationTrace.SEARCH) {
                                            readSent.countDown();
                                            return SendHandle.completed();
                                        }
                                        routes.add(client);
                                        batches.add(
                                                ops.stream().map(Operation::sourceEvent).toList());
                                        return new SendHandle(
                                                CompletableFuture.completedFuture(null),
                                                responses.get(batches.size() - 1));
                                    }
                                },
                        System::nanoTime)) {
            var sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.beginTransaction(10);
                                    for (int i = 1; i <= 4; i++)
                                        dispatcher.send(write(i, 10).withTransaction(10, i), null);
                                    dispatcher.endTransaction();
                                    dispatcher.beginTransaction(
                                            30); // Version gaps must not block completion progress.
                                    for (int i = 5; i <= 6; i++)
                                        dispatcher.send(write(i, 30).withTransaction(30, i), null);
                                    dispatcher.endTransaction();
                                    sent.countDown();
                                    dispatcher.send(read(7, 10), null);
                                    dispatcher.drain();
                                } catch (Throwable failure) {
                                    error.set(failure);
                                }
                            });
            sender.start();
            try {
                assertTrue(sent.await(1, TimeUnit.SECONDS));
                assertEquals(List.of(List.of(1L, 2L), List.of(3L, 4L), List.of(5L, 6L)), batches);
                assertEquals(
                        List.of(0, 1, 0),
                        routes); // One client also holds multiple batches in flight.
                assertTrue(responses.stream().noneMatch(CompletableFuture::isDone));
                responses.get(1).complete(null); // T10's second client finishes first.
                assertFalse(readSent.await(30, TimeUnit.MILLISECONDS));
                assertEquals(
                        0L,
                        ((Map<?, ?>) dispatcher.describe().get("transactions"))
                                .get("write_completion_version"));
                responses.get(0).complete(null);
                assertTrue(readSent.await(1, TimeUnit.SECONDS));
                assertFalse(responses.get(2).isDone()); // T30 does not block the T10 snapshot.
                assertEquals(
                        10L,
                        ((Map<?, ?>) dispatcher.describe().get("transactions"))
                                .get("write_completion_version"));
            } finally {
                responses.forEach(r -> r.complete(null));
                sender.join(4000);
            }
            assertFalse(sender.isAlive());
            assertNull(error.get());
            var report = dispatcher.describe();
            assertEquals(7L, report.get("completed_operations"));
            assertEquals(4L, report.get("completed_responses"));
            assertEquals(3L, ((Map<?, ?>) report.get("write_latency")).get("count"));
            assertEquals(2L, ((Map<?, ?>) report.get("transactions")).get("completed"));
            assertEquals(
                    30L, ((Map<?, ?>) report.get("transactions")).get("write_completion_version"));
        }
    }

    @Test
    public void readsTransactionEndsAndWarmupCutBatchesWithoutChangingOperationOrder()
            throws Exception {
        var batches = new ArrayList<List<Long>>();
        try (var dispatcher =
                new ReplayDispatcher(
                        batching(3, 16, 8, 1),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                new BatchTarget() {
                                    @Override
                                    SendHandle call(List<Operation> ops) {
                                        batches.add(
                                                ops.stream().map(Operation::sourceEvent).toList());
                                        return SendHandle.completed();
                                    }
                                },
                        System::nanoTime)) {
            dispatcher.beginTransaction(1);
            dispatcher.send(write(1, 1), null);
            dispatcher.send(write(2, 1), null); // Warmup ends the first batch.
            dispatcher.send(write(3, 1), null);
            dispatcher.send(read(4, 0), null); // Read ends [2,3].
            dispatcher.send(write(5, 1), null);
            dispatcher.endTransaction(); // Final partial batch must leave before the next
            // transaction.
            dispatcher.beginTransaction(2);
            dispatcher.send(write(6, 2), null);
            dispatcher.send(write(7, 2), null);
            dispatcher.endTransaction();
            dispatcher.drain();
            assertEquals(
                    List.of(
                            List.of(1L),
                            List.of(2L, 3L),
                            List.of(4L),
                            List.of(5L),
                            List.of(6L, 7L)),
                    batches);
            assertEquals(3L, ((Map<?, ?>) dispatcher.describe().get("write_latency")).get("count"));
            assertEquals(
                    6L,
                    ((Map<?, ?>) dispatcher.describe().get("measurement"))
                            .get("completed_operations"));
            assertEquals(
                    1L,
                    ((Map<?, ?>)
                                    ((Map<?, ?>) dispatcher.describe().get("transactions"))
                                            .get("latency"))
                            .get("count"));
        }
    }

    @Test
    public void byteLimitUsesTheWholeEncodedBatchAndRejectsAnOversizedMember() throws Exception {
        var wire = org.sibench.adapters.proto.WriteBatchRequest.newBuilder();
        for (int i = 1; i <= 2; i++)
            wire.addMutations(
                    org.sibench.adapters.proto.Mutation.newBuilder()
                            .setPut(
                                    (org.sibench.adapters.proto.PutRequest)
                                            org.sibench.trace.OperationRequests.request(
                                                    write(i, 1),
                                                    org.sibench.adapters.ValueKind.LOCATOR)));
        int cap = wire.build().getSerializedSize();
        var batches = new ArrayList<Integer>();
        var config = new ReplayConfig(true, 0, 0, 0, 0, 2, 16, 3, 8, cap, Optional.empty());
        try (var dispatcher =
                new ReplayDispatcher(
                        config,
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                new BatchTarget() {
                                    @Override
                                    SendHandle call(List<Operation> ops) {
                                        batches.add(ops.size());
                                        return SendHandle.completed();
                                    }
                                },
                        System::nanoTime)) {
            for (int i = 1; i <= 5; i++) dispatcher.send(write(i, 1), null);
            dispatcher.drain();
            assertEquals(List.of(2, 2, 1), batches);
        }
        var tooSmall = new ReplayConfig(true, 0, 0, 0, 0, 1, 1, 3, 1, 1, Optional.empty());
        try (var dispatcher =
                new ReplayDispatcher(
                        tooSmall,
                        ReplayProjection.Phase.WORKLOAD,
                        client -> {
                            throw new AssertionError("Must not open transport");
                        },
                        System::nanoTime)) {
            assertTrue(
                    assertThrows(IOException.class, () -> dispatcher.send(write(1, 1), null))
                            .getMessage()
                            .contains("write_batch_bytes"));
        }
    }

    @Test(timeout = 10000)
    public void batchesConsumeOperationCapacityAndProduceOneLatencySample() throws Exception {
        var response = new ResponseTiming();
        var secondCall = new CountDownLatch(1);
        var firstSent = new CountDownLatch(1);
        var error = new AtomicReference<Throwable>();
        try (var dispatcher =
                new ReplayDispatcher(
                        batching(2, 2, 2, 0),
                        ReplayProjection.Phase.WORKLOAD,
                        client ->
                                new BatchTarget() {
                                    @Override
                                    SendHandle call(List<Operation> ops) {
                                        if (ops.size() == 2) return response.handle();
                                        secondCall.countDown();
                                        return SendHandle.completed();
                                    }
                                },
                        System::nanoTime)) {
            var sender =
                    new Thread(
                            () -> {
                                try {
                                    dispatcher.send(baseline(1), null);
                                    dispatcher.send(baseline(2), null);
                                    firstSent.countDown();
                                    dispatcher.send(baseline(3), null);
                                    dispatcher.drain();
                                } catch (Throwable failure) {
                                    error.set(failure);
                                }
                            });
            sender.start();
            try {
                assertTrue(firstSent.await(1, TimeUnit.SECONDS));
                assertEquals(2L, dispatcher.describe().get("pending_responses"));
                assertEquals(1, dispatcher.describe().get("pending_completion_groups"));
                assertFalse(secondCall.await(30, TimeUnit.MILLISECONDS));
                complete(response);
                assertTrue(secondCall.await(1, TimeUnit.SECONDS));
            } finally {
                response.response.complete(null);
                sender.join(4000);
            }
            assertFalse(sender.isAlive());
            assertNull(error.get());
            assertEquals(2L, dispatcher.describe().get("completed_responses"));
            assertEquals(3L, dispatcher.describe().get("completed_operations"));
            assertEquals(2L, ((Map<?, ?>) dispatcher.describe().get("write_latency")).get("count"));
            assertEquals(2L, dispatcher.describe().get("peak_in_flight"));
        }
    }

    @Test
    public void failedOrCancelledBatchesCannotPublishTheirTransaction() throws Exception {
        for (boolean cancel : List.of(false, true)) {
            var response = new CompletableFuture<Void>();
            var dispatcher =
                    new ReplayDispatcher(
                            batching(2, 4, 2, 0),
                            ReplayProjection.Phase.WORKLOAD,
                            client ->
                                    new BatchTarget() {
                                        @Override
                                        SendHandle call(List<Operation> ops) {
                                            return new SendHandle(
                                                    CompletableFuture.completedFuture(null),
                                                    response);
                                        }
                                    },
                            System::nanoTime);
            try {
                dispatcher.beginTransaction(1);
                dispatcher.send(write(1, 1), null);
                dispatcher.send(write(2, 1), null);
                dispatcher.endTransaction();
                if (cancel) dispatcher.close();
                else {
                    response.completeExceptionally(
                            new IOException("batch failed after partial application"));
                    var failure = assertThrows(IOException.class, dispatcher::drain);
                    assertEquals(
                            "batch failed after partial application",
                            failure.getCause().getMessage());
                    assertSame(
                            failure,
                            assertThrows(
                                    IOException.class, () -> dispatcher.send(read(3, 1), null)));
                    assertEquals(2L, dispatcher.describe().get("failed_response_operations"));
                }
                assertEquals(0L, dispatcher.describe().get("completed_operations"));
                assertEquals(
                        0L,
                        ((Map<?, ?>) dispatcher.describe().get("transactions"))
                                .get("writes_completed"));
                assertEquals(
                        0L,
                        ((Map<?, ?>) dispatcher.describe().get("transactions"))
                                .get("write_completion_version"));
                assertEquals(0L, dispatcher.describe().get("pending_responses"));
            } finally {
                dispatcher.close();
            }
            if (cancel) assertTrue(response.isCancelled());
        }
    }
}
