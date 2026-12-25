package org.sibench.replay;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import org.junit.Test;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.proto.PutRequest;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.OperationRequests;

public class WriteProbesTest {
    private static Operation put(int event) {
        return IndexOperationTrace.write(
                        event,
                        IndexOperationTrace.INSERT,
                        3,
                        0,
                        IndexKey.ofInt(event),
                        7,
                        1,
                        event,
                        42)
                .withWorkUnitId(1);
    }

    private static List<WriteProbes.Observation> observe(int batch) throws Exception {
        var rows = new ConcurrentHashMap<ByteString, WriteProbes.Answer>();
        var output = new ArrayList<WriteProbes.Observation>();
        var plan =
                new WriteProbes.Plan(93, 4, 128, 5, (key, version) -> rows.get(key), output::add);
        var config = new ReplayConfig(true, 0, 0, 0, 0, 2, 16, 2, batch, 1 << 20);
        var factory =
                ReplayTarget.immediate(
                        op -> {
                            var request =
                                    (PutRequest) OperationRequests.request(op, ValueKind.ROW_ID);
                            rows.put(
                                    request.getKey(),
                                    new WriteProbes.Answer(
                                            request.getKey(),
                                            request.getTs(),
                                            request.getValue(),
                                            false));
                        });
        try (var probes = new WriteProbes(plan, ValueKind.ROW_ID);
                var sender =
                        new ReplayDispatcher(
                                config,
                                ReplayProjection.Phase.WORKLOAD,
                                factory,
                                System::nanoTime,
                                probes)) {
            for (int i = 1; i <= 64; i++) sender.send(put(i), null);
            sender.drain();
            var report = probes.finish();
            assertEquals((long) output.size(), report.get("confirmed"));
            assertEquals(64L, sender.describe().get("completed_operations"));
        }
        return output;
    }

    @Test
    public void samplingSurvivesRebatchingAndOldestDoesNotBiasTheSample() throws Exception {
        var single = observe(1);
        var grouped = observe(8);
        assertEquals(
                single.stream().map(WriteProbes.Observation::ordinal).toList(),
                grouped.stream()
                        .filter(WriteProbes.Observation::selected)
                        .map(WriteProbes.Observation::ordinal)
                        .toList());
        assertTrue(grouped.stream().anyMatch(o -> o.oldest() && !o.selected()));
        assertTrue(grouped.stream().anyMatch(o -> o.oldest() && o.selected()));
        var seen = new HashSet<Long>();
        for (var o : grouped) {
            assertTrue(seen.add(o.ordinal()));
            assertEquals(o.ordinal(), o.sourceEvent());
            assertEquals((o.ordinal() - 1) / 8 + 1, o.rpc());
            assertEquals((o.rpc() - 1) % 2, o.client());
            assertEquals(o.ordinal() % 8 == 1, o.oldest());
            assertTrue(
                    o.offerNanos() <= o.sendNanos()
                            && o.sendNanos() <= o.ackNanos()
                            && o.ackNanos() <= o.dispatchNanos()
                            && o.dispatchNanos() <= o.confirmNanos());
            assertEquals(1, grouped.stream().filter(p -> p.rpc() == o.rpc() && p.oldest()).count());
        }
    }

    @Test
    public void matchingRepeatedValueFromAnOlderVersionFailsOnFirstRead() throws Exception {
        var output = new ArrayList<WriteProbes.Observation>();
        var put = (PutRequest) OperationRequests.request(put(1), ValueKind.ROW_ID);
        var plan =
                new WriteProbes.Plan(
                        0,
                        1,
                        1,
                        5,
                        (key, version) ->
                                new WriteProbes.Answer(key, version - 1, put.getValue(), false),
                        output::add);
        try (var probes = new WriteProbes(plan, ValueKind.ROW_ID)) {
            probes.submit(
                    put(1), new ReplayDispatcher.Offer(1, 1, true), 0, 1, 2, 3, true, List.of());
            assertThrows(IOException.class, probes::finish);
            assertEquals(1, output.size());
            assertFalse(output.get(0).correct());
        }
    }

    @Test
    public void capacityIncludesActiveReadAndRejectsInsteadOfDropping() throws Exception {
        var release = new CountDownLatch(1);
        var started = new CountDownLatch(1);
        var plan =
                new WriteProbes.Plan(
                        0,
                        1,
                        1,
                        5,
                        (key, version) -> {
                            started.countDown();
                            try {
                                release.await(5, TimeUnit.SECONDS);
                            } catch (InterruptedException ex) {
                                Thread.currentThread().interrupt();
                            }
                            return null;
                        },
                        o -> {});
        try (var probes = new WriteProbes(plan, ValueKind.ROW_ID)) {
            try {
                probes.submit(
                        put(1),
                        new ReplayDispatcher.Offer(1, 1, true),
                        0,
                        1,
                        2,
                        3,
                        true,
                        List.of());
                assertTrue(started.await(5, TimeUnit.SECONDS));
                probes.submit(
                        put(2),
                        new ReplayDispatcher.Offer(2, 2, true),
                        1,
                        2,
                        3,
                        4,
                        true,
                        List.of());
                assertTrue(
                        assertThrows(IOException.class, probes::check)
                                .getCause()
                                .getMessage()
                                .contains("capacity"));
            } finally {
                release.countDown();
            }
            assertThrows(IOException.class, probes::finish);
        }
    }

    @Test
    public void emptyCoverageCannotPass() throws Exception {
        var plan = new WriteProbes.Plan(0, 1, 1, 5, (key, version) -> null, o -> {});
        try (var probes = new WriteProbes(plan, ValueKind.ROW_ID)) {
            assertThrows(IOException.class, probes::finish);
        }
    }

    @Test
    public void concurrentSlowSamplesAreBoundedAndNeverRepeatRequiredReads() throws Exception {
        var started = new CountDownLatch(2);
        var seen = ConcurrentHashMap.<ByteString>newKeySet();
        var output = new CopyOnWriteArrayList<WriteProbes.Observation>();
        var plan =
                new WriteProbes.Plan(
                        1,
                        1,
                        8,
                        5,
                        (key, ts) -> {
                            assertTrue(seen.add(key));
                            started.countDown();
                            try {
                                assertTrue(started.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new IOException(e);
                            }
                            return new WriteProbes.Answer(
                                    key,
                                    ts,
                                    ((PutRequest)
                                                    OperationRequests.request(
                                                            put(1), ValueKind.ROW_ID))
                                            .getValue(),
                                    false);
                        },
                        output::add,
                        2,
                        40,
                        1);
        try (var probes = new WriteProbes(plan, ValueKind.ROW_ID)) {
            probes.submit(
                    put(1),
                    new ReplayDispatcher.Offer(1, 1, true),
                    0,
                    1,
                    2,
                    40_000_001L,
                    true,
                    List.of(new WriteProbes.Member(1, 1, true)));
            for (int i = 2; i <= 3; i++)
                probes.submit(
                        put(i),
                        new ReplayDispatcher.Offer(1, i, false),
                        0,
                        i,
                        2,
                        40_000_001L,
                        false,
                        List.of());
            var stats = probes.finish();
            assertEquals(2L, stats.get("confirmed"));
            assertEquals(1L, stats.get("selected"));
            assertEquals(1L, stats.get("extra_slow"));
            assertEquals(1L, stats.get("omitted_slow"));
            assertEquals(3L, stats.get("slow"));
            assertTrue(output.stream().allMatch(WriteProbes.Observation::slow));
        }
    }

    @Test
    public void absenceIsNotADeleteAndSuccessOnRetryIsIrrelevant() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var del =
                IndexOperationTrace.write(
                                1,
                                IndexOperationTrace.LOGICAL_DELETE,
                                3,
                                0,
                                IndexKey.ofInt(4),
                                7,
                                0,
                                0,
                                0)
                        .withWorkUnitId(1);
        var plan =
                new WriteProbes.Plan(
                        1,
                        1,
                        2,
                        5,
                        (key, ts) ->
                                calls.incrementAndGet() == 1
                                        ? null
                                        : new WriteProbes.Answer(key, ts, ByteString.EMPTY, true),
                        o -> assertFalse(o.correct()));
        try (var probes = new WriteProbes(plan, ValueKind.ROW_ID)) {
            probes.submit(del, new ReplayDispatcher.Offer(1, 1, true), 0, 1, 2, 3, true, List.of());
            assertThrows(IOException.class, probes::finish);
            assertEquals(1, calls.get());
        }
    }

    @Test(timeout = 20000)
    public void slowBurstNeverDelaysRequiredProbesAndPreservesBudgetAcrossBurst() throws Exception {
        var extraGate = new CountDownLatch(1);
        var extraStarted = new CountDownLatch(2);
        var output = new CopyOnWriteArrayList<WriteProbes.Observation>();
        var requiredKeys = ConcurrentHashMap.<ByteString>newKeySet();
        for (int i = 1; i <= 6; i++)
            requiredKeys.add(
                    ((PutRequest) OperationRequests.request(put(i), ValueKind.ROW_ID)).getKey());

        var plan =
                new WriteProbes.Plan(
                        7,
                        1,
                        256,
                        10,
                        (key, ts) -> {
                            if (!requiredKeys.contains(key)) {
                                extraStarted.countDown();
                                try {
                                    assertTrue(extraGate.await(5, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException(e);
                                }
                            }
                            return new WriteProbes.Answer(
                                    key,
                                    ts,
                                    ((PutRequest)
                                                    OperationRequests.request(
                                                            put(1), ValueKind.ROW_ID))
                                            .getValue(),
                                    false);
                        },
                        output::add,
                        8,
                        100,
                        500);
        try (var probes = new WriteProbes(plan, ValueKind.ROW_ID)) {
            long offer = System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(150);
            long ack = System.nanoTime();
            // Flood 100 slow supplemental writes to saturate extra lanes.
            for (int i = 100; i < 200; i++) {
                probes.submit(
                        put(i),
                        new ReplayDispatcher.Offer(offer, i, false),
                        0,
                        i,
                        offer + 1000,
                        ack,
                        false,
                        List.of());
            }
            assertTrue(
                    "Extra lanes should be actively blocked",
                    extraStarted.await(5, TimeUnit.SECONDS));

            // While extra lanes are 100% blocked, submit 6 required probes: all 6 must dispatch
            // immediately!
            for (int i = 1; i <= 6; i++) {
                long now = System.nanoTime();
                probes.submit(
                        put(i),
                        new ReplayDispatcher.Offer(now - 1_000_000L, i, true),
                        0,
                        i,
                        now - 500_000L,
                        now,
                        true,
                        List.of(new WriteProbes.Member(i, now - 1_000_000L, true)));
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (output.stream().filter(WriteProbes.Observation::selected).count() < 6
                    && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            var reqObs = output.stream().filter(WriteProbes.Observation::selected).toList();
            assertEquals(
                    "All 6 required probes must finish while extra lanes stay blocked",
                    6,
                    reqObs.size());
            for (var o : reqObs) {
                long a2pMs = TimeUnit.NANOSECONDS.toMillis(o.dispatchNanos() - o.ackNanos());
                assertTrue(
                        "Required probe delayed by extra_slow burst: " + a2pMs + "ms",
                        a2pMs < 1000);
            }

            // Release burst and verify slowLimit budget was NOT exhausted by the single burst:
            extraGate.countDown();
            long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (output.size() < 10 && System.nanoTime() < drainDeadline) Thread.sleep(5);

            // A later slow write after the burst MUST still be admitted as extra_slow!
            long laterAck = System.nanoTime();
            probes.submit(
                    put(999),
                    new ReplayDispatcher.Offer(
                            laterAck - TimeUnit.MILLISECONDS.toNanos(150), 999, false),
                    0,
                    999,
                    laterAck - TimeUnit.MILLISECONDS.toNanos(100),
                    laterAck,
                    false,
                    List.of());
            var stats = probes.finish();
            assertTrue(
                    "Burst must omit excess extras rather than burning slowLimit",
                    (Long) stats.get("omitted_slow") >= 90L);
            assertTrue(
                    "Post-burst slow write must still be observed",
                    output.stream().anyMatch(o -> o.ordinal() == 999));
        }
    }

    @Test(timeout = 20000)
    public void singleLaneStillCapsExtraSlowBursts() throws Exception {
        var gate = new CountDownLatch(1);
        var started = new CountDownLatch(1);
        var output = new CopyOnWriteArrayList<WriteProbes.Observation>();
        var plan =
                new WriteProbes.Plan(
                        9,
                        1,
                        64,
                        10,
                        (key, ts) -> {
                            started.countDown();
                            try {
                                assertTrue(gate.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException(e);
                            }
                            return new WriteProbes.Answer(
                                    key,
                                    ts,
                                    ((PutRequest)
                                                    OperationRequests.request(
                                                            put(1), ValueKind.ROW_ID))
                                            .getValue(),
                                    false);
                        },
                        output::add,
                        1,
                        100,
                        50);
        try (var probes = new WriteProbes(plan, ValueKind.ROW_ID)) {
            long offer = System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(150);
            long ack = System.nanoTime();
            for (int i = 10; i < 40; i++) {
                probes.submit(
                        put(i),
                        new ReplayDispatcher.Offer(offer, i, false),
                        0,
                        i,
                        offer + 1000,
                        ack,
                        false,
                        List.of());
            }
            assertTrue(started.await(5, TimeUnit.SECONDS));
            probes.submit(
                    put(1),
                    new ReplayDispatcher.Offer(ack - 1000, 1, true),
                    0,
                    1,
                    ack - 500,
                    ack,
                    true,
                    List.of(new WriteProbes.Member(1, ack - 1000, true)));
            gate.countDown();
            var stats = probes.finish();
            assertEquals(2L, stats.get("extra_slow"));
            assertEquals(28L, stats.get("omitted_slow"));
            assertEquals(1L, stats.get("selected"));
        }
    }
}
