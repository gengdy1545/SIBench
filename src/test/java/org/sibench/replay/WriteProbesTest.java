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
}
