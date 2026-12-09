package org.sibench.capture;

import static org.junit.Assert.*;
import static org.sibench.capture.PixelsRequestBudget.Admission.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.schema.SourceSchema;

public class PixelsRequestBudgetTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private PixelsTrace trace(Path path, PixelsRequestBudget budget) throws Exception {
        var source =
                SourceSchema.of("sysbench", Path.of("benchmark/sysbench"), Map.of("tables", 1L));
        var trace = new PixelsTrace(path, source, budget);
        trace.register(
                Map.of(
                        7L,
                        new PixelsTrace.Table("sbtest1", 1, 9, "int"),
                        8L,
                        new PixelsTrace.Table("sibench_marker", 0, 10, "bigint")));
        trace.fact(fact(PixelsTrace.PUT, 1, 100));
        trace.finishBaseline(Map.of("sbtest1", 1L));
        budget.begin();
        return trace;
    }

    private static PixelsTrace.Fact fact(int kind, long timestamp, long rowId) {
        return new PixelsTrace.Fact(
                kind, 7, 9, timestamp, ByteBuffer.allocate(4).putInt(1).array(), rowId, 1, 0, 0);
    }

    @Test
    public void countsExportedRequestsAfterCoalescingAndWaitsForTheCompletePrefix()
            throws Exception {
        var budget = new PixelsRequestBudget(3, 2);
        Path path = temporary.newFolder().toPath().resolve("trace");
        try (var trace = trace(path, budget)) {
            assertEquals(0L, budget.report().get("effective_requests")); // Baseline is excluded.
            assertEquals(ACCEPT, budget.admit());
            trace.begin(10);
            trace.fact(fact(PixelsTrace.UPDATE, 10, 101));
            trace.fact(fact(PixelsTrace.LOOKUP, 10, 101));
            trace.fact(fact(PixelsTrace.UPDATE, 10, 102));
            assertEquals(ACCEPT, budget.admit());
            trace.begin(11);
            trace.fact(
                    new PixelsTrace.Fact(
                            PixelsTrace.PUT,
                            8,
                            10,
                            11,
                            ByteBuffer.allocate(8).putLong(1).array(),
                            0,
                            1,
                            0,
                            0));
            trace.commit(11);
            trace.covered(trace.committedSnapshot());
            assertEquals(WAIT, budget.admit()); // Later commit cannot release the ordered prefix.
            assertEquals(0L, budget.report().get("effective_requests"));
            trace.commit(10);
            trace.covered(trace.committedSnapshot());
            assertEquals(
                    2L,
                    budget.report()
                            .get("effective_requests")); // One Get + final Put; marker excluded.
            assertEquals(2L, budget.report().get("completed_transactions"));
            assertEquals(ACCEPT, budget.admit());
            trace.begin(12);
            trace.fact(fact(PixelsTrace.LOOKUP, 12, 102));
            trace.fact(fact(PixelsTrace.UPDATE, 12, 103));
            trace.commit(12);
            trace.covered(trace.committedSnapshot());
            assertEquals(STOP, budget.admit());
            trace.finish();
            budget.finish();
            trace.publish(Map.of("request_budget", budget.report()), 0);
            assertEquals(4L, budget.report().get("effective_requests"));
            assertEquals(1L, budget.report().get("overshoot_requests"));
            assertEquals(2L, budget.report().get("peak_in_flight_transactions"));
        }
        // Hand-derived identities: the local read sees 101, the next transaction sees 102.
        var report =
                org.sibench.replay.ReferenceReplay.run(
                        path,
                        new org.sibench.replay.ReplayConfig(
                                false, 0, 0, 0, 0, 1, 4096, 60, 1, 1 << 20),
                        path.resolve("reference.json"));
        assertEquals("passed", report.get("status"));
    }

    @Test
    public void reachingTargetDoesNotDiscardAlreadyAdmittedTransactions() throws Exception {
        var budget = new PixelsRequestBudget(1, 2);
        try (var trace = trace(temporary.newFolder().toPath().resolve("trace"), budget)) {
            for (long tx : new long[] {10, 11}) {
                assertEquals(ACCEPT, budget.admit());
                trace.begin(tx);
                trace.fact(fact(PixelsTrace.LOOKUP, tx, tx == 10 ? 100 : 101));
                trace.fact(fact(PixelsTrace.UPDATE, tx, tx == 10 ? 101 : 102));
            }
            trace.commit(10);
            trace.covered(trace.committedSnapshot());
            assertEquals(STOP, budget.admit());
            assertThrows(IOException.class, budget::finish);
            trace.commit(11);
            trace.covered(trace.committedSnapshot());
            trace.finish();
            budget.finish();
            assertEquals(4L, budget.report().get("effective_requests"));
            assertEquals(3L, budget.report().get("overshoot_requests"));
            assertEquals(2L, budget.report().get("completed_transactions"));
        }
    }

    @Test
    public void exhaustedInputIsNotASuccessfulBudget() throws Exception {
        var budget = new PixelsRequestBudget(3, 1);
        try (var trace = trace(temporary.newFolder().toPath().resolve("trace"), budget)) {
            assertEquals(ACCEPT, budget.admit());
            trace.begin(10);
            trace.fact(fact(PixelsTrace.LOOKUP, 10, 100));
            trace.fact(fact(PixelsTrace.UPDATE, 10, 101));
            trace.commit(10);
            trace.covered(trace.committedSnapshot());
            trace.finish();
            assertEquals("target_not_reached", budget.report().get("status"));
            assertEquals(1L, budget.report().get("shortfall_requests"));
            assertTrue(
                    assertThrows(IOException.class, budget::finish).getMessage().contains("2 / 3"));
        }
    }
}
