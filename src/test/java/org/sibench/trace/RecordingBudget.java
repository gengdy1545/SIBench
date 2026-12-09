package org.sibench.trace;

import static org.junit.Assert.assertTrue;

/** Primitive operation counts a writer reports, independent of any producer's admission policy. */
public final class RecordingBudget implements ProtoTrace.Budget {
    private long total;

    @Override
    public synchronized void record(long operations) {
        assertTrue("Exported requests carry at least one operation", operations > 0);
        total += operations;
    }

    public synchronized long total() {
        return total;
    }
}
