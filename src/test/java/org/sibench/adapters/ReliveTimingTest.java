package org.sibench.adapters;

import static org.junit.Assert.assertArrayEquals;

import org.junit.Test;

public class ReliveTimingTest {
    @Test
    public void mergeTakesMaximumButAddsCountsAndDurations() {
        long[] a = {2, 7, 5, 1, 1};
        long[] b = {1, 8, 8, 0, 1};
        assertArrayEquals(new long[] {3, 15, 8, 1, 2}, ReliveBackend.mergeFine(a, b));
        assertArrayEquals(new long[] {3, 15, 8, 1, 2}, ReliveBackend.mergeFine(b, a));
    }
}
