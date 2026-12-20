package org.sibench.state;

import static org.junit.Assert.*;

import java.util.List;
import org.junit.Test;

public class LatencyHistogramTest {
    @Test
    public void subMillisecondQuantilesAreUpperBoundsWithoutClippingLongSamples() {
        var latency = new LatencyHistogram();
        for (int i = 0; i < 99; i++) latency.add(100_000);
        latency.add(900_000);
        var report = latency.describe();
        assertEquals(0.108, (double) report.get("mean_ms"), 1e-12);
        assertEquals(0.9, (double) report.get("max_ms"), 0);
        for (String quantile : List.of("p50_ms", "p95_ms", "p99_ms")) {
            double actual = (double) report.get(quantile);
            assertTrue(actual >= 0.1);
            assertTrue(actual < 0.1 * (1 + 1.0 / 1024));
        }
        assertEquals("upper", report.get("percentile_bound"));
        var exact = new LatencyHistogram();
        exact.add(137);
        assertEquals(0.000137, (double) exact.describe().get("p99_ms"), 0);
        var longSamples = new LatencyHistogram();
        longSamples.add(Long.MAX_VALUE);
        longSamples.add(Long.MAX_VALUE);
        assertEquals(Long.MAX_VALUE / 1e6, (double) longSamples.describe().get("mean_ms"), 0);
        assertEquals(Long.MAX_VALUE / 1e6, (double) longSamples.describe().get("p99_ms"), 0);
    }
}
