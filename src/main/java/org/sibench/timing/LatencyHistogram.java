package org.sibench.timing;

import java.math.BigInteger;
import java.util.*;

/** Exact samples below 2048 ns; larger buckets have less than 1/1024 relative width. */
public final class LatencyHistogram {
    private final long[] buckets = new long[54 * 1024];
    private long count, totalNanos, maximumNanos;
    private BigInteger overflowTotal;

    public void add(long nanos) {
        if (nanos < 0) throw new IllegalArgumentException("Negative response latency");
        count++;
        if (overflowTotal != null) overflowTotal = overflowTotal.add(BigInteger.valueOf(nanos));
        else if (Long.MAX_VALUE - totalNanos < nanos)
            overflowTotal = BigInteger.valueOf(totalNanos).add(BigInteger.valueOf(nanos));
        else totalNanos += nanos;
        maximumNanos = Math.max(maximumNanos, nanos);
        int shift = Math.max(0, 63 - Long.numberOfLeadingZeros(nanos) - 10);
        buckets[(shift << 10) + (int) (nanos >>> shift)]++;
    }

    public Map<String, Object> describe() {
        var report = new LinkedHashMap<String, Object>();
        report.put("count", count);
        double total = overflowTotal == null ? totalNanos : overflowTotal.doubleValue();
        report.put("mean_ms", count == 0 ? 0.0 : total / 1e6 / count);
        report.put("p50_ms", percentile(50));
        report.put("p95_ms", percentile(95));
        report.put("p99_ms", percentile(99));
        report.put("max_ms", maximumNanos / 1e6);
        report.put("percentile_bound", "upper");
        report.put("percentile_relative_error_bound", 1.0 / 1024);
        report.put("exact_below_ns", 2048);
        report.put("mean_and_max", "unquantized");
        // Mergeable across runs: [bucket, count] pairs; bucket b < 2048 holds b ns, else upper
        // bound as in percentile.
        var sparse = new ArrayList<long[]>();
        for (int bucket = 0; bucket < buckets.length; bucket++)
            if (buckets[bucket] != 0) sparse.add(new long[] {bucket, buckets[bucket]});
        report.put("sparse_buckets", sparse);
        return report;
    }

    /** The bucket at or above the requested share; bucket values are upper bounds. */
    private double percentile(int percent) {
        if (count == 0) return 0;
        long target = Math.max(1, (count * percent + 99) / 100);
        long seen = 0;
        for (int bucket = 0; bucket < buckets.length; bucket++) {
            seen += buckets[bucket];
            if (seen >= target) {
                int shift = Math.max(0, (bucket >>> 10) - 1);
                long upper =
                        bucket < 2048
                                ? bucket
                                : ((long) (1024 + (bucket & 1023)) << shift) | ((1L << shift) - 1);
                return Math.min(upper, maximumNanos) / 1e6;
            }
        }
        throw new IllegalStateException("Latency histogram count mismatch");
    }
}
