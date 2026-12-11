package org.sibench.adapters;

/** Service durations; native object-request histograms retain their separate coarse layout. */
final class CallTimes {
    private final org.sibench.timing.LatencyHistogram latency =
            new org.sibench.timing.LatencyHistogram();
    private long failures, micros;

    synchronized void record(long nanos, boolean ok) {
        latency.add(Math.max(0, nanos));
        if (!ok) failures++;
        micros += Math.max(0, nanos) / 1000;
    }

    synchronized java.util.Map<String, Object> describe() {
        var histogram = latency.describe();
        return java.util.Map.of(
                "requests",
                histogram.get("count"),
                "failed",
                failures,
                "micros",
                micros,
                "latency",
                histogram);
    }

    static java.util.Map<String, Object> describe(long[] counts) {
        long[] buckets = java.util.Arrays.copyOfRange(counts, 4, 36);
        long[] upperBounds = new long[32];
        for (int i = 0; i < 31; i++) upperBounds[i] = 1L << i;
        upperBounds[31] = Long.MAX_VALUE;
        long samples = java.util.Arrays.stream(buckets).sum();
        return java.util.Map.of(
                "requests",
                counts[0],
                "failed",
                counts[1],
                "bytes",
                counts[2],
                "micros",
                counts[3],
                "latency_micros",
                java.util.Map.of(
                        "samples",
                        samples,
                        "bucket_counts",
                        buckets,
                        "bucket_upper_bounds",
                        upperBounds,
                        "overflow_after",
                        1L << 30,
                        "p50_upper_bound",
                        latencyBound(buckets, samples, 50),
                        "p95_upper_bound",
                        latencyBound(buckets, samples, 95),
                        "p99_upper_bound",
                        latencyBound(buckets, samples, 99)));
    }

    private static long latencyBound(long[] buckets, long samples, int percentile) {
        if (samples == 0) return 0;
        long rank = (samples / 100) * percentile + ((samples % 100) * percentile + 99) / 100;
        for (int i = 0; i < buckets.length; i++) {
            rank -= buckets[i];
            if (rank <= 0) return i == 31 ? Long.MAX_VALUE : 1L << i;
        }
        throw new IllegalArgumentException("Incomplete request latency histogram");
    }
}
