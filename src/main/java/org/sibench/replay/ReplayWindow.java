package org.sibench.replay;

import java.io.IOException;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Monotonic workload admission window; the dispatcher owns synchronization of its transitions. */
final class ReplayWindow {
    private final ReplayConfig.WorkloadLimit limit;
    private final LongSupplier clock;
    private final long start;
    private final String startedAtUtc = Instant.now().toString();
    private long end, hardEnd, admissionStopped, finished;
    private String stopReason;

    ReplayWindow(ReplayConfig.WorkloadLimit limit, LongSupplier clock) {
        this.limit = limit;
        this.clock = clock;
        start = now();
        end = start + TimeUnit.SECONDS.toNanos(limit.durationSeconds());
        hardEnd = end + TimeUnit.SECONDS.toNanos(limit.drainTimeoutSeconds());
    }

    long now() {
        return clock.getAsLong();
    }

    long elapsedNanos(long time) {
        return time - start;
    }

    boolean contains(long time) {
        return time - end < 0;
    }

    long remaining() {
        return hardEnd - now();
    }

    void check() throws IOException {
        if (remaining() <= 0)
            throw new IOException(
                    "Workload drain timeout: transaction completion and ACK drain exceeded the limit");
    }

    void inputFinished(boolean exhausted) {
        admissionStopped = now();
        stopReason = exhausted ? "input_exhausted" : "duration_limit";
        if (contains(admissionStopped)) {
            end = admissionStopped;
            hardEnd = end + TimeUnit.SECONDS.toNanos(limit.drainTimeoutSeconds());
        }
    }

    void finished() {
        finished = now();
    }

    double seconds() {
        return (end - start) / 1e9;
    }

    Map<String, Object> describe() {
        var report = new LinkedHashMap<String, Object>();
        report.putAll(limit.describe());
        report.put("started_at_utc", startedAtUtc);
        report.put("clock", "monotonic");
        report.put("stop_reason", stopReason);
        report.put("window_seconds", seconds());
        report.put("cutoff_at_utc", Instant.parse(startedAtUtc).plusNanos(end - start).toString());
        report.put(
                "admission_stopped_at_seconds",
                stopReason == null ? null : (admissionStopped - start) / 1e9);
        report.put("tail_seconds", finished == 0 ? null : (finished - end) / 1e9);
        report.put("total_seconds", finished == 0 ? null : (finished - start) / 1e9);
        report.put("completion_boundary", "validated_successful_response");
        report.put(
                "latency_population",
                "RPCs started inside window, including full late completion latency");
        return report;
    }
}
