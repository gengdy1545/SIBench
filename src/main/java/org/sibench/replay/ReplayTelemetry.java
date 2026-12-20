package org.sibench.replay;

import com.google.gson.GsonBuilder;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** One fresh, append-only phase/event and cumulative client measurement stream. */
final class ReplayTelemetry implements AutoCloseable {
    private final BufferedWriter output;
    private final java.util.concurrent.ScheduledExecutorService sampler;
    private final long origin = System.nanoTime();
    private long sequence;
    private String phase = "between_phases";
    private ReplayProjection projection;
    private IOException failure;
    private boolean closed;

    ReplayTelemetry(Path report) throws IOException {
        output =
                Files.newBufferedWriter(
                        report.resolveSibling(report.getFileName() + ".events.jsonl"),
                        StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.WRITE);
        sampler =
                Executors.newSingleThreadScheduledExecutor(
                        work -> {
                            var thread = new Thread(work, "sibench-replay-metrics");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            event("replay_start");
        } catch (IOException error) {
            sampler.shutdownNow();
            output.close();
            throw error;
        }
        sampler.scheduleWithFixedDelay(this::sample, 5, 5, TimeUnit.SECONDS);
    }

    synchronized void sample() {
        if (closed || failure != null) return;
        try {
            event("sample");
        } catch (IOException | RuntimeException error) {
            if (failure == null) failure = new IOException("Replay sampling failed", error);
        }
    }

    synchronized void writerTransitionStarted() throws IOException {
        event("writer_transition_started");
    }

    synchronized void writersConfirmed() throws IOException {
        event("writers_confirmed");
    }

    synchronized void admissionStopped() throws IOException {
        event("admission_stopped");
    }

    synchronized void complete() throws IOException {
        event("replay_complete");
        close();
    }

    synchronized void start(String name, ReplayProjection source) throws IOException {
        phase = name;
        projection = source;
        event("phase_start");
    }

    synchronized void end() throws IOException {
        event("phase_end");
        projection = null;
        phase = "between_phases";
    }

    private void event(String kind) throws IOException {
        if (failure != null) throw failure;
        if (closed) throw new IOException("Replay telemetry is closed");
        long started = System.nanoTime();
        var line = new LinkedHashMap<String, Object>();
        line.put("sequence", sequence++);
        line.put("event", kind);
        line.put("phase", phase);
        line.put("at_utc", Instant.now().toString());
        line.put("monotonic_nanos", started);
        line.put("elapsed_seconds", (started - origin) / 1e9);
        if (projection != null) line.put("client", projection.telemetry());
        line.put("jvm", org.sibench.state.JvmMetrics.sample());
        line.put("capture_seconds", (System.nanoTime() - started) / 1e9);
        try {
            output.write(new GsonBuilder().serializeNulls().create().toJson(line));
            output.newLine();
            output.flush();
        } catch (IOException error) {
            failure = new IOException("Replay measurements are incomplete", error);
            throw failure;
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        // A sampling task already waiting for this monitor will observe closed before writing.
        sampler.shutdown();
        output.close();
    }
}
