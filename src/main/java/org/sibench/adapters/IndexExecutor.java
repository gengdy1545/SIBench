package org.sibench.adapters;

import com.google.protobuf.Message;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.sibench.adapters.proto.*;

/**
 * Concurrent index calls; a successful response follows visible application, without transactions.
 */
public final class IndexExecutor implements AutoCloseable {
    private final IndexBackend backend;
    private final ServiceConfig.Execution execution;
    private final java.io.BufferedWriter statistics;
    private final ExecutorService writers, readers, privateReaders;
    private final java.util.concurrent.ScheduledExecutorService maintenance;
    private long changes, persisted, sampleSequence;
    private IOException persistenceFailure;
    private StatisticsFailure statisticsFailure;
    private long statisticsFailures;
    private boolean statisticsOutputFailed;
    private final Set<CompletableFuture<IndexResponse>> pending = new HashSet<>();
    private boolean closed;
    private int activeCalls;
    private final WriterPhase phase;
    private String admission;
    private boolean transitionStarted;
    private boolean baselineFailed;
    // Queue: submit to pool-thread start; execute: pool-thread start to backend completion; flush:
    // explicit persistence calls.
    private final CallTimes readQueue = new CallTimes(),
            readExecute = new CallTimes(),
            writeQueue = new CallTimes(),
            writeExecute = new CallTimes(),
            flushCalls = new CallTimes();
    private final CallTimes privateGet = new CallTimes(),
            engineGet = new CallTimes(),
            scan = new CallTimes();

    public IndexExecutor(IndexBackend backend, ServiceConfig.Execution execution)
            throws IOException {
        this(backend, execution, null);
    }

    IndexExecutor(IndexBackend backend, ServiceConfig.Execution execution, WriterPhase phase)
            throws IOException {
        this.phase = phase;
        if (phase != null) admission = phase.attempt().toString();
        this.backend = backend;
        this.execution = execution;
        var path = execution.statistics().toAbsolutePath();
        java.nio.file.Files.createDirectories(path.getParent());
        statistics =
                java.nio.file.Files.newBufferedWriter(
                        path,
                        java.nio.file.StandardOpenOption.CREATE_NEW,
                        java.nio.file.StandardOpenOption.WRITE);
        writers = pool(execution.writeThreads(), "sibench-write");
        readers = pool(execution.readThreads(), "sibench-read");
        privateReaders =
                pool(Math.min(4, Math.max(1, execution.readThreads())), "sibench-private-read");
        maintenance =
                java.util.concurrent.Executors.newSingleThreadScheduledExecutor(
                        work -> {
                            var thread = new Thread(work, "sibench-maintenance");
                            thread.setDaemon(true);
                            return thread;
                        });
        writeStatistics("initial");
        maintenance.scheduleWithFixedDelay(this::sampleStatistics, 5, 5, TimeUnit.SECONDS);
    }

    private static ExecutorService pool(int count, String name) {
        return Executors.newFixedThreadPool(
                count,
                work -> {
                    var thread = new Thread(work, name);
                    thread.setDaemon(true);
                    return thread;
                });
    }

    public CompletableFuture<IndexResponse> submit(Message request) {
        return submit(
                request,
                chunk -> {
                    throw new IllegalStateException("Unexpected partial response");
                });
    }

    public CompletableFuture<IndexResponse> submit(
            Message request, Consumer<IndexResponse> partial) {
        var response = new CompletableFuture<IndexResponse>();
        synchronized (this) {
            if (closed)
                return CompletableFuture.completedFuture(unavailable("Index executor is closed"));
            if (phase != null && (admission == null || !admission.equals(WriterPhase.CALL.get())))
                return CompletableFuture.completedFuture(unavailable("Wrong replay admission"));
            pending.add(response);
            boolean write =
                    request instanceof PutRequest
                            || request instanceof DeleteRequest
                            || request instanceof WriteBatchRequest;
            boolean privateGetCall =
                    request instanceof GetRequest get && get.getLocalWritesCount() != 0;
            var pool = write ? writers : (privateGetCall ? privateReaders : readers);
            long submitted = System.nanoTime();
            // Submission and shutdown share this monitor, so an accepted task cannot be lost.
            pool.execute(
                    () -> {
                        synchronized (IndexExecutor.this) {
                            activeCalls++;
                        }
                        long started = System.nanoTime();
                        (write ? writeQueue : readQueue).record(started - submitted, true);
                        IndexExecution.executeAsync(backend, request, partial)
                                .thenAccept(
                                        result -> {
                                            (write ? writeExecute : readExecute)
                                                    .record(
                                                            System.nanoTime() - started,
                                                            result.status() == IndexStatus.OK);
                                            if (result.status() != IndexStatus.INVALID) {
                                                CallTimes reads =
                                                        request instanceof GetRequest get
                                                                ? (get.getLocalWritesCount() == 0
                                                                        ? engineGet
                                                                        : privateGet)
                                                                : request instanceof ScanRequest
                                                                        ? scan
                                                                        : null;
                                                if (reads != null)
                                                    reads.record(
                                                            System.nanoTime() - started,
                                                            result.status() == IndexStatus.OK);
                                            }
                                            synchronized (IndexExecutor.this) {
                                                // A failed write may be partially applied; only
                                                // validation rejections leave state untouched.
                                                if (write && result.status() != IndexStatus.INVALID)
                                                    changes++;
                                                if (phase != null
                                                        && result.status() != IndexStatus.OK)
                                                    baselineFailed = true;
                                            }
                                            response.complete(result);
                                            synchronized (IndexExecutor.this) {
                                                pending.remove(response);
                                                activeCalls--;
                                                IndexExecutor.this.notifyAll();
                                            }
                                        });
                    });
        }
        return response;
    }

    /** The engine owns runtime flush scheduling; periodic sampling does not persist writes. */
    private void sampleStatistics() {
        writeStatistics("sample");
    }

    /** Final persistence on the maintenance thread, after accepted storage calls have drained. */
    private void persist() {
        try {
            long through;
            synchronized (this) {
                through = changes;
            }
            if (through != persisted) {
                long start = System.nanoTime();
                boolean success = false;
                try {
                    backend.flush();
                    success = true;
                } finally {
                    flushCalls.record(System.nanoTime() - start, success);
                }
                synchronized (this) {
                    persisted = through;
                }
            }
        } catch (IOException | RuntimeException error) {
            persistenceFailure = new IOException("Shutdown persistence failed", error);
        }
        writeStatistics("pre_close");
    }

    private void recordStatisticsFailure(IOException error) {
        statisticsFailures++;
        if (statisticsFailure == null) {
            statisticsFailure = new StatisticsFailure(error);
            System.getLogger(IndexExecutor.class.getName())
                    .log(
                            System.Logger.Level.WARNING,
                            "Index statistics are incomplete; business requests continue and shutdown will report the failure",
                            error);
        }
    }

    private void writeStatistics(String event) {
        // A failed writer may contain a partial JSON line. Do not append misleading samples after
        // it.
        if (statisticsOutputFailed) return;
        try {
            long sampleStarted = System.nanoTime();
            long epochMillis = System.currentTimeMillis();
            var service = new java.util.LinkedHashMap<String, Object>();
            for (var entry :
                    java.util.Map.of(
                                    "read_queue",
                                    readQueue,
                                    "read_execute",
                                    readExecute,
                                    "write_queue",
                                    writeQueue,
                                    "write_execute",
                                    writeExecute,
                                    "flush_call",
                                    flushCalls,
                                    "private_get_execute",
                                    privateGet,
                                    "engine_get_execute",
                                    engineGet,
                                    "scan_execute",
                                    scan)
                            .entrySet()) service.put(entry.getKey(), entry.getValue().describe());
            var line = new java.util.LinkedHashMap<String, Object>();
            line.put("time_millis", epochMillis);
            line.put("sequence", sampleSequence++);
            line.put("event", event);
            line.put("backend", backend.describe());
            line.put(
                    "execution",
                    java.util.Map.of(
                            "read_threads",
                            execution.readThreads(),
                            "write_threads",
                            execution.writeThreads()));
            line.put("service", service);
            line.put("monotonic_nanos", sampleStarted);
            line.put("jvm", org.sibench.state.JvmMetrics.sample());
            line.put(
                    "counter_scope",
                    "cumulative; service histograms include successful and failed completed calls");
            try {
                line.put("engine", backend.statistics());
            } catch (IOException | RuntimeException error) {
                recordStatisticsFailure(
                        new IOException("Engine statistics collection failed", error));
                line.put("engine", java.util.Map.of());
            }
            var health = new java.util.LinkedHashMap<String, Object>();
            health.put("complete", statisticsFailure == null);
            health.put("failures", statisticsFailures);
            if (statisticsFailure != null)
                health.put(
                        "first_error",
                        statisticsFailure.toString() + ": " + statisticsFailure.getCause());
            line.put("statistics", health);
            if (persistenceFailure != null) line.put("error", persistenceFailure.toString());
            line.put("capture_seconds", (System.nanoTime() - sampleStarted) / 1e9);
            statistics.write(new com.google.gson.Gson().toJson(line));
            statistics.newLine();
            statistics.flush();
        } catch (IOException | RuntimeException error) {
            statisticsOutputFailed = true;
            recordStatisticsFailure(new IOException("Statistics output failed", error));
        }
    }

    /**
     * Called by the server owner only after transport/executor drain; native close is measured too.
     */
    void closeBackend() throws IOException {
        long started = System.nanoTime();
        String utc = java.time.Instant.now().toString();
        Throwable failure = null;
        try {
            backend.close();
        } catch (IOException | RuntimeException | Error error) {
            failure = error;
            throw error;
        } finally {
            try {
                var result = new java.util.LinkedHashMap<String, Object>();
                result.put("started_at_utc", utc);
                result.put("finished_at_utc", java.time.Instant.now().toString());
                result.put("started_monotonic_nanos", started);
                result.put("finished_monotonic_nanos", System.nanoTime());
                result.put(
                        "complete",
                        failure == null && statisticsFailure == null && persistenceFailure == null);
                if (failure != null) result.put("error", failure.toString());
                if (persistenceFailure != null)
                    result.put("persistence_error", persistenceFailure.toString());
                result.put("engine", backend.closedStatistics());
                var path = execution.statistics();
                java.nio.file.Files.writeString(
                        path.resolveSibling(path.getFileName() + ".closed.json"),
                        new com.google.gson.GsonBuilder()
                                .setPrettyPrinting()
                                .create()
                                .toJson(result),
                        java.nio.file.StandardOpenOption.CREATE_NEW);
            } catch (IOException | RuntimeException measurement) {
                if (failure != null) failure.addSuppressed(measurement);
                else
                    throw new StatisticsFailure(
                            new IOException("Post-close statistics failed", measurement));
            }
        }
    }

    synchronized void requireHealthy() throws IOException {
        if (closed) throw new IOException("Index executor is closed");
    }

    synchronized void requireAdmission(String supplied) throws IOException {
        if (phase == null || admission == null || !admission.equals(supplied))
            throw new IOException("Wrong replay admission");
    }

    /**
     * Serialize with submission. A partial change poisons this attempt, including further loads.
     */
    WorkloadReady beginWorkload(WorkloadRequest request) throws IOException {
        synchronized (this) {
            requireHealthy();
            if (phase == null || transitionStarted) throw new IOException("No pending transition");
            transitionStarted = true;
            admission = null;
            if (changes == 0
                    || baselineFailed
                    || pending.stream().anyMatch(call -> !call.isDone())
                    || persistenceFailure != null
                    || statisticsFailure != null)
                throw new IOException("Baseline has not drained successfully");
            activeCalls++;
        }
        // Never hold the admission or shutdown monitor across a backend call.
        try {
            backend.bind(request.getBinding());
            var ready =
                    WorkloadReady.newBuilder()
                            .setRequest(request)
                            .setAdmission(java.util.UUID.randomUUID().toString())
                            .addAllConfirmations(backend.beginWorkload(phase))
                            .build();
            WriterPhase.verify(request, ready);
            synchronized (this) {
                requireHealthy();
                if (io.grpc.Context.current().isCancelled() || persistenceFailure != null)
                    throw new IOException("Writer phase cancelled or failed");
                admission = ready.getAdmission();
            }
            return ready;
        } finally {
            synchronized (this) {
                activeCalls--;
                notifyAll();
            }
        }
    }

    /**
     * A measurement failure after drain must not prevent the owner from releasing backend handles.
     */
    static final class StatisticsFailure extends IOException {
        StatisticsFailure(IOException error) {
            super(error.getMessage(), error.getCause());
        }
    }

    /**
     * Includes asynchronous calls whose pool thread has already returned, and final persistence.
     */
    synchronized boolean backendMayClose() {
        return writers.isTerminated()
                && readers.isTerminated()
                && privateReaders.isTerminated()
                && activeCalls == 0
                && maintenance.isTerminated();
    }

    /** Backend handles may be closed only after workers and active persistence have exited. */
    @Override
    public void close() throws IOException {
        Set<CompletableFuture<IndexResponse>> accepted;
        synchronized (this) {
            closed = true;
            accepted = Set.copyOf(pending);
            pending.clear();
            writers.shutdownNow();
            readers.shutdownNow();
            privateReaders.shutdownNow();
        }
        accepted.forEach(response -> response.complete(unavailable("Index executor closed")));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        try {
            for (var pool : List.of(writers, readers, privateReaders))
                if (!pool.awaitTermination(
                        Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS))
                    throw new IOException("Index shutdown timed out; backend must remain open");
            synchronized (this) {
                while (activeCalls != 0) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0)
                        throw new IOException("Index shutdown timed out; backend must remain open");
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                }
                if (!maintenance.isShutdown()) {
                    maintenance.execute(this::persist);
                    maintenance.shutdown();
                }
            }
            if (!maintenance.awaitTermination(
                    Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS))
                throw new IOException("Persistence shutdown timed out; backend must remain open");
            synchronized (this) {
                try {
                    statistics.close();
                } catch (IOException error) {
                    recordStatisticsFailure(new IOException("Statistics close failed", error));
                }
                if (persistenceFailure != null) {
                    if (statisticsFailure != null
                            && java.util.Arrays.stream(persistenceFailure.getSuppressed())
                                    .noneMatch(error -> error == statisticsFailure))
                        persistenceFailure.addSuppressed(statisticsFailure);
                    throw persistenceFailure;
                }
                if (statisticsFailure != null) throw statisticsFailure;
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException("Index shutdown interrupted; backend must remain open", error);
        }
    }

    private static IndexResponse unavailable(String message) {
        return IndexResponse.error(IndexStatus.UNAVAILABLE, message);
    }
}
