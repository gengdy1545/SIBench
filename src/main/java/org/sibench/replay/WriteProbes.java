package org.sibench.replay;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.proto.DeleteRequest;
import org.sibench.adapters.proto.PutRequest;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.OperationRequests;

/** Bounded first reads. The caller owns the reader and sink, which may run concurrently. */
public final class WriteProbes implements AutoCloseable {
    /** A versioned tombstone requires explicit evidence. A missing answer is never sufficient. */
    public record Answer(ByteString key, long version, ByteString value, boolean tombstone) {}

    @FunctionalInterface
    public interface Reader {
        Answer read(ByteString key, long snapshot) throws IOException;
    }

    public record Member(long ordinal, long offerNanos, boolean selected) {}

    public record Observation(
            long ordinal,
            long sourceEvent,
            long version,
            long mutationOrdinal,
            int client,
            long rpc,
            boolean selected,
            boolean oldest,
            long offerNanos,
            long sendNanos,
            long ackNanos,
            long dispatchNanos,
            long confirmNanos,
            boolean correct,
            boolean slow,
            List<Member> members) {}

    @FunctionalInterface
    public interface Sink {
        void record(Observation observation) throws IOException;

        /** After every scheduled task has completed, seal any persistent receipt. */
        default Optional<String> seal() throws IOException {
            return Optional.empty();
        }
    }

    @FunctionalInterface
    public interface Warmup {
        void warm() throws IOException;
    }

    public record Plan(
            long seed,
            int oneIn,
            int capacity,
            int drainSeconds,
            Reader reader,
            Sink sink,
            int lanes,
            int slowAckMs,
            int slowLimit,
            Warmup warm) {
        public Plan(
                long seed, int oneIn, int capacity, int drainSeconds, Reader reader, Sink sink) {
            this(seed, oneIn, capacity, drainSeconds, reader, sink, 1, 0, 0, () -> {});
        }

        public Plan(
                long seed,
                int oneIn,
                int capacity,
                int drainSeconds,
                Reader reader,
                Sink sink,
                int lanes,
                int slowAckMs,
                int slowLimit) {
            this(
                    seed,
                    oneIn,
                    capacity,
                    drainSeconds,
                    reader,
                    sink,
                    lanes,
                    slowAckMs,
                    slowLimit,
                    () -> {});
        }

        public Plan {
            if (oneIn < 1
                    || capacity < 1
                    || drainSeconds < 1
                    || lanes < 1
                    || lanes > capacity
                    || slowAckMs < 0
                    || slowLimit < 0
                    || (slowAckMs == 0) != (slowLimit == 0))
                throw new IllegalArgumentException("Invalid write probe limits");
            Objects.requireNonNull(reader);
            Objects.requireNonNull(sink);
            Objects.requireNonNull(warm);
        }
    }

    private final Plan plan;
    private final ValueKind valueKind;
    private final SplittableRandom selection;
    private final ThreadPoolExecutor worker;
    private final ThreadPoolExecutor extraWorker;
    private final int extraCapacity;
    private final AtomicInteger extraInFlight = new AtomicInteger();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final Semaphore slots;
    private final AtomicLong completed = new AtomicLong();
    private long submitted, selected, oldest, slow, extra, omitted;
    private int peak;

    WriteProbes(Plan plan, ValueKind valueKind) {
        this.plan = plan;
        this.valueKind = valueKind;
        selection = new SplittableRandom(plan.seed());
        slots = new Semaphore(plan.capacity());
        // Keep required probes isolated on dedicated lanes whenever slow supplemental probing is
        // active with >= 2 lanes, while keeping total concurrent reader calls <= plan.lanes().
        int extraLanes =
                plan.slowLimit() > 0 && plan.lanes() >= 2 ? Math.max(1, plan.lanes() / 4) : 0;
        int requiredLanes = plan.lanes() - extraLanes;
        worker = pool(requiredLanes, plan.capacity(), "sibench-write-probes");
        if (extraLanes > 0) {
            extraCapacity = Math.max(2, extraLanes * 2);
            extraWorker = pool(extraLanes, extraCapacity, "sibench-slow-probes");
        } else {
            extraCapacity = plan.slowLimit() > 0 ? 2 : 0;
            extraWorker = null;
        }
    }

    private static ThreadPoolExecutor pool(int lanes, int queueCapacity, String name) {
        var exec =
                new ThreadPoolExecutor(
                        lanes,
                        lanes,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(queueCapacity),
                        task -> {
                            var thread = new Thread(task, name);
                            thread.setDaemon(true);
                            return thread;
                        });
        exec.prestartAllCoreThreads();
        return exec;
    }

    // Only the Trace sender advances selection, once per projected write, before batching.
    boolean select() {
        return selection.nextInt(plan.oneIn()) == 0;
    }

    void check() throws IOException {
        if (failure.get() != null) throw new IOException("Write observation failed", failure.get());
    }

    // Called under the dispatcher's completion lock. No reader or sink calls on that thread.
    void submit(
            Operation op,
            ReplayDispatcher.Offer offer,
            int client,
            long rpc,
            long send,
            long ack,
            boolean first,
            List<Member> members) {
        if (failure.get() != null) return;
        boolean delayed =
                plan.slowAckMs() > 0
                        && ack - offer.time() >= TimeUnit.MILLISECONDS.toNanos(plan.slowAckMs());
        if (delayed) slow++;
        boolean required = offer.selected() || first;
        if (!required) {
            if (!delayed) return;
            // Supplemental observations never displace required observations or starve required
            // lanes, and stay concurrency-bounded so one head-of-run burst cannot exhaust
            // slowLimit.
            if (extra >= plan.slowLimit()
                    || slots.availablePermits() <= plan.lanes()
                    || (extraCapacity > 0 && extraInFlight.get() >= extraCapacity)) {
                omitted++;
                return;
            }
            extra++;
        }
        if (!slots.tryAcquire()) {
            failure.compareAndSet(null, new IOException("Write probe capacity exhausted"));
            return;
        }
        boolean trackExtra = !required && extraCapacity > 0;
        boolean onExtra = !required && extraWorker != null;
        if (trackExtra) extraInFlight.incrementAndGet();
        peak = Math.max(peak, plan.capacity() - slots.availablePermits());
        submitted++;
        if (offer.selected()) selected++;
        if (first) oldest++;
        var target = onExtra ? extraWorker : worker;
        try {
            target.execute(
                    () -> {
                        try {
                            if (failure.get() != null) return;
                            var expected = OperationRequests.request(op, valueKind);
                            boolean deleted = expected instanceof DeleteRequest;
                            var key =
                                    deleted
                                            ? ((DeleteRequest) expected).getKey()
                                            : ((PutRequest) expected).getKey();
                            long dispatch = System.nanoTime();
                            var answer = plan.reader().read(key, op.version());
                            boolean correct =
                                    answer != null
                                            && key.equals(answer.key())
                                            && op.version() == answer.version()
                                            && deleted == answer.tombstone()
                                            && (deleted
                                                    || ((PutRequest) expected)
                                                            .getValue()
                                                            .equals(answer.value()));
                            long confirm = System.nanoTime();
                            plan.sink()
                                    .record(
                                            new Observation(
                                                    offer.ordinal(),
                                                    op.sourceEvent(),
                                                    op.version(),
                                                    op.mutationOrdinal(),
                                                    client,
                                                    rpc,
                                                    offer.selected(),
                                                    first,
                                                    offer.time(),
                                                    send,
                                                    ack,
                                                    dispatch,
                                                    confirm,
                                                    correct,
                                                    delayed,
                                                    members));
                            if (!correct)
                                throw new IOException(
                                        "Incorrect first read at write " + offer.ordinal());
                            completed.incrementAndGet();
                        } catch (Throwable error) {
                            failure.compareAndSet(null, error);
                        } finally {
                            if (trackExtra) extraInFlight.decrementAndGet();
                            slots.release();
                        }
                    });
        } catch (RejectedExecutionException error) {
            if (trackExtra) extraInFlight.decrementAndGet();
            slots.release();
            failure.compareAndSet(null, error);
        }
    }

    Map<String, Object> finish() throws IOException {
        long start = System.nanoTime();
        worker.shutdown();
        if (extraWorker != null) extraWorker.shutdown();
        await();
        check();
        if (completed.get() != submitted
                || slots.availablePermits() != plan.capacity()
                || selected == 0) throw new IOException("Incomplete write observations");
        var result = new LinkedHashMap<String, Object>();
        result.put("lanes", plan.lanes());
        result.put("slow_ack_ms", plan.slowAckMs());
        result.put("slow_limit", plan.slowLimit());
        result.put("slow", slow);
        result.put("extra_slow", extra);
        result.put("omitted_slow", omitted);
        result.putAll(
                Map.of(
                        "seed",
                        plan.seed(),
                        "one_in",
                        plan.oneIn(),
                        "capacity",
                        plan.capacity(),
                        "peak_slots",
                        peak,
                        "selected",
                        selected,
                        "oldest",
                        oldest,
                        "confirmed",
                        completed.get(),
                        "drain_seconds",
                        (System.nanoTime() - start) / 1e9));
        plan.sink().seal().ifPresent(hash -> result.put("stream_sha256", hash));
        return result;
    }

    private void await() throws IOException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(plan.drainSeconds());
        try {
            if (!worker.awaitTermination(
                    Math.max(1L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS))
                throw new IOException("Write probe drain expired");
            if (extraWorker != null
                    && !extraWorker.awaitTermination(
                            Math.max(1L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS))
                throw new IOException("Write probe drain expired");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Write probe drain interrupted", e);
        }
    }

    @Override
    public void close() throws IOException {
        worker.shutdownNow();
        if (extraWorker != null) extraWorker.shutdownNow();
        await();
    }
}
