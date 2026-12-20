package org.sibench.replay;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.proto.DeleteRequest;
import org.sibench.adapters.proto.PutRequest;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.OperationRequests;

/** Optional single-reader observation of real workload writes. The caller owns reader and sink. */
public final class WriteProbes implements AutoCloseable {
    /** A versioned tombstone requires explicit evidence. A missing answer is never sufficient. */
    public record Answer(ByteString key, long version, ByteString value, boolean tombstone) {}

    @FunctionalInterface
    public interface Reader {
        Answer read(ByteString key, long snapshot) throws IOException;
    }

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
            boolean correct) {}

    @FunctionalInterface
    public interface Sink {
        void record(Observation observation) throws IOException;
    }

    public record Plan(
            long seed, int oneIn, int capacity, int drainSeconds, Reader reader, Sink sink) {
        public Plan {
            if (oneIn < 1 || capacity < 1 || drainSeconds < 1)
                throw new IllegalArgumentException("Invalid write probe limits");
            Objects.requireNonNull(reader);
            Objects.requireNonNull(sink);
        }
    }

    private final Plan plan;
    private final ValueKind valueKind;
    private final SplittableRandom selection;
    private final ThreadPoolExecutor worker;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final Semaphore slots;
    private long submitted, selected, oldest, completed;
    private int peak;

    WriteProbes(Plan plan, ValueKind valueKind) {
        this.plan = plan;
        this.valueKind = valueKind;
        selection = new SplittableRandom(plan.seed());
        slots = new Semaphore(plan.capacity());
        worker =
                new ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(plan.capacity()),
                        task -> {
                            var thread = new Thread(task, "sibench-write-probes");
                            thread.setDaemon(true);
                            return thread;
                        });
        worker.prestartCoreThread();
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
            boolean first) {
        if (failure.get() != null) return;
        if (!slots.tryAcquire()) {
            failure.compareAndSet(null, new IOException("Write probe capacity exhausted"));
            return;
        }
        peak = Math.max(peak, plan.capacity() - slots.availablePermits());
        submitted++;
        if (offer.selected()) selected++;
        if (first) oldest++;
        try {
            worker.execute(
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
                                                    correct));
                            if (!correct)
                                throw new IOException(
                                        "Incorrect first read at write " + offer.ordinal());
                            completed++;
                        } catch (Throwable error) {
                            failure.compareAndSet(null, error);
                        } finally {
                            slots.release();
                        }
                    });
        } catch (RejectedExecutionException error) {
            slots.release();
            failure.compareAndSet(null, error);
        }
    }

    Map<String, Object> finish() throws IOException {
        long start = System.nanoTime();
        worker.shutdown();
        await();
        check();
        if (completed != submitted || slots.availablePermits() != plan.capacity() || selected == 0)
            throw new IOException("Incomplete write observations");
        return Map.of(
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
                completed,
                "drain_seconds",
                (System.nanoTime() - start) / 1e9);
    }

    private void await() throws IOException {
        try {
            if (!worker.awaitTermination(plan.drainSeconds(), TimeUnit.SECONDS))
                throw new IOException("Write probe drain expired");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Write probe drain interrupted", e);
        }
    }

    @Override
    public void close() throws IOException {
        worker.shutdownNow();
        await();
    }
}
