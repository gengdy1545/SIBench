package org.sibench.replay;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import org.sibench.adapters.proto.TraceRecord;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.IndexOperationTrace.Operation;

/** Bounded, ordered handoff from a file decoder to its caller's replay thread. */
final class TracePrefetch implements IndexOperationTrace.Consumer, AutoCloseable {
    private static final int BATCH_RECORDS = 256, BATCH_BYTES = 1 << 20;

    private record Event(TraceRecord record, List<Operation> operations) {
        void deliver(IndexOperationTrace.Consumer consumer) throws IOException {
            if (record == null) consumer.accept(operations.get(0));
            else consumer.accept(record, operations);
        }
    }

    private record Batch(List<Event> events, long count, Throwable failure) {}

    private final ArrayBlockingQueue<Batch> ready = new ArrayBlockingQueue<>(2);
    private final Thread reader;
    private final List<Event> batch = new ArrayList<>(BATCH_RECORDS);
    private long bytes, operations;
    private volatile boolean cancelled;

    private TracePrefetch(IndexOperationTrace.Source source) {
        reader =
                new Thread(
                        () -> {
                            long count = 0;
                            Throwable failure = null;
                            try {
                                count = source.read(this);
                            } catch (Throwable error) {
                                failure = error;
                            }
                            // A source may preserve its interrupt flag when reporting an I/O
                            // failure.
                            // Publish that failure unless the consumer itself cancelled the
                            // handoff.
                            Thread.interrupted();
                            try {
                                // Preserve valid records before an input error, including a
                                // caller's bounded prefix.
                                flush();
                                put(new Batch(null, count, failure));
                            } catch (IOException stopped) {
                                /* The caller has cancelled this reader. */
                            }
                        },
                        "sibench-trace-reader");
        reader.start();
    }

    static long read(IndexOperationTrace.Source source, IndexOperationTrace.Consumer consumer)
            throws IOException {
        try (var input = new TracePrefetch(source)) {
            while (true) {
                Batch next;
                try {
                    next = input.ready.take();
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IOException(
                            "Replay interrupted while waiting for Trace input", error);
                }
                if (next.events() == null) {
                    if (next.failure() instanceof IOException io) throw io;
                    if (next.failure() instanceof RuntimeException runtime) throw runtime;
                    if (next.failure() instanceof Error error) throw error;
                    return next.count();
                }
                for (var event : next.events()) event.deliver(consumer);
            }
        }
    }

    @Override
    public void accept(Operation operation) throws IOException {
        append(new Event(null, List.of(operation)), 128, 1);
    }

    @Override
    public void accept(TraceRecord record, List<Operation> views) throws IOException {
        long members = views.size();
        for (var operation : views) members += operation.localWrites().size();
        append(
                new Event(record, List.copyOf(views)),
                record.getSerializedSize() + 128L * members,
                members);
    }

    private void append(Event event, long size, long members) throws IOException {
        if (cancelled) throw new IOException("Trace prefetch cancelled");
        if (!batch.isEmpty()
                && (bytes + size > BATCH_BYTES || operations + members > BATCH_RECORDS)) flush();
        batch.add(event);
        bytes += size;
        operations += members;
        // A single large record is indivisible; ProtoTrace's record and group bounds still apply.
        if (batch.size() >= BATCH_RECORDS || bytes >= BATCH_BYTES || operations >= BATCH_RECORDS)
            flush();
    }

    private void flush() throws IOException {
        if (batch.isEmpty()) return;
        put(new Batch(List.copyOf(batch), 0, null));
        batch.clear();
        bytes = 0;
        operations = 0;
    }

    private void put(Batch value) throws IOException {
        if (cancelled) throw new IOException("Trace prefetch cancelled");
        try {
            ready.put(value);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException("Trace prefetch interrupted", error);
        }
    }

    @Override
    public void close() {
        cancelled = true;
        reader.interrupt();
        boolean interrupted = false;
        while (reader.isAlive()) {
            try {
                reader.join();
            } catch (InterruptedException error) {
                interrupted = true;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }
}
