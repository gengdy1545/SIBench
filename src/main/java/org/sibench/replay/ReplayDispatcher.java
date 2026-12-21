package org.sibench.replay;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import org.sibench.adapters.proto.TraceOperation;
import org.sibench.state.LatencyHistogram;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.IndexOperationTrace.Operation;

/** Global Trace-order sender: complete write batches, round-robin clients and ACK dependencies. */
final class ReplayDispatcher implements AutoCloseable {
    record Offer(long time, long ordinal, boolean selected) {}

    private record Entry(
            Operation operation,
            TraceOperation stored,
            long arrived,
            boolean measured,
            WriteKey writeKey,
            Offer offer) {}

    private record WriteKey(int table, int index, IndexKey indexedValue, IndexKey key) {
        static WriteKey of(Operation o) {
            return new WriteKey(o.table(), o.index(), o.indexedValue(), o.key());
        }
    }

    private static final class Transaction {
        final long version, precedingVersion;
        long started, pendingOperations, pendingWrites;
        boolean sealed, warmup, writesComplete, complete;

        Transaction(long version, long precedingVersion) {
            this.version = version;
            this.precedingVersion = precedingVersion;
        }
    }

    private static final class Pending {
        final long deadline, started;
        final CompletableFuture<Void> response;
        final int clientId;
        final List<Entry> entries;
        final Transaction transaction;
        final boolean write;
        boolean failed;
        long businessCompleted = -1;

        Pending(
                long deadline,
                long started,
                CompletableFuture<Void> response,
                int clientId,
                List<Entry> entries,
                Transaction transaction) {
            this.deadline = deadline;
            this.started = started;
            this.response = response;
            this.clientId = clientId;
            this.entries = entries;
            this.transaction = transaction;
            this.write = entries.get(0).operation().kind() != IndexOperationTrace.SEARCH;
        }

        int members() {
            return entries.size();
        }

        String description() {
            var operation = entries.get(0).operation();
            return "client "
                    + clientId
                    + ", source event "
                    + operation.sourceEvent()
                    + ", "
                    + IndexOperationTrace.kindName(operation.kind())
                    + ", transaction "
                    + operation.transactionId()
                    + ", version "
                    + operation.version()
                    + ", "
                    + members()
                    + " operations";
        }
    }

    private final ReplayConfig config;
    private final ReplayTarget.Factory factory;
    private final long warmup;
    final ReplayWindow window;
    private final ReplayPrefixes prefixes = new ReplayPrefixes();
    private final java.util.function.LongSupplier clock;
    private long windowSentOperations,
            windowSentRpcs,
            windowCompletedOperations,
            windowCompletedRpcs,
            windowCompletedTransactions,
            windowLastCompletedVersion;
    private final Map<String, Long> windowSentKinds = new TreeMap<>(),
            windowCompletedKinds = new TreeMap<>();
    private final LatencyHistogram tailWriteLatency = new LatencyHistogram(),
            tailSearchLatency = new LatencyHistogram();
    private final Map<Integer, ReplayTarget> clients = new LinkedHashMap<>();
    private final Map<Integer, long[]> counts = new TreeMap<>();
    private final BitSet workUnits = new BitSet();
    private final Map<Long, Pending> inFlight = new LinkedHashMap<>();
    // Shares offers with the open transaction and the one unsent batch. ACK order can differ
    // from offer order, so sent writes are tracked by the existing inFlight map.
    private final Deque<Offer> unsent = new ArrayDeque<>();
    private final LatencyHistogram offerToSend = new LatencyHistogram(),
            offerToAck = new LatencyHistogram();
    private long offeredWrites;
    private final WriteProbes probes;
    private final Map<WriteKey, Pending> writeTails = new HashMap<>();

    private static final class DependencyWait {
        long nanos, blockedUnits;
    }

    private final DependencyWait sameKeyWait = new DependencyWait(),
            snapshotWait = new DependencyWait();

    /** Outstanding write RPCs by version, including ungrouped version-zero baseline writes. */
    private final NavigableMap<Long, Integer> pendingWriteVersions = new TreeMap<>();

    private final NavigableMap<Long, Transaction> unfinishedWrites = new TreeMap<>();
    private final List<Entry> bufferedWrites = new ArrayList<>();
    private final Set<WriteKey> bufferedKeys = new HashSet<>();
    private int bufferedBytes, groupRemaining, groupClient;
    private Transaction transaction;
    private long lastTransactionVersion,
            writeCompletionVersion,
            transactionCount,
            writtenTransactions,
            completedTransactions;
    private final LatencyHistogram transactionLatency = new LatencyHistogram();
    private final LatencyHistogram writeLatency = new LatencyHistogram(),
            searchLatency = new LatencyHistogram(),
            searchArrivalLatency = new LatencyHistogram();
    private long sent,
            sendingUnits,
            operationsSent,
            admitted,
            completed,
            completedOperations,
            measuredCompleted;
    private long firstSend,
            lastSend,
            lastCompletion,
            measuredStart,
            measuredLastSend,
            measuredLastCompletion;
    private long inFlightMembers, peakInFlight, peakCompletionGroups, workUnitCount, orderChecksum;
    private long backpressureNanos, drainNanos, failedOperations, timedOutOperations;
    private long writeCalls, batchedWriteCalls, batchedOperations, largestBatch, largestBatchBytes;
    private boolean measurementStarted;
    private IOException failure;
    private CompletableFuture<Void> localSend;
    private volatile boolean closed;
    private Thread owner;
    private long admissionNanos;

    ReplayDispatcher(
            ReplayConfig config,
            ReplayProjection.Phase phase,
            ReplayTarget.Factory factory,
            java.util.function.LongSupplier clock) {
        this(config, phase, factory, clock, null);
    }

    ReplayDispatcher(
            ReplayConfig config,
            ReplayProjection.Phase phase,
            ReplayTarget.Factory factory,
            java.util.function.LongSupplier clock,
            WriteProbes probes) {
        this.probes = probes;
        this.clock = phase == ReplayProjection.Phase.WORKLOAD ? clock : System::nanoTime;
        this.config = phase == ReplayProjection.Phase.BASELINE ? config.forBaseline() : config;
        this.factory = Objects.requireNonNull(factory);
        warmup = phase == ReplayProjection.Phase.BASELINE ? 0 : config.warmupOperations();
        window =
                phase == ReplayProjection.Phase.WORKLOAD
                        ? config.workloadLimit()
                                .map(limit -> new ReplayWindow(limit, clock))
                                .orElse(null)
                        : null;
    }

    private long now() {
        return clock.getAsLong();
    }

    void inputExhausted() {
        synchronized (inFlight) {
            window.inputFinished(true);
        }
    }

    boolean continueInput(boolean boundary) throws IOException {
        synchronized (inFlight) {
            checkFailure();
            if (!boundary) return true;
            // The event may be delivered after the cutoff. Its admission time is already fixed.
            admissionNanos = now();
            if (window.contains(admissionNanos)) return true;
            window.inputFinished(false);
            return false;
        }
    }

    private synchronized void checkSender() throws IOException {
        if (owner == null) owner = Thread.currentThread();
        if (owner != Thread.currentThread())
            throw new IOException("Only one sending thread is allowed");
        if (closed) throw new IOException("Dispatcher is closed");
        synchronized (inFlight) {
            checkFailure();
        }
    }

    static void requireWorkUnit(Operation operation) throws IOException {
        if (operation.workUnitId() < 0 || operation.workUnitId() > Integer.MAX_VALUE)
            throw new IOException("Source work-unit identity outside the driver index range");
    }

    private void checkFailure() throws IOException {
        if (failure != null) throw failure;
        if (probes != null) probes.check();
        if (window != null) window.check();
        if (!inFlight.isEmpty()) {
            var first = inFlight.entrySet().iterator().next();
            if (first.getValue().deadline <= now()) {
                recordFailure(first.getValue(), true);
                throw fail(
                        new IOException(
                                "Service response timeout at dispatch "
                                        + first.getKey()
                                        + ": "
                                        + first.getValue().description()));
            }
        }
    }

    private IOException fail(IOException error) {
        if (failure == null) failure = error;
        inFlight.notifyAll();
        return failure;
    }

    private void recordFailure(Pending pending, boolean timeout) {
        if (pending.failed) return;
        pending.failed = true;
        if (timeout) timedOutOperations += pending.members();
        else failedOperations += pending.members();
    }

    public void beginTransaction(long version) throws IOException {
        checkSender();
        if (transaction != null || version <= lastTransactionVersion)
            throw new IOException("Invalid replay transaction boundary");
        flushWrites();
        transaction = new Transaction(version, lastTransactionVersion);
        if (window != null) transaction.started = admissionNanos;
    }

    /** Sends the transaction's final partial batch without waiting for unrelated ACKs. */
    public void endTransaction() throws IOException {
        checkSender();
        if (transaction == null || groupRemaining != 0)
            throw new IOException("Incomplete replay transaction");
        flushWrites();
        synchronized (inFlight) {
            transaction.sealed = true;
            lastTransactionVersion = transaction.version;
            transactionCount++;
            updateTransaction(transaction);
            transaction = null;
            checkFailure();
        }
    }

    // Called under inFlight. Closed transactions with no outstanding writes need no retained entry.
    private void updateTransaction(Transaction tx) {
        if (!tx.sealed) return;
        if (tx.pendingWrites == 0 && !tx.writesComplete) {
            tx.writesComplete = true;
            writtenTransactions++;
            unfinishedWrites.remove(tx.version);
        }
        if (tx.pendingOperations == 0 && !tx.complete) {
            tx.complete = true;
            completedTransactions++;
            long completedAt = now();
            if (window != null && window.contains(completedAt)) {
                windowCompletedTransactions++;
                windowLastCompletedVersion = Math.max(windowLastCompletedVersion, tx.version);
            }
            if (!tx.warmup && (window != null || tx.started != 0))
                transactionLatency.add(completedAt - tx.started);
        }
        writeCompletionVersion =
                unfinishedWrites.isEmpty()
                        ? lastTransactionVersion
                        : unfinishedWrites.firstEntry().getValue().precedingVersion;
    }

    public void send(Operation operation, TraceOperation stored) throws IOException {
        send(operation, stored, null);
    }

    Offer offerWrite() {
        long time = now();
        synchronized (inFlight) {
            var offer = new Offer(time, ++offeredWrites, probes != null && probes.select());
            unsent.addLast(offer);
            return offer;
        }
    }

    void send(Operation operation, TraceOperation stored, Offer offer) throws IOException {
        try {
            accept(operation, stored, offer);
        } catch (IOException | RuntimeException error) {
            synchronized (inFlight) {
                throw fail(
                        error instanceof IOException io
                                ? io
                                : new IOException("Invalid dispatch", error));
            }
        }
    }

    private void accept(Operation operation, TraceOperation stored, Offer offer)
            throws IOException {
        if (operation.kind() != IndexOperationTrace.SEARCH && offer == null) offer = offerWrite();
        long arrived = offer == null ? now() : offer.time();
        checkSender();
        requireWorkUnit(operation);
        var entry =
                new Entry(
                        operation,
                        stored,
                        arrived,
                        admitted++ >= warmup,
                        operation.kind() == IndexOperationTrace.SEARCH
                                ? null
                                : WriteKey.of(operation),
                        offer);
        if (operation.kind() == IndexOperationTrace.SEARCH) {
            flushWrites();
            boolean member = operation.grouped() && operation.expansionPosition() > 0;
            if (member) {
                if (groupRemaining == 0) throw new IOException("Search group has no head");
                groupRemaining--;
                dispatch(List.of(entry), groupClient, 1, false);
            } else {
                if (groupRemaining != 0) throw new IOException("Incomplete search group");
                int size = operation.grouped() ? operation.expansionSize() : 1;
                if (size > config.maxInFlight())
                    throw new IOException(
                            "Search group has "
                                    + size
                                    + " members, exceeding max_in_flight="
                                    + config.maxInFlight());
                awaitDependencies(snapshotWait, () -> hasPendingWrites(operation.readTimestamp()));
                groupClient = nextClient();
                groupRemaining = size - 1;
                dispatch(List.of(entry), groupClient, size, true);
            }
            return;
        }
        if (groupRemaining != 0) throw new IOException("Incomplete search group");
        int bytes = TraceRequests.writeBatchMemberBytes(operation, stored);
        if (bytes > config.writeBatchBytes())
            throw new IOException("Write exceeds write_batch_bytes");
        if (!bufferedWrites.isEmpty()) {
            var first = bufferedWrites.get(0);
            if (first.operation().transactionId() != operation.transactionId()
                    || first.operation().version() != operation.version()
                    || first.measured() != entry.measured()
                    || bufferedBytes > config.writeBatchBytes() - bytes
                    || bufferedKeys.contains(entry.writeKey())) flushWrites();
        }
        bufferedWrites.add(entry);
        bufferedKeys.add(entry.writeKey());
        bufferedBytes += bytes;
        if (bufferedWrites.size() == config.writeBatchOperations()) flushWrites();
    }

    private int nextClient() {
        return (int) (sendingUnits++ % config.clientCount());
    }

    private void flushWrites() throws IOException {
        if (bufferedWrites.isEmpty()) return;
        awaitDependencies(
                sameKeyWait, () -> bufferedKeys.stream().anyMatch(writeTails::containsKey));
        var batch = List.copyOf(bufferedWrites);
        int bytes = bufferedBytes;
        bufferedWrites.clear();
        bufferedKeys.clear();
        bufferedBytes = 0;
        dispatch(batch, nextClient(), batch.size(), true);
        writeCalls++;
        if (batch.size() > 1) {
            batchedWriteCalls++;
            batchedOperations += batch.size();
        }
        largestBatch = Math.max(largestBatch, batch.size());
        largestBatchBytes = Math.max(largestBatchBytes, bytes);
    }

    /**
     * The head stays in place while a dependency is pending; later Trace requests cannot overtake.
     */
    private void awaitDependencies(DependencyWait wait, java.util.function.BooleanSupplier blocked)
            throws IOException {
        synchronized (inFlight) {
            checkFailure();
            if (!blocked.getAsBoolean()) return;
            long start = now();
            while (blocked.getAsBoolean()) {
                checkFailure();
                waitForResponse();
            }
            wait.nanos += now() - start;
            wait.blockedUnits++;
            checkFailure();
        }
    }

    private boolean hasPendingWrites(long readTimestamp) {
        return !pendingWriteVersions.isEmpty() && pendingWriteVersions.firstKey() <= readTimestamp;
    }

    private void dispatch(List<Entry> entries, int clientId, int admissionSize, boolean unitHead)
            throws IOException {
        synchronized (inFlight) {
            long wait = inFlightMembers > config.maxInFlight() - admissionSize ? now() : 0;
            while (inFlightMembers > config.maxInFlight() - admissionSize) {
                checkFailure();
                waitForResponse();
            }
            if (wait != 0) backpressureNanos += now() - wait;
            checkFailure();
        }
        try {
            ReplayTarget client = clients.get(clientId);
            if (client == null) {
                client = Objects.requireNonNull(factory.open(clientId));
                clients.put(clientId, client);
            }
            long sequence = sent + 1;
            long started = now();
            long deadline = started + TimeUnit.SECONDS.toNanos(config.requestTimeoutSeconds());
            boolean measured =
                    entries.get(0).measured() && (window == null || window.contains(started));
            if (operationsSent == 0) firstSend = started;
            synchronized (inFlight) {
                if (measured && !measurementStarted) {
                    measuredStart = started;
                    measurementStarted = true;
                }
                if (transaction != null) {
                    if (window == null && transaction.started == 0) transaction.started = started;
                    transaction.warmup |= !entries.get(0).measured();
                }
            }
            ReplayTarget.SendHandle handle =
                    entries.size() == 1
                            ? client.send(
                                    sequence, entries.get(0).operation(), entries.get(0).stored())
                            : client.sendBatch(
                                    sequence,
                                    entries.stream().map(Entry::operation).toList(),
                                    entries.stream().map(Entry::stored).toList());
            localSend = handle.sent().toCompletableFuture();
            var response = handle.response().toCompletableFuture();
            var pending = new Pending(deadline, started, response, clientId, entries, transaction);
            synchronized (inFlight) {
                inFlight.put(sequence, pending);
                inFlightMembers += entries.size();
                peakInFlight = Math.max(peakInFlight, inFlightMembers);
                peakCompletionGroups = Math.max(peakCompletionGroups, inFlight.size());
                if (pending.write) {
                    for (var entry : entries)
                        if (unsent.removeFirst() != entry.offer())
                            throw new IOException("Write offer order changed");
                    pendingWriteVersions.merge(
                            entries.get(0).operation().version(), 1, Integer::sum);
                    for (var entry : entries) writeTails.put(entry.writeKey(), pending);
                }
                if (transaction != null) {
                    transaction.pendingOperations += entries.size();
                    if (pending.write) {
                        transaction.pendingWrites += entries.size();
                        unfinishedWrites.put(transaction.version, transaction);
                    }
                }
            }
            CompletableFuture<Void> validated = response;
            if (handle.businessResponse() != handle.response()) {
                var timed =
                        handle.businessResponse()
                                .handle(
                                        (unused, error) -> {
                                            synchronized (inFlight) {
                                                pending.businessCompleted = now();
                                            }
                                            return null;
                                        });
                validated = response.thenCombine(timed, (unused, time) -> null);
            }
            validated.whenComplete(
                    (unused, error) -> {
                        synchronized (inFlight) {
                            if (inFlight.remove(sequence) == null) return;
                            inFlightMembers -= pending.members();
                            if (pending.write) {
                                pendingWriteVersions.compute(
                                        pending.entries.get(0).operation().version(),
                                        (version, count) -> count == 1 ? null : count - 1);
                                for (var entry : pending.entries)
                                    writeTails.remove(entry.writeKey(), pending);
                            }
                            if (error != null && !closed) {
                                recordFailure(pending, false);
                                fail(
                                        new IOException(
                                                "Service response failed at dispatch "
                                                        + sequence
                                                        + ", client "
                                                        + clientId,
                                                error));
                            } else if (!closed) {
                                if (deadline <= now()) {
                                    recordFailure(pending, true);
                                    fail(
                                            new IOException(
                                                    "Service response timeout at dispatch "
                                                            + sequence
                                                            + ", client "
                                                            + clientId));
                                } else {
                                    long now = now();
                                    if (pending.businessCompleted < 0)
                                        pending.businessCompleted = now;
                                    if (pending.write) recordWrites(sequence, pending);
                                    if (window != null)
                                        prefixes.completed(sequence, window.elapsedNanos(now));
                                    completed++;
                                    completedOperations += pending.members();
                                    if (window != null && window.contains(now)) {
                                        windowCompletedOperations += pending.members();
                                        windowCompletedRpcs++;
                                        for (var entry : entries)
                                            windowCompletedKinds.merge(
                                                    IndexOperationTrace.kindName(
                                                            entry.operation().kind()),
                                                    1L,
                                                    Long::sum);
                                    }
                                    lastCompletion = now;
                                    // Writes are cut at warmup; every read RPC has exactly one
                                    // entry.
                                    long measuredMembers = measured ? pending.members() : 0;
                                    measuredCompleted += measuredMembers;
                                    if (measuredMembers != 0) {
                                        measuredLastCompletion = now;
                                        (pending.write ? writeLatency : searchLatency)
                                                .add(pending.businessCompleted - started);
                                        if (!pending.write)
                                            searchArrivalLatency.add(
                                                    pending.businessCompleted
                                                            - entries.get(0).arrived());
                                    }
                                    if (window != null && !measured)
                                        (pending.write ? tailWriteLatency : tailSearchLatency)
                                                .add(pending.businessCompleted - started);
                                    if (pending.transaction != null) {
                                        pending.transaction.pendingOperations -= pending.members();
                                        if (pending.write)
                                            pending.transaction.pendingWrites -= pending.members();
                                        updateTransaction(pending.transaction);
                                    }
                                }
                            }
                            inFlight.notifyAll();
                        }
                    });
            long remaining = deadline - now();
            if (window != null) remaining = Math.min(remaining, window.remaining());
            if (remaining <= 0) throw new TimeoutException("Local send timeout");
            localSend.get(remaining, TimeUnit.NANOSECONDS);
            localSend = null;
            synchronized (inFlight) {
                sent++;
                operationsSent += entries.size();
                // Publish accepted sends together, using API entry for window membership.
                if (window != null && window.contains(started)) {
                    windowSentOperations += entries.size();
                    windowSentRpcs++;
                    for (var entry : entries)
                        windowSentKinds.merge(
                                IndexOperationTrace.kindName(entry.operation().kind()),
                                1L,
                                Long::sum);
                }
                lastSend = now();
                if (measured) measuredLastSend = lastSend;
            }
            long[] clientCounts = counts.computeIfAbsent(clientId, key -> new long[4]);
            if (unitHead) clientCounts[3]++;
            for (var entry : entries) {
                var operation = entry.operation();
                clientCounts[0]++;
                clientCounts[operation.kind() == IndexOperationTrace.SEARCH ? 1 : 2]++;
                if (operation.workUnitId() != 0 && !workUnits.get((int) operation.workUnitId())) {
                    workUnits.set((int) operation.workUnitId());
                    workUnitCount++;
                }
                orderChecksum = 31 * orderChecksum + operation.hashCode();
            }
            synchronized (inFlight) {
                if (window != null)
                    prefixes.sent(
                            sent, operationsSent, orderChecksum, window.elapsedNanos(lastSend));
                checkFailure();
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            synchronized (inFlight) {
                throw fail(new IOException("Replay interrupted", error));
            }
        } catch (ExecutionException | TimeoutException | RuntimeException error) {
            synchronized (inFlight) {
                throw fail(new IOException("Local send failed", error));
            }
        } catch (IOException error) {
            synchronized (inFlight) {
                throw fail(error);
            }
        }
    }

    private void waitForResponse() throws IOException {
        if (inFlight.isEmpty())
            throw new IOException("Unresolved replay dependency without a pending response");
        long nanos = inFlight.values().iterator().next().deadline - now();
        if (window != null) nanos = Math.min(nanos, window.remaining());
        if (nanos <= 0) {
            checkFailure();
            return;
        }
        try {
            TimeUnit.NANOSECONDS.timedWait(inFlight, nanos);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw fail(new IOException("Replay interrupted while draining responses", error));
        }
    }

    public void drain() throws IOException {
        checkSender();
        if (groupRemaining != 0 || transaction != null)
            throw new IOException("Incomplete replay group or transaction");
        long start = now();
        flushWrites();
        synchronized (inFlight) {
            while (!inFlight.isEmpty()) {
                checkFailure();
                waitForResponse();
            }
            checkFailure();
            if (window != null) window.finished();
        }
        drainNanos += now() - start;
    }

    public void requireClientCoverage() throws IOException {
        if (config.clientCount() > 1 && counts.size() != config.clientCount())
            throw new IOException(
                    "Insufficient sending-unit coverage: configured "
                            + config.clientCount()
                            + " clients, used "
                            + counts.size()
                            + "; reduce clients or batch size, or use a larger Trace");
    }

    private boolean observed(Entry entry) {
        return entry.measured() && (window == null || window.contains(entry.arrived()));
    }

    private void recordWrites(long sequence, Pending batch) {
        boolean sampled = false;
        for (var e : batch.entries) {
            if (!observed(e)) continue;
            offerToSend.add(batch.started - e.arrived());
            offerToAck.add(batch.businessCompleted - e.arrived());
            sampled |= e.offer().selected();
        }
        if (probes == null) return;

        // Freeze the entire sampled RPC before releasing its entries. The earliest offer
        // remains required even if that member itself falls outside the sampling window.
        var first = batch.entries.get(0);
        if (sampled) {
            var members =
                    batch.entries.stream()
                            .map(
                                    e ->
                                            new WriteProbes.Member(
                                                    e.offer().ordinal(),
                                                    e.arrived(),
                                                    observed(e) && e.offer().selected()))
                            .toList();
            var head =
                    new Offer(first.arrived(), first.offer().ordinal(), members.get(0).selected());
            probes.submit(
                    first.operation(),
                    head,
                    batch.clientId,
                    sequence,
                    batch.started,
                    batch.businessCompleted,
                    true,
                    members);
        }
        // Required samples take precedence over the separate slow-ACK budget.
        for (var e : batch.entries) {
            if (e != first && observed(e) && e.offer().selected())
                probes.submit(
                        e.operation(),
                        e.offer(),
                        batch.clientId,
                        sequence,
                        batch.started,
                        batch.businessCompleted,
                        false,
                        List.of());
        }
        for (var e : batch.entries) {
            if (!(sampled && e == first) && observed(e) && !e.offer().selected())
                probes.submit(
                        e.operation(),
                        e.offer(),
                        batch.clientId,
                        sequence,
                        batch.started,
                        batch.businessCompleted,
                        false,
                        List.of());
        }
    }

    private void writeMetrics(Map<String, Object> report) {
        Offer oldest = unsent.peekFirst();
        for (var pending : inFlight.values()) {
            if (!pending.write) continue;
            oldest = pending.entries.get(0).offer();
            break;
        }
        report.put("write_offers", offeredWrites);
        report.put("oldest_pending_write_ms", oldest == null ? 0.0 : (now() - oldest.time()) / 1e6);
        report.put("write_offer_to_send", offerToSend.describe());
        report.put("write_offer_to_ack", offerToAck.describe());
    }

    private void waitMetrics(Map<String, Object> report) {
        report.put("backpressure_seconds", backpressureNanos / 1e9);
        report.put("dependency_wait_seconds", (sameKeyWait.nanos + snapshotWait.nanos) / 1e9);
        report.put("same_key_wait_seconds", sameKeyWait.nanos / 1e9);
        report.put("snapshot_wait_seconds", snapshotWait.nanos / 1e9);
        report.put("same_key_blocked_units", sameKeyWait.blockedUnits);
        report.put("snapshot_blocked_units", snapshotWait.blockedUnits);
    }

    /** Only fields protected by inFlight; safe for the observer thread during active replay. */
    Map<String, Object> telemetry() {
        synchronized (inFlight) {
            var result = new LinkedHashMap<String, Object>();
            result.put("sent_operations", operationsSent);
            result.put("sent_rpcs", sent);
            result.put("completed_operations", completedOperations);
            result.put("completed_rpcs", completed);
            result.put("completed_transactions", completedTransactions);
            result.put("failed_operations", failedOperations);
            result.put("timed_out_operations", timedOutOperations);
            result.put("in_flight_operations", inFlightMembers);
            result.put("in_flight_rpcs", inFlight.size());
            result.put("write_latency", writeLatency.describe());
            writeMetrics(result);
            result.put("search_latency", searchLatency.describe());
            result.put("search_latency_including_replay_waits", searchArrivalLatency.describe());
            waitMetrics(result);
            result.put("transaction_latency", transactionLatency.describe());
            if (window != null) result.put("workload_window", windowReport());
            return result;
        }
    }

    public Map<String, Object> describe() {
        var report = new LinkedHashMap<String, Object>();
        report.put("configured_clients", config.clientCount());
        report.put("used_clients", counts.size());
        report.put("work_units", workUnitCount);
        report.put("client_routing", "sending_unit_round_robin");
        report.put("sending_units", sendingUnits);
        report.put("target_calls", sent);
        report.put("basic_operations", operationsSent);
        report.put("operation_order_checksum", orderChecksum);
        report.put("local_send_boundary", "transport_acceptance_not_service_execution");
        report.put("dependency_owner", "sibench_global_sender");
        report.put("latency_boundary", "client_api_entry_to_final_response_excluding_replay_waits");
        report.put("latency_unit", "rpc");
        report.put(
                "write_batching",
                Map.of(
                        "write_rpcs",
                        writeCalls,
                        "batch_rpcs",
                        batchedWriteCalls,
                        "batched_operations",
                        batchedOperations,
                        "largest_operations",
                        largestBatch,
                        "largest_encoded_bytes_bound",
                        largestBatchBytes));
        synchronized (inFlight) {
            waitMetrics(report);
            report.put("completed_responses", completed);
            report.put("completed_operations", completedOperations);
            report.put("failed_response_operations", failedOperations);
            report.put("timed_out_operations", timedOutOperations);
            if (failure != null) report.put("failure", failure.getMessage());
            report.put("pending_responses", inFlightMembers);
            report.put("pending_completion_groups", inFlight.size());
            report.put("peak_completion_groups", peakCompletionGroups);
            report.put("peak_in_flight", peakInFlight);
            report.put("measurement", measurement());
            if (window != null) {
                report.put("workload_window", windowReport());
                report.put("startup_prefixes", prefixes.describe());
            }
            report.put("search_latency", searchLatency.describe());
            report.put("search_latency_including_replay_waits", searchArrivalLatency.describe());
            report.put("write_latency", writeLatency.describe());
            writeMetrics(report);
            report.put(
                    "transactions",
                    Map.of(
                            "sent",
                            transactionCount,
                            "writes_completed",
                            writtenTransactions,
                            "completed",
                            completedTransactions,
                            "write_completion_version",
                            writeCompletionVersion,
                            "latency",
                            transactionLatency.describe()));
        }
        report.put(
                "per_client",
                counts.entrySet().stream()
                        .map(
                                entry -> {
                                    long[] c = entry.getValue();
                                    return Map.of(
                                            "client_id",
                                            entry.getKey(),
                                            "operations",
                                            c[0],
                                            "queries",
                                            c[1],
                                            "writes",
                                            c[2],
                                            "sending_units",
                                            c[3]);
                                })
                        .toList());
        return report;
    }

    @Override
    public void close() throws IOException {
        if (closed) return;
        closed = true;
        if (localSend != null) localSend.cancel(false);
        synchronized (inFlight) {
            for (var pending : List.copyOf(inFlight.values())) pending.response.cancel(false);
            inFlight.clear();
            unsent.clear();
            writeTails.clear();
            pendingWriteVersions.clear();
            unfinishedWrites.clear();
            bufferedWrites.clear();
            bufferedKeys.clear();
            inFlightMembers = 0;
            inFlight.notifyAll();
        }
        IOException error = null;
        for (var client : clients.values())
            try {
                client.close();
            } catch (IOException other) {
                if (error == null) error = other;
                else error.addSuppressed(other);
            }
        if (error != null) throw error;
    }

    private Map<String, Object> windowReport() {
        var report = window.describe();
        report.put("sent_operations", windowSentOperations);
        report.put("sent_rpcs", windowSentRpcs);
        report.put("completed_operations", windowCompletedOperations);
        report.put("completed_rpcs", windowCompletedRpcs);
        report.put("completed_transactions", windowCompletedTransactions);
        report.put("sent_after_window_operations", operationsSent - windowSentOperations);
        report.put("sent_after_window_rpcs", sent - windowSentRpcs);
        report.put(
                "completed_after_window_operations",
                completedOperations - windowCompletedOperations);
        report.put("completed_after_window_rpcs", completed - windowCompletedRpcs);
        report.put(
                "completed_after_window_transactions",
                completedTransactions - windowCompletedTransactions);
        report.put("highest_completed_version_in_window", windowLastCompletedVersion);
        report.put("sent_by_kind", new TreeMap<>(windowSentKinds));
        report.put("completed_by_kind", new TreeMap<>(windowCompletedKinds));
        report.put(
                "operations_per_second",
                window.seconds() > 0 ? windowCompletedOperations / window.seconds() : 0.0);
        report.put(
                "rpcs_per_second",
                window.seconds() > 0 ? windowCompletedRpcs / window.seconds() : 0.0);
        report.put(
                "transactions_per_second",
                window.seconds() > 0 ? windowCompletedTransactions / window.seconds() : 0.0);
        report.put("tail_write_latency", tailWriteLatency.describe());
        report.put("tail_search_latency", tailSearchLatency.describe());
        return report;
    }

    private Map<String, Object> measurement() {
        var report = new LinkedHashMap<String, Object>();
        report.put("unit", "basic_index_operation");
        report.put("warmup_operations", Math.min(warmup, operationsSent));
        long calls = window == null ? Math.max(0, operationsSent - warmup) : windowSentOperations;
        if (window != null) report.put("population", "RPCs started inside workload window");
        report.put("measured_operations", calls);
        report.put("completed_operations", measuredCompleted);
        report.put("target_arrival_rate", "N/A");
        if (calls > 0) {
            double sending = (measuredLastSend - measuredStart) / 1e9;
            double completing =
                    measuredLastCompletion == 0
                            ? 0
                            : (measuredLastCompletion - measuredStart) / 1e9;
            report.put("send_seconds", sending);
            report.put("send_rate", sending > 0 ? calls / sending : 0.0);
            report.put("completion_seconds", completing);
            report.put("completion_rate", completing > 0 ? measuredCompleted / completing : 0.0);
        }
        report.put(
                "first_send_to_last_completion_seconds",
                Math.max(0, lastCompletion - firstSend) / 1e9);
        report.put("drain_seconds", drainNanos / 1e9);
        return report;
    }
}
