package org.sibench.adapters;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import org.relive.AsyncWriter;
import org.relive.Protocol;
import org.relive.ReliveClient;
import org.relive.ReliveClientConfig;
import org.sibench.adapters.proto.GetRequest;
import org.sibench.adapters.proto.Mutation;
import org.sibench.adapters.proto.ScanRequest;
import org.sibench.adapters.proto.WriterConfirmation;

/**
 * SIBench's backend over embedded Relive clients in this process. Each of the {@code clients}
 * instances owns its metadata connection and segments, as independent callers would; requests
 * rotate among them by default. The optional queue gives available clients independent write parts.
 * The index uses one shard. Successful completion means the whole RPC is durable.
 */
public final class ReliveBackend implements IndexBackend {
    private static final int MAX_ROWS = 10_000;
    private static final String DATA_PREFIX = "00";
    // Scans of the whole data namespace end before this key.
    private static final String DATA_END = "01";

    private final List<ReliveClient> clients;
    private WriterPhase pending;
    private volatile boolean admitted = true;
    private volatile AsyncWriter async;
    private final int asyncBatchRows;

    private final String shard;
    private final String location;
    private final ValueKind valueKind;
    // A batch part's estimated size stays below the client's record limit, leaving room for the
    // record envelope.
    private final long maxWriteBytes;
    private final AtomicInteger next = new AtomicInteger();
    private volatile String binding;
    private final LongAdder writeParts = new LongAdder();
    private volatile Map<String, Object> closed = Map.of();

    public ReliveBackend(Path clientConfig, int count, ValueKind value) throws IOException {
        this(clientConfig, count, value, null, 0);
    }

    /** Load synchronously. Only a drained, matching transition may start the workload queue. */
    public static ReliveBackend phased(
            Path clientConfig, int count, ValueKind value, WriterPhase phase) throws IOException {
        return new ReliveBackend(clientConfig, count, value, Objects.requireNonNull(phase), 0);
    }

    ReliveBackend(
            Path clientConfig, int count, ValueKind value, WriterPhase phase, int initialBatchRows)
            throws IOException {
        if (count < 1) throw new IllegalArgumentException("Relive needs at least one client");
        if (initialBatchRows < 0 || initialBatchRows > AsyncWriter.CAPACITY)
            throw new IllegalArgumentException("Invalid async_batch_rows");
        if (phase != null && (initialBatchRows != 0 || phase.writers() != count))
            throw new IOException("Writer phase requires matching synchronous load clients");
        pending = phase;
        asyncBatchRows = phase == null ? initialBatchRows : phase.asyncBatchRows();
        valueKind = Objects.requireNonNull(value);
        var config = ReliveClientConfig.load(clientConfig);
        if (phase != null) {
            var group = config.groupCommit();
            if (group.maxWaitMicros() != phase.loadWaitUs()
                    || group.targetRequests() != phase.targetRequests())
                throw new IOException("Relive group_commit differs from writer phase");
            // Validate the replacement against the same limits before opening storage.
            new ReliveClientConfig.GroupCommit(phase.replayWaitUs(), phase.targetRequests());
        }
        if (config.shards().size() != 1)
            throw new IOException("The Relive backend serves a single-shard index");
        shard = config.shards().get(0);
        location =
                config.cfsRoot()
                        + " "
                        + config.metastore().endpoint()
                        + "/"
                        + config.metastore().table();
        maxWriteBytes = config.maxRecordBytes() / 8L * 7;
        ReliveClient.initialize(config);
        var opened = new ArrayList<ReliveClient>();
        try {
            for (int i = 0; i < count; i++) opened.add(ReliveClient.open(config));
            clients = List.copyOf(opened);
            if (initialBatchRows > 0) async = new AsyncWriter(clients, shard, initialBatchRows);
        } catch (IOException | RuntimeException | Error error) {
            opened.forEach(ReliveClient::close);
            throw error;
        }
    }

    private ReliveClient client() {
        return clients.get(Math.floorMod(next.getAndIncrement(), clients.size()));
    }

    @Override
    public synchronized List<WriterConfirmation> beginWorkload(WriterPhase phase)
            throws IOException {
        if (pending == null || !closed.isEmpty()) throw new IOException("No pending writer phase");
        // IndexExecutor has drained baseline calls. Consume the attempt before changing any writer:
        // even a partial switch or a failed queue start must never resume synchronous writes.
        admitted = false;
        var expected = pending;
        pending = null;
        if (!expected.equals(phase)) throw new IOException("Relive writer phase mismatch");
        var receipts = new ArrayList<WriterConfirmation>(clients.size());
        for (var client : clients) {
            var actual = client.switchGroupWait(shard, phase.loadWaitUs(), phase.replayWaitUs());
            receipts.add(
                    WriterConfirmation.newBuilder()
                            .setWriterId(actual.writerId())
                            .setPreviousWaitUs(actual.previousWaitMicros())
                            .setEffectiveWaitUs(actual.maxWaitMicros())
                            .setTargetRequests(actual.targetRequests())
                            .setAsyncBatchRows(asyncBatchRows)
                            .build());
        }
        if (asyncBatchRows > 0) async = new AsyncWriter(clients, shard, asyncBatchRows);
        admitted = true;
        return receipts;
    }

    @Override
    public IndexDescription describe() {
        return new IndexDescription(
                "relive",
                valueKind,
                Acknowledgement.ACK_WAL,
                true,
                "cfs_segment_append_fsync",
                location);
    }

    @Override
    public void bind(String supplied) throws IOException {
        if (supplied == null || supplied.isBlank()) throw new IOException("Missing Trace binding");
        String selected = "sibench " + valueKind.name() + " " + supplied;
        if (selected.equals(binding)) return;
        synchronized (this) {
            if (selected.equals(binding)) return;
            if (binding != null) throw new IOException("Relive index belongs to another input");
            try {
                // The catalog records one binding; every client and process must name the same
                // input.
                client().bind(selected);
            } catch (ReliveClient.Conflict other) {
                throw new IOException("Relive index holds another input than " + selected, other);
            }
            binding = selected;
        }
    }

    private void requireBinding() throws IOException {
        if (!admitted) throw new IOException("Relive writer transition did not complete");
        if (binding == null) bind("ordinary-callers");
    }

    /** Acknowledges a split batch only after every part is durable. */
    @Override
    public CompletableFuture<Void> writeBatchAsync(List<Mutation> writes) throws IOException {
        requireBinding();
        if (async != null) return writeParts(writes, maxWriteBytes, async::submit, writeParts);
        var client = client();
        return writeParts(
                writes,
                maxWriteBytes,
                request -> CompletableFuture.completedFuture(client.write(shard, request)),
                writeParts);
    }

    @FunctionalInterface
    interface PartWriter {
        CompletionStage<Protocol.Ack> submit(Protocol.Write request) throws IOException;
    }

    static CompletableFuture<Void> writeParts(
            List<Mutation> writes, long maxWriteBytes, PartWriter writer, LongAdder committed)
            throws IOException {
        var rows = new ArrayList<Protocol.Mutation>(Math.min(writes.size(), MAX_ROWS));
        long bytes = 0;
        for (var write : writes) {
            var row = encodeMutation(write);
            long size = row.key().length() + (row.value() == null ? 0 : row.value().length()) + 64L;
            if (!rows.isEmpty() && (rows.size() == MAX_ROWS || bytes + size > maxWriteBytes)) {
                // Only oversized RPCs have intermediate parts. Keep the existing sequential
                // boundary on the service thread, never wait for admission on a queue worker.
                commit(writer, rows, committed).join();
                rows.clear();
                bytes = 0;
            }
            rows.add(row);
            bytes += size;
        }
        return rows.isEmpty()
                ? CompletableFuture.completedFuture(null)
                : commit(writer, rows, committed);
    }

    private static CompletableFuture<Void> commit(
            PartWriter writer, List<Protocol.Mutation> rows, LongAdder committed)
            throws IOException {
        var request = new Protocol.Write(rows);
        return writer.submit(request)
                .thenAccept(
                        ack -> {
                            if (ack.rows() != request.rows().size())
                                throw new CompletionException(
                                        new IOException("Incomplete Relive write acknowledgement"));
                            committed.increment();
                        })
                .toCompletableFuture();
    }

    private static Protocol.Mutation encodeMutation(Mutation mutation) {
        if (mutation.hasPut()) {
            var put = mutation.getPut();
            return new Protocol.Mutation(
                    encodeKey(put.getKey()),
                    put.getTs(),
                    HexFormat.of().formatHex(put.getValue().toByteArray()));
        }
        var delete = mutation.getDelete();
        return new Protocol.Mutation(encodeKey(delete.getKey()), delete.getTs(), null);
    }

    @Override
    public ByteString get(GetRequest get) throws IOException {
        requireBinding();
        if (get.getLocalWritesCount() != 0) {
            // A private write of the key decides the answer without a store read.
            var local = get.getLocalWrites(0);
            return local.hasPut() ? local.getPut().getValue() : null;
        }
        ByteString[] found = {null};
        client().stream(
                shard,
                new Protocol.Read(get.getReadTs(), List.of(point(encodeKey(get.getKey())))),
                sink(
                        (key, value) ->
                                found[0] = ByteString.copyFrom(HexFormat.of().parseHex(value))));
        return found[0];
    }

    @Override
    public void scan(ScanRequest scan, ValueSink sink) throws IOException {
        requireBinding();
        String start = scan.hasStartKey() ? encodeKey(scan.getStartKey()) : DATA_PREFIX;
        String end = scan.hasEndKey() ? encodeKey(scan.getEndKey()) : DATA_END;
        if (start.compareTo(end) >= 0) return;
        var merge = new PrivateScan(scan, sink, ByteString::toByteArray);
        long limit = scan.getLocalWritesCount() == 0 ? scan.getLimit() : 0;
        var request =
                new Protocol.Read(
                        scan.getReadTs(),
                        List.of(
                                new Protocol.Scan(
                                        start, true, end, false, scan.getReverse(), limit)));
        IOException[] failure = {null};
        client().stream(
                shard,
                request,
                sink(
                        (key, value) -> {
                            if (failure[0] != null) return;
                            try {
                                merge.accept(
                                        decodeKey(key),
                                        ByteString.copyFrom(HexFormat.of().parseHex(value)));
                            } catch (IOException error) {
                                failure[0] = error;
                            }
                        }));
        if (failure[0] != null) throw failure[0];
        merge.finish();
    }

    @FunctionalInterface
    private interface Entries {
        void accept(String key, String value);
    }

    private static ReliveClient.ReadSink sink(Entries entries) {
        return new ReliveClient.ReadSink() {
            @Override
            public void begin(long ts, int scans) {}

            @Override
            public void entry(int scan, Protocol.Entry entry) {
                entries.accept(entry.key(), entry.value());
            }
        };
    }

    private static Protocol.Scan point(String key) {
        return new Protocol.Scan(key, true, key, true, false, 1);
    }

    // A common leading byte preserves byte order and lets Relive represent the empty SIBench key.
    static String encodeKey(ByteString key) {
        if (key.size() > 65_535)
            throw new IllegalArgumentException("Relive keys are limited to 65535 bytes");
        return DATA_PREFIX + HexFormat.of().formatHex(key.toByteArray());
    }

    static byte[] decodeKey(String key) throws IOException {
        if (!key.startsWith(DATA_PREFIX))
            throw new IOException("Relive key lacks the SIBench namespace");
        return HexFormat.of().parseHex(key, DATA_PREFIX.length(), key.length());
    }

    /**
     * Sums of every client's counters and read counters; each timing histogram is merged across
     * clients and described like CallTimes.
     */
    @Override
    public Map<String, Object> statistics() {
        var counts = new LinkedHashMap<String, Long>();
        var reads = new LinkedHashMap<String, Long>();
        var timings = new LinkedHashMap<String, long[]>();
        var query = new LinkedHashMap<String, long[]>();
        for (var client : clients) {
            var stats = client.stats();
            counts.merge("metadata_requests", stats.databaseRequests(), Long::sum);
            counts.merge("publications", stats.publications(), Long::sum);
            counts.merge("publication_retries", stats.publicationRetries(), Long::sum);
            counts.merge("queries", stats.queries(), Long::sum);
            counts.merge("writes", stats.writes(), Long::sum);
            counts.merge("written_rows", stats.writtenRows(), Long::sum);
            counts.merge("appended_bytes", stats.appendedBytes(), Long::sum);
            counts.merge("prepared_segments", stats.preparedSegments(), Long::sum);
            counts.merge("preparation_failures", stats.preparationFailures(), Long::sum);
            counts.merge("rotations", stats.rotations(), Long::sum);
            counts.merge("rotation_failures", stats.rotationFailures(), Long::sum);
            counts.merge("spare_waits_in_flight", stats.spareWaitsInFlight(), Long::sum);
            counts.merge("spare_waits_after_failure", stats.spareWaitsAfterFailure(), Long::sum);
            counts.merge("activation_waiting_writes", stats.activationWaitingWrites(), Long::sum);
            counts.merge("sealed_segments", stats.sealedSegments(), Long::sum);
            counts.merge("seal_failures", stats.sealFailures(), Long::sum);
            counts.merge("metadata_nanos", stats.metadataNanos(), Long::sum);
            counts.merge("segment_read_nanos", stats.segmentReadNanos(), Long::sum);
            counts.merge("query_nanos", stats.queryNanos(), Long::sum);
            counts.merge("run_opens", stats.runOpens(), Long::sum);
            stats.reads().forEach((name, count) -> reads.merge(name, count, Long::sum));
            stats.fineTimings()
                    .forEach(
                            (name, values) -> {
                                if (name.startsWith("query_"))
                                    query.merge(name, values, ReliveBackend::mergeFine);
                            });
            stats.timings()
                    .forEach(
                            (name, histogram) ->
                                    timings.merge(name, histogram, ReliveBackend::sum));
        }
        var totals = new LinkedHashMap<String, Object>();
        totals.put("clients", clients.size());
        totals.putAll(counts);
        totals.put("reads", reads);
        var described = new LinkedHashMap<String, Object>();
        timings.forEach((name, histogram) -> described.put(name, CallTimes.describe(histogram)));
        totals.put("timings", described);
        totals.put("query_fine", query);
        var queue = async;
        totals.put("write_parts", writeParts.sum());
        totals.put("async_batch_rows", queue == null ? 0 : queue.maxBatchRows());
        totals.put("async_queue_rows", queue == null ? 0 : queue.queueRowLimit());
        totals.put("async_combine_bytes", queue == null ? 0 : queue.combineBytes());
        totals.put("async_skip_busy_keys", queue != null && queue.skipBusyKeys());
        // Shared by every client of this process: layout cache, metadata and I/O counters.
        totals.put("process", ReliveClient.processStats());
        return totals;
    }

    // Relive fine histograms hold count, sum, maximum and then bucket counts.
    static long[] mergeFine(long[] first, long[] second) {
        var merged = sum(first, second);
        merged[2] = Math.max(first[2], second[2]);
        return merged;
    }

    private static long[] sum(long[] first, long[] second) {
        var total = first.clone();
        for (int i = 0; i < total.length; i++) total[i] += second[i];
        return total;
    }

    // Each successful write already forced its segment record.
    @Override
    public void flush() {}

    @Override
    public Map<String, Object> closedStatistics() {
        return closed;
    }

    @Override
    public synchronized void close() throws IOException {
        if (!closed.isEmpty()) return;
        IOException failure = null;
        if (async != null) {
            try {
                async.close();
            } catch (IOException error) {
                failure = error;
            }
        }
        for (var client : clients) {
            try {
                client.close();
            } catch (RuntimeException error) {
                if (failure == null) failure = new IOException("Relive client close failed", error);
                else failure.addSuppressed(error);
            }
        }
        // Sealing runs during client close. The counters survive release of the storage handles.
        var summary = new LinkedHashMap<String, Object>();
        summary.put("clients", clients.size());
        summary.put("write_parts", writeParts.sum());
        summary.put("async_batch_rows", async == null ? 0 : async.maxBatchRows());
        summary.put("async_queue_rows", async == null ? 0 : async.queueRowLimit());
        summary.put("async_combine_bytes", async == null ? 0 : async.combineBytes());
        summary.put("async_skip_busy_keys", async != null && async.skipBusyKeys());
        var stats = clients.stream().map(ReliveClient::stats).toList();
        summary.put("metadata_requests", stats.stream().mapToLong(s -> s.databaseRequests()).sum());
        summary.put("publications", stats.stream().mapToLong(s -> s.publications()).sum());
        summary.put(
                "publication_retries", stats.stream().mapToLong(s -> s.publicationRetries()).sum());
        summary.put("sealed_segments", stats.stream().mapToLong(s -> s.sealedSegments()).sum());
        long sealFailures = stats.stream().mapToLong(s -> s.sealFailures()).sum();
        summary.put("seal_failures", sealFailures);
        closed = Map.copyOf(summary);
        if (sealFailures > 0) {
            var sealing = new IOException("Relive failed to seal segments: " + sealFailures);
            if (failure == null) failure = sealing;
            else failure.addSuppressed(sealing);
        }
        if (failure != null) throw failure;
    }
}
