package org.sibench.adapters;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.sibench.adapters.proto.*;
import org.sibench.config.ObjectStore;
import org.sibench.state.ByteKeys;

/**
 * Versioned opaque KV over an ordered store. Escaped keys delimit histories, including key
 * prefixes.
 */
public final class VersionedIndexBackend implements IndexBackend {
    private static final int VERSION = 8;
    private static final byte[] VALUE_KIND = metadata("value_kind"),
            TRACE_BINDING = metadata("trace_binding");
    private final OrderedStore store;
    private final ValueKind valueKind;
    private volatile String bound;

    private VersionedIndexBackend(OrderedStore store, ValueKind valueKind) {
        this.store = store;
        this.valueKind = valueKind;
    }

    /** A new, empty index in {@code path}; an existing directory is refused, never reused. */
    public static VersionedIndexBackend create(Path path, ValueKind valueKind) throws IOException {
        prepare(path, valueKind);
        return created(LocalRocksStore.create(path), valueKind);
    }

    /** A new, empty rocksdb-cloud index: local files in {@code path}, objects in the store. */
    static VersionedIndexBackend cloud(
            Path path,
            ValueKind valueKind,
            ObjectStore objects,
            boolean wal,
            CloudEngineOptions.RocksDbCloud options)
            throws IOException {
        prepare(path, valueKind);
        return created(CloudRocksStore.create(path, objects, wal, options), valueKind);
    }

    /**
     * A rocksdb-cloud index reopened from its local files, or, when {@code path} does not exist,
     * from the bucket alone (a cold start).
     */
    static VersionedIndexBackend openCloud(
            Path path,
            ValueKind valueKind,
            ObjectStore objects,
            boolean wal,
            CloudEngineOptions.RocksDbCloud options)
            throws IOException {
        Files.createDirectories(path.getParent());
        return reopened(CloudRocksStore.open(path, objects, wal, options), valueKind);
    }

    static VersionedIndexBackend slate(
            ValueKind valueKind,
            ObjectStore objects,
            boolean reopen,
            boolean wal,
            CloudEngineOptions.SlateDb options)
            throws IOException {
        if (valueKind != ValueKind.LOCATOR && valueKind != ValueKind.ROW_ID)
            throw new IOException("Unknown value kind");
        return reopen
                ? reopened(SlateDbStore.open(objects, wal, options), valueKind)
                : created(SlateDbStore.create(objects, wal, options), valueKind);
    }

    private static void prepare(Path path, ValueKind valueKind) throws IOException {
        if (Files.exists(path)) throw new IOException("Index directory already exists: " + path);
        if (valueKind != ValueKind.LOCATOR && valueKind != ValueKind.ROW_ID)
            throw new IOException("Unknown value kind");
        Files.createDirectories(path.getParent());
    }

    private static VersionedIndexBackend created(OrderedStore store, ValueKind valueKind)
            throws IOException {
        try {
            store.put(VALUE_KIND, new byte[] {valueKindByte(valueKind)});
        } catch (IOException | RuntimeException error) {
            try {
                store.close();
            } catch (IOException | RuntimeException cleanup) {
                error.addSuppressed(cleanup);
            }
            throw error;
        }
        return new VersionedIndexBackend(store, valueKind);
    }

    /** An index this class created in {@code store}, checked before it serves requests. */
    static VersionedIndexBackend reopened(OrderedStore store, ValueKind valueKind)
            throws IOException {
        try {
            byte[] stored = store.get(VALUE_KIND);
            if (stored == null || stored.length != 1 || stored[0] != valueKindByte(valueKind))
                throw new IOException("Reopened index does not hold " + valueKind + " values");
            byte[] prefix = new byte[] {0};
            try (var entries = store.cursor(prefix, ByteKeys.successor(prefix))) {
                entries.seek(prefix);
                while (entries.valid()) {
                    if (!Arrays.equals(entries.key(), VALUE_KIND)
                            && !Arrays.equals(entries.key(), TRACE_BINDING))
                        throw new IOException("Unsupported index metadata");
                    entries.next();
                }
            }
            return new VersionedIndexBackend(store, valueKind);
        } catch (IOException | RuntimeException error) {
            try {
                store.close();
            } catch (IOException | RuntimeException cleanup) {
                error.addSuppressed(cleanup);
            }
            throw error;
        }
    }

    private static byte valueKindByte(ValueKind kind) {
        return switch (kind) {
            case LOCATOR -> 1;
            case ROW_ID -> 2;
        };
    }

    private static byte[] metadata(String name) {
        byte[] text = name.getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        return ByteBuffer.allocate(1 + text.length).put((byte) 0).put(text).array();
    }

    @Override
    public IndexDescription describe() {
        return new IndexDescription(
                store.name(),
                valueKind,
                store.writeAck(),
                store.wal(),
                store.durability(),
                store.location());
    }

    @Override
    public CompletableFuture<Void> writeAsync(Mutation mutation) throws IOException {
        boolean put = mutation.hasPut();
        ByteString key = put ? mutation.getPut().getKey() : mutation.getDelete().getKey();
        long ts = put ? mutation.getPut().getTs() : mutation.getDelete().getTs();
        store.put(versioned(entry(key), ts), value(put, mutation.getPut().getValue()));
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> writeBatchAsync(List<Mutation> mutations) throws IOException {
        writeBatch(mutations);
        return CompletableFuture.completedFuture(null);
    }

    public void writeBatch(List<Mutation> mutations) throws IOException {
        var keys = new ArrayList<byte[]>(mutations.size());
        var values = new ArrayList<byte[]>(mutations.size());
        for (var mutation : mutations) {
            boolean put = mutation.hasPut();
            keys.add(
                    versioned(
                            entry(put ? mutation.getPut().getKey() : mutation.getDelete().getKey()),
                            put ? mutation.getPut().getTs() : mutation.getDelete().getTs()));
            values.add(value(put, mutation.getPut().getValue()));
        }
        store.putAll(keys, values);
    }

    @Override
    public ByteString get(GetRequest get) throws IOException {
        if (get.getLocalWritesCount() != 0) {
            var write = get.getLocalWrites(0);
            return write.hasPut() ? write.getPut().getValue() : null;
        }
        return visible(entry(get.getKey()), get.getReadTs());
    }

    @Override
    public void scan(ScanRequest scan, ValueSink sink) throws IOException {
        if (scan.getLocalWritesCount() == 0) {
            scanEntries(
                    scan,
                    (key, value) -> {
                        sink.accept(value);
                        return true;
                    });
            return;
        }
        var merge = new PrivateScan(scan, sink, VersionedIndexBackend::entry);
        scanEntries(scan.toBuilder().clearLocalWrites().setLimit(0).build(), merge::accept);
        merge.finish();
    }

    @FunctionalInterface
    private interface EntrySink {
        boolean accept(byte[] key, ByteString value) throws IOException;
    }

    private void scanEntries(ScanRequest scan, EntrySink sink) throws IOException {
        byte[] start = scan.hasStartKey() ? entry(scan.getStartKey()) : new byte[] {1};
        byte[] end = scan.hasEndKey() ? entry(scan.getEndKey()) : new byte[] {2};
        if (Arrays.compareUnsigned(start, end) >= 0) return;
        long found = 0, limit = scan.getLimit();
        try (var cursor = store.cursor(start, end)) {
            if (!scan.getReverse()) {
                cursor.seek(start);
                while (cursor.valid() && (limit == 0 || found < limit)) {
                    byte[] key = cursor.key(), entry = logical(key);
                    long ts = ~ByteBuffer.wrap(key, entry.length, VERSION).getLong();
                    if (ts > scan.getReadTs()) cursor.seek(versioned(entry, scan.getReadTs()));
                    ByteString result = visibleAt(cursor, entry);
                    if (result != null) {
                        if (!sink.accept(entry, result)) return;
                        found++;
                    }
                    if (cursor.valid() && sameEntry(cursor.key(), entry)) {
                        cursor.next();
                        if (cursor.valid() && sameEntry(cursor.key(), entry)) {
                            cursor.seek(versioned(entry, 0));
                            if (cursor.valid() && sameEntry(cursor.key(), entry)) cursor.next();
                        }
                    }
                }
            } else {
                cursor.seekForPrev(end);
                while (cursor.valid() && Arrays.compareUnsigned(cursor.key(), end) >= 0)
                    cursor.prev();
                while (cursor.valid() && (limit == 0 || found < limit)) {
                    byte[] entry = logical(cursor.key());
                    ByteString result = visible(entry, scan.getReadTs());
                    if (result != null) {
                        if (!sink.accept(entry, result)) return;
                        found++;
                    }
                    cursor.seekForPrev(entry);
                }
            }
        }
    }

    /**
     * Bounded to the entry's own versions: an open-ended cursor makes range-scan engines (SlateDB)
     * read every overlapping SST.
     */
    private ByteString visible(byte[] entry, long readTs) throws IOException {
        byte[] start = versioned(entry, readTs);
        try (var cursor = store.cursor(start, ByteKeys.successor(entry))) {
            cursor.seek(start);
            return visibleAt(cursor, entry);
        }
    }

    /** A stored value's bytes, or null for a deletion. */
    private static ByteString stored(byte[] value) throws IOException {
        if (value.length == 0
                || (value[0] != 0 && value[0] != 1)
                || value[0] == 0 && value.length != 1)
            throw new IOException("Invalid stored KV value");
        return value[0] == 0 ? null : ByteString.copyFrom(value, 1, value.length - 1);
    }

    private static boolean sameEntry(byte[] key, byte[] entry) {
        return key.length == entry.length + VERSION
                && Arrays.equals(key, 0, entry.length, entry, 0, entry.length);
    }

    private ByteString visibleAt(OrderedStore.Cursor cursor, byte[] entry) throws IOException {
        if (!cursor.valid() || !sameEntry(cursor.key(), entry)) return null;
        var value = stored(cursor.value());
        if (value == null) return null;
        ByteBuffer input = ByteBuffer.wrap(entry, 1, entry.length - 1);
        ByteKeys.decode(input);
        if (input.hasRemaining()) throw new IOException("Invalid stored KV key");
        return value;
    }

    private static byte[] entry(ByteString key) {
        return ByteKeys.concat(new byte[] {1}, ByteKeys.encode(key.toByteArray()));
    }

    private static byte[] versioned(byte[] entry, long ts) {
        return ByteBuffer.allocate(entry.length + VERSION).put(entry).putLong(~ts).array();
    }

    private static byte[] logical(byte[] key) throws IOException {
        if (key.length < 3 + VERSION || key[0] != 1)
            throw new IOException("Invalid stored versioned key");
        return Arrays.copyOf(key, key.length - VERSION);
    }

    private static byte[] value(boolean present, ByteString value) {
        return present ? ByteKeys.concat(new byte[] {1}, value.toByteArray()) : new byte[] {0};
    }

    @Override
    public void flush() throws IOException {
        store.flush();
    }

    @Override
    public java.util.Map<String, Object> statistics() throws IOException {
        var line = new java.util.LinkedHashMap<String, Object>();
        line.put("engine", store.name());
        line.putAll(store.properties());
        addRequests(line, store.objectRequests());
        return line;
    }

    private void addRequests(
            java.util.Map<String, Object> line, java.util.Map<String, long[]> requests) {
        line.put("object_request_measurement", store.objectRequestMeasurement());
        if (requests == null) line.put("object_requests", "N/A");
        else {
            var byType = new java.util.LinkedHashMap<String, Object>();
            requests.forEach((type, counts) -> byType.put(type, CallTimes.describe(counts)));
            line.put("object_requests", byType);
        }
    }

    @Override
    public java.util.Map<String, Object> closedStatistics() {
        var line = new java.util.LinkedHashMap<String, Object>();
        line.put("engine", store.name());
        line.put(
                "scope",
                "object counters captured after native close; engine gauges end at pre-close sample");
        addRequests(line, store.closedObjectRequests());
        return line;
    }

    @Override
    public void bind(String binding) throws IOException {
        // Every harness call names its Trace; once accepted, the stored binding cannot change for
        // this instance.
        if (binding != null && binding.equals(bound)) return;
        synchronized (this) {
            if (binding == null || binding.isEmpty())
                throw new IllegalArgumentException("An index must name the trace it holds");
            byte[] stored = store.get(TRACE_BINDING);
            if (stored == null)
                store.put(TRACE_BINDING, binding.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            else if (!binding.equals(new String(stored, java.nio.charset.StandardCharsets.UTF_8)))
                throw new IOException(
                        "Index holds "
                                + new String(stored, java.nio.charset.StandardCharsets.UTF_8)
                                + ", not "
                                + binding);
            bound = binding;
        }
    }

    @Override
    public void close() throws IOException {
        store.close();
    }
}
