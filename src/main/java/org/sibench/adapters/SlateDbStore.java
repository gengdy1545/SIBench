package org.sibench.adapters;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.sibench.config.ObjectStore;

/** Same-instance SlateDB byte storage; Java owns the shared versioned index layout. */
final class SlateDbStore implements OrderedStore {
    private static boolean loaded;
    private final long handle;
    private final String location;
    private final boolean wal;
    private volatile boolean closed;
    private java.util.Map<String, long[]> finalRequests;

    private SlateDbStore(long handle, ObjectStore store, boolean wal) {
        this.handle = handle;
        this.wal = wal;
        location = store.location();
    }

    private static synchronized void load() throws IOException {
        if (loaded) return;
        String configured = System.getProperty("sibench.slatedb.library");
        // build-slatedb.sh always writes into a fresh subdirectory, so there is no fixed default
        // location.
        if (configured == null)
            throw new IOException("Set -Dsibench.slatedb.library to the built libslatedb_jni.so");
        Path library = Path.of(configured);
        if (!Files.isRegularFile(library))
            throw new IOException("SlateDB JNI library not found: " + library);
        try {
            System.load(library.toAbsolutePath().toString());
            nativeVersion();
        } catch (LinkageError failure) {
            throw new IOException(
                    "Cannot load the source-built SlateDB JNI library: " + library, failure);
        }
        loaded = true;
    }

    static SlateDbStore create(ObjectStore store, boolean wal, CloudEngineOptions.SlateDb options)
            throws IOException {
        return open(store, true, wal, options);
    }

    static SlateDbStore open(ObjectStore store, boolean wal, CloudEngineOptions.SlateDb options)
            throws IOException {
        return open(store, false, wal, options);
    }

    /** WAL, SSTs and manifests use object storage; the caches remain in memory. */
    private static SlateDbStore open(
            ObjectStore store, boolean create, boolean wal, CloudEngineOptions.SlateDb options)
            throws IOException {
        if (!store.profile().equals("aws"))
            throw new IllegalArgumentException(
                    "SlateDB requires s3:// storage with native conditional writes");
        load();
        return new SlateDbStore(
                nativeOpenS3Configured(
                        store.bucket(),
                        store.objectPath(),
                        store.region(),
                        store.endpoint(),
                        store.virtualHosted(),
                        store.accessKey(),
                        store.secretKey(),
                        store.sessionToken(),
                        create,
                        wal,
                        options.blockCacheBytes(),
                        options.metadataCacheBytes(),
                        options.blockSizeBytes(),
                        options.flushIntervalMillis(),
                        options.l0SstSizeBytes(),
                        options.maxUnflushedBytes(),
                        options.maxConcurrentCompactions(),
                        options.runtimeWorkerThreads(),
                        options.objectStoreMaxRetries(),
                        options.compression(),
                        options.cacheScanBlocks()),
                store,
                wal);
    }

    @Override
    public String name() {
        return nativeVersion();
    }

    @Override
    public String location() {
        return location;
    }

    @Override
    public boolean wal() {
        return wal;
    }

    @Override
    public String durability() {
        return "acknowledged writes are visible through the same SlateDB instance's memory read path;"
                + (wal
                        ? " each write also waits for its WAL to become durable in the object store;"
                        : " the WAL is disabled, so writes remain volatile until an engine-triggered or explicit"
                                + " memtable flush writes an L0 SST;")
                + " WAL, SSTs and manifests use S3 with native conditional writes and no local disk mirror;"
                + " independent readers may lag";
    }

    @Override
    public void put(byte[] key, byte[] value) throws IOException {
        requireOpen();
        nativePut(handle, key, value);
    }

    /** One SlateDB write batch per public batch request. */
    @Override
    public void putAll(java.util.List<byte[]> keys, java.util.List<byte[]> values)
            throws IOException {
        requireOpen();
        nativePutAll(handle, keys.toArray(byte[][]::new), values.toArray(byte[][]::new));
    }

    @Override
    public byte[] get(byte[] key) throws IOException {
        requireOpen();
        return nativeGet(handle, key);
    }

    @Override
    public void flush() throws IOException {
        requireOpen();
        nativeFlush(handle);
    }

    @Override
    public Map<String, String> properties() throws IOException {
        requireOpen();
        return Map.of("slatedb.metrics", nativeMetrics(handle));
    }

    @Override
    public Map<String, long[]> objectRequests() throws IOException {
        requireOpen();
        return OrderedStore.parseRequests(nativeRequests(handle));
    }

    @Override
    public Map<String, Object> objectRequestMeasurement() {
        return Map.of(
                "scope",
                "object_store_logical_operations",
                "http_requests",
                "N/A",
                "http_latency_micros",
                "N/A",
                "stream_unit",
                "one consumed GET, LIST or DELETE stream",
                "duration",
                "through stream exhaustion or drop, including consumer waits",
                "failed",
                "errored or abandoned operations; expected HEAD NotFound is included",
                "read_bytes",
                "bytes delivered to the consumer, including partial failed reads",
                "write_bytes",
                "payload bytes of successful writes; not wire bytes");
    }

    @Override
    public Cursor cursor(byte[] lower, byte[] upper) throws IOException {
        requireOpen();
        long cursor = nativeCursor(handle, lower, upper);
        return new Cursor() {
            @Override
            public void seek(byte[] key) {
                nativeMove(cursor, 0, key);
            }

            @Override
            public void seekForPrev(byte[] key) {
                nativeMove(cursor, 1, key);
            }

            @Override
            public void next() {
                nativeMove(cursor, 3, null);
            }

            @Override
            public void prev() {
                nativeMove(cursor, 4, null);
            }

            @Override
            public boolean valid() throws IOException {
                return nativeValid(cursor);
            }

            @Override
            public byte[] key() {
                return nativeEntry(cursor, true);
            }

            @Override
            public byte[] value() {
                return nativeEntry(cursor, false);
            }

            @Override
            public void close() {
                nativeCloseCursor(cursor);
            }
        };
    }

    @Override
    public java.util.Map<String, long[]> closedObjectRequests() {
        return finalRequests;
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        finalRequests = OrderedStore.parseRequests(nativeCloseAndReport(handle));
    }

    private void requireOpen() throws IOException {
        if (closed) throw new IOException("SlateDB store is closed");
    }

    private static native String nativeVersion();

    private static native long nativeOpenS3Configured(
            String bucket,
            String prefix,
            String region,
            String endpoint,
            boolean virtualHosted,
            String access,
            String secret,
            String token,
            boolean create,
            boolean wal,
            long blockCacheBytes,
            long metadataCacheBytes,
            int blockSizeBytes,
            long flushIntervalMillis,
            long l0SstSizeBytes,
            long maxUnflushedBytes,
            int maxConcurrentCompactions,
            int runtimeWorkerThreads,
            int objectStoreMaxRetries,
            String compression,
            boolean cacheScanBlocks)
            throws IOException;

    private static native String nativeRequests(long handle) throws IOException;

    private static native String nativeMetrics(long handle) throws IOException;

    private static native void nativePut(long handle, byte[] key, byte[] value) throws IOException;

    private static native void nativePutAll(long handle, byte[][] keys, byte[][] values)
            throws IOException;

    private static native byte[] nativeGet(long handle, byte[] key) throws IOException;

    private static native void nativeFlush(long handle) throws IOException;

    private static native String nativeCloseAndReport(long handle) throws IOException;

    private static native long nativeCursor(long handle, byte[] lower, byte[] upper)
            throws IOException;

    private static native void nativeMove(long cursor, int operation, byte[] key);

    private static native boolean nativeValid(long cursor) throws IOException;

    private static native byte[] nativeEntry(long cursor, boolean key);

    private static native void nativeCloseCursor(long cursor);
}
