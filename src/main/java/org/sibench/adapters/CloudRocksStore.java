package org.sibench.adapters;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.sibench.config.ObjectStore;

/**
 * rocksdb-cloud through the thin JNI binding in src/main/native/index/rocksdb_cloud: SST files and
 * the MANIFEST go to an S3-compatible bucket, the native SST retention option controls local
 * copies, and the optional WAL stays at the database path. The native library is loaded from {@code
 * sibench.rocksdb_cloud.library}, by default {@code build/index/librocksdb_cloud_jni.so}.
 */
final class CloudRocksStore implements OrderedStore {
    private static boolean loaded;

    private final long handle;
    private final String bucket, objectPath, location;
    private final boolean wal;
    private boolean closed;
    private java.util.Map<String, long[]> finalRequests;

    private CloudRocksStore(
            long handle, String bucket, String objectPath, String location, boolean wal) {
        this.handle = handle;
        this.bucket = bucket;
        this.objectPath = objectPath;
        this.location = location;
        this.wal = wal;
    }

    private static synchronized void load() throws IOException {
        if (loaded) return;
        Path library =
                Path.of(
                        System.getProperty(
                                "sibench.rocksdb_cloud.library",
                                "build/index/librocksdb_cloud_jni.so"));
        if (!Files.isRegularFile(library))
            throw new IOException("rocksdb-cloud JNI library not found: " + library);
        System.load(library.toAbsolutePath().toString());
        loaded = true;
    }

    /** A new database in the local directory {@code path} and at the store's object path. */
    static CloudRocksStore create(
            Path path, ObjectStore store, boolean wal, CloudEngineOptions.RocksDbCloud options)
            throws IOException {
        return open(path, store, true, wal, options);
    }

    /** The database at the store's object path, with or without its local directory. */
    static CloudRocksStore open(
            Path path, ObjectStore store, boolean wal, CloudEngineOptions.RocksDbCloud options)
            throws IOException {
        return open(path, store, false, wal, options);
    }

    private static CloudRocksStore open(
            Path path,
            ObjectStore store,
            boolean create,
            boolean wal,
            CloudEngineOptions.RocksDbCloud options)
            throws IOException {
        load();
        long handle =
                openWithStorageOptions(
                        path.toString(),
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
                        options.blockSizeBytes(),
                        options.writeBufferSizeBytes(),
                        options.maxWriteBufferNumber(),
                        options.minWriteBufferNumberToMerge(),
                        options.maxBackgroundJobs(),
                        options.maxBackgroundFlushes(),
                        options.maxBackgroundCompactions(),
                        options.pipelinedWrite(),
                        options.bottommostCompression(),
                        options.compression(),
                        options.keepLocalSstFiles());
        var opened =
                new CloudRocksStore(
                        handle, store.bucket(), store.objectPath(), store.location(), wal);
        try {
            opened.objectRequests();
        } catch (IOException error) {
            try {
                opened.close();
            } catch (IOException cleanup) {
                error.addSuppressed(cleanup);
            }
            throw error;
        }
        return opened;
    }

    @Override
    public String name() {
        return version();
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
        return (wal
                        ? "acknowledged writes are in the memtable and the synchronized WAL at the database path"
                        : "acknowledged writes are only in the memtable (WAL disabled)")
                + "; engine-triggered and shutdown flushes upload SST files and MANIFEST to bucket "
                + bucket
                + " at "
                + objectPath
                + (wal
                        ? "; the WAL is not uploaded, so recovery of newer writes requires the database path"
                        : "; a process failure can lose writes not yet flushed to SST files");
    }

    @Override
    public void put(byte[] key, byte[] value) throws IOException {
        requireOpen();
        write(handle, key, value);
    }

    @Override
    public void putAll(java.util.List<byte[]> keys, java.util.List<byte[]> values)
            throws IOException {
        requireOpen();
        putAll(handle, keys.toArray(byte[][]::new), values.toArray(byte[][]::new));
    }

    @Override
    public byte[] get(byte[] key) throws IOException {
        requireOpen();
        return get(handle, key);
    }

    @Override
    public Cursor cursor(byte[] lower, byte[] upper) throws IOException {
        requireOpen();
        long cursor = cursor(handle, lower, upper);
        return new Cursor() {
            @Override
            public void seek(byte[] key) {
                CloudRocksStore.seek(cursor, key);
            }

            @Override
            public void seekForPrev(byte[] key) {
                CloudRocksStore.seekForPrev(cursor, key);
            }

            @Override
            public void next() {
                CloudRocksStore.next(cursor);
            }

            @Override
            public void prev() {
                CloudRocksStore.prev(cursor);
            }

            @Override
            public boolean valid() throws IOException {
                return CloudRocksStore.valid(cursor);
            }

            @Override
            public byte[] key() {
                return CloudRocksStore.key(cursor);
            }

            @Override
            public byte[] value() {
                return CloudRocksStore.value(cursor);
            }

            @Override
            public void close() {
                closeCursor(cursor);
            }
        };
    }

    @Override
    public void flush() throws IOException {
        requireOpen();
        flush(handle);
    }

    @Override
    public java.util.Map<String, String> properties() throws IOException {
        requireOpen();
        return RocksDbStatistics.read(name -> property(handle, name));
    }

    @Override
    public java.util.Map<String, long[]> objectRequests() throws IOException {
        requireOpen();
        return OrderedStore.parseRequests(requests(handle));
    }

    @Override
    public java.util.Map<String, Object> objectRequestMeasurement() {
        return java.util.Map.of(
                "scope",
                "rocksdb_cloud_sdk_callbacks",
                "http_requests",
                "N/A",
                "http_latency_micros",
                "N/A",
                "duration",
                "upstream callback scope; SDK retries are included, not counted separately");
    }

    @Override
    public java.util.Map<String, long[]> closedObjectRequests() {
        return finalRequests;
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        finalRequests = OrderedStore.parseRequests(closeAndReport(handle));
    }

    private void requireOpen() throws IOException {
        if (closed) throw new IOException("rocksdb-cloud store is closed");
    }

    private static native String version();

    // A separate entry point makes older fixed-option libraries fail to link.
    private static native long openWithStorageOptions(
            String path,
            String bucket,
            String objectPath,
            String region,
            String endpoint,
            boolean virtualHosted,
            String accessKey,
            String secretKey,
            String sessionToken,
            boolean create,
            boolean wal,
            long blockCacheBytes,
            int blockSizeBytes,
            long writeBufferSizeBytes,
            int maxWriteBufferNumber,
            int minWriteBufferNumberToMerge,
            int maxBackgroundJobs,
            int maxBackgroundFlushes,
            int maxBackgroundCompactions,
            boolean pipelinedWrite,
            String bottommostCompression,
            String compression,
            boolean keepLocalSstFiles)
            throws IOException;

    private static native void write(long handle, byte[] key, byte[] value) throws IOException;

    private static native void putAll(long handle, byte[][] keys, byte[][] values)
            throws IOException;

    private static native byte[] get(long handle, byte[] key) throws IOException;

    private static native long cursor(long handle, byte[] lower, byte[] upper);

    private static native void seek(long cursor, byte[] key);

    private static native void seekForPrev(long cursor, byte[] key);

    private static native void next(long cursor);

    private static native void prev(long cursor);

    private static native boolean valid(long cursor) throws IOException;

    private static native byte[] key(long cursor);

    private static native byte[] value(long cursor);

    private static native void closeCursor(long cursor);

    private static native void flush(long handle) throws IOException;

    private static native String property(long handle, String name);

    private static native String requests(long handle);

    private static native String closeAndReport(long handle) throws IOException;
}
