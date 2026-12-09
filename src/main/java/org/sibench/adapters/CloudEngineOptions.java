package org.sibench.adapters;

import static org.sibench.config.ConfigValues.*;

import java.util.Map;
import java.util.Set;

/** Explicit native engine budgets; the selected service YAML owns their values. */
public sealed interface CloudEngineOptions {
    record RocksDbCloud(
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
            implements CloudEngineOptions {
        public RocksDbCloud {
            require(Set.of("none", "lz4").contains(compression), "compression must be none or lz4");
            require(
                    blockCacheBytes > 0 && blockSizeBytes > 0 && writeBufferSizeBytes > 0,
                    "RocksDB cache, block and write buffer sizes must be positive");
            require(
                    maxWriteBufferNumber >= 2
                            && minWriteBufferNumberToMerge > 0
                            && minWriteBufferNumberToMerge < maxWriteBufferNumber,
                    "RocksDB needs at least two write buffers and a merge threshold below their count");
            require(maxBackgroundJobs >= 2, "RocksDB needs at least two background jobs");
            require(
                    (maxBackgroundFlushes == -1 || maxBackgroundFlushes > 0)
                            && (maxBackgroundCompactions == -1 || maxBackgroundCompactions > 0),
                    "RocksDB background limits must be positive or -1 for automatic allocation");
            require(
                    Set.of("inherit", "lz4", "zstd").contains(bottommostCompression),
                    "bottommost_compression must be inherit, lz4 or zstd");
        }
    }

    record SlateDb(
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
            implements CloudEngineOptions {
        public SlateDb {
            require(Set.of("none", "lz4").contains(compression), "compression must be none or lz4");
            require(
                    blockCacheBytes > 0 && metadataCacheBytes > 0,
                    "SlateDB cache sizes must be positive");
            require(
                    Set.of(1024, 2048, 4096, 8192, 16384, 32768, 65536).contains(blockSizeBytes),
                    "SlateDB block size must be a power of two from 1 KiB through 64 KiB");
            require(flushIntervalMillis > 0, "SlateDB WAL flush interval must be positive");
            require(
                    l0SstSizeBytes > 0 && maxUnflushedBytes > l0SstSizeBytes,
                    "SlateDB max_unflushed_bytes must exceed l0_sst_size_bytes");
            require(
                    maxConcurrentCompactions > 0,
                    "SlateDB compaction concurrency must be positive");
            require(
                    runtimeWorkerThreads == -1 || runtimeWorkerThreads > 0,
                    "SlateDB runtime_worker_threads must be positive, or -1 for all available cores");
            require(
                    objectStoreMaxRetries >= 0,
                    "SlateDB object_store_max_retries must be nonnegative");
        }
    }

    static CloudEngineOptions parse(String backend, Map<String, Object> values) {
        Set<String> expected =
                switch (backend) {
                    case "rocksdb_cloud" ->
                            Set.of(
                                    "block_cache_bytes",
                                    "block_size_bytes",
                                    "write_buffer_size_bytes",
                                    "max_write_buffer_number",
                                    "min_write_buffer_number_to_merge",
                                    "max_background_jobs",
                                    "max_background_flushes",
                                    "max_background_compactions",
                                    "pipelined_write",
                                    "bottommost_compression",
                                    "compression",
                                    "keep_local_sst_files");
                    case "slatedb" ->
                            Set.of(
                                    "block_cache_bytes",
                                    "metadata_cache_bytes",
                                    "block_size_bytes",
                                    "flush_interval_millis",
                                    "l0_sst_size_bytes",
                                    "max_unflushed_bytes",
                                    "max_concurrent_compactions",
                                    "runtime_worker_threads",
                                    "object_store_max_retries",
                                    "compression",
                                    "cache_scan_blocks");
                    default ->
                            throw new IllegalArgumentException(
                                    "Engine options are only supported by cloud backends");
                };
        requireKeys(values, expected, backend + " engine");
        return backend.equals("rocksdb_cloud")
                ? new RocksDbCloud(
                        positive(values, "block_cache_bytes"),
                        number(values, "block_size_bytes"),
                        positive(values, "write_buffer_size_bytes"),
                        number(values, "max_write_buffer_number"),
                        number(values, "min_write_buffer_number_to_merge"),
                        number(values, "max_background_jobs"),
                        number(values, "max_background_flushes"),
                        number(values, "max_background_compactions"),
                        bool(values, "pipelined_write"),
                        string(values, "bottommost_compression"),
                        string(values, "compression"),
                        bool(values, "keep_local_sst_files"))
                : new SlateDb(
                        positive(values, "block_cache_bytes"),
                        positive(values, "metadata_cache_bytes"),
                        number(values, "block_size_bytes"),
                        positive(values, "flush_interval_millis"),
                        positive(values, "l0_sst_size_bytes"),
                        positive(values, "max_unflushed_bytes"),
                        number(values, "max_concurrent_compactions"),
                        number(values, "runtime_worker_threads"),
                        number(values, "object_store_max_retries"),
                        string(values, "compression"),
                        bool(values, "cache_scan_blocks"));
    }

    private static int number(Map<String, Object> values, String key) {
        return Math.toIntExact(integer(values, key));
    }
}
