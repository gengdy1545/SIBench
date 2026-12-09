package org.sibench.adapters;

import static org.junit.Assert.*;
import static org.sibench.config.ConfigValues.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.Test;

public class CloudEngineOptionsTest {
    private static Map<String, Object> options(String backend) throws Exception {
        return object(
                parse(Files.readString(Path.of("config/index/" + backend + ".yaml"))), "engine");
    }

    @Test
    public void explicitBudgetsRejectMissingMisspelledAndMistypedValues() throws Exception {
        for (String backend : new String[] {"rocksdb_cloud", "slatedb"}) {
            var good = options(backend);
            assertNotNull(CloudEngineOptions.parse(backend, good));
            for (String key : good.keySet()) {
                var missing = new LinkedHashMap<>(good);
                missing.remove(key);
                assertThrows(
                        IllegalArgumentException.class,
                        () -> CloudEngineOptions.parse(backend, missing));
            }
            for (var entry :
                    Map.<String, Object>of(
                                    "block_cache_bytes",
                                    0,
                                    "block_size_bytes",
                                    1.5,
                                    "misspelled_budget",
                                    1024)
                            .entrySet()) {
                var invalid = new LinkedHashMap<>(good);
                invalid.put(entry.getKey(), entry.getValue());
                assertThrows(
                        IllegalArgumentException.class,
                        () -> CloudEngineOptions.parse(backend, invalid));
            }
        }
    }

    @Test
    public void nativeStoragePoliciesHaveNoHiddenRetentionOrScanCacheOverride() throws Exception {
        var rocks = options("rocksdb_cloud");
        var slate = options("slatedb");
        // Both values reach the native options as selected; the parser supplies no default of its
        // own.
        for (boolean selected : new boolean[] {false, true}) {
            rocks.put("keep_local_sst_files", selected);
            slate.put("cache_scan_blocks", selected);
            assertEquals(
                    selected,
                    ((CloudEngineOptions.RocksDbCloud)
                                    CloudEngineOptions.parse("rocksdb_cloud", rocks))
                            .keepLocalSstFiles());
            assertEquals(
                    selected,
                    ((CloudEngineOptions.SlateDb) CloudEngineOptions.parse("slatedb", slate))
                            .cacheScanBlocks());
        }
        for (String backend : new String[] {"rocksdb_cloud", "slatedb"}) {
            var values = options(backend);
            values.put("compression", "unknown");
            assertThrows(
                    IllegalArgumentException.class,
                    () -> CloudEngineOptions.parse(backend, values));
        }
        rocks.put("keep_local_sst_files", "false");
        slate.put("cache_scan_blocks", "false");
        assertThrows(
                IllegalArgumentException.class,
                () -> CloudEngineOptions.parse("rocksdb_cloud", rocks));
        assertThrows(
                IllegalArgumentException.class, () -> CloudEngineOptions.parse("slatedb", slate));
    }

    @Test
    public void invalidEngineCombinationsAreRejectedBeforeOpeningStorage() throws Exception {
        var rocks = options("rocksdb_cloud");
        for (var entry :
                Map.<String, Object>of(
                                "max_background_flushes",
                                0,
                                "max_write_buffer_number",
                                1,
                                "min_write_buffer_number_to_merge",
                                100,
                                "pipelined_write",
                                "true",
                                "bottommost_compression",
                                "unknown")
                        .entrySet()) {
            var invalid = new LinkedHashMap<>(rocks);
            invalid.put(entry.getKey(), entry.getValue());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> CloudEngineOptions.parse("rocksdb_cloud", invalid));
        }
        var slate = options("slatedb");
        for (var entry :
                Map.<String, Object>of(
                                "block_size_bytes",
                                3072,
                                "flush_interval_millis",
                                -1,
                                "max_unflushed_bytes",
                                slate.get("l0_sst_size_bytes"),
                                "max_concurrent_compactions",
                                0,
                                "runtime_worker_threads",
                                0,
                                "object_store_max_retries",
                                -1)
                        .entrySet()) {
            var invalid = new LinkedHashMap<>(slate);
            invalid.put(entry.getKey(), entry.getValue());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> CloudEngineOptions.parse("slatedb", invalid));
        }
    }

    @Test
    public void slateRuntimeThreadsAreExplicitOrAllCores() throws Exception {
        var values = new LinkedHashMap<>(options("slatedb"));
        for (int threads : new int[] {-1, 1, 16}) {
            values.put("runtime_worker_threads", threads);
            assertEquals(
                    threads,
                    ((CloudEngineOptions.SlateDb) CloudEngineOptions.parse("slatedb", values))
                            .runtimeWorkerThreads());
        }
        for (int invalid : new int[] {0, -2}) {
            values.put("runtime_worker_threads", invalid);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> CloudEngineOptions.parse("slatedb", values));
        }
    }

    @Test
    public void slateAllowsZeroOuterRetries() throws Exception {
        var values = new LinkedHashMap<>(options("slatedb"));
        values.put("object_store_max_retries", 0);
        var parsed = (CloudEngineOptions.SlateDb) CloudEngineOptions.parse("slatedb", values);
        assertEquals(0, parsed.objectStoreMaxRetries());
    }
}
