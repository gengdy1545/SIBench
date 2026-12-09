package org.sibench.config;

import static org.sibench.config.ConfigValues.positive;

import java.util.Map;

/** Memory and background resources of the embedded RocksDB engine configuration. */
public record RocksDbSettings(long cacheBytes, long writeBufferBytes, int backgroundJobs) {
    public RocksDbSettings {
        if (cacheBytes < 1 << 20
                || writeBufferBytes < 1 << 20
                || backgroundJobs < 2
                || backgroundJobs > 64)
            throw new IllegalArgumentException("Invalid RocksDB memory/background settings");
    }

    public static RocksDbSettings of(Map<String, Object> engine) {
        return new RocksDbSettings(
                positive(engine, "cache_bytes"),
                positive(engine, "write_buffer_bytes"),
                Math.toIntExact(positive(engine, "background_jobs")));
    }
}
