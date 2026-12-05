package org.sibench.config;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.List;

/** Complete runtime entries for source integration tests. */
public final class BenchmarkFixtures {
    private BenchmarkFixtures() {}

    public static Map<String, Object> entry(Path config, String engine, Path trace, String... workloads) {
        return new LinkedHashMap<>(Map.of("config", config.toString(), "engine", engine,
                "workloads", List.of(workloads),
                "trace", Map.of("generate", true, "directory", trace.toString(), "upload", Map.of("enabled", false))));
    }
}
