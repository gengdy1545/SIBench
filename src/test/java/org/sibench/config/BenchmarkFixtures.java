package org.sibench.config;

import static org.sibench.config.ConfigValues.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Benchmark profiles and runtime entries for generation and integration tests. */
public final class BenchmarkFixtures {
    private BenchmarkFixtures() {}

    /** Callers supply their own input scale; public request budgets do not bound these fixtures. */
    public static Map<String, Object> profile(String benchmark) throws java.io.IOException {
        var document = parse(Files.readString(Path.of("config/benchmark/" + benchmark + ".yaml")));
        if (document.containsKey("trace")) {
            var trace = object(document, "trace");
            trace.remove("workload_requests");
            document.put("trace", trace);
        }
        var nativeConfig = object(document, "native");
        nativeConfig.put("timeout_minutes", 1);
        document.put("native", nativeConfig);
        return document;
    }

    public static Map<String, Object> entry(
            Path config, String engine, Path trace, String... workloads) {
        return new LinkedHashMap<>(
                Map.of(
                        "config",
                        config.toString(),
                        "engine",
                        engine,
                        "workloads",
                        List.of(workloads),
                        "trace",
                        Map.of(
                                "generate",
                                true,
                                "directory",
                                trace.toString(),
                                "upload",
                                Map.of("enabled", false))));
    }
}
